use axum::body::{Body, HttpBody};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Serialize;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone)]
pub struct PlaybackGate {
    state: Arc<Mutex<GateState>>,
    idle_for: Duration,
    pending_file: Option<PathBuf>,
}

#[derive(Default)]
struct GateState {
    sealed: bool,
    active: usize,
    last_finished: Option<Instant>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DeployStatus {
    sealed: bool,
    active_requests: usize,
    retry_after_seconds: u64,
}

impl PlaybackGate {
    pub fn new() -> Self {
        let idle = std::env::var("DEPLOY_PLAYBACK_IDLE_SECONDS").ok().and_then(|v| v.parse().ok()).unwrap_or(900);
        Self {
            state: Arc::new(Mutex::new(GateState::default())),
            idle_for: Duration::from_secs(idle),
            pending_file: std::env::var_os("DEPLOY_PENDING_FILE").map(PathBuf::from),
        }
    }

    fn is_sealed(&self, s: &GateState) -> bool {
        s.sealed || self.pending_file.as_ref().is_some_and(|f| f.try_exists().unwrap_or(true))
    }

    fn status(&self, s: &GateState) -> DeployStatus {
        let rem = s.last_finished.map_or(Duration::ZERO, |t| self.idle_for.saturating_sub(t.elapsed()));
        DeployStatus {
            sealed: self.is_sealed(s),
            active_requests: s.active,
            retry_after_seconds: rem.as_secs() + u64::from(rem.subsec_nanos() > 0),
        }
    }

    pub fn control_router(&self) -> Router {
        Router::new()
            .route("/ready", get(|State(g): State<Self>| async move { Json(g.status(&g.state.lock().unwrap())) }))
            .route("/seal", post(seal).delete(|State(g): State<Self>| async move {
                g.state.lock().unwrap().sealed = false;
                StatusCode::NO_CONTENT
            }))
            .with_state(self.clone())
    }
}

async fn seal(State(gate): State<PlaybackGate>) -> Response {
    let mut state = gate.state.lock().unwrap();
    let status = gate.status(&state);
    if status.active_requests != 0 || status.retry_after_seconds != 0 {
        return (StatusCode::CONFLICT, Json(status)).into_response();
    }
    state.sealed = true;
    (StatusCode::OK, Json(gate.status(&state))).into_response()
}

pub async fn protect_playback(State(gate): State<PlaybackGate>, req: Request, next: Next) -> Response {
    {
        let mut s = gate.state.lock().unwrap();
        if gate.is_sealed(&s) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [("retry-after", "5"), ("cache-control", "no-store"), ("access-control-allow-origin", "*")],
            )
                .into_response();
        }
        s.active += 1;
    }
    let mut guard = PlaybackRequest { gate, renew: true };
    let resp = next.run(req).await;
    let st = resp.status();
    guard.renew = st.is_success() || st.is_redirection() || resp.headers().contains_key("retry-after");
    hold_response(resp, guard)
}

pub fn hold_response(response: Response, guard: impl Send + 'static) -> Response {
    if response.body().is_end_stream() {
        return response;
    }
    let (parts, body) = response.into_parts();
    let stream = async_stream::stream! {
        let _guard = guard;
        let mut frames = body.into_data_stream();
        while let Some(frame) = futures_util::StreamExt::next(&mut frames).await {
            yield frame;
        }
    };
    Response::from_parts(parts, Body::from_stream(stream))
}

struct PlaybackRequest {
    gate: PlaybackGate,
    renew: bool,
}

impl Drop for PlaybackRequest {
    fn drop(&mut self) {
        let mut s = self.gate.state.lock().unwrap();
        s.active -= 1;
        if self.renew {
            s.last_finished = Some(Instant::now());
        }
    }
}
