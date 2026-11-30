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
        let idle_seconds = std::env::var("DEPLOY_PLAYBACK_IDLE_SECONDS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(900);
        Self {
            state: Arc::new(Mutex::new(GateState {
                sealed: false,
                active: 0,
                last_finished: None,
            })),
            idle_for: Duration::from_secs(idle_seconds),
            pending_file: std::env::var_os("DEPLOY_PENDING_FILE").map(PathBuf::from),
        }
    }

    fn is_sealed(&self, state: &GateState) -> bool {
        state.sealed
            || self
                .pending_file
                .as_ref()
                .is_some_and(|file| file.try_exists().unwrap_or(true))
    }

    fn status(&self, state: &GateState) -> DeployStatus {
        let remaining = state.last_finished.map_or(Duration::ZERO, |finished| {
            self.idle_for.saturating_sub(finished.elapsed())
        });
        DeployStatus {
            sealed: self.is_sealed(state),
            active_requests: state.active,
            retry_after_seconds: remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0),
        }
    }

    pub fn is_busy(&self) -> bool {
        let status = self.status(&self.state.lock().unwrap());
        status.active_requests != 0 || status.retry_after_seconds != 0
    }

    pub fn control_router(&self) -> Router {
        Router::new()
            .route("/ready", get(deploy_status))
            .route("/seal", post(seal).delete(unseal))
            .with_state(self.clone())
    }
}

async fn deploy_status(State(gate): State<PlaybackGate>) -> Json<DeployStatus> {
    Json(gate.status(&gate.state.lock().unwrap()))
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

async fn unseal(State(gate): State<PlaybackGate>) -> StatusCode {
    gate.state.lock().unwrap().sealed = false;
    StatusCode::NO_CONTENT
}

pub async fn protect_playback(
    State(gate): State<PlaybackGate>,
    request: Request,
    next: Next,
) -> Response {
    {
        let mut state = gate.state.lock().unwrap();
        if gate.is_sealed(&state) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [
                    ("retry-after", "5"),
                    ("cache-control", "no-store"),
                    ("access-control-allow-origin", "*"),
                ],
            )
                .into_response();
        }
        state.active += 1;
    }

    let mut guard = PlaybackRequest { gate, renew: true };
    let response = next.run(request).await;
    let status = response.status();
    guard.renew = status.is_success()
        || status.is_redirection()
        || response.headers().contains_key("retry-after");
    hold_response(response, guard)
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
        let mut state = self.gate.state.lock().unwrap();
        state.active -= 1;
        if self.renew {
            state.last_finished = Some(Instant::now());
        }
    }
}
