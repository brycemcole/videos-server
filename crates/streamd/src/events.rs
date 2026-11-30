use serde_json::Value;
use tokio::sync::broadcast;

#[derive(Debug, Clone)]
pub struct SseEvent {
    pub event: String,
    pub data: String,
}

#[derive(Clone)]
pub struct EventHub(broadcast::Sender<SseEvent>);

impl EventHub {
    pub fn new() -> Self {
        Self(broadcast::channel(256).0)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<SseEvent> {
        self.0.subscribe()
    }

    pub fn publish(&self, event: &str, payload: &Value) {
        let _ = self.0.send(SseEvent { event: event.to_string(), data: payload.to_string() });
    }
}
