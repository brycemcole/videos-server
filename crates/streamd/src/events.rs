use serde_json::Value;
use tokio::sync::broadcast;

#[derive(Debug, Clone)]
pub struct SseEvent {
    pub event: String,
    pub data: String,
}

#[derive(Clone)]
pub struct EventHub {
    tx: broadcast::Sender<SseEvent>,
}

impl EventHub {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(256);
        Self { tx }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<SseEvent> {
        self.tx.subscribe()
    }

    pub fn publish(&self, event: &str, payload: &Value) {
        let _ = self.tx.send(SseEvent {
            event: event.to_string(),
            data: payload.to_string(),
        });
    }
}
