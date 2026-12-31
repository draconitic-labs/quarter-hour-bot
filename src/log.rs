//! The runtime event list shown on the EVIDENCE tab (newest first) and in the log file.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

use serde::Serialize;

use crate::units::now_ms;

const MAX_EVENTS: usize = 500;

#[derive(Clone, Serialize)]
pub struct Event {
    pub at_ms: i64,
    pub text: String,
}

#[derive(Clone, Default)]
pub struct Log(Arc<Mutex<VecDeque<Event>>>);

impl Log {
    pub fn push(&self, text: impl Into<String>) {
        let text = text.into();
        tracing::info!("{text}");
        if let Ok(mut events) = self.0.lock() {
            events.push_back(Event { at_ms: now_ms(), text });
            while events.len() > MAX_EVENTS {
                events.pop_front();
            }
        }
    }

    /// Newest first.
    pub fn events(&self) -> Vec<Event> {
        self.0.lock().map(|events| events.iter().rev().cloned().collect()).unwrap_or_default()
    }
}
