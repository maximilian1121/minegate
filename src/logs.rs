//! A bounded view of operational events for the management dashboard.
use serde::Serialize;
use std::{collections::VecDeque, fmt, sync::Mutex, time::SystemTime};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context};

const LIMIT: usize = 100;
static RECENT: Mutex<(u64, VecDeque<Entry>)> = Mutex::new((0, VecDeque::new()));

#[derive(Clone, Serialize)]
pub struct Entry {
    timestamp: u128,
    level: &'static str,
    message: String,
    detail: String,
}

impl Visit for Entry {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        // Allow only operational fields, even when debug tracing is enabled.
        match field.name() {
            "message" => self.message = format!("{value:?}"),
            "route" | "backend" | "status" | "method" | "api" | "minecraft" | "action" => {
                use fmt::Write;
                let _ = write!(self.detail, " {}={value:?}", field.name());
            }
            _ => {}
        }
    }
}

pub struct DashboardLogs;
impl<S: Subscriber> Layer<S> for DashboardLogs {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let meta = event.metadata();
        if !meta.target().starts_with("minegate") || *meta.level() > tracing::Level::INFO {
            return;
        }
        let mut entry = Entry {
            timestamp: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
            level: meta.level().as_str(),
            message: String::new(),
            detail: String::new(),
        };
        event.record(&mut entry);
        entry.detail = entry.detail.chars().take(300).collect();
        let mut recent = RECENT.lock().unwrap();
        let (revision, entries) = &mut *recent;
        *revision += 1;
        if entries.len() == LIMIT {
            entries.pop_back();
        }
        entries.push_front(entry);
    }
}

pub fn changes_since(last: Option<u64>) -> Option<(u64, Vec<Entry>)> {
    let recent = RECENT.lock().unwrap();
    (Some(recent.0) != last).then(|| (recent.0, recent.1.iter().cloned().collect()))
}
