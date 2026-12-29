use crate::{dto::now_ms, JobSummary};
use std::{collections::VecDeque, fmt::Write};

// Keep a bounded history even when checkpoints are taken frequently. Each
// event is one line, including when a submitted job name contains newlines.
const MAX_EVENTS: usize = 1024;

#[derive(Default)]
pub(super) struct EventLog(VecDeque<String>);

impl EventLog {
    pub fn record(&mut self, job: &JobSummary, event: &str) {
        if self.0.len() == MAX_EVENTS {
            self.0.pop_front();
        }
        let name: String = job
            .name
            .chars()
            .take(256)
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        self.0
            .push_back(format!("{} {event} job {} ({name})", now_ms(), job.job_id));
    }

    pub fn render(&self, component: &str) -> String {
        let mut text = format!("{component} event log\n");
        for entry in &self.0 {
            writeln!(text, "{component} {entry}").unwrap();
        }
        text
    }
}

pub(super) fn snapshot(component: &str, jobs: Vec<JobSummary>) -> String {
    let mut events = EventLog::default();
    for job in jobs {
        events.record(&job, &format!("{:?}", job.status).to_ascii_uppercase());
    }
    events.render(component)
}

// Backends with only an overview use zero-based, canonical tm-N resource IDs.
pub(super) fn known_taskmanager(id: &str, count: usize) -> bool {
    id.strip_prefix("tm-")
        .and_then(|s| s.parse::<usize>().ok())
        .is_some_and(|n| n < count && id == format!("tm-{n}"))
}
