use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};

/// The state of one task result in the backend.
#[derive(Debug, Clone, PartialEq)]
pub enum TaskState {
    /// Queued or running, no result yet.
    Pending,
    /// Completed successfully; the payload is the handler result.
    Success(Value),
    /// Failed after exhausting retries; the payload is the error string.
    Failure(String),
}

impl TaskState {
    /// Whether the task reached a terminal state.
    pub fn is_ready(&self) -> bool {
        !matches!(self, TaskState::Pending)
    }

    /// The `celery`-compatible state name (`PENDING`/`SUCCESS`/`FAILURE`).
    pub fn as_str(&self) -> &'static str {
        match self {
            TaskState::Pending => "PENDING",
            TaskState::Success(_) => "SUCCESS",
            TaskState::Failure(_) => "FAILURE",
        }
    }
}

/// One task envelope flowing through the broker.
#[derive(Debug, Clone)]
pub struct TaskEnvelope {
    /// The unique task id (celery task uuid analog).
    pub id: String,
    /// The registered handler name.
    pub name: String,
    /// Positional arguments.
    pub args: Vec<Value>,
    /// Keyword arguments.
    pub kwargs: BTreeMap<String, Value>,
    /// Deliver only when `now >= eta` (unix seconds).
    pub eta: Option<u64>,
    /// Delay before the next retry attempt, in seconds.
    pub retry_delay: u64,
    /// How many times this delivery has been retried.
    pub attempts: u64,
}

/// The in-memory broker: a FIFO queue plus the result backend.
#[derive(Debug, Default)]
pub struct Broker {
    queue: VecDeque<TaskEnvelope>,
    results: BTreeMap<String, TaskState>,
    next_id: u64,
}

impl Broker {
    /// Creates an empty broker.
    pub fn new() -> Self {
        Self::default()
    }

    /// Publishes a task and returns its generated id.
    pub fn send(&mut self, name: &str, args: Vec<Value>) -> String {
        self.next_id += 1;
        let id = format!("task-{}", self.next_id);
        self.queue.push_back(TaskEnvelope {
            id: id.clone(),
            name: name.to_string(),
            args,
            kwargs: BTreeMap::new(),
            eta: None,
            retry_delay: 0,
            attempts: 0,
        });
        self.results.insert(id.clone(), TaskState::Pending);
        id
    }

    /// Publishes a task with a fully built envelope body override.
    pub fn send_envelope(&mut self, envelope: TaskEnvelope) -> String {
        self.results.insert(envelope.id.clone(), TaskState::Pending);
        let id = envelope.id.clone();
        self.queue.push_back(envelope);
        id
    }

    /// The next due envelope (ETA satisfied), without removing it.
    pub fn peek_due(&self, now: u64) -> Option<&TaskEnvelope> {
        self.queue
            .front()
            .filter(|envelope| envelope.eta.is_none_or(|eta| eta <= now))
    }

    /// Takes the next due envelope for execution.
    pub fn pop_due(&mut self, now: u64) -> Option<TaskEnvelope> {
        let due = self
            .queue
            .front()
            .is_some_and(|envelope| envelope.eta.is_none_or(|eta| eta <= now));
        if due { self.queue.pop_front() } else { None }
    }

    /// How many envelopes are queued.
    pub fn depth(&self) -> usize {
        self.queue.len()
    }

    /// Re-queues an envelope for a retry `delay` seconds from `now`.
    pub fn schedule_retry(&mut self, mut envelope: TaskEnvelope, now: u64, delay: u64) {
        envelope.attempts += 1;
        envelope.eta = Some(now + delay);
        envelope.retry_delay = delay;
        self.queue.push_back(envelope);
    }

    /// Records a successful result.
    pub fn succeed(&mut self, id: &str, payload: Value) {
        self.results
            .insert(id.to_string(), TaskState::Success(payload));
    }

    /// Records a failure.
    pub fn fail(&mut self, id: &str, error: &str) {
        self.results
            .insert(id.to_string(), TaskState::Failure(error.to_string()));
    }

    /// The current state of a task id (`PENDING` for unknown ids, like celery).
    pub fn state(&self, id: &str) -> &TaskState {
        self.results.get(id).unwrap_or(&TaskState::Pending)
    }

    /// The ready flag of a task id.
    pub fn is_ready(&self, id: &str) -> bool {
        self.state(id).is_ready()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn send_assigns_ids_and_marks_pending() {
        let mut broker = Broker::new();
        let id = broker.send("add", vec![json!(1), json!(2)]);
        assert_eq!(broker.depth(), 1);
        assert_eq!(broker.state(&id), &TaskState::Pending);
        let second = broker.send("add", vec![]);
        assert_ne!(id, second);
    }

    #[test]
    fn eta_defers_delivery() {
        let mut broker = Broker::new();
        broker.send_envelope(TaskEnvelope {
            id: String::from("t1"),
            name: String::from("add"),
            args: vec![],
            kwargs: BTreeMap::new(),
            eta: Some(100),
            retry_delay: 0,
            attempts: 0,
        });
        assert!(broker.pop_due(50).is_none());
        assert_eq!(broker.depth(), 1);
        assert!(broker.pop_due(100).is_some());
        assert_eq!(broker.depth(), 0);
    }

    #[test]
    fn retry_reschedules_with_countdown() {
        let mut broker = Broker::new();
        let id = broker.send("flaky", vec![]);
        let mut envelope = broker.pop_due(10).unwrap();
        assert_eq!(envelope.id, id);
        broker.schedule_retry(envelope.clone(), 10, 30);
        assert!(broker.pop_due(20).is_none());
        envelope = broker.pop_due(41).unwrap();
        assert_eq!(envelope.attempts, 1);
        assert_eq!(envelope.eta, Some(40));
    }

    #[test]
    fn result_lifecycle_matches_celery_names() {
        let mut broker = Broker::new();
        let id = broker.send("add", vec![]);
        assert_eq!(broker.state(&id).as_str(), "PENDING");
        assert!(!broker.is_ready(&id));
        broker.succeed(&id, json!(3));
        assert_eq!(broker.state(&id).as_str(), "SUCCESS");
        assert!(broker.is_ready(&id));
        let other = broker.send("boom", vec![]);
        broker.fail(&other, "kaput");
        assert_eq!(broker.state(&other).as_str(), "FAILURE");
        assert_eq!(broker.state("unknown-id").as_str(), "PENDING");
    }
}
