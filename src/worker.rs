use crate::broker::{Broker, TaskEnvelope, TaskState};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The handler signature: positional args in, result value or error out.
pub type Handler = Arc<dyn Fn(&[Value]) -> Result<Value, String> + Send + Sync>;

/// Retry policy mirroring celery's `max_retries` + `default_retry_delay`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Total attempts allowed (1 = no retries).
    pub max_retries: u64,
    /// Seconds between attempts.
    pub delay: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_retries: 3,
            delay: 3,
        }
    }
}

/// The worker loop: pulls due envelopes from the broker, dispatches to
/// registered handlers, applies the retry policy and writes results.
#[derive(Default)]
pub struct Worker {
    handlers: BTreeMap<String, Handler>,
    retry_policy: RetryPolicy,
    processed: u64,
    failed: u64,
    retried: u64,
}

impl Worker {
    /// Creates a worker with the default retry policy.
    pub fn new() -> Self {
        Self::default()
    }

    /// Overrides the retry policy.
    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    /// Registers a task handler by name.
    pub fn register(
        &mut self,
        name: &str,
        handler: impl Fn(&[Value]) -> Result<Value, String> + Send + Sync + 'static,
    ) {
        self.handlers.insert(name.to_string(), Arc::new(handler));
    }

    /// Processes every due envelope at `now`, returning how many were
    /// completed successfully (retries are re-queued, not counted).
    pub fn run_due(&mut self, broker: &mut Broker, now: u64) -> u64 {
        let mut completed = 0;
        while let Some(envelope) = broker.pop_due(now) {
            if self.execute(envelope, broker, now) {
                completed += 1;
            }
        }
        completed
    }

    /// Executes one envelope: dispatch, success/failure accounting, retry.
    fn execute(&mut self, envelope: TaskEnvelope, broker: &mut Broker, now: u64) -> bool {
        let handler = self.handlers.get(&envelope.name).cloned();
        let Some(handler) = handler else {
            broker.fail(
                &envelope.id,
                &format!("unregistered task {:?}", envelope.name),
            );
            self.failed += 1;
            return false;
        };
        let outcome = handler(&envelope.args);
        match outcome {
            Ok(payload) => {
                broker.succeed(&envelope.id, payload);
                self.processed += 1;
                true
            }
            Err(error) => {
                if envelope.attempts < self.retry_policy.max_retries {
                    broker.schedule_retry(envelope, now, self.retry_policy.delay);
                    self.retried += 1;
                    false
                } else {
                    broker.fail(&envelope.id, &error);
                    self.failed += 1;
                    false
                }
            }
        }
    }

    /// How many tasks completed successfully.
    pub fn processed(&self) -> u64 {
        self.processed
    }

    /// How many tasks failed for good.
    pub fn failed(&self) -> u64 {
        self.failed
    }

    /// How many retries were scheduled.
    pub fn retried(&self) -> u64 {
        self.retried
    }
}

/// A running `Result` query helper: reads the state and unwraps success.
pub fn result_value(broker: &Broker, id: &str) -> Option<Value> {
    match broker.state(id) {
        TaskState::Success(value) => Some(value.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn happy_path_succeeds() {
        let mut broker = Broker::new();
        let mut worker = Worker::new();
        worker.register("add", |args| {
            let a = args.first().and_then(Value::as_i64).unwrap_or(0);
            let b = args.get(1).and_then(Value::as_i64).unwrap_or(0);
            Ok(json!(a + b))
        });
        let id = broker.send("add", vec![json!(2), json!(3)]);
        let done = worker.run_due(&mut broker, 0);
        assert_eq!(done, 1);
        assert_eq!(result_value(&broker, &id), Some(json!(5)));
        assert_eq!(worker.processed(), 1);
    }

    #[test]
    fn retry_then_success() {
        let mut broker = Broker::new();
        let mut worker = Worker::new().with_retry_policy(RetryPolicy {
            max_retries: 2,
            delay: 10,
        });
        let calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let calls_for_handler = Arc::clone(&calls);
        worker.register("flaky", move |_args| {
            let attempt = calls_for_handler.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if attempt < 2 {
                Err("not yet".into())
            } else {
                Ok(json!("done"))
            }
        });
        let id = broker.send_envelope(TaskEnvelope {
            id: String::from("flaky-1"),
            name: String::from("flaky"),
            args: vec![],
            kwargs: BTreeMap::new(),
            eta: None,
            retry_delay: 0,
            attempts: 0,
        });
        assert_eq!(worker.run_due(&mut broker, 0), 0);
        assert_eq!(worker.retried(), 1);
        assert_eq!(worker.run_due(&mut broker, 10), 0);
        assert_eq!(worker.retried(), 2);
        assert_eq!(worker.run_due(&mut broker, 20), 1);
        assert_eq!(result_value(&broker, &id), Some(json!("done")));
        assert_eq!(worker.retried(), 2);
    }

    #[test]
    fn retries_exhaust_into_failure() {
        let mut broker = Broker::new();
        let mut worker = Worker::new().with_retry_policy(RetryPolicy {
            max_retries: 1,
            delay: 5,
        });
        worker.register("dead", |_| Err("always".into()));
        let id = broker.send("dead", vec![]);
        worker.run_due(&mut broker, 0);
        worker.run_due(&mut broker, 5);
        assert_eq!(broker.state(&id).as_str(), "FAILURE");
        assert_eq!(worker.failed(), 1);
    }

    #[test]
    fn unregistered_task_fails_fast() {
        let mut broker = Broker::new();
        let mut worker = Worker::new();
        let id = broker.send("ghost", vec![]);
        worker.run_due(&mut broker, 0);
        assert_eq!(broker.state(&id).as_str(), "FAILURE");
    }
}
