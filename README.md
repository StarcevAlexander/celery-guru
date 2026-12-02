# celery-guru

**Celery-style distributed task queue for Rust** — an in-memory broker with task envelopes, a worker loop with ack/reject semantics, retry policies with countdown delays, ETA scheduling, a result backend (`PENDING`/`SUCCESS`/`FAILURE`), and the canvas primitives `chain`, `group` and `chord`. One dependency (`serde_json`).

## Install

```toml
[dependencies]
celery-guru = "0.1"
```

## Broker and worker

```rust
use celery_guru::{Broker, Worker};
use serde_json::json;

let mut broker = Broker::new();
let mut worker = Worker::new();
worker.register("add", |args| {
    let a = args.first().and_then(serde_json::Value::as_i64).unwrap_or(0);
    let b = args.get(1).and_then(serde_json::Value::as_i64).unwrap_or(0);
    Ok(json!(a + b))
});

let id = broker.send("add", vec![json!(2), json!(3)]);
worker.run_due(&mut broker, 0);
assert_eq!(broker.state(&id).as_str(), "SUCCESS");
```

Retries follow `max_retries` + `delay` (celery defaults: 3 attempts, 3s); each retry bumps `attempts` and re-queues with an ETA. Unregistered tasks fail immediately — retries cannot fix a typo. Unknown ids report `PENDING`, like celery's result backend.

## Canvas

```rust
use celery_guru::{Canvas, Value};
use serde_json::json;

let pipeline = Canvas::Chain(vec![
    Canvas::Task { name: String::from("fetch"), args: vec![json!(1)] },
    Canvas::Task { name: String::from("process"), args: vec![json!(2)] },
]);
let plan = pipeline.plan();
assert_eq!(plan.steps.len(), 3); // wait: 2 tasks, last carries <prev>
```

`plan()` flattens a canvas into ordered `(name, args)` steps: chain tasks after the first receive a `<prev>` placeholder argument, chord callbacks receive `<results>`.

## What is verified

Integration-style unit tests cover id assignment and pending marking, ETA-deferred delivery, retry scheduling with countdown, the result lifecycle names, happy-path execution, retry-then-success, retries exhausting into failure, unregistered task failure and all four canvas shapes.
