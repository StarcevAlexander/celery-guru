use serde_json::Value;
use std::collections::BTreeMap;

/// The celery canvas primitives over task names and args.
#[derive(Debug, Clone)]
pub enum Canvas {
    /// A single task: `name(args...)`.
    Task {
        /// The registered handler name.
        name: String,
        /// Positional arguments.
        args: Vec<Value>,
    },
    /// `chain`: tasks run in order, each receiving the previous result.
    Chain(Vec<Canvas>),
    /// `group`: tasks run independently and collect their results.
    Group(Vec<Canvas>),
    /// `chord`: a group runs first, then the callback receives all results.
    Chord {
        /// The parallel header.
        header: Box<Canvas>,
        /// The callback consuming the collected results.
        callback: Box<Canvas>,
    },
}

/// The flattened execution plan: task names with their args in order, plus
/// the structural description.
#[derive(Debug, Clone, PartialEq)]
pub struct Plan {
    /// The ordered `(name, args)` steps the worker will run.
    pub steps: Vec<(String, Vec<Value>)>,
    /// How the steps nest (`chain`, `group`, `chord`, `task`).
    pub shape: String,
    /// How many leaf tasks the plan contains.
    pub tasks: usize,
}

impl Canvas {
    /// The number of leaf tasks in this canvas.
    pub fn task_count(&self) -> usize {
        match self {
            Canvas::Task { .. } => 1,
            Canvas::Chain(items) | Canvas::Group(items) => {
                items.iter().map(Canvas::task_count).sum()
            }
            Canvas::Chord { header, callback } => header.task_count() + callback.task_count(),
        }
    }

    /// Flattens the canvas into an execution plan. In a chain, each task
    /// after the first receives a placeholder argument `<prev>` marking the
    /// previous result.
    pub fn plan(&self) -> Plan {
        let mut steps = Vec::new();
        self.flatten(&mut steps);
        Plan {
            steps,
            shape: self.shape_name().to_string(),
            tasks: self.task_count(),
        }
    }

    fn shape_name(&self) -> &'static str {
        match self {
            Canvas::Task { .. } => "task",
            Canvas::Chain(_) => "chain",
            Canvas::Group(_) => "group",
            Canvas::Chord { .. } => "chord",
        }
    }

    fn flatten(&self, steps: &mut Vec<(String, Vec<Value>)>) {
        match self {
            Canvas::Task { name, args } => steps.push((name.clone(), args.clone())),
            Canvas::Chain(items) => {
                for (index, item) in items.iter().enumerate() {
                    if index == 0 {
                        item.flatten(steps);
                    } else {
                        let before = steps.len();
                        item.flatten(steps);
                        if let Some(step) = steps.get_mut(before) {
                            step.1.push(Value::String(String::from("<prev>")));
                        }
                    }
                }
            }
            Canvas::Group(items) => {
                for item in items {
                    item.flatten(steps);
                }
            }
            Canvas::Chord { header, callback } => {
                header.flatten(steps);
                let before = steps.len();
                callback.flatten(steps);
                if let Some(step) = steps.get_mut(before) {
                    step.1.push(Value::String(String::from("<results>")));
                }
            }
        }
    }

    /// The kwargs map for a task (empty canvas keeps it empty).
    pub fn kwargs(&self) -> BTreeMap<String, Value> {
        BTreeMap::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn task(name: &str, value: i64) -> Canvas {
        Canvas::Task {
            name: name.to_string(),
            args: vec![json!(value)],
        }
    }

    #[test]
    fn single_task_plan() {
        let canvas = task("add", 1);
        let plan = canvas.plan();
        assert_eq!(plan.shape, "task");
        assert_eq!(plan.tasks, 1);
        assert_eq!(plan.steps, vec![(String::from("add"), vec![json!(1)])]);
    }

    #[test]
    fn chain_appends_placeholder() {
        let canvas = Canvas::Chain(vec![task("fetch", 1), task("process", 2), task("save", 3)]);
        let plan = canvas.plan();
        assert_eq!(plan.shape, "chain");
        assert_eq!(plan.tasks, 3);
        assert_eq!(plan.steps.len(), 3);
        assert_eq!(plan.steps[0].0, "fetch");
        assert_eq!(plan.steps[1].1.last(), Some(&json!("<prev>")));
        assert_eq!(plan.steps[2].1.last(), Some(&json!("<prev>")));
        assert_eq!(plan.steps[1].1.first(), Some(&json!(2)));
    }

    #[test]
    fn group_flattens_in_order() {
        let canvas = Canvas::Group(vec![task("a", 1), task("b", 2)]);
        let plan = canvas.plan();
        assert_eq!(plan.shape, "group");
        assert_eq!(plan.steps.len(), 2);
        assert_eq!(plan.steps[0].0, "a");
        assert_eq!(plan.steps[1].0, "b");
    }

    #[test]
    fn chord_runs_header_then_callback() {
        let canvas = Canvas::Chord {
            header: Box::new(Canvas::Group(vec![task("a", 1), task("b", 2)])),
            callback: Box::new(task("merge", 9)),
        };
        let plan = canvas.plan();
        assert_eq!(plan.shape, "chord");
        assert_eq!(plan.tasks, 3);
        assert_eq!(plan.steps[0].0, "a");
        assert_eq!(plan.steps[1].0, "b");
        assert_eq!(plan.steps[2].0, "merge");
        assert_eq!(plan.steps[2].1.last(), Some(&json!("<results>")));
    }
}
