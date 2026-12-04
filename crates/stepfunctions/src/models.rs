//! Step Functions in-memory state models.

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// A state machine definition.
#[derive(Debug, Serialize, Deserialize)]
pub struct StateMachine {
    pub name: String,
    pub arn: String,
    /// The raw definition string exactly as supplied (mutable via UpdateStateMachine).
    #[serde(with = "crate::snapshot::rw")]
    pub definition: RwLock<String>,
    #[serde(with = "crate::snapshot::rw")]
    pub role_arn: RwLock<String>,
    /// STANDARD or EXPRESS.
    pub sm_type: String,
    pub creation_date: f64,
    /// The three configuration blocks (models.py:57-61) — caller
    /// supplied when given, the AWS defaults otherwise (defaults only
    /// when None, echoed on describe via the response layer).
    #[serde(with = "crate::snapshot::rw")]
    pub logging_configuration: RwLock<Value>,
    #[serde(with = "crate::snapshot::rw")]
    pub encryption_configuration: RwLock<Value>,
    #[serde(with = "crate::snapshot::rw")]
    pub tracing_configuration: RwLock<Value>,
}

impl StateMachine {
    pub fn to_value(&self) -> Value {
        // The fork's describe serializes all three blocks — the stored
        // trim when the caller passed one, the AWS defaults otherwise
        // (models.py:57-61; the response layer round-trips all three,
        // responses.py:135-142).
        json!({
            "name": self.name,
            "stateMachineArn": self.arn,
            "definition": self.definition.read().clone(),
            "roleArn": self.role_arn.read().clone(),
            "type": self.sm_type,
            "creationDate": self.creation_date,
            "status": "ACTIVE",
            "loggingConfiguration": self.logging_configuration.read().clone(),
            "encryptionConfiguration": self.encryption_configuration.read().clone(),
            "tracingConfiguration": self.tracing_configuration.read().clone(),
        })
    }

    /// The current definition string (snapshot for the ASL engine).
    pub fn definition_string(&self) -> String {
        self.definition.read().clone()
    }
}

/// A single state machine execution, mutated by the ASL engine thread.
#[derive(Debug, Serialize, Deserialize)]
pub struct Execution {
    pub arn: String,
    pub name: String,
    pub sm_arn: String,
    pub input: String,
    pub start_date: f64,
    #[serde(with = "crate::snapshot::rw")]
    pub status: RwLock<String>,
    #[serde(with = "crate::snapshot::rw")]
    pub stop_date: RwLock<Option<f64>>,
    #[serde(with = "crate::snapshot::rw")]
    pub output: RwLock<Option<String>>,
    #[serde(with = "crate::snapshot::rw")]
    pub error: RwLock<Option<String>>,
    #[serde(with = "crate::snapshot::rw")]
    pub cause: RwLock<Option<String>>,
    /// Full GetExecutionHistory event list (chronological).
    #[serde(with = "crate::snapshot::rw")]
    pub events: RwLock<Vec<Value>>,
}

impl Execution {
    pub fn is_aborted(&self) -> bool {
        *self.status.read() == "ABORTED"
    }

    pub fn is_running(&self) -> bool {
        *self.status.read() == "RUNNING"
    }

    /// Append a custom-constructed event; returns its id.
    pub fn push_event(&self, mut event: Value) -> i64 {
        let mut events = self.events.write();
        let id = events.len() as i64 + 1;
        event["id"] = json!(id);
        events.push(event);
        id
    }

    pub fn mark_succeeded(&self, output: String, last_event_id: i64) {
        if self.is_aborted() {
            return;
        }
        let now = crate::asl::now_f();
        {
            let mut events = self.events.write();
            let mut event = json!({
                "timestamp": now,
                "type": "ExecutionSucceeded",
                "previousEventId": last_event_id,
                "executionSucceededEventDetails": { "output": output },
            });
            let id = events.len() as i64 + 1;
            event["id"] = json!(id);
            events.push(event);
        }
        *self.output.write() = Some(output);
        *self.stop_date.write() = Some(now);
        *self.status.write() = "SUCCEEDED".to_string();
    }

    pub fn mark_failed(&self, error: String, cause: String, last_event_id: i64) {
        if self.is_aborted() {
            return;
        }
        let now = crate::asl::now_f();
        {
            let mut events = self.events.write();
            let mut event = json!({
                "timestamp": now,
                "type": "ExecutionFailed",
                "previousEventId": last_event_id,
                "executionFailedEventDetails": {
                    "error": error,
                    "cause": cause,
                },
            });
            let id = events.len() as i64 + 1;
            event["id"] = json!(id);
            events.push(event);
        }
        *self.error.write() = Some(error);
        *self.cause.write() = Some(cause);
        *self.stop_date.write() = Some(now);
        *self.status.write() = "FAILED".to_string();
    }

    /// Serialise for DescribeExecution / StartSyncExecution outputs.
    pub fn describe_value(&self) -> Value {
        let mut out = json!({
            "executionArn": self.arn,
            "stateMachineArn": self.sm_arn,
            "name": self.name,
            "status": self.status.read().clone(),
            "startDate": self.start_date,
            "input": self.input,
        });
        let obj = out.as_object_mut().unwrap();
        if let Some(stop) = *self.stop_date.read() {
            obj.insert("stopDate".into(), json!(stop));
        }
        if let Some(outp) = self.output.read().clone() {
            obj.insert("output".into(), json!(outp));
        }
        if let Some(err) = self.error.read().clone() {
            obj.insert("error".into(), json!(err));
            if let Some(cause) = self.cause.read().clone() {
                obj.insert("cause".into(), json!(cause));
            }
        }
        out
    }

    /// Summary entry for ListExecutions.
    pub fn list_value(&self) -> Value {
        let mut out = json!({
            "executionArn": self.arn,
            "stateMachineArn": self.sm_arn,
            "name": self.name,
            "status": self.status.read().clone(),
            "startDate": self.start_date,
        });
        if let Some(stop) = *self.stop_date.read() {
            out["stopDate"] = json!(stop);
        }
        out
    }
}

/// A Step Functions activity.
#[derive(Debug, Serialize, Deserialize)]
pub struct Activity {
    pub name: String,
    pub arn: String,
    pub creation_date: f64,
    /// Payload scheduled but not yet polled by GetActivityTask.
    #[serde(with = "crate::snapshot::rw")]
    pub scheduled: RwLock<Value>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Alias {
    pub name: String,
    pub arn: String,
    #[serde(with = "crate::snapshot::rw")]
    pub routing_configuration: RwLock<Vec<Value>>,
    pub creation_date: f64,
    #[serde(with = "crate::snapshot::rw")]
    pub update_date: RwLock<f64>,
}

impl Alias {
    pub fn describe_value(&self) -> Value {
        json!({
            "stateMachineAliasArn": self.arn,
            "name": self.name,
            "description": "",
            "routingConfiguration": self.routing_configuration.read().clone(),
            "creationDate": self.creation_date,
            "updateDate": self.update_date.read().clone(),
        })
    }
}

/// Store for one (account, region).
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct StepfunctionsState {
    /// State machines keyed by ARN.
    #[serde(with = "crate::snapshot::arc_rw")]
    pub state_machines: Arc<RwLock<HashMap<String, Arc<StateMachine>>>>,
    /// Executions keyed by ARN.
    #[serde(with = "crate::snapshot::arc_rw")]
    pub executions: Arc<RwLock<HashMap<String, Arc<Execution>>>>,
    /// Activities keyed by ARN.
    #[serde(with = "crate::snapshot::arc_rw")]
    pub activities: Arc<RwLock<HashMap<String, Arc<Activity>>>>,
    /// Published versions: state machine ARN -> (version number -> creation date).
    #[serde(with = "crate::snapshot::arc_rw")]
    pub versions: Arc<RwLock<HashMap<String, BTreeMap<u64, f64>>>>,
    /// Aliases keyed by alias ARN.
    #[serde(with = "crate::snapshot::arc_rw")]
    pub aliases: Arc<RwLock<HashMap<String, Arc<Alias>>>>,
    /// Tags keyed by resource ARN.
    #[serde(with = "crate::snapshot::arc_rw")]
    pub tags: Arc<RwLock<HashMap<String, Vec<Value>>>>,
    /// Live callback task tokens: task token -> activity ARN.
    #[serde(with = "crate::snapshot::arc_rw")]
    pub task_tokens: Arc<RwLock<HashMap<String, String>>>,
}

impl StepfunctionsState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_machine(&self, arn: &str) -> Option<Arc<StateMachine>> {
        self.state_machines.read().get(arn).cloned()
    }

    pub fn get_execution(&self, arn: &str) -> Option<Arc<Execution>> {
        self.executions.read().get(arn).cloned()
    }

    pub fn get_activity(&self, arn: &str) -> Option<Arc<Activity>> {
        self.activities.read().get(arn).cloned()
    }
}

impl std::fmt::Debug for StepfunctionsState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StepfunctionsState")
    }
}
