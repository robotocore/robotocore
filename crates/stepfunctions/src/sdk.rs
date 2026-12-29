//! AWS SDK service integrations (`arn:aws:states:::aws-sdk:<service>:<action>`).
//!
//! A Task state whose Resource is `arn:aws:states:::aws-sdk:<service>:<action>`
//! calls `<action>` on `<service>` with the state's (effective) parameters in
//! the integration's PascalCase shape and returns the response, also
//! PascalCase. Dependency direction: this crate must not depend on the service
//! crates that sit above it, so the gateway registers one [`Invoker`] per
//! service name when it wires its handlers (`src/core/sfn_sdk.rs`; first
//! registration wins, like the events-hook registry). Step Functions' own API
//! (`aws-sdk:sfn:*`) is served in-process from this crate's state.
//!
//! Failures surface as `<Service>.<Code>Exception` errors (`S3.NoSuchKeyException`,
//! `Sfn.ExecutionDoesNotExistException`), the names a Catch / Retry matches on.
//! See <https://docs.aws.amazon.com/step-functions/latest/dg/supported-services-awssdk.html>.

use parking_lot::RwLock;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

/// One SDK call as the Task state expresses it.
#[derive(Debug, Clone)]
pub struct SdkCall {
    /// Lower-case service id from the Resource ARN (`s3`, `sfn`, `cloudwatch`).
    pub service: String,
    /// Action as written in the ARN (`getObject`).
    pub action: String,
    pub account: u64,
    pub region: String,
    /// Request parameters, PascalCase.
    pub params: Value,
}

/// A service-side failure: `code` is the service's error code
/// (`NoSuchKey`, `ClientException`).
#[derive(Debug, Clone)]
pub struct SdkError {
    pub code: String,
    pub message: String,
}

impl SdkError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Serves every action of one service; response is PascalCase JSON.
pub type Invoker = Arc<dyn Fn(&SdkCall) -> Result<Value, SdkError> + Send + Sync>;

fn registry() -> &'static RwLock<HashMap<String, Invoker>> {
    static REGISTRY: OnceLock<RwLock<HashMap<String, Invoker>>> = OnceLock::new();
    REGISTRY.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Bind the invoker for `service`. The first registration binds: throwaway
/// handler instances (introspection, tests) must not redirect live traffic.
pub fn register_invoker(service: &str, invoker: Invoker) {
    registry()
        .write()
        .entry(service.to_string())
        .or_insert(invoker);
}

/// Whether `service` can serve SDK integrations in this process.
pub fn is_supported(service: &str) -> bool {
    matches!(service, "sfn" | "stepfunctions") || registry().read().contains_key(service)
}

/// Run the call. `None` when no invoker serves `call.service`.
pub fn invoke(call: &SdkCall) -> Option<Result<Value, SdkError>> {
    if matches!(call.service.as_str(), "sfn" | "stepfunctions") {
        return Some(invoke_sfn(call));
    }
    let invoker = registry().read().get(&call.service).cloned()?;
    Some(invoker(call))
}

/// `Sfn`, `S3`, `CloudWatch`: the prefix of the error names the service raises.
pub fn error_prefix(service: &str) -> String {
    match service {
        "s3" => "S3".to_string(),
        "sfn" | "stepfunctions" => "Sfn".to_string(),
        "cloudwatch" => "CloudWatch".to_string(),
        "dynamodb" => "DynamoDb".to_string(),
        "sqs" => "Sqs".to_string(),
        other => upper_first(other),
    }
}

/// `<Prefix>.<Code>Exception` for a service error code.
pub fn error_name(service: &str, code: &str) -> String {
    let code = code.rsplit('#').next().unwrap_or(code);
    let suffix = if code.ends_with("Exception") {
        ""
    } else {
        "Exception"
    };
    format!("{}.{code}{suffix}", error_prefix(service))
}

fn upper_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

fn lower_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_lowercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

/// Members whose values are caller-owned maps (Batch job `Parameters`, resource
/// `Tags`): their keys are data, so case conversion leaves the subtree alone.
const OPAQUE_MEMBERS: &[&str] = &["parameters", "tags", "labels"];

fn map_keys(v: &Value, f: &dyn Fn(&str) -> String) -> Value {
    match v {
        Value::Object(o) => Value::Object(
            o.iter()
                .map(|(k, v)| {
                    let opaque = OPAQUE_MEMBERS.contains(&k.to_ascii_lowercase().as_str());
                    (f(k), if opaque { v.clone() } else { map_keys(v, f) })
                })
                .collect::<Map<_, _>>(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(|v| map_keys(v, f)).collect()),
        other => other.clone(),
    }
}

/// `StateMachineArn` -> `stateMachineArn`, recursively: the wire shape of the
/// camelCase JSON services (Step Functions, Batch).
pub fn lower_first_keys(v: &Value) -> Value {
    map_keys(v, &lower_first)
}

/// `stateMachineArn` -> `StateMachineArn`, recursively: the integration shape.
pub fn upper_first_keys(v: &Value) -> Value {
    map_keys(v, &upper_first)
}

fn invoke_sfn(call: &SdkCall) -> Result<Value, SdkError> {
    let handler = crate::handler::StepfunctionsHandler::new();
    let resp = handler.handle(crate::protocol::AwsRequest {
        service: "stepfunctions".to_string(),
        operation: upper_first(&call.action),
        account: call.account,
        region: call.region.clone(),
        params: lower_first_keys(&call.params),
        body: bytes::Bytes::new(),
    });
    let body: Value = serde_json::from_str(&resp.body).unwrap_or(Value::Null);
    if resp.status >= 400 {
        return Err(SdkError::new(
            body.get("__type")
                .and_then(|v| v.as_str())
                .unwrap_or("InternalFailure"),
            body.get("message")
                .and_then(|v| v.as_str())
                .unwrap_or_default(),
        ));
    }
    Ok(upper_first_keys(&body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn key_case_round_trips() {
        let v = json!({"StateMachineArn": "a", "Items": [{"Key": {"Inner": 1}}]});
        assert_eq!(
            lower_first_keys(&v),
            json!({"stateMachineArn": "a", "items": [{"key": {"inner": 1}}]})
        );
        assert_eq!(upper_first_keys(&lower_first_keys(&v)), v);
        // Caller-owned maps keep their keys.
        let v = json!({"JobName": "j", "Parameters": {"MyKey": 1}});
        assert_eq!(
            lower_first_keys(&v),
            json!({"jobName": "j", "parameters": {"MyKey": 1}})
        );
    }

    #[test]
    fn error_names_follow_the_service_prefix() {
        assert_eq!(error_name("s3", "NoSuchKey"), "S3.NoSuchKeyException");
        assert_eq!(
            error_name("sfn", "ExecutionDoesNotExist"),
            "Sfn.ExecutionDoesNotExistException"
        );
        assert_eq!(
            error_name("batch", "ClientException"),
            "Batch.ClientException"
        );
        assert_eq!(
            error_name("cloudwatch", "x.y#InvalidParameterValue"),
            "CloudWatch.InvalidParameterValueException"
        );
    }

    #[test]
    fn unregistered_service_has_no_invoker() {
        let call = SdkCall {
            service: "no-such-service".into(),
            action: "doIt".into(),
            account: 123456789012,
            region: "us-east-1".into(),
            params: json!({}),
        };
        assert!(invoke(&call).is_none());
        assert!(!is_supported("no-such-service"));
    }
}
