//! Step Functions AWS SDK integrations (`arn:aws:states:::aws-sdk:<service>:<action>`).
//!
//! The stepfunctions crate cannot depend on the services above it, so the
//! gateway binds one invoker per service here (see `stepfunctions::sdk`).
//! Each invoker calls the same in-process handler the HTTP path reaches, and
//! converts between the integration's PascalCase JSON shape and that
//! handler's native request/response shape:
//!
//! - `cloudwatch`: JSON-protocol handler, PascalCase already.
//! - `batch`: rest-json (`POST /v1/<action>`), camelCase on the wire.
//! - `s3`: rest-xml; `getObject`, `putObject`, `headObject` and `deleteObject`
//!   map to object requests (bodies are UTF-8 strings, as in the real
//!   integration).
//!
//! Step Functions' own API (`aws-sdk:sfn:*`) is served inside the crate.

use serde_json::{json, Value};
use std::sync::Arc;
use stepfunctions::sdk::{lower_first_keys, register_invoker, upper_first_keys, SdkCall, SdkError};

use crate::core::server::NativeHandlers;

/// Bind the SDK-integration invokers for the process. First call wins.
pub fn register(handlers: &NativeHandlers) {
    let cloudwatch = handlers.cloudwatch.clone();
    register_invoker(
        "cloudwatch",
        Arc::new(move |call: &SdkCall| invoke_cloudwatch(&cloudwatch, call)),
    );
    register_invoker("batch", Arc::new(invoke_batch));
    let s3 = handlers.s3.clone();
    register_invoker("s3", Arc::new(move |call: &SdkCall| invoke_s3(&s3, call)));
}

fn pascal(action: &str) -> String {
    let mut c = action.chars();
    match c.next() {
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

fn invoke_cloudwatch(
    handler: &cloudwatch::DefaultCloudwatchHandler,
    call: &SdkCall,
) -> Result<Value, SdkError> {
    let resp = handler.handle(cloudwatch::protocol::AwsRequest {
        service: "cloudwatch".to_string(),
        operation: pascal(&call.action),
        account: call.account,
        region: call.region.clone(),
        params: call.params.clone(),
        body: bytes::Bytes::new(),
    });
    let body: Value = serde_json::from_str(&resp.body).unwrap_or(Value::Null);
    if resp.status >= 400 {
        return Err(json_error(&body));
    }
    Ok(if body.is_null() { json!({}) } else { body })
}

fn json_error(body: &Value) -> SdkError {
    let code = body
        .get("__type")
        .or_else(|| body.get("code"))
        .and_then(|v| v.as_str())
        .unwrap_or("InternalFailure");
    let message = body
        .get("message")
        .or_else(|| body.get("Message"))
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    SdkError::new(code, message)
}

fn invoke_batch(call: &SdkCall) -> Result<Value, SdkError> {
    let resp = rotocore::dispatch(&rotocore::Request {
        service: "batch".to_string(),
        operation: pascal(&call.action),
        method: "POST".to_string(),
        path: format!("/v1/{}", call.action.to_ascii_lowercase()),
        query_string: String::new(),
        headers: Default::default(),
        body: bytes::Bytes::from(lower_first_keys(&call.params).to_string()),
        account: call.account,
        region: call.region.clone(),
    })
    .ok_or_else(|| SdkError::new("UnknownOperationException", &call.action))?;
    let body: Value = serde_json::from_slice(&resp.body).unwrap_or(Value::Null);
    if resp.status >= 400 {
        let mut err = json_error(&body);
        // Batch reports its errors by exception class (`ClientException`).
        if let Some(t) = body.get("__type").and_then(|v| v.as_str()) {
            err.code = t.to_string();
        }
        return Err(err);
    }
    Ok(upper_first_keys(&body))
}

fn xml_field(body: &[u8], tag: &str) -> Option<String> {
    let text = String::from_utf8_lossy(body);
    let open = format!("<{tag}>");
    let start = text.find(&open)? + open.len();
    let end = text[start..].find(&format!("</{tag}>"))? + start;
    Some(text[start..end].to_string())
}

fn invoke_s3(handler: &s3::DefaultS3Handler, call: &SdkCall) -> Result<Value, SdkError> {
    let param = |name: &str| call.params.get(name).and_then(|v| v.as_str());
    let bucket = param("Bucket").ok_or_else(|| {
        SdkError::new("ValidationException", "Missing required parameter: Bucket")
    })?;
    let key = param("Key")
        .ok_or_else(|| SdkError::new("ValidationException", "Missing required parameter: Key"))?;
    let (operation, method) = match call.action.as_str() {
        "getObject" => ("GetObject", "GET"),
        "putObject" => ("PutObject", "PUT"),
        "headObject" => ("HeadObject", "HEAD"),
        "deleteObject" => ("DeleteObject", "DELETE"),
        other => {
            return Err(SdkError::new(
                "UnknownOperationException",
                format!("Unsupported S3 action: {other}"),
            ))
        }
    };
    let mut headers = std::collections::HashMap::new();
    if let Some(ct) = param("ContentType") {
        headers.insert("content-type".to_string(), ct.to_string());
    }
    let body = match call.params.get("Body") {
        Some(Value::String(s)) => bytes::Bytes::from(s.clone().into_bytes()),
        Some(other) => bytes::Bytes::from(other.to_string().into_bytes()),
        None => bytes::Bytes::new(),
    };
    let resp = handler.handle(s3::protocol::AwsRequest {
        service: "s3".to_string(),
        operation: operation.to_string(),
        account: call.account,
        region: call.region.clone(),
        bucket: Some(bucket.to_string()),
        key: Some(key.to_string()),
        query_params: Default::default(),
        headers,
        method: method.to_string(),
        body,
        params: Value::Null,
    });
    if resp.status >= 400 {
        let code = xml_field(&resp.body, "Code").unwrap_or_else(|| match resp.status {
            404 => "NotFound".to_string(),
            403 => "Forbidden".to_string(),
            _ => "InternalError".to_string(),
        });
        let message = xml_field(&resp.body, "Message").unwrap_or_default();
        return Err(SdkError::new(code, message));
    }
    let header = |name: &str| {
        resp.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    };
    let mut out = serde_json::Map::new();
    for (member, name) in [
        ("ContentType", "content-type"),
        ("ETag", "etag"),
        ("LastModified", "last-modified"),
        ("VersionId", "x-amz-version-id"),
    ] {
        if let Some(v) = header(name) {
            out.insert(member.to_string(), json!(v));
        }
    }
    if call.action == "getObject" {
        out.insert(
            "Body".to_string(),
            json!(String::from_utf8_lossy(&resp.body)),
        );
        out.insert("ContentLength".to_string(), json!(resp.body.len()));
    } else if call.action == "headObject" {
        if let Some(len) = header("content-length").and_then(|v| v.parse::<u64>().ok()) {
            out.insert("ContentLength".to_string(), json!(len));
        }
    }
    Ok(Value::Object(out))
}
