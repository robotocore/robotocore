//! Lambda operation handler (rest-json protocol).
//!
//! Operations are dispatched from HTTP method + path, mirroring the botocore
//! Lambda REST API table and the Python ground-truth provider
//! (`src/robotocore/services/lambda_/provider.py`). Response shapes follow the
//! moto-backed ground truth.

use base64::Engine;
use parking_lot::RwLock;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;

use crate::models::{
    iso_now, layer_date_now, url_date_now, utc_date_now, LambdaAlias, LambdaFunction, LambdaState,
};
use crate::protocol::{function_not_found, path_segments, resolve_fn, AwsRequest, AwsResponse};
use crate::runtime;
use crate::runtime_manifest;

/// moto `InvalidRoleFormat.pattern` (awslambda/exceptions.py:32), matched
/// with `re.match` semantics: anchored at the start only — trailing text
/// past the character class still matches (moto only validates the
/// prefix; put_function's next gate, the exact-ARN IAM lookup, catches a
/// role whose full string matches no stored role).
const ROLE_ARN_PATTERN: &str = r"arn:(aws[a-zA-Z-]*)?:iam::(\d{12}):role/?[a-zA-Z_0-9+=,.@\-_/]+";

fn role_arn_match(role: &str) -> Option<regex::Captures<'_>> {
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| {
        // `^…` start anchor + no end anchor = moto's re.match on this
        // pattern (the pattern itself carries no ^; here it is pinned in).
        regex::Regex::new(&format!("^{ROLE_ARN_PATTERN}")).unwrap()
    })
    .captures(role)
}

/// moto `LambdaBackend.put_function` (awslambda/models.py:1753-1772) role
/// gates on the create path, in order: `InvalidRoleFormat` (regex shape),
/// `CrossAccountNotAllowed` (the ARN's account ≠ the function's account),
/// then the IAM `get_role_by_arn` lookup (a miss raises
/// `InvalidParameterValueException`, "The role defined for the function
/// cannot be assumed by Lambda."). Needs a registered `iam::bridge` state
/// for `account`; an IAM-untouched account has no role, matching moto's
/// auto-vivified empty IAM backend.
fn validate_create_role(account: u64, role: &str) -> Result<(), AwsResponse> {
    let Some(caps) = role_arn_match(role) else {
        return Err(AwsResponse::error(
            400,
            "ValidationException",
            &format!(
                "1 validation error detected: Value '{}' at 'role' failed to satisfy \
                 constraint: Member must satisfy regular expression pattern: {ROLE_ARN_PATTERN}",
                role
            ),
        ));
    };
    if caps[2] != account.to_string() {
        return Err(AwsResponse::error(
            400,
            "AccessDeniedException",
            "Cross-account pass role is not allowed.",
        ));
    }
    if !iam::bridge::role_arn_exists(account, role) {
        return Err(AwsResponse::error(
            400,
            "InvalidParameterValueException",
            "The role defined for the function cannot be assumed by Lambda.",
        ));
    }
    Ok(())
}

pub struct LambdaHandler {
    pub(crate) state: RwLock<HashMap<(u64, String), LambdaState>>,
}

impl Default for LambdaHandler {
    fn default() -> Self {
        Self::new()
    }
}

impl LambdaHandler {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(HashMap::new()),
        }
    }

    pub(crate) fn state_for(&self, account: u64, region: &str) -> LambdaState {
        let mut states = self.state.write();
        let state = states
            .entry((account, region.to_string()))
            .or_default()
            .clone();
        // Cross-service bridge keeps a live handle so other services (SNS,
        // Step Functions, EventBridge targets, destination records) can reach
        // this state.
        crate::bridge::register_state(account, region, &state);
        state
    }

    pub fn handle(&self, req: AwsRequest) -> AwsResponse {
        let state = self.state_for(req.account, &req.region);
        let op = resolve_operation(&req.method, &req.path);
        self.dispatch(state, op, req)
    }

    fn dispatch(&self, state: LambdaState, op: &str, req: AwsRequest) -> AwsResponse {
        match op {
            "CreateFunction" => self.create_function(&state, &req),
            "GetFunction" => self.get_function(&state, &req),
            "GetFunctionConfiguration" => self.get_function_configuration(&state, &req),
            "DeleteFunction" => self.delete_function(&state, &req),
            "ListFunctions" => self.list_functions(&state),
            "UpdateFunctionCode" => self.update_function_code(&state, &req),
            "UpdateFunctionConfiguration" => self.update_function_configuration(&state, &req),
            "Invoke" => self.invoke(&state, &req),
            "InvokeAsync" => self.invoke_async(&state, &req),
            "InvokeWithResponseStream" => self.invoke_with_response_stream(&state, &req),
            "GetAccountSettings" => self.get_account_settings(&state),
            "ListVersionsByFunction" => self.list_versions_by_function(&state, &req),
            "PublishVersion" => self.publish_version(&state, &req),
            "CreateAlias" => self.create_alias(&state, &req),
            "GetAlias" => self.get_alias(&state, &req),
            "UpdateAlias" => self.update_alias(&state, &req),
            "DeleteAlias" => self.delete_alias(&state, &req),
            "ListAliases" => self.list_aliases(&state, &req),
            "GetPolicy" => self.get_policy(&state, &req),
            "AddPermission" => self.add_permission(&state, &req),
            "RemovePermission" => self.remove_permission(&state, &req),
            "PutFunctionConcurrency" => self.put_function_concurrency(&state, &req),
            "GetFunctionConcurrency" => self.get_function_concurrency(&state, &req),
            "DeleteFunctionConcurrency" => self.delete_function_concurrency(&state, &req),
            "CreateEventSourceMapping" => self.create_event_source_mapping(&state, &req),
            "GetEventSourceMapping" => self.get_event_source_mapping(&state, &req),
            "UpdateEventSourceMapping" => self.update_event_source_mapping(&state, &req),
            "DeleteEventSourceMapping" => self.delete_event_source_mapping(&state, &req),
            "ListEventSourceMappings" => self.list_event_source_mappings(&state, &req),
            "ListTags" => self.list_tags(&state, &req),
            "TagResource" => self.tag_resource(&state, &req),
            "UntagResource" => self.untag_resource(&state, &req),
            "PublishLayerVersion" => self.publish_layer_version(&state, &req),
            "GetLayerVersion" => self.get_layer_version(&state, &req),
            "GetLayerVersionByArn" => self.get_layer_version_by_arn(&state, &req),
            "DeleteLayerVersion" => self.delete_layer_version(&state, &req),
            "ListLayerVersions" => self.list_layer_versions(&state, &req),
            "ListLayers" => self.list_layers(&state, &req),
            "AddLayerVersionPermission" => self.add_layer_version_permission(&state, &req),
            "GetLayerVersionPolicy" => self.get_layer_version_policy(&state, &req),
            "RemoveLayerVersionPermission" => self.remove_layer_version_permission(&state, &req),
            "CreateFunctionUrlConfig" => self.function_url_config(&state, &req, UrlVerb::Create),
            "GetFunctionUrlConfig" => self.function_url_config(&state, &req, UrlVerb::Get),
            "UpdateFunctionUrlConfig" => self.function_url_config(&state, &req, UrlVerb::Update),
            "DeleteFunctionUrlConfig" => self.function_url_config(&state, &req, UrlVerb::Delete),
            "ListFunctionUrlConfigs" => self.list_function_url_configs(&state, &req),
            "PutProvisionedConcurrencyConfig" => self.put_provisioned_concurrency(&state, &req),
            "GetProvisionedConcurrencyConfig" => self.get_provisioned_concurrency(&state, &req),
            "DeleteProvisionedConcurrencyConfig" => {
                self.delete_provisioned_concurrency(&state, &req)
            }
            "ListProvisionedConcurrencyConfigs" => {
                self.list_provisioned_concurrency_configs(&state, &req)
            }
            "PutFunctionEventInvokeConfig" => self.put_event_invoke_config(&state, &req),
            "UpdateFunctionEventInvokeConfig" => self.put_event_invoke_config(&state, &req),
            "GetFunctionEventInvokeConfig" => self.get_event_invoke_config(&state, &req),
            "DeleteFunctionEventInvokeConfig" => self.delete_event_invoke_config(&state, &req),
            "ListFunctionEventInvokeConfigs" => self.list_event_invoke_configs(&state, &req),
            "PutFunctionCodeSigningConfig" => self.put_function_code_signing_config(&state, &req),
            "GetFunctionCodeSigningConfig" => self.get_function_code_signing_config(&state, &req),
            "DeleteFunctionCodeSigningConfig" => {
                self.delete_function_code_signing_config(&state, &req)
            }
            "GetFunctionRecursionConfig" => self.get_function_recursion_config(&state, &req),
            "PutFunctionRecursionConfig" => self.put_function_recursion_config(&state, &req),
            "GetFunctionScalingConfig" => self.get_function_scaling_config(&state, &req),
            "PutFunctionScalingConfig" => self.put_function_scaling_config(&state, &req),
            "GetRuntimeManagementConfig" => self.get_runtime_management_config(&state, &req),
            "PutRuntimeManagementConfig" => self.put_runtime_management_config(&state, &req),
            "ListDurableExecutionsByFunction" => self.list_durable_executions(),
            "CreateCodeSigningConfig" => self.create_code_signing_config(&state, &req),
            "ListCodeSigningConfigs" => self.list_code_signing_configs(&state),
            "GetCodeSigningConfig" => self.get_code_signing_config(&state, &req),
            "UpdateCodeSigningConfig" => self.update_code_signing_config(&state, &req),
            "DeleteCodeSigningConfig" => self.delete_code_signing_config(&state, &req),
            "ListFunctionsByCodeSigningConfig" => {
                self.list_functions_by_code_signing_config(&state, &req)
            }
            _ => AwsResponse::error(
                400,
                "InvalidRequest",
                &format!("Unknown path: {}", req.path),
            ),
        }
    }
}

/// Resolve a Lambda REST operation from method + path (segments are
/// version-stripped and URL-decoded by `path_segments`).
fn resolve_operation(method: &str, path: &str) -> &'static str {
    let segs = path_segments(path);
    let m: &str = method;
    let s: Vec<&str> = segs.iter().map(String::as_str).collect();
    match s.first().copied().unwrap_or("") {
        "functions" => match s.len() {
            1 => match m {
                "GET" => "ListFunctions",
                "POST" => "CreateFunction",
                _ => "",
            },
            2 => match m {
                "GET" => "GetFunction",
                "DELETE" => "DeleteFunction",
                _ => "",
            },
            3 => match s[2] {
                "configuration" => match m {
                    "GET" => "GetFunctionConfiguration",
                    "PUT" => "UpdateFunctionConfiguration",
                    _ => "",
                },
                "code" => match m {
                    "PUT" => "UpdateFunctionCode",
                    _ => "",
                },
                "invocations" => "Invoke",
                "invoke-async" => "InvokeAsync",
                "versions" => match m {
                    "GET" => "ListVersionsByFunction",
                    "POST" => "PublishVersion",
                    _ => "",
                },
                "aliases" => match m {
                    "GET" => "ListAliases",
                    "POST" => "CreateAlias",
                    _ => "",
                },
                "policy" => match m {
                    "GET" => "GetPolicy",
                    "POST" => "AddPermission",
                    _ => "",
                },
                "concurrency" => match m {
                    "PUT" => "PutFunctionConcurrency",
                    "GET" => "GetFunctionConcurrency",
                    "DELETE" => "DeleteFunctionConcurrency",
                    _ => "",
                },
                "url" => match m {
                    "POST" => "CreateFunctionUrlConfig",
                    "GET" => "GetFunctionUrlConfig",
                    "PUT" => "UpdateFunctionUrlConfig",
                    "DELETE" => "DeleteFunctionUrlConfig",
                    _ => "",
                },
                "urls" => "ListFunctionUrlConfigs",
                "event-invoke-config" => match m {
                    "PUT" => "PutFunctionEventInvokeConfig",
                    "POST" => "UpdateFunctionEventInvokeConfig",
                    "GET" => "GetFunctionEventInvokeConfig",
                    "DELETE" => "DeleteFunctionEventInvokeConfig",
                    _ => "",
                },
                "provisioned-concurrency" => match m {
                    "PUT" => "PutProvisionedConcurrencyConfig",
                    "GET" => "GetProvisionedConcurrencyConfig",
                    "DELETE" => "DeleteProvisionedConcurrencyConfig",
                    _ => "",
                },
                "code-signing-config" => match m {
                    "GET" => "GetFunctionCodeSigningConfig",
                    "PUT" => "PutFunctionCodeSigningConfig",
                    "DELETE" => "DeleteFunctionCodeSigningConfig",
                    _ => "",
                },
                "recursion-config" => match m {
                    "GET" => "GetFunctionRecursionConfig",
                    "PUT" => "PutFunctionRecursionConfig",
                    _ => "",
                },
                "function-scaling-config" => match m {
                    "GET" => "GetFunctionScalingConfig",
                    "PUT" => "PutFunctionScalingConfig",
                    _ => "",
                },
                "runtime-management-config" => match m {
                    "GET" => "GetRuntimeManagementConfig",
                    "PUT" => "PutRuntimeManagementConfig",
                    _ => "",
                },
                "durable-executions" => "ListDurableExecutionsByFunction",
                "response-streaming-invocations" => "InvokeWithResponseStream",
                _ => "",
            },
            4 => {
                if s[2] == "aliases" {
                    match m {
                        "GET" => "GetAlias",
                        "PUT" => "UpdateAlias",
                        "DELETE" => "DeleteAlias",
                        _ => "",
                    }
                } else if s[2] == "policy" {
                    match m {
                        "DELETE" => "RemovePermission",
                        _ => "",
                    }
                } else if s[2] == "event-invoke-config" && s[3] == "list" {
                    match m {
                        "GET" => "ListFunctionEventInvokeConfigs",
                        _ => "",
                    }
                } else {
                    ""
                }
            }
            _ => "",
        },
        "layers" => match s.len() {
            1 => {
                if m == "GET" {
                    // Both ListLayers and GetLayerVersionByArn ride this path;
                    // the ?find=LayerVersion query disambiguates (checked inside).
                    "ListLayers"
                } else {
                    ""
                }
            }
            3 => match s[2] {
                "versions" => match m {
                    "GET" => "ListLayerVersions",
                    "POST" => "PublishLayerVersion",
                    _ => "",
                },
                _ => "",
            },
            4 => match m {
                "GET" => "GetLayerVersion",
                "DELETE" => "DeleteLayerVersion",
                _ => "",
            },
            5 => match s[4] {
                "policy" => match m {
                    "GET" => "GetLayerVersionPolicy",
                    "POST" => "AddLayerVersionPermission",
                    _ => "",
                },
                _ => "",
            },
            6 => match s[4] {
                "policy" => match m {
                    "DELETE" => "RemoveLayerVersionPermission",
                    _ => "",
                },
                _ => "",
            },
            _ => "",
        },
        "event-source-mappings" => match s.len() {
            1 => match m {
                "GET" => "ListEventSourceMappings",
                "POST" => "CreateEventSourceMapping",
                _ => "",
            },
            2 => match m {
                "GET" => "GetEventSourceMapping",
                "PUT" => "UpdateEventSourceMapping",
                "DELETE" => "DeleteEventSourceMapping",
                _ => "",
            },
            _ => "",
        },
        "tags" => match m {
            "GET" => "ListTags",
            "POST" => "TagResource",
            "DELETE" => "UntagResource",
            _ => "",
        },
        "account-settings" => {
            if m == "GET" {
                "GetAccountSettings"
            } else {
                ""
            }
        }
        "code-signing-configs" => match s.len() {
            1 => match m {
                "GET" => "ListCodeSigningConfigs",
                "POST" => "CreateCodeSigningConfig",
                _ => "",
            },
            _ => match m {
                "GET" => {
                    if matches!(s.last().copied(), Some("functions")) {
                        "ListFunctionsByCodeSigningConfig"
                    } else {
                        "GetCodeSigningConfig"
                    }
                }
                "PUT" => "UpdateCodeSigningConfig",
                "DELETE" => "DeleteCodeSigningConfig",
                _ => "",
            },
        },
        _ => "",
    }
}

/// Layer-version not-found error.
fn not_found_layer_version() -> AwsResponse {
    AwsResponse::error(
        404,
        "ResourceNotFoundException",
        "The resource you requested does not exist.",
    )
}

impl LambdaHandler {
    // ---------------------------------------------------------------
    // Configuration rendering (mirrors moto's get_configuration keys).
    // ---------------------------------------------------------------

    /// moto get_configuration (awslambda/models.py:815-816): LastUpdateStatus
    /// only renders "after the first creation" — the CREATE response
    /// (responses.py:143, on_create=True) omits it.
    fn fn_config(f: &LambdaFunction, on_create: bool) -> Value {
        let mut cfg = json!({
            "CodeSha256": *f.code_sha256.read(),
            "CodeSize": *f.code_size.read(),
            "Description": *f.description.read(),
            "FunctionArn": f.function_arn,
            "FunctionName": f.function_name,
            "Handler": *f.handler.read(),
            "LastModified": *f.last_modified.read(),
            "MemorySize": *f.memory_size.read(),
            "Role": *f.role.read(),
            "Runtime": *f.runtime.read(),
            "State": *f.state.read(),
            "PackageType": "Zip",
            "Timeout": *f.timeout.read(),
            "Version": *f.version.read(),
            "VpcConfig": Value::Null,
            "Layers": *f.layers.read(),
            "SigningProfileVersionArn": Value::Null,
            "SigningJobArn": Value::Null,
            "TracingConfig": {"Mode": "PassThrough"},
            "Architectures": ["x86_64"],
            "EphemeralStorage": {"Size": 512},
            "SnapStart": {"ApplyOn": "None", "OptimizationStatus": "Off"},
        });
        if !on_create {
            cfg["LastUpdateStatus"] = json!("Successful");
        }
        // moto echoes VpcConfig as given and stamps VpcId when groups supply.
        if let Some(vpc) = f.vpc_config.read().as_ref() {
            let mut vpc = vpc.clone();
            let has_groups = vpc
                .get("SecurityGroupIds")
                .and_then(Value::as_array)
                .map(|g| !g.is_empty())
                .unwrap_or(false);
            if has_groups && vpc.get("VpcId").is_none() {
                vpc["VpcId"] = json!("vpc-123abc");
            }
            cfg["VpcConfig"] = vpc;
        }
        if let Some(vars) = f.environment.read().as_ref() {
            if !vars.is_empty() {
                cfg["Environment"] = json!({"Variables": vars});
            }
        }
        // DeadLetterConfig echoes back when configured (Python twin).
        if let Some(dlq) = f.dead_letter_config.read().as_ref() {
            cfg["DeadLetterConfig"] = dlq.clone();
        }
        cfg
    }

    // ---------------------------------------------------------------
    // Functions
    // ---------------------------------------------------------------

    fn create_function(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.param_str("FunctionName").unwrap_or_default();
        if name.is_empty() {
            return AwsResponse::error(
                400,
                "InvalidParameterValueException",
                "Missing FunctionName",
            );
        }
        if state.get_function(&name).is_some() {
            return AwsResponse::error(
                409,
                "ResourceConflictException",
                &format!("Function already exist: {name}"),
            );
        }
        // Runtime is required and validated against the manifest — no default.
        let requested_runtime = match req.param_str("Runtime") {
            Some(rt) if !rt.is_empty() => rt,
            _ => {
                return AwsResponse::error(400, "InvalidParameterValueException", "Missing Runtime")
            }
        };
        if let Err(rej) = runtime_manifest::validate_runtime(&requested_runtime) {
            return AwsResponse::error(400, rej.kind, &rej.message);
        }
        let func = Arc::new(LambdaFunction::new(req.account, &req.region, name.clone()));
        *func.runtime.write() = requested_runtime;
        if let Some(h) = req.param_str("Handler") {
            *func.handler.write() = h;
        }
        if let Some(r) = req.param_str("Role") {
            *func.role.write() = r;
        }
        if let Some(d) = req.param_str("Description") {
            *func.description.write() = d;
        }
        if let Some(t) = req.param_u64("Timeout") {
            *func.timeout.write() = t as u32;
        }
        if let Some(m) = req.param_u64("MemorySize") {
            *func.memory_size.write() = m as u32;
        }
        if let Some(vpc) = req.params.get("VpcConfig") {
            *func.vpc_config.write() = Some(vpc.clone());
        }
        // Deployment package: ZipFile arrives base64-encoded by botocore.
        // Without an inline package, fall back to the S3 source (S3Bucket +
        // S3Key), reading the object straight from the S3 crate's store.
        let code = req.params.get("Code");
        let zip = match resolve_code_source(
            req,
            decode_zip(code.and_then(|c| c.get("ZipFile"))),
            code.and_then(|c| c.get("S3Bucket")),
            code.and_then(|c| c.get("S3Key")),
        ) {
            Ok(zip) => zip,
            Err(resp) => return resp,
        };
        *func.code_zip.write() = zip.clone();
        *func.code_size.write() = zip.len() as u64;
        *func.code_sha256.write() = sha_b64(&zip);
        if let Some(env) = req
            .params
            .get("Environment")
            .and_then(|e| e.get("Variables"))
            .and_then(Value::as_object)
        {
            let vars: HashMap<String, String> = env
                .iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect();
            *func.environment.write() = Some(vars);
        }
        if let Some(layer_arns) = req.params.get("Layers").and_then(Value::as_array) {
            let mut layer_data = Vec::new();
            for l in layer_arns {
                let Some(arn) = l.as_str() else {
                    continue;
                };
                match state.layers_versions_by_arn(arn) {
                    Some(lv) => {
                        layer_data.push(json!({"Arn": arn, "CodeSize": lv.content_size}));
                    }
                    None => {
                        return AwsResponse::error(
                            404,
                            "ResourceNotFoundException",
                            &format!("One or more LayerVersion does not exist: [{arn}]"),
                        );
                    }
                }
            }
            *func.layers.write() = layer_data;
        }
        // moto runs put_function's role gates AFTER the package/layer
        // validation (the LambdaFunction constructor owns the layers, then
        // put_function validates the role; models.py:667 layers → 1753
        // role). The dup conflict check ran earlier through responses.py,
        // so an existing function answers 409 before this gate (the
        // measured dup-beats-role differential).
        if let Some(role) = req.param_str("Role") {
            if let Err(resp) = validate_create_role(req.account, &role) {
                return resp;
            }
        }
        if let Some(tags) = req.params.get("Tags").and_then(Value::as_object) {
            let mut map = func.tags.write();
            for (k, v) in tags {
                map.insert(k.clone(), v.as_str().unwrap_or("").to_string());
            }
        }
        if let Some(rc) = req.param_i64("ReservedConcurrentExecutions") {
            *func.reserved_concurrency.write() = Some(rc);
        }
        if let Some(dlq) = req.params.get("DeadLetterConfig") {
            if dlq.get("TargetArn").and_then(Value::as_str).is_some() {
                *func.dead_letter_config.write() = Some(dlq.clone());
            }
        }
        state.functions.write().insert(
            name.clone(),
            crate::models::FunctionEntry {
                latest: Some(Arc::clone(&func)),
                versions: Vec::new(),
            },
        );
        // Moto-pinned on_create render (responses.py:143): the create
        // Configuration omits LastUpdateStatus.
        AwsResponse::json(201, Self::fn_config(&func, true))
    }

    fn get_function(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let s3key = format!("{}-{}", func.function_name, uuid::Uuid::new_v4().simple());
        let mut body = json!({
            "Configuration": Self::fn_config(&func, false),
            "Code": {
                "Location": format!(
                    "https://awslambda-{}-tasks.s3.{}.amazonaws.com/{}",
                    req.region, req.region, s3key
                ),
                "RepositoryType": "S3",
            }
        });
        let tags = func.tags.read();
        if !tags.is_empty() {
            let obj = tags
                .iter()
                .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                .collect::<Map<_, _>>();
            body["Tags"] = Value::Object(obj);
        }
        if let Some(rc) = *func.reserved_concurrency.read() {
            body["Concurrency"] = json!({"ReservedConcurrentExecutions": rc});
        }
        AwsResponse::json(200, body)
    }

    fn get_function_configuration(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        AwsResponse::json(200, Self::fn_config(&func, false))
    }

    fn delete_function(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        // moto handles ARNs and `name:qualifier` in every path (models.py
        // `get_function_by_name_or_arn_with_qualifier`) — the raw path
        // fragment normalizes before the map hit, and the qualifier comes
        // from the explicit query OR the `:qualifier` suffix of the
        // expression ("qualifier may be explicitly passed or part of
        // function name or ARN", models.py:1803-1832): a version-qualified
        // DELETE removes only that version, never the whole function.
        let name = LambdaState::norm_name(&req.path_fn_name());
        // The EMPTY-qualifier EXPRESSION shapes (`fn:` / ARN trailing
        // colon) are moto's unknown-function 404, NOT the falsy
        // whole-delete: del_function extracts qualifier `""` and runs the
        // with-qualifier resolver BEFORE the `if not qualifier:` branch
        // (models.py:1804-1818) — the resolver raises (exceptions.py:60-64).
        // moto's message keeps the ARN literally for the ARN form (trailing
        // colon included) and drops the colon for the bare form
        // (construct_unknown_function_exception appends `:qual` only when
        // the qualifier is truthy). The explicitly-passed `?Qualifier=`-empty
        // reaches the Some(_) resolver arm and 404s there the same way.
        let expr = req.path_fn_name();
        if req.query_param("Qualifier").is_none()
            && LambdaState::qualifier_slot(&expr).is_some_and(|slot| slot.is_empty())
        {
            if expr.starts_with("arn:") {
                return function_not_found(&expr, &req.region, req.account);
            }
            return function_not_found(&name, &req.region, req.account);
        }
        let qual = req
            .query_param("Qualifier")
            .or_else(|| LambdaState::expr_qualifier(&req.path_fn_name()));
        if state.functions.read().get(&name).is_none() {
            return function_not_found(&name, &req.region, req.account);
        }
        match qual.as_deref() {
            None => {
                state.functions.write().remove(&name);
                // Cascade native stores (matching the Python provider).
                let fn_arn = format!(
                    "arn:aws:lambda:{}:{}:function:{}",
                    req.region, req.account, name
                );
                state
                    .aliases
                    .write()
                    .retain(|(fn_name, _), _| fn_name != &name);
                state
                    .event_source_mappings
                    .write()
                    .retain(|_, em| em.function_arn != fn_arn);
                state.url_configs.write().remove(&name);
                state.url_configs.write().remove(&fn_arn);
                state
                    .provisioned
                    .write()
                    .retain(|(fn_name, _), _| fn_name != &name);
            }
            Some(qual_str) => {
                // moto's delete resolves the qualifier through the
                // with-qualifier resolver's alias fallback (models.py:
                // 1655-1667): an existing alias name deletes the version it
                // pins (the resolver hands back the pointed version and
                // del_function removes it, models.py:1832), a published
                // version number removes that version, `$LATEST` shows
                // moto's latest-pointer semantics (models.py:1829-1830:
                // moto nulls `latest` — and then self-breaks on its own
                // `all()` for any surviving entry, models.py:1847 — the
                // twin keeps the conservative shape: function and $LATEST
                // survive, no version removal), and anything else is moto's
                // UnknownFunctionException 404 (exceptions.py:60-64,
                // "Function not found" + the version-qualified ARN).
                if qual_str.eq_ignore_ascii_case("$LATEST") {
                    return AwsResponse::empty(204);
                }
                let alias_version = state
                    .resolve_alias(&name, qual_str)
                    .map(|a| a.function_version.read().clone());
                // Alias → its target (`$LATEST`-pinned aliases resolve to
                // moto's latest copy, which is not inside `versions` — moto
                // would raise a ValueError there; the twin keeps the
                // version list intact for that recorded edge).
                let target: Option<String> = match alias_version.as_deref() {
                    Some(v) if v.eq_ignore_ascii_case("$LATEST") => None,
                    Some(v) => Some(v.to_string()),
                    None => {
                        let mut funcs = state.functions.write();
                        match funcs.get_mut(&name) {
                            Some(entry) => {
                                let exists = entry
                                    .versions
                                    .iter()
                                    .any(|v| *v.version.read() == *qual_str);
                                // moto fails resolution after alias+version
                                // miss (404); an explicit version match is
                                // the only remaining deletable form.
                                exists.then(|| qual_str.to_string())
                            }
                            None => None,
                        }
                    }
                };
                let Some(target) = target else {
                    return function_not_found(
                        &format!("{name}:{qual_str}"),
                        &req.region,
                        req.account,
                    );
                };
                // Deleting a published version only: drop it from the entry.
                let mut funcs = state.functions.write();
                if let Some(entry) = funcs.get_mut(&name) {
                    entry.versions.retain(|v| *v.version.read() != target);
                }
            }
        }
        AwsResponse::empty(204)
    }

    fn list_functions(&self, state: &LambdaState) -> AwsResponse {
        let funcs = state.functions.read();
        let configs: Vec<Value> = funcs
            .values()
            .filter_map(|e| e.latest.as_ref())
            .map(|f| Self::fn_config(f, false))
            .collect();
        AwsResponse::json(200, json!({ "Functions": configs }))
    }

    fn update_function_code(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        // Block-update phase: AWS stops code updates for functions on a
        // blocked runtime (enforce mode mirrors it; label mode accepts).
        if let Err(rej) = runtime_manifest::validate_update_existing(&func.runtime.read()) {
            return AwsResponse::error(400, rej.kind, &rej.message);
        }
        // UpdateFunctionCode carries ZipFile at the top level of the body,
        // or an S3 source (S3Bucket + S3Key) resolved from the S3 store.
        let zip = match resolve_code_source(
            req,
            decode_zip(req.params.get("ZipFile")),
            req.params.get("S3Bucket"),
            req.params.get("S3Key"),
        ) {
            Ok(zip) => zip,
            Err(resp) => return resp,
        };

        if !zip.is_empty() {
            *func.code_zip.write() = zip.clone();
            *func.code_size.write() = zip.len() as u64;
            *func.code_sha256.write() = sha_b64(&zip);
        }
        *func.last_modified.write() = iso_now();
        *func.code_or_config_updated.write() = true;
        AwsResponse::json(200, Self::fn_config(&func, false))
    }

    fn update_function_configuration(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        if let Some(d) = req.param_str("Description") {
            *func.description.write() = d;
        }
        if let Some(h) = req.param_str("Handler") {
            *func.handler.write() = h;
        }
        if let Some(m) = req.param_u64("MemorySize") {
            *func.memory_size.write() = m as u32;
        }
        if let Some(r) = req.param_str("Role") {
            *func.role.write() = r;
        }
        if let Some(rt) = req.param_str("Runtime") {
            if let Err(rej) = runtime_manifest::validate_runtime(&rt) {
                return AwsResponse::error(400, rej.kind, &rej.message);
            }
            *func.runtime.write() = rt;
        } else {
            // No runtime change: a config update that keeps a create/update
            // blocked runtime is gated at the stored runtime's block dates
            // (any configuration field — unconditional when Runtime is not
            // being moved to a different value).
            if let Err(rej) = runtime_manifest::validate_update_existing(&func.runtime.read()) {
                return AwsResponse::error(400, rej.kind, &rej.message);
            }
        }
        if let Some(vpc) = req.params.get("VpcConfig") {
            *func.vpc_config.write() = Some(vpc.clone());
        }
        if let Some(t) = req.param_u64("Timeout") {
            *func.timeout.write() = t as u32;
        }
        if let Some(dlq) = req.params.get("DeadLetterConfig") {
            // Matches the Python twin: TargetArn present stores the config;
            // an empty TargetArn clears it.
            let target = dlq.get("TargetArn").and_then(Value::as_str).unwrap_or("");
            if target.is_empty() {
                *func.dead_letter_config.write() = None;
            } else {
                *func.dead_letter_config.write() = Some(dlq.clone());
            }
        }
        if let Some(env) = req
            .params
            .get("Environment")
            .and_then(|e| e.get("Variables"))
            .and_then(Value::as_object)
        {
            let vars: HashMap<String, String> = env
                .iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect();
            *func.environment.write() = Some(vars);
        }
        *func.last_modified.write() = iso_now();
        *func.code_or_config_updated.write() = true;
        AwsResponse::json(200, Self::fn_config(&func, false))
    }

    // ---------------------------------------------------------------
    // Invocation
    // ---------------------------------------------------------------

    /// Request-scoped blanket-timeout hint for the gateway's blocking
    /// dispatch wrapper (src/core/server.rs wraps every handler call in a
    /// timeout). The docker path budgets `Timeout + 10` for one detached
    /// handshake (+5 per runtime-interface curl, +15 loose bridges), longer
    /// than the gateway's 30s default blanket: an Invoke against a
    /// docker-servable runtime would otherwise 504 while the container was
    /// still inside its own budget. On that path the hint returns
    /// `Timeout + 15` (floor 30); `None` keeps the gateway default. Docker
    /// mode only — the local executors never wager anything like this on
    /// the dispatch blanket.
    pub fn request_timeout_hint(&self, req: &AwsRequest) -> Option<u64> {
        self.request_timeout_hint_for_mode(req, &crate::docker_runtime::executor_mode())
    }

    /// Mode-injected variant of [`Self::request_timeout_hint`]: unit tests
    /// drive the docker path without touching process-wide env
    /// (`LAMBDA_EXECUTOR`), so no test can spark a real docker run.
    fn request_timeout_hint_for_mode(&self, req: &AwsRequest, mode: &str) -> Option<u64> {
        if mode != "docker" {
            return None;
        }
        // Only the three operations that execute the function synchronously
        // over HTTP; everything else returns too fast to matter.
        let op = resolve_operation(&req.method, &req.path);
        if !matches!(op, "Invoke" | "InvokeAsync" | "InvokeWithResponseStream") {
            return None;
        }
        let state = self.state_for(req.account, &req.region);
        let func = resolve_fn(&state, req, &req.path_fn_name()).ok()?;
        crate::docker_runtime::runtime_image(&func.runtime.read().clone())?;
        let timeout = (*func.timeout.read()).max(1);
        Some((u64::from(timeout) + 15).max(30))
    }

    /// Execute the resolved function; return the ExecResult or an error.
    fn execute(
        state: &LambdaState,
        req: &AwsRequest,
        func: &Arc<LambdaFunction>,
    ) -> Result<runtime::ExecResult, AwsResponse> {
        let event = String::from_utf8_lossy(&req.body).to_string();
        // The payload is decoded before anything else (the Python-era
        // provider ran `json.loads(body)` on the raw request body), so a
        // non-JSON body fails the request rather than reaching the handler.
        if !req.body.is_empty() && serde_json::from_slice::<Value>(&req.body).is_err() {
            return Err(AwsResponse::error(
                400,
                "InvalidRequestContent",
                "The request payload is not valid JSON.",
            ));
        }
        let invocation_type = req
            .header("x-amz-invocation-type")
            .unwrap_or("RequestResponse");
        if invocation_type == "DryRun" {
            return Ok(runtime::ExecResult {
                payload: String::new(),
                function_error: None,
                logs: String::new(),
            });
        }
        let zip_bytes = func.code_zip.read().clone();
        if zip_bytes.is_empty() {
            // No code deployed: moto's simple-mode response.
            let payload = json!("Simple Lambda happy path OK").to_string();
            return Ok(runtime::ExecResult {
                payload,
                function_error: None,
                logs: String::new(),
            });
        }
        // Collect layer zips for the executors (PYTHONPATH resolution for
        // python, layer files for node/custom runtimes).
        let mut layer_zips: Vec<Vec<u8>> = Vec::new();
        for layer_entry in func.layers.read().iter() {
            let arn = layer_entry.get("Arn").and_then(Value::as_str).unwrap_or("");
            if let Some(lv) = state.layers_versions_by_arn(arn) {
                let z = lv.code_zip.clone();
                if !z.is_empty() {
                    layer_zips.push(z);
                }
            }
        }
        let env_vars = func.environment.read().clone().unwrap_or_default();
        // LAMBDA_EXECUTOR=docker: when the mode is set, the daemon answers
        // and the runtime has a mapped image, the invocation runs in an
        // official Lambda runtime image (see docker_runtime). With no env set
        // this is None and the in-process branches below run exactly as
        // before.
        if let Some(res) = crate::docker_runtime::try_execute_docker(
            &func.runtime.read().clone(),
            &zip_bytes,
            &layer_zips,
            &func.handler.read().clone(),
            &event,
            &func.function_name,
            &func.version.read().clone(),
            &func.function_arn.clone(),
            &env_vars,
            *func.timeout.read(),
            *func.memory_size.read(),
            &req.region.clone(),
            &req.account.to_string(),
            None,
        ) {
            return Ok(res);
        }
        // provided./go runtimes run the `bootstrap` executable from the
        // package with the event on stdin and the result JSON on stdout.
        if runtime::is_custom_runtime(&func.runtime.read()) {
            return Ok(runtime::execute_custom(
                &zip_bytes,
                &layer_zips,
                &func.handler.read().clone(),
                &event,
                &func.function_name,
                &func.version.read().clone(),
                &env_vars,
                *func.timeout.read(),
                *func.memory_size.read(),
                &req.region.clone(),
                &req.account.to_string(),
            ));
        }
        // Node.js runtimes execute through the node bootstrap.
        if runtime::is_node_runtime(&func.runtime.read()) {
            return Ok(runtime::execute_nodejs(
                func.runtime.read().as_str(),
                &zip_bytes,
                &layer_zips,
                &func.handler.read().clone(),
                &event,
                &func.function_name,
                &func.version.read().clone(),
                &env_vars,
                *func.timeout.read(),
                *func.memory_size.read(),
                &req.region.clone(),
                &req.account.to_string(),
            ));
        }
        // Managed families execute through the era family executors (the
        // docker loose-bridge counterpart runs the same era bootstraps inside
        // the mapped images).
        if runtime::is_ruby_runtime(&func.runtime.read()) {
            return Ok(runtime::execute_ruby(
                &func.runtime.read().clone(),
                &zip_bytes,
                &layer_zips,
                &func.handler.read().clone(),
                &event,
                &func.function_name,
                &func.version.read().clone(),
                &func.function_arn.clone(),
                &env_vars,
                *func.timeout.read(),
                *func.memory_size.read(),
                &req.region.clone(),
                &req.account.to_string(),
            ));
        }
        if runtime::is_java_runtime(&func.runtime.read()) {
            return Ok(runtime::execute_java(
                &func.runtime.read().clone(),
                &zip_bytes,
                &layer_zips,
                &func.handler.read().clone(),
                &event,
                &func.function_name,
                &func.version.read().clone(),
                &func.function_arn.clone(),
                &env_vars,
                *func.timeout.read(),
                *func.memory_size.read(),
                &req.region.clone(),
                &req.account.to_string(),
            ));
        }
        if runtime::is_dotnet_runtime(&func.runtime.read()) {
            return Ok(runtime::execute_dotnet(
                &func.runtime.read().clone(),
                &zip_bytes,
                &layer_zips,
                &func.handler.read().clone(),
                &event,
                &func.function_name,
                &func.version.read().clone(),
                &func.function_arn.clone(),
                &env_vars,
                *func.timeout.read(),
                *func.memory_size.read(),
                &req.region.clone(),
                &req.account.to_string(),
            ));
        }
        let is_python: bool = crate::runtime::is_python_runtime(&func.runtime.read());
        if !is_python {
            // Non-python runtimes have no executor in this backend; mirror
            // the ground-truth shape: 200 response with function-error
            // header Runtime.InvalidRuntime and a null payload.
            return Ok(runtime::ExecResult {
                payload: "null".to_string(),
                function_error: Some("Runtime.InvalidRuntime".to_string()),
                logs: String::new(),
            });
        }
        Ok(runtime::execute_python(
            &func.runtime.read().clone(),
            &zip_bytes,
            &layer_zips,
            &func.handler.read().clone(),
            &event,
            &func.function_name,
            &func.version.read().clone(),
            &func.function_arn.clone(),
            &env_vars,
            *func.timeout.read(),
            *func.memory_size.read(),
            &req.region.clone(),
            &req.account.to_string(),
        ))
    }

    fn invoke(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let res = match Self::execute(state, req, &func) {
            Ok(r) => r,
            Err(resp) => return resp,
        };
        let invocation_type = req
            .header("x-amz-invocation-type")
            .unwrap_or("RequestResponse");
        // Async (Event) invocations fan out results to the configured
        // OnSuccess/OnFailure destination records and DLQ.
        if invocation_type == "Event" {
            let payload: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
            crate::destinations::dispatch_async_result(
                &func,
                &payload,
                &res,
                req.account,
                &req.region,
            );
        }
        let executed_version = func.version.read().clone();
        match invocation_type {
            "Event" => AwsResponse::raw_with_headers(
                202,
                "application/json",
                String::new(),
                &[("x-amz-executed-version", executed_version.clone())],
            ),
            "DryRun" => AwsResponse::raw_with_headers(
                204,
                "application/json",
                String::new(),
                &[("x-amz-executed-version", executed_version)],
            ),
            _ => {
                let mut extra: Vec<(&str, String)> =
                    vec![("x-amz-executed-version", executed_version)];
                if let Some(err) = &res.function_error {
                    extra.push(("x-amz-function-error", err.clone()));
                }
                if req.header("x-amz-log-type").unwrap_or("None") == "Tail" && !res.logs.is_empty()
                {
                    let log_tail = tail_utf8(&res.logs, 4096);
                    let encoded = base64::engine::general_purpose::STANDARD.encode(log_tail);
                    extra.push(("x-amz-log-result", encoded));
                }
                AwsResponse::raw_with_headers(200, "application/json", res.payload.clone(), &extra)
            }
        }
    }

    fn invoke_async(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let res = match Self::execute(state, req, &func) {
            Ok(r) => r,
            Err(resp) => return resp,
        };
        // The legacy InvokeAsync op is always asynchronous: deliver the
        // result to the configured destination/DLQ like an Event invocation.
        let payload: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
        crate::destinations::dispatch_async_result(&func, &payload, &res, req.account, &req.region);
        AwsResponse::raw(202, "application/json", json!({"Status": 202}).to_string())
    }

    fn invoke_with_response_stream(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let res = match Self::execute(state, req, &func) {
            Ok(r) => r,
            Err(resp) => return resp,
        };
        let executed_version = func.version.read().clone();
        AwsResponse::raw_with_headers(
            200,
            "application/json",
            res.payload.clone(),
            &[("x-amz-executed-version", executed_version)],
        )
    }

    // ---------------------------------------------------------------
    // Versions and aliases
    // ---------------------------------------------------------------

    fn publish_version(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        // moto resolves this path through the FORBID-qualifier resolver
        // (`get_function_by_name_or_arn_forbid_qualifier`, models.py:1704-
        // 1722; LambdaStorage.publish_version uses it explicitly, :1777):
        // a qualifier-bearing name/ARN is a 400 "Cannot provide qualifier",
        // not a silent strip-and-publish. The guard is shape-based, not
        // emptiness-based: a bare `fn:` raises on the single-colon shape
        // before any existence check (models.py:1617-1618) and an ARN with
        // a trailing colon yields qualifier = "" which is *not None* → the
        // same 400 (models.py:1697-1700 + 1716-1717) — so both morphs of an
        // empty qualifier refuse too (w6-lambda F3: the twin used to
        // silently strip-and-publish those).
        let expr = req.path_fn_name();
        if LambdaState::qualifier_slot(&expr).is_some() {
            return AwsResponse::error(
                400,
                "InvalidParameterValueException",
                "Cannot provide qualifier",
            );
        }
        let name = LambdaState::norm_name(&expr);
        let mut funcs = state.functions.write();
        let Some(entry) = funcs.get_mut(&name) else {
            drop(funcs);
            return function_not_found(&name, &req.region, req.account);
        };
        let latest = match entry.latest.clone() {
            Some(l) => l,
            None => {
                drop(funcs);
                return function_not_found(&name, &req.region, req.account);
            }
        };
        // Idempotent republish when nothing changed since the last publish.
        if !entry.versions.is_empty() && !*latest.code_or_config_updated.read() {
            let last = entry.versions.last().cloned().unwrap();
            drop(funcs);
            return AwsResponse::json(201, Self::fn_config(&last, false));
        }
        *latest.code_or_config_updated.write() = false;
        let new_version = (entry.versions.len() + 1) as i64;
        let published = Arc::new(latest.with_version_set(new_version));
        if let Some(d) = req.param_str("Description") {
            if !d.is_empty() {
                *published.description.write() = d;
            }
        }
        entry.versions.push(Arc::clone(&published));
        drop(funcs);
        // moto publish_version renders the off-create configuration shape
        // (responses.py:210-216) — LastUpdateStatus included.
        AwsResponse::json(201, Self::fn_config(&published, false))
    }
    fn list_versions_by_function(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        // NO forbid-qualifier here: moto's ListVersionsByFunction never
        // touches the forbid resolver — responses.py:114-123 paths the raw
        // segment into LambdaStorage.list_versions_by_function
        // (models.py:1671-1677), which merely keys the map (so moto answers
        // 200 {"Versions": []} even for unknown names — the twin's 404 for
        // an unknown name is the lane's pinned convention, w5 ledger, and
        // is intentionally NOT asserted as moto-derived). Qualified
        // expressions resolve like every other path (real-AWS posture: the
        // qualifier just names the function).
        let name = LambdaState::norm_name(&req.path_fn_name());
        let funcs = state.functions.read();
        let Some(entry) = funcs.get(&name) else {
            drop(funcs);
            return function_not_found(&name, &req.region, req.account);
        };
        let latest = match entry.latest.clone() {
            Some(l) => l,
            None => {
                drop(funcs);
                return function_not_found(&name, &req.region, req.account);
            }
        };
        let mut latest_cfg = Self::fn_config(&latest, false);
        latest_cfg["FunctionArn"] = json!(format!("{}:$LATEST", latest.function_arn));
        let mut all = vec![latest_cfg];
        all.extend(entry.versions.iter().map(|f| Self::fn_config(f, false)));
        AwsResponse::json(200, json!({ "Versions": all }))
    }

    fn alias_dict(a: &LambdaAlias) -> Value {
        json!({
            "AliasArn": a.function_arn,
            "Description": *a.description.read(),
            "FunctionVersion": *a.function_version.read(),
            "Name": a.name,
            "RevisionId": a.revision_id,
            "RoutingConfig": *a.routing_config.read(),
        })
    }

    fn create_alias(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        // Normalized like moto: the alias map keys off the resolved function
        // name, so an alias created via an ARN path is reachable by name.
        let name = LambdaState::norm_name(&req.path_fn_name());
        let Some(alias_name) = req.param_str("Name") else {
            return AwsResponse::error(400, "InvalidParameterValueException", "Missing Name");
        };
        let version = req
            .param_str("FunctionVersion")
            .unwrap_or_else(|| "$LATEST".to_string());
        // moto resolves name+qualifier in ONE split call
        // (put_alias → get_function_by_name_or_arn_with_qualifier,
        // models.py:1574 → 1724-1738): the unknown-function arn carries
        // the ":<version>" suffix ("…:function:<fn>:1" /
        // "…:<fn>:$LATEST" — the adversarial review's B-row, previously
        // the twin answered the bare-name arn), and a resolved function
        // with an unknown version keeps the split path's 404.
        let func = match resolve_fn(state, req, &format!("{name}:{version}")) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        if state.resolve_alias(&name, &alias_name).is_some() {
            // moto ConflictException "Alias already exists: arn:…:
            // function:<fn>:<alias>" (models.py:1578-1580,
            // exceptions.py:46-50); the twin carried its own
            // ResourceConflictException wording — the review's row 4.
            let alias_arn = format!(
                "arn:aws:lambda:{}:{}:function:{}:{}",
                req.region, req.account, name, alias_name
            );
            return AwsResponse::error(
                409,
                "ConflictException",
                &format!("Alias already exists: {alias_arn}"),
            );
        }
        let now = iso_now();
        let alias = Arc::new(LambdaAlias {
            name: alias_name.clone(),
            function_arn: format!("{}:{}", func.function_arn, alias_name),
            function_version: RwLock::new(version),
            description: RwLock::new(req.param_str("Description").unwrap_or_default()),
            modified: RwLock::new(now),
            routing_config: RwLock::new(req.params.get("RoutingConfig").cloned()),
            revision_id: uuid::Uuid::new_v4().to_string(),
        });
        state
            .aliases
            .write()
            .insert((name.clone(), alias_name.clone()), Arc::clone(&alias));
        AwsResponse::json(201, Self::alias_dict(&alias))
    }

    /// moto's alias-miss recipe (models.py:1554-1565, exceptions.py
    /// UnknownAliasException): the FUNCTION resolves first (a missing
    /// function carries the Function-not-found arn wording, no version
    /// suffix), then the alias miss is "Cannot find alias arn: <the full
    /// alias arn>" — the measured rows 2026-11-12; the twin's earlier
    /// local wordings rode the name alone.
    fn unknown_alias_arn(region: &str, account: u64, name: &str, alias_name: &str) -> String {
        format!("arn:aws:lambda:{region}:{account}:function:{name}:{alias_name}")
    }

    fn get_alias(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let (name, alias_name) = req.path_fn_alias();
        if state.get_function(&LambdaState::norm_name(&name)).is_none() {
            return function_not_found(&name, &req.region, req.account);
        }
        match state.resolve_alias(&name, &alias_name) {
            Some(a) => AwsResponse::json(200, Self::alias_dict(&a)),
            None => AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!(
                    "Cannot find alias arn: {}",
                    Self::unknown_alias_arn(&req.region, req.account, &name, &alias_name)
                ),
            ),
        }
    }

    fn update_alias(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let (name, alias_name) = req.path_fn_alias();
        if state.get_function(&LambdaState::norm_name(&name)).is_none() {
            return function_not_found(&name, &req.region, req.account);
        }
        match state.resolve_alias(&name, &alias_name) {
            Some(a) => {
                if let Some(v) = req.param_str("FunctionVersion") {
                    // moto re-validates the target version on update
                    // (models.py update_alias) — a dud version is rejected
                    // with the Function-not-found shape.
                    if v != "$LATEST" && resolve_fn(state, req, &format!("{name}:{v}")).is_err() {
                        let fn_arn = format!(
                            "arn:aws:lambda:{}:{}:function:{}:{}",
                            req.region, req.account, name, v
                        );
                        return AwsResponse::error(
                            404,
                            "ResourceNotFoundException",
                            &format!("Function not found: {fn_arn}"),
                        );
                    }
                    *a.function_version.write() = v;
                }
                if let Some(d) = req.param_str("Description") {
                    *a.description.write() = d;
                }
                if let Some(rc) = req.params.get("RoutingConfig") {
                    *a.routing_config.write() = Some(rc.clone());
                }
                *a.modified.write() = iso_now();
                AwsResponse::json(200, Self::alias_dict(&a))
            }
            None => AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!(
                    "Cannot find alias arn: {}",
                    Self::unknown_alias_arn(&req.region, req.account, &name, &alias_name)
                ),
            ),
        }
    }

    fn delete_alias(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let (name, alias_name) = req.path_fn_alias();
        // moto's delete_alias resolves the function first then pops the
        // alias with `pop(name, None)` — a missing alias is a SILENT
        // no-op (models.py:1554-1557; the measured 2026-11-12 row).
        if state.get_function(&LambdaState::norm_name(&name)).is_none() {
            return function_not_found(&name, &req.region, req.account);
        }
        state
            .aliases
            .write()
            .remove(&(LambdaState::norm_name(&name), alias_name));
        AwsResponse::empty(204)
    }

    fn list_aliases(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        // moto keys aliases per function name (models.py `_get_function_aliases`
        // filters `x.function_name == function_name`), exact — an ARN-prefix
        // match leaked fnA's aliases into fn's listing.
        let name = LambdaState::norm_name(&req.path_fn_name());
        if state.get_function(&name).is_none() {
            return function_not_found(&name, &req.region, req.account);
        }
        let mut list: Vec<Value> = state
            .aliases
            .read()
            .iter()
            .filter(|((alias_fn, _), _)| alias_fn == &name)
            .map(|(_, a)| Self::alias_dict(a))
            .collect();
        if let Some(fv) = req.query_param("FunctionVersion") {
            list.retain(|a| a.get("FunctionVersion").and_then(Value::as_str) == Some(fv.as_str()));
        }
        list.sort_by(|x, y| {
            let nx = x.get("Name").and_then(Value::as_str).unwrap_or("");
            let ny = y.get("Name").and_then(Value::as_str).unwrap_or("");
            nx.cmp(ny)
        });
        AwsResponse::json(200, json!({ "Aliases": list }))
    }

    // ---------------------------------------------------------------
    // Permissions
    // ---------------------------------------------------------------

    fn get_policy(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let stmts = func.policy.statements.read();
        if stmts.is_empty() {
            return AwsResponse::error(
                404,
                "ResourceNotFoundException",
                "No policy is associated with the given function.",
            );
        }
        let policy = json!({
            "Version": "2012-10-17",
            "Id": "default",
            "Statement": *stmts,
        });
        AwsResponse::json(
            200,
            json!({
                "Policy": serde_json::to_string(&policy).unwrap_or_default(),
                "RevisionId": *func.policy.revision.read(),
            }),
        )
    }

    fn add_permission(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let sid = req
            .param_str("StatementId")
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let principal = req
            .param_str("Principal")
            .unwrap_or_else(|| "*".to_string());
        let principal_value: Value = if principal == "*" {
            json!(principal)
        } else if principal.ends_with(".amazonaws.com") {
            json!({ "Service": principal })
        } else if principal.ends_with(":root") {
            json!({ "AWS": principal })
        } else {
            json!(principal)
        };
        let mut statement = json!({
            "Sid": sid,
            "Effect": "Allow",
            "Principal": principal_value,
            "Action": req.param_str("Action").unwrap_or_default(),
            "Resource": func.function_arn.clone(),
        });
        let mut condition = Map::new();
        if let Some(sa) = req.param_str("SourceArn") {
            condition.insert("ArnLike".into(), json!({"AWS:SourceArn": sa}));
        }
        if let Some(sc) = req.param_str("SourceAccount") {
            condition.insert("StringEquals".into(), json!({"AWS:SourceAccount": sc}));
        }
        if let Some(org) = req.param_str("PrincipalOrgID") {
            condition.insert("StringEquals".into(), json!({"aws:PrincipalOrgID": org}));
        }
        if !condition.is_empty() {
            statement["Condition"] = Value::Object(condition);
        }
        func.policy.statements.write().push(statement.clone());
        *func.policy.revision.write() = uuid::Uuid::new_v4().to_string();
        AwsResponse::json(
            201,
            json!({
                "Statement": serde_json::to_string(&statement).unwrap_or_default(),
            }),
        )
    }

    fn remove_permission(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let sid = req.path_statement_id();
        let mut stmts = func.policy.statements.write();
        let before = stmts.len();
        stmts.retain(|s| s.get("Sid").and_then(Value::as_str) != Some(sid.as_str()));
        if stmts.len() == before {
            return AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("Statement with statementId \"{sid}\" does not exist."),
            );
        }
        *func.policy.revision.write() = uuid::Uuid::new_v4().to_string();
        AwsResponse::empty(204)
    }

    // ---------------------------------------------------------------
    // Concurrency
    // ---------------------------------------------------------------

    fn put_function_concurrency(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let reserved = req.param_i64("ReservedConcurrentExecutions").unwrap_or(0);
        *func.reserved_concurrency.write() = Some(reserved);
        AwsResponse::json(200, json!({"ReservedConcurrentExecutions": reserved}))
    }

    fn get_function_concurrency(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let reserved_value = *func.reserved_concurrency.read();
        match reserved_value {
            Some(rc) => AwsResponse::json(200, json!({"ReservedConcurrentExecutions": rc})),
            None => AwsResponse::json(200, json!({})),
        }
    }

    fn delete_function_concurrency(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        *func.reserved_concurrency.write() = None;
        AwsResponse::empty(204)
    }

    // ---------------------------------------------------------------
    // Event source mappings
    // ---------------------------------------------------------------

    fn esm_dict(e: &crate::models::EventSourceMapping) -> Value {
        // moto's get_configuration filters every `None` member
        // (models.py:1433-1434): unset MaximumBatchingWindowInSeconds/
        // MaximumRecordAgeInSeconds/BisectBatchOnFunctionError/
        // MaximumRetryAttempts/FunctionResponseTypes/FilterCriteria are
        // omitted, and LastProcessingResult is stored None-here → the
        // None-filter drops it outright (moto's dict carries the member
        // as `None` at models.py:1407 then filters — moto bodies NEVER
        // render it; real AWS would carry it (model-derived, not
        // observed live), but the twin's ESM engine has no processing
        // state to report, and phantom null members are raw-wire-visible
        // to non-botocore clients). State derives from
        // `enabled` at render time, exactly like moto's `"Enabled" if
        // self.enabled else "Disabled"` — a create/update bookkeeping
        // mismatch can no longer lie on the wire.
        //
        // `Tags` rides UNFILTERED (models.py:1429): `{}` is not None, so
        // moto's ESM bodies always carry the member, empty or not — real
        // AWS's documented EventSourceMappingConfiguration response does
        // NOT (the member only exists on the request; botocore's model
        // mirrors that and its parser drops unmodeled members). The
        // terraform provider reads mapping tags via ListTags, so the
        // drift oracle never caught the omission; the #461-review lane
        // flagged it.
        let mut m = Map::new();
        m.insert("UUID".into(), json!(e.uuid));
        m.insert("BatchSize".into(), json!(e.batch_size));
        m.insert("EventSourceArn".into(), json!(e.event_source_arn));
        m.insert("FunctionArn".into(), json!(e.function_arn));
        m.insert(
            "EventSourceMappingArn".into(),
            json!(esm_mapping_arn(&e.function_arn, &e.uuid)),
        );
        // moto's None-filter omits the member entirely when unset — SQS/SQS-
        // FIFO mappings never get a default, so they render without
        // StartingPosition (an explicit null is a phantom member).
        if let Some(pos) = &e.starting_position {
            m.insert("StartingPosition".into(), json!(pos));
        }
        if let Some(w) = e.maximum_batching_window_in_seconds {
            m.insert("MaximumBatchingWindowInSeconds".into(), json!(w));
        }
        if let Some(age) = e.maximum_record_age_in_seconds {
            m.insert("MaximumRecordAgeInSeconds".into(), json!(age));
        }
        if let Some(types) = &e.function_response_types {
            if !types.is_empty() {
                m.insert("FunctionResponseTypes".into(), json!(types));
            }
        }
        if let Some(fc) = &e.filter_criteria {
            m.insert("FilterCriteria".into(), fc.clone());
        }
        if let Some(bisect) = e.bisect_batch_on_function_error {
            m.insert("BisectBatchOnFunctionError".into(), json!(bisect));
        }
        if let Some(retry) = e.maximum_retry_attempts {
            m.insert("MaximumRetryAttempts".into(), json!(retry));
        }
        // StartingPositionTimestamp stays ABSENT even when stored: moto's
        // get_configuration dict simply has no key for it
        // (models.py:1327 stores via spec.get; 1413-1431 renders the rest
        // — no StartingPositionTimestamp member; raw-HTTP-verified by the
        // #467-review lane). real AWS reportedly renders it — the moto-is
        // -oracle policy records the divergence rather than inverting it.
        if let Some(pf) = e.parallelization_factor {
            m.insert("ParallelizationFactor".into(), json!(pf));
        }
        if let Some(dc) = &e.destination_config {
            m.insert("DestinationConfig".into(), dc.clone());
        }
        if let Some(sc) = &e.scaling_config {
            m.insert("ScalingConfig".into(), sc.clone());
        }
        if let Some(tw) = e.tumbling_window_in_seconds {
            m.insert("TumblingWindowInSeconds".into(), json!(tw));
        }
        if let Some(k) = &e.kms_key_arn {
            m.insert("KMSKeyArn".into(), json!(k));
        }
        if let Some(mc) = &e.metrics_config {
            m.insert("MetricsConfig".into(), mc.clone());
        }
        if let Some(pc) = &e.provisioned_poller_config {
            m.insert("ProvisionedPollerConfig".into(), pc.clone());
        }
        if let Some(q) = &e.queues {
            m.insert("Queues".into(), q.clone());
        }
        if let Some(sac) = &e.source_access_configurations {
            m.insert("SourceAccessConfigurations".into(), sac.clone());
        }
        if let Some(ddb) = &e.document_db_config {
            m.insert("DocumentDBEventSourceConfig".into(), ddb.clone());
        }
        if let Some(topics) = &e.topics {
            m.insert("Topics".into(), topics.clone());
        }
        if let Some(smes) = &e.self_managed_event_source {
            m.insert("SelfManagedEventSource".into(), smes.clone());
        }
        if let Some(cfg) = &e.self_managed_kafka_event_source_config {
            m.insert("SelfManagedKafkaEventSourceConfig".into(), cfg.clone());
        }
        if let Some(cfg) = &e.amazon_managed_kafka_event_source_config {
            m.insert("AmazonManagedKafkaEventSourceConfig".into(), cfg.clone());
        }
        // LastProcessingResult stays ABSENT: moto stores None-here and its
        // None-filter drops the member (models.py:1407 → 1433-1434); the
        // twin's null insert was a wire-visible (Go-SDK) phantom.

        m.insert(
            "Tags".into(),
            json!(e
                .tags
                .read()
                .iter()
                .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                .collect::<Map<_, _>>()),
        );
        m.insert(
            "State".into(),
            json!(if e.enabled { "Enabled" } else { "Disabled" }),
        );
        m.insert(
            "StateTransitionReason".into(),
            json!(e.state_transition_reason),
        );
        m.insert("LastModified".into(), json!(e.last_modified));
        Value::Object(m)
    }

    fn create_event_source_mapping(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        // Insertion-order source for list_event_source_mappings: moto's
        // backend dict keeps insertion order (live-probed alpha..echo
        // listed back in create order); the twin's HashMap is unordered,
        // which a cross-engine list-compare reviewer hit live (#483).
        // Process-lifetime monotonic counter; failed creates may burn a
        // number without affecting the invariant. Starts at 1 so fresh
        // creates sort above serde-default-0 seqs loaded from pre-PR
        // snapshots (post-PR snapshots carry true seqs; cross-version
        // restore only ever ties nothing).
        static ESM_CREATE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let created_seq = ESM_CREATE_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        // moto's create guard (awslambda/models.py:2111-2115): the
        // required params answer 400 InvalidParameterValueException
        // "Missing {param}" before any resolver runs — live-probed both
        // engines (the twin previously fell through to the 404).
        for required in ["EventSourceArn", "FunctionName"] {
            if req
                .param_str(required)
                .map(|p| p.is_empty())
                .unwrap_or(true)
            {
                return AwsResponse::error(
                    400,
                    "InvalidParameterValueException",
                    &format!("Missing {required}"),
                );
            }
        }
        let fn_name = req.param_str("FunctionName").unwrap_or_default();
        let func = match resolve_fn(state, req, &fn_name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let uuid_val = uuid::Uuid::new_v4().to_string();
        let event_source_arn = req.param_str("EventSourceArn").unwrap_or_default();
        // moto's EventSourceMapping.event_source_arn setter is NOT the
        // REST-path check (models.py:2111-2165): every ARN whose family is
        // not one of the attachable sources — SNS included — falls to 404
        // ResourceNotFoundException "Invalid EventSourceArn".
        let source = match esm_source(&event_source_arn) {
            Some(source) => source,
            None => {
                return AwsResponse::error(
                    404,
                    "ResourceNotFoundException",
                    "Invalid EventSourceArn",
                )
            }
        };
        // moto's batch_size table: family default, family max, and a wire
        // error when a configured BatchSize exceeds the max (0 and 1 stay
        // legal — only the upper bound is validated).
        let (_, batch_default, batch_max) = source.batch_rules();
        let batch_size = match req.param_u64("BatchSize") {
            Some(n) if n > batch_max => {
                return AwsResponse::error(
                    400,
                    "InvalidParameterValueException",
                    &format!("BatchSize {n} exceeds the max of {batch_max}"),
                )
            }
            Some(n) => n as u32,
            None => batch_default as u32,
        };
        // moto's LambdaBackend.create_event_source_mapping resolves the
        // event source through its owning backend before constructing the
        // mapping: a kinesis stream that does not exist answers 404
        // ResourceNotFoundException "Invalid EventSourceArn". The
        // dynamodbstreams side matches the FULL stream ARN against the
        // table's current store — a table without a stream, or a
        // differently-labeled stream, is the same 404 (moto links sources
        // through its streams backend, arn-equality, probed by the wave-2
        // review). No probe registered in a bare process — no deny
        // without evidence.
        match &source {
            EsmSource::Kinesis { stream_name } => {
                if crate::bridge::kinesis_stream_exists(req.account, &req.region, stream_name)
                    == Some(false)
                {
                    return AwsResponse::error(
                        404,
                        "ResourceNotFoundException",
                        "Invalid EventSourceArn",
                    );
                }
            }
            EsmSource::DynamoDb { .. } => {
                if crate::bridge::dynamodb_stream_arn_exists(
                    req.account,
                    &req.region,
                    &event_source_arn,
                ) == Some(false)
                {
                    return AwsResponse::error(
                        404,
                        "ResourceNotFoundException",
                        "Invalid EventSourceArn",
                    );
                }
            }
            // The queue existence probe mirrors moto's sqs-backend lookup:
            // an ARN naming a queue that does not exist is a 404 too.
            EsmSource::Sqs | EsmSource::SqsFifo => {
                let queue_name = event_source_arn.rsplit(':').next().unwrap_or_default();
                if crate::bridge::sqs_queue_exists(req.account, &req.region, queue_name)
                    == Some(false)
                {
                    return AwsResponse::error(
                        404,
                        "ResourceNotFoundException",
                        "Invalid EventSourceArn",
                    );
                }
            }
        }
        let is_sqs = source.is_sqs();
        // moto: stream sources default their starting position to TRIM_HORIZON.
        let starting_position = req
            .param_str("StartingPosition")
            .or_else(|| (!is_sqs).then(|| "TRIM_HORIZON".to_string()));
        let em = Arc::new(crate::models::EventSourceMapping {
            uuid: uuid_val.clone(),
            function_arn: func.function_arn.clone(),
            event_source_arn: event_source_arn.clone(),
            state: "Enabled".to_string(),
            state_transition_reason: "User initiated".to_string(),
            last_modified: epoch_now(),
            created_seq,
            // moto stores the RAW create-time FunctionName (models.py:
            // 1306-1313) — the list filter's exact-compare key
            // (function_name), frozen across updates.
            function_name: Some(fn_name.clone()),
            // moto's spec dict carries Tags on create too
            // (models.py:1348 `self.tags = spec.get("Tags") or {}`).
            tags: RwLock::new(
                req.params
                    .get("Tags")
                    .and_then(Value::as_object)
                    .map(|m| {
                        m.iter()
                            .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                            .collect::<HashMap<String, String>>()
                    })
                    .unwrap_or_default(),
            ),
            batch_size,
            enabled: req
                .params
                .get("Enabled")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            starting_position,
            filter_criteria: req.params.get("FilterCriteria").cloned(),
            function_response_types: req
                .params
                .get("FunctionResponseTypes")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(String::from)
                        .collect::<Vec<String>>()
                })
                .filter(|t: &Vec<String>| !t.is_empty()),
            bisect_batch_on_function_error: req
                .params
                .get("BisectBatchOnFunctionError")
                .and_then(Value::as_bool),
            maximum_retry_attempts: req
                .params
                .get("MaximumRetryAttempts")
                .and_then(Value::as_i64),
            maximum_batching_window_in_seconds: req
                .params
                .get("MaximumBatchingWindowInSeconds")
                .and_then(Value::as_u64),
            maximum_record_age_in_seconds: req
                .params
                .get("MaximumRecordAgeInSeconds")
                .and_then(Value::as_i64),
            starting_position_timestamp: req
                .params
                .get("StartingPositionTimestamp")
                .and_then(Value::as_f64),
            parallelization_factor: req
                .params
                .get("ParallelizationFactor")
                .and_then(Value::as_i64),
            destination_config: req
                .params
                .get("DestinationConfig")
                .cloned()
                .filter(|v| !v.is_null()),
            scaling_config: req
                .params
                .get("ScalingConfig")
                .cloned()
                .filter(|v| !v.is_null()),
            tumbling_window_in_seconds: req
                .params
                .get("TumblingWindowInSeconds")
                .and_then(Value::as_u64),
            kms_key_arn: req
                .params
                .get("KMSKeyArn")
                .and_then(Value::as_str)
                .map(String::from),
            metrics_config: req
                .params
                .get("MetricsConfig")
                .cloned()
                .filter(|v| !v.is_null()),
            provisioned_poller_config: req
                .params
                .get("ProvisionedPollerConfig")
                .cloned()
                .filter(|v| !v.is_null()),
            queues: req.params.get("Queues").cloned().filter(|v| !v.is_null()),
            source_access_configurations: req
                .params
                .get("SourceAccessConfigurations")
                .cloned()
                .filter(|v| !v.is_null()),
            document_db_config: req
                .params
                .get("DocumentDBEventSourceConfig")
                .cloned()
                .filter(|v| !v.is_null()),
            // Kafka/MQ members: moto stores them verbatim at create
            // (lambda/models.py spec dict) and its update loop has no
            // handler for any of them — create-immutable like
            // StartingPositionTimestamp (live-probed both engines).
            topics: req.params.get("Topics").cloned().filter(|v| !v.is_null()),
            self_managed_event_source: req
                .params
                .get("SelfManagedEventSource")
                .cloned()
                .filter(|v| !v.is_null()),
            self_managed_kafka_event_source_config: req
                .params
                .get("SelfManagedKafkaEventSourceConfig")
                .cloned()
                .filter(|v| !v.is_null()),
            amazon_managed_kafka_event_source_config: req
                .params
                .get("AmazonManagedKafkaEventSourceConfig")
                .cloned()
                .filter(|v| !v.is_null()),
            // Attach-time LATEST binding for kinesis mappings (moto registers
            // the ESM on its source synchronously, so a LATEST mapping never
            // misses records that the poller merely observes late).
            // LATEST-only: TRIM_HORIZON keeps its replay contract.
            kinesis_bound_watermarks: {
                if req.param_str("StartingPosition").as_deref() == Some("LATEST")
                    && event_source_arn.contains(":kinesis:")
                {
                    crate::bridge::kinesis_attach_watermarks(
                        req.account,
                        &req.region,
                        &event_source_arn,
                    )
                    .map(|pairs| pairs.into_iter().collect())
                } else {
                    None
                }
            },
            // LATEST dynamodb-streams seed: the same attach-time freezing,
            // bound to the table's live stream max (TRIM keeps its replay
            // contract).
            ddb_attached_watermark: {
                let want_latest = req.param_str("StartingPosition").as_deref() == Some("LATEST");
                match (want_latest, &source) {
                    (true, EsmSource::DynamoDb { table_name }) => {
                        crate::bridge::dynamodb_stream_latest(req.account, &req.region, table_name)
                    }
                    _ => None,
                }
            },
        });
        state
            .event_source_mappings
            .write()
            .insert(uuid_val.clone(), Arc::clone(&em));
        // moto answers 201 on create (responses.py:170).
        AwsResponse::json(201, Self::esm_dict(&em))
    }

    fn get_event_source_mapping(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let uuid_val = uuid_of_path(req);
        let em = state.event_source_mappings.read().get(&uuid_val).cloned();
        match em {
            Some(e) => AwsResponse::json(200, Self::esm_dict(&e)),
            None => AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("Event source mapping not found: {uuid_val}"),
            ),
        }
    }

    fn update_event_source_mapping(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let uuid_val = uuid_of_path(req);
        let existing = state.event_source_mappings.read().get(&uuid_val).cloned();
        let Some(em) = existing else {
            return AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("Event source mapping not found: {uuid_val}"),
            );
        };
        // The same family rules the create path enforces (moto's update
        // extracts the BatchSize against the source's max the same way).
        let batch_size = match req.param_u64("BatchSize") {
            Some(n) => {
                let max = esm_source(&em.event_source_arn)
                    .map(|s| s.batch_rules().2)
                    .unwrap_or(u32::MAX as u64);
                if n > max {
                    return AwsResponse::error(
                        400,
                        "InvalidParameterValueException",
                        &format!("BatchSize {n} exceeds the max of {max}"),
                    );
                }
                n as u32
            }
            None => em.batch_size,
        };
        let (enabled, state_value) = match req.params.get("Enabled").and_then(Value::as_bool) {
            Some(on) => (on, if on { "Enabled" } else { "Disabled" }),
            None => (em.enabled, "Enabled"),
        };
        let em_state = if req.params.get("Enabled").and_then(Value::as_bool).is_some() {
            state_value.to_string()
        } else {
            em.state.clone()
        };
        // moto's update loop re-points the mapping when FunctionName names a
        // different function (models.py:2224-2229: `esm.function_arn =
        // func.function_arn`) — a verbatim copy silently dropped the
        // re-point.
        let new_fn_arn = match req.params.get("FunctionName").and_then(Value::as_str) {
            Some(fn_name) if !fn_name.is_empty() => match resolve_fn(state, req, fn_name) {
                Ok(f) => f.function_arn.clone(),
                Err(resp) => return resp,
            },
            _ => em.function_arn.clone(),
        };
        let updated = Arc::new(crate::models::EventSourceMapping {
            uuid: em.uuid.clone(),
            function_arn: new_fn_arn,
            event_source_arn: em.event_source_arn.clone(),
            state: em_state,
            state_transition_reason: em.state_transition_reason.clone(),
            last_modified: epoch_now(),
            created_seq: em.created_seq,
            function_name: em.function_name.clone(),
            tags: RwLock::new(em.tags.read().clone()),
            batch_size,
            enabled,
            starting_position: em.starting_position.clone(),
            filter_criteria: req
                .params
                .get("FilterCriteria")
                .cloned()
                .or_else(|| em.filter_criteria.clone()),
            function_response_types: req
                .params
                .get("FunctionResponseTypes")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(String::from)
                        .collect::<Vec<String>>()
                })
                .filter(|t: &Vec<String>| !t.is_empty())
                .or_else(|| em.function_response_types.clone()),
            bisect_batch_on_function_error: req
                .params
                .get("BisectBatchOnFunctionError")
                .and_then(Value::as_bool)
                .or(em.bisect_batch_on_function_error),
            maximum_retry_attempts: req
                .params
                .get("MaximumRetryAttempts")
                .and_then(Value::as_i64)
                .or(em.maximum_retry_attempts),
            maximum_batching_window_in_seconds: req
                .params
                .get("MaximumBatchingWindowInSeconds")
                .and_then(Value::as_u64)
                .or(em.maximum_batching_window_in_seconds),
            maximum_record_age_in_seconds: req
                .params
                .get("MaximumRecordAgeInSeconds")
                .and_then(Value::as_i64)
                .or(em.maximum_record_age_in_seconds),
            // moto's update loop mutates these only when provided
            // (models.py:2238-2260); StartingPositionTimestamp has NO
            // update handler in moto either (create-immutable — botocore
            // omits it from the update input), so the stored value rides.
            // Same for the Kafka/MQ members below: botocore rejects
            // Topics/SelfManagedEventSource in the update input and
            // moto's loop has no *EventSourceConfig case (live-probed).
            starting_position_timestamp: em.starting_position_timestamp,
            topics: em.topics.clone(),
            self_managed_event_source: em.self_managed_event_source.clone(),
            self_managed_kafka_event_source_config: em
                .self_managed_kafka_event_source_config
                .clone(),
            amazon_managed_kafka_event_source_config: em
                .amazon_managed_kafka_event_source_config
                .clone(),
            parallelization_factor: req
                .params
                .get("ParallelizationFactor")
                .and_then(Value::as_i64)
                .or(em.parallelization_factor),
            destination_config: req
                .params
                .get("DestinationConfig")
                .cloned()
                .filter(|v| !v.is_null())
                .or(em.destination_config.clone()),
            scaling_config: req
                .params
                .get("ScalingConfig")
                .cloned()
                .filter(|v| !v.is_null())
                .or(em.scaling_config.clone()),
            tumbling_window_in_seconds: req
                .params
                .get("TumblingWindowInSeconds")
                .and_then(Value::as_u64)
                .or(em.tumbling_window_in_seconds),
            // Wave-2 elif handlers (moto models.py:2260+): KMSKeyArn,
            // MetricsConfig, ProvisionedPollerConfig,
            // SourceAccessConfigurations, DocumentDBEventSourceConfig
            // mutate when provided; Queues has NO update handler
            // (botocore omits it from the update input) — rides.
            kms_key_arn: req
                .params
                .get("KMSKeyArn")
                .and_then(Value::as_str)
                .map(String::from)
                .or(em.kms_key_arn.clone()),
            metrics_config: req
                .params
                .get("MetricsConfig")
                .cloned()
                .filter(|v| !v.is_null())
                .or(em.metrics_config.clone()),
            provisioned_poller_config: req
                .params
                .get("ProvisionedPollerConfig")
                .cloned()
                .filter(|v| !v.is_null())
                .or(em.provisioned_poller_config.clone()),
            queues: em.queues.clone(),
            source_access_configurations: req
                .params
                .get("SourceAccessConfigurations")
                .cloned()
                .filter(|v| !v.is_null())
                .or(em.source_access_configurations.clone()),
            document_db_config: req
                .params
                .get("DocumentDBEventSourceConfig")
                .cloned()
                .filter(|v| !v.is_null())
                .or(em.document_db_config.clone()),
            // The attach-time binding survives updates; a FunctionName
            // re-point swaps only the function side (the watermarks are
            // keyed by source shard).
            kinesis_bound_watermarks: em.kinesis_bound_watermarks.clone(),
            ddb_attached_watermark: em.ddb_attached_watermark.clone(),
        });
        state
            .event_source_mappings
            .write()
            .insert(uuid_val, Arc::clone(&updated));
        // moto answers 202 on update (responses.py:196).
        AwsResponse::json(202, Self::esm_dict(&updated))
    }

    fn delete_event_source_mapping(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let uuid_val = uuid_of_path(req);
        let removed = state.event_source_mappings.write().remove(&uuid_val);
        match removed {
            Some(e) => {
                let mut dict = Self::esm_dict(&e);
                // moto renders the deleting sentinel on the delete response
                // itself (responses.py:200-208).
                dict["State"] = json!("Deleting");
                AwsResponse::json(202, dict)
            }
            None => AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("Event source mapping not found: {uuid_val}"),
            ),
        }
    }

    fn list_event_source_mappings(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let event_source_arn = req.query_param("EventSourceArn");
        let fn_name = req.query_param("FunctionName");
        // moto's backend dict iterates in insertion order; sort the
        // HashMap's items by the create-time seq so the LIST matches
        // moto's ordering (live-probed).
        let mut pairs: Vec<Arc<crate::models::EventSourceMapping>> = state
            .event_source_mappings
            .read()
            .values()
            .filter(|e| {
                event_source_arn
                    .as_ref()
                    .is_none_or(|arn| e.event_source_arn == *arn)
                    && fn_name.as_ref().is_none_or(|fn_name| {
                        // moto compares the mapping's RAW create-time
                        // FunctionName (models.py:2274-2275 `x.
                        // function_name == function_name` on the stored
                        // raw string, 1306-1313); the twin falls back to
                        // the base-name extraction for pre-model
                        // snapshots whose function_name is None.
                        match e.function_name.as_deref() {
                            Some(raw) => raw == fn_name,
                            None => esm_function_name(&e.function_arn)
                                .is_some_and(|name| name == fn_name),
                        }
                    })
            })
            .cloned()
            .collect();
        pairs.sort_by_key(|e| e.created_seq);
        let ems: Vec<Value> = pairs.iter().map(|e| Self::esm_dict(e)).collect();
        AwsResponse::json(200, json!({ "EventSourceMappings": ems }))
    }

    /// Engine hook: snapshot of every stored ESM, tagged with the
    /// (account, region) state it belongs to. The gateway's engine thread
    /// polls these and invokes the mapped functions.
    pub fn esm_snapshot(&self) -> Vec<crate::models::EsmMappingEntry> {
        let states = self.state.read();
        let mut out = Vec::new();
        for ((account, region), st) in states.iter() {
            let functions = st.functions.read();
            for m in st.event_source_mappings.read().values() {
                // The mapped function's execution role rides the snapshot:
                // the engine builds the kinesis envelope's invokeIdentityArn
                // from it (moto: func.role). Fall back to None; the engine
                // substitutes the function ARN when unset.
                let role = esm_function_name(&m.function_arn)
                    .and_then(|name| functions.get(name)?.latest.clone())
                    .map(|f| f.role.read().clone())
                    .filter(|role| !role.is_empty());
                out.push(crate::models::EsmMappingEntry {
                    account: *account,
                    region: region.clone(),
                    mapping: (**m).clone(),
                    role,
                });
            }
        }
        out
    }

    /// Engine hook: run one invocation of `function_name` with an event
    /// payload (no request-shaping — ESM delivery is synchronous and
    /// unversioned, like moto's `func.invoke`).
    pub fn invoke_engine_event(
        &self,
        account: u64,
        region: &str,
        function_name: &str,
        event: &Value,
    ) -> crate::models::EngineInvokeResult {
        let state = self.state_for(account, region);
        let event_str = event.to_string();
        let req = AwsRequest {
            service: "lambda".to_string(),
            operation: "Invoke".to_string(),
            account,
            region: region.to_string(),
            params: json!({"FunctionName": function_name}),
            body: bytes::Bytes::from(event_str),
            method: "POST".into(),
            path: format!("/2015-03-31/functions/{function_name}/invocations"),
            query_string: String::new(),
            headers: HashMap::new(),
        };
        let func = match resolve_fn(&state, &req, function_name) {
            Ok(f) => f,
            Err(resp) => {
                return crate::models::EngineInvokeResult {
                    function_error: Some("ResourceNotFoundException".to_string()),
                    payload: resp.body,
                };
            }
        };
        match Self::execute(&state, &req, &func) {
            Ok(r) => crate::models::EngineInvokeResult {
                function_error: r.function_error,
                payload: r.payload,
            },
            Err(resp) => crate::models::EngineInvokeResult {
                function_error: Some("Unhandled".to_string()),
                payload: resp.body,
            },
        }
    }

    /// Find a function URL config by its url-id (the first host label of
    /// `https://{url_id}.lambda-url.{region}.on.aws/`). Returns the owning
    /// (account, region) and the stored config JSON. Scans every state so a
    /// URL request without credentials resolves like AWS does (URLs live on
    /// their own domain, outside any account context).
    pub fn find_url_config(&self, url_id: &str) -> Option<(u64, String, Value)> {
        let prefix = format!("https://{url_id}.");
        let states = self.state.read();
        for ((account, region), st) in states.iter() {
            for config in st.url_configs.read().values() {
                match config.get("FunctionUrl").and_then(Value::as_str) {
                    Some(url) if url.starts_with(&prefix) => {
                        return Some((*account, region.clone(), config.clone()));
                    }
                    _ => continue,
                }
            }
        }
        None
    }

    // ---------------------------------------------------------------
    // Tags
    // ---------------------------------------------------------------

    /// moto's `_get_resource_by_arn` (awslambda/models.py:2447-2462): a
    /// tag-call ARN whose second-to-last member is `event-source-mapping`
    /// names a stored mapping by uuid — resolve it in the ESM store, where
    /// the function resolver would misread the uuid as a function name and
    /// 404 "Function not found" (this 404 aborts the terraform provider's
    /// drift refresh, which ListTags-es a mapping mid-apply). Missing uuid
    /// → moto's RESTError 404. `Ok(None)` = the ARN is not a mapping; the
    /// caller falls through to the function path.
    fn tag_esm(
        state: &LambdaState,
        arn: &str,
    ) -> Result<Option<Arc<crate::models::EventSourceMapping>>, AwsResponse> {
        // moto keys the family off the ARN's second-to-last member; the
        // twin's substring check answers the same for every constructible
        // ARN (uuid tails only), but the segment check keeps the parity
        // exact for multi-segment tails too.
        let segments: Vec<&str> = arn.split(':').collect();
        if segments.len() < 2 || segments[segments.len() - 2] != "event-source-mapping" {
            return Ok(None);
        }
        let uuid = segments[segments.len() - 1];
        state
            .event_source_mappings
            .read()
            .get(uuid)
            .cloned()
            .map(Some)
            .ok_or_else(|| {
                AwsResponse::error(
                    404,
                    "ResourceNotFoundException",
                    &format!("Event source mapping {uuid} not found."),
                )
            })
    }

    fn list_tags(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let arn = req.tags_arn();
        match Self::tag_esm(state, &arn) {
            Err(resp) => return resp,
            Ok(Some(em)) => {
                let tags = em
                    .tags
                    .read()
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                    .collect::<Map<_, _>>();
                return AwsResponse::json(200, json!({ "Tags": tags }));
            }
            Ok(None) => {}
        }
        let func = match resolve_fn(state, req, &arn) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let tags = func
            .tags
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), Value::String(v.clone())))
            .collect::<Map<_, _>>();
        AwsResponse::json(200, json!({ "Tags": tags }))
    }

    fn tag_resource(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let arn = req.tags_arn();
        match Self::tag_esm(state, &arn) {
            Err(resp) => return resp,
            Ok(Some(em)) => {
                if let Some(tags) = req.params.get("Tags").and_then(Value::as_object) {
                    let mut map = em.tags.write();
                    for (k, v) in tags {
                        map.insert(k.clone(), v.as_str().unwrap_or("").to_string());
                    }
                }
                return AwsResponse::empty(204);
            }
            Ok(None) => {}
        }
        let func = match resolve_fn(state, req, &arn) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        if let Some(tags) = req.params.get("Tags").and_then(Value::as_object) {
            let mut map = func.tags.write();
            for (k, v) in tags {
                map.insert(k.clone(), v.as_str().unwrap_or("").to_string());
            }
        }
        AwsResponse::empty(204)
    }

    fn untag_resource(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let arn = req.tags_arn();
        match Self::tag_esm(state, &arn) {
            Err(resp) => return resp,
            Ok(Some(em)) => {
                let keys = req.query_list("tagKeys");
                em.tags.write().retain(|k, _| !keys.contains(k));
                return AwsResponse::empty(204);
            }
            Ok(None) => {}
        }
        let func = match resolve_fn(state, req, &arn) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let keys = req.query_list("tagKeys");
        func.tags.write().retain(|k, _| !keys.contains(k));
        AwsResponse::empty(204)
    }

    // ---------------------------------------------------------------
    // Layers
    // ---------------------------------------------------------------

    fn layer_version_dict(v: &crate::models::LayerVersion) -> Value {
        let mut out = json!({
            "Content": {
                "Location": "s3://",
                "CodeSha256": v.code_sha256,
                "CodeSize": v.content_size,
            },
            "Version": v.version,
            "LayerArn": v.layer_arn,
            "LayerVersionArn": format!("{}:{}", v.layer_arn, v.version),
            "CreatedDate": v.created,
            "LicenseInfo": v.license_info,
        });
        if !v.description.is_empty() {
            out["Description"] = json!(v.description);
        }
        if !v.compatible_architectures.is_empty() {
            out["CompatibleArchitectures"] = json!(v.compatible_architectures);
        }
        if !v.compatible_runtimes.is_empty() {
            out["CompatibleRuntimes"] = json!(v.compatible_runtimes);
        }
        out
    }

    fn publish_layer_version(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let layer_name = req.path_fn_uuid(); // /layers/{name}/versions
        let zip = decode_zip(req.params.get("Content").and_then(|c| c.get("ZipFile")));
        if zip.is_empty() {
            return AwsResponse::error(400, "InvalidParameterValueException", "Missing Content");
        }
        let mut layers = state.layers.write();
        let layer = layers
            .entry(layer_name.clone())
            .or_insert_with(|| crate::models::Layer {
                layer_arn: format!(
                    "arn:aws:lambda:{}:{}:layer:{}",
                    req.region, req.account, layer_name
                ),
                layer_name: layer_name.clone(),
                latest_version: 0,
                versions: Vec::new(),
            });
        let new_version = layer.latest_version + 1;
        let v = Arc::new(crate::models::LayerVersion {
            layer_arn: layer.layer_arn.clone(),
            layer_name: layer_name.clone(),
            version: new_version,
            description: req.param_str("Description").unwrap_or_default(),
            created: layer_date_now(),
            content_size: zip.len() as u64,
            code_sha256: sha_b64(&zip),
            compatible_runtimes: str_list(req.params.get("CompatibleRuntimes")),
            compatible_architectures: str_list(req.params.get("CompatibleArchitectures")),
            license_info: req.param_str("LicenseInfo").unwrap_or_default(),
            code_zip: zip,
            policy: Arc::new(crate::models::FunctionPolicy::new()),
        });
        layer.latest_version = new_version;
        layer.versions.push(Arc::clone(&v));
        AwsResponse::json(201, Self::layer_version_dict(&v))
    }

    fn get_layer_version(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let layer_name = req.path_fn_uuid();
        let version = req.path_layer_version().unwrap_or_default();
        if version == 0 {
            return not_found_layer_version();
        }
        let found = {
            let layers = state.layers.read();
            layers.get(&layer_name).and_then(|l| {
                l.versions
                    .iter()
                    .find(|v| i64::from(v.version) == version)
                    .cloned()
            })
        };
        match found {
            Some(v) => AwsResponse::json(200, Self::layer_version_dict(&v)),
            // moto's UnknownLayerException constant (models.py:1881,
            // 1901-1907): the missing layer AND the wrong version answer
            // the same fixed wording (measured 2026-11-12 — the twin
            // carried structural messages).
            None => AwsResponse::error(404, "ResourceNotFoundException", "Cannot find layer"),
        }
    }

    fn get_layer_version_by_arn(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let arn = req.query_param("Arn").unwrap_or_default();
        match state.layers_versions_by_arn(&arn) {
            Some(v) => AwsResponse::json(200, Self::layer_version_dict(&v)),
            None => AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("Layer version not found: {arn}"),
            ),
        }
    }

    fn delete_layer_version(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let layer_name = req.path_fn_uuid();
        let version = req.path_layer_version().unwrap_or_default();
        let mut layers = state.layers.write();
        let Some(layer) = layers.get_mut(&layer_name) else {
            // moto _find_layer_by_name_or_arn (models.py:1879-1884): the
            // missing layer rides the UnknownLayerException constant.
            return AwsResponse::error(404, "ResourceNotFoundException", "Cannot find layer");
        };
        layer.versions.retain(|v| i64::from(v.version) != version);
        AwsResponse::empty(204)
    }

    fn list_layer_versions(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let layer_name = req.path_fn_uuid();
        let layers = state.layers.read();
        let items: Vec<Value> = layers
            .get(&layer_name)
            .map(|l| {
                l.versions
                    .iter()
                    .map(|v| Self::layer_version_dict(v))
                    .collect()
            })
            .unwrap_or_default();
        AwsResponse::json(200, json!({ "LayerVersions": items }))
    }

    fn list_layers(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        // GET /2018-10-31/layers?find=LayerVersion&Arn=... is
        // GetLayerVersionByArn sharing the same path as ListLayers.
        if req.query_param("find").as_deref() == Some("LayerVersion") {
            return self.get_layer_version_by_arn(state, req);
        }
        let layers = state.layers.read();
        let mut items: Vec<Value> = layers
            .values()
            .filter_map(|l| {
                l.versions.last().map(|latest| {
                    json!({
                        "LayerName": l.layer_name,
                        "LayerArn": l.layer_arn,
                        "LatestMatchingVersion": Self::layer_version_dict(latest),
                    })
                })
            })
            .filter(|item| {
                // CompatibleRuntime query filter
                req.query_param("CompatibleRuntime")
                    .map(|cr| {
                        item["LatestMatchingVersion"]["CompatibleRuntimes"]
                            .as_array()
                            .map(|a| a.iter().any(|r| r.as_str() == Some(cr.as_str())))
                            .unwrap_or(false)
                    })
                    .unwrap_or(true)
            })
            .collect();
        items.sort_by_key(|item| item["LayerName"].as_str().unwrap_or("").to_string());
        AwsResponse::json(200, json!({ "Layers": items }))
    }

    // ---------------------------------------------------------------
    // Layer version permissions
    // ---------------------------------------------------------------

    fn layer_version_of(&self, _state: &LambdaState, req: &AwsRequest) -> Option<(String, i64)> {
        let layer_name = req.path_fn_uuid();
        let version = req.path_layer_version()?;
        Some((layer_name, version))
    }

    fn add_layer_version_permission(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let Some((layer_name, version)) = self.layer_version_of(state, req) else {
            return not_found_layer_version();
        };
        let exists = state
            .layers
            .read()
            .get(&layer_name)
            .map(|l| l.versions.iter().any(|v| i64::from(v.version) == version))
            .unwrap_or(false);
        if !exists {
            return AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("Layer version {layer_name}:{version} not found"),
            );
        }
        let region = &req.region;
        let account = req.account;
        let sid = req
            .param_str("StatementId")
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let statement = json!({
            "Sid": sid,
            "Effect": "Allow",
            "Principal": req.param_str("Principal").unwrap_or_else(|| "*".to_string()),
            "Action": req.param_str("Action").unwrap_or_else(|| "lambda:GetLayerVersion".to_string()),
            "Resource": format!("arn:aws:lambda:{region}:{account}:layer:{layer_name}:{version}"),
        });
        let mut permissions = state.layer_permissions.write();
        let entry = permissions
            .entry((layer_name.clone(), version))
            .or_default();
        entry.insert(sid, statement.clone());
        let policy = json!({
            "Version": "2012-10-17",
            "Id": "default",
            "Statement": entry.values().cloned().collect::<Vec<_>>(),
        });
        AwsResponse::json(
            201,
            json!({
                "Statement": serde_json::to_string(&statement).unwrap_or_default(),
                "RevisionId": uuid::Uuid::new_v4().to_string(),
                "Policy": serde_json::to_string(&policy).unwrap_or_default(),
            }),
        )
    }

    fn get_layer_version_policy(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let Some((layer_name, version)) = self.layer_version_of(state, req) else {
            return not_found_layer_version();
        };
        let permissions = state.layer_permissions.read();
        match permissions.get(&(layer_name.clone(), version)) {
            Some(entry) if !entry.is_empty() => {
                let policy = json!({
                    "Version": "2012-10-17",
                    "Id": "default",
                    "Statement": entry.values().cloned().collect::<Vec<_>>(),
                });
                AwsResponse::json(200, json!({
                    "Policy": serde_json::to_string(&policy).unwrap_or_default(),
                    "RevisionId": uuid::Uuid::new_v4().to_string(),
                }))
            }
            _ => AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!(
                    "The resource you requested does not exist: layer version {layer_name}:{version} has no policy"
                ),
            ),
        }
    }

    fn remove_layer_version_permission(
        &self,
        state: &LambdaState,
        req: &AwsRequest,
    ) -> AwsResponse {
        let Some((layer_name, version)) = self.layer_version_of(state, req) else {
            return not_found_layer_version();
        };
        let sid = req.path_statement_id();
        let mut permissions = state.layer_permissions.write();
        let Some(entry) = permissions.get_mut(&(layer_name.clone(), version)) else {
            return AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("Unknown statement: {sid}"),
            );
        };
        if entry.remove(&sid).is_none() {
            return AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("Unknown statement: {sid}"),
            );
        }
        if entry.is_empty() {
            permissions.remove(&(layer_name, version));
        }
        AwsResponse::empty(204)
    }

    // ---------------------------------------------------------------
    // Function URL configs
    // ---------------------------------------------------------------

    fn function_url_response(v: &Value) -> Value {
        v.clone()
    }

    fn function_url_config(
        &self,
        state: &LambdaState,
        req: &AwsRequest,
        verb: UrlVerb,
    ) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        match verb {
            UrlVerb::Create => {
                let mut urls = state.url_configs.write();
                if urls.contains_key(&func.function_name) {
                    return AwsResponse::error(
                        409,
                        "ResourceConflictException",
                        &format!(
                            "Failed to create function url config for the function {}. \
                             Error: FunctionUrlConfig exists for this Lambda function",
                            func.function_name
                        ),
                    );
                }
                let url_id = uuid::Uuid::new_v4().simple().to_string();
                let url_id = &url_id[..12];
                let now = url_date_now();
                let config = json!({
                    "FunctionUrl": format!("https://{url_id}.lambda-url.{}.on.aws/", req.region),
                    "FunctionArn": func.function_arn,
                    "AuthType": req.param_str("AuthType").unwrap_or_else(|| "NONE".to_string()),
                    "Cors": req.params.get("Cors").cloned().unwrap_or_else(|| json!({})),
                    "CreationTime": now,
                    "LastModifiedTime": now,
                    "InvokeMode": req.param_str("InvokeMode").unwrap_or_else(|| "BUFFERED".to_string()),
                });
                urls.insert(func.function_name.clone(), config.clone());
                AwsResponse::json(201, Self::function_url_response(&config))
            }
            UrlVerb::Get => match state.url_configs.read().get(&func.function_name).cloned() {
                Some(config) => AwsResponse::json(200, Self::function_url_response(&config)),
                None => AwsResponse::error(
                    404,
                    "ResourceNotFoundException",
                    &format!(
                        "The function url config for function {} does not exist",
                        func.function_name
                    ),
                ),
            },
            UrlVerb::Update => {
                let mut urls = state.url_configs.write();
                match urls.get_mut(&func.function_name) {
                    Some(config) => {
                        if let Some(a) = req.param_str("AuthType") {
                            config["AuthType"] = json!(a);
                        }
                        if let Some(cors) = req.params.get("Cors") {
                            config["Cors"] = cors.clone();
                        }
                        if let Some(mode) = req.param_str("InvokeMode") {
                            config["InvokeMode"] = json!(mode);
                        }
                        config["LastModifiedTime"] = json!(url_date_now());
                        AwsResponse::json(200, Self::function_url_response(config))
                    }
                    None => AwsResponse::error(
                        404,
                        "ResourceNotFoundException",
                        &format!(
                            "The function url config for function {} does not exist",
                            func.function_name
                        ),
                    ),
                }
            }
            UrlVerb::Delete => {
                let mut urls = state.url_configs.write();
                if urls.remove(&func.function_name).is_none() {
                    return AwsResponse::error(
                        404,
                        "ResourceNotFoundException",
                        &format!(
                            "The function url config for function {} does not exist",
                            func.function_name
                        ),
                    );
                }
                AwsResponse::empty(204)
            }
        }
    }

    fn list_function_url_configs(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let configs = state
            .url_configs
            .read()
            .get(&func.function_name)
            .map(|c| vec![c.clone()])
            .unwrap_or_default();
        AwsResponse::json(200, json!({ "FunctionUrlConfigs": configs }))
    }

    // ---------------------------------------------------------------
    // Provisioned concurrency
    // ---------------------------------------------------------------

    fn put_provisioned_concurrency(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let qualifier = req
            .query_param("Qualifier")
            .unwrap_or_else(|| "$LATEST".to_string());
        let count = req
            .params
            .get("ProvisionedConcurrentExecutions")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let config = json!({
            "RequestedProvisionedConcurrentExecutions": count,
            "AvailableProvisionedConcurrentExecutions": count,
            "AllocatedProvisionedConcurrentExecutions": count,
            "Status": "READY",
            "LastModified": utc_date_now(),
            "FunctionArn": func.function_arn,
        });
        state
            .provisioned
            .write()
            .insert((func.function_name.clone(), qualifier), config);
        let requested = json!({
            "FunctionArn": func.function_arn,
            "RequestedProvisionedConcurrentExecutions": count,
            "ProvisionedConcurrentExecutions": count,
            "TargetProvisionedConcurrentExecutions": count,
            "State": "Ready",
            "LastModified": utc_date_now(),
        });
        AwsResponse::json(202, requested)
    }

    fn get_provisioned_concurrency(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        // GET with ?List=ALL is ListProvisionedConcurrencyConfigs (same path).
        if req.query_param("List").as_deref() == Some("ALL") {
            return self.list_provisioned_concurrency_configs(state, req);
        }
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let qualifier = req
            .query_param("Qualifier")
            .unwrap_or_else(|| "$LATEST".to_string());
        match state
            .provisioned
            .read()
            .get(&(func.function_name.clone(), qualifier.clone()))
            .cloned()
        {
            Some(config) => AwsResponse::json(200, config),
            None => AwsResponse::error(
                404,
                "ProvisionedConcurrencyConfigNotFoundException",
                &format!(
                    "There is no provisioned concurrency configuration for the given qualifier on function {name} with qualifier \"{qualifier}\"."
                ),
            ),
        }
    }

    fn delete_provisioned_concurrency(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let qualifier = req.query_param("Qualifier").unwrap_or_default();
        if state
            .provisioned
            .write()
            .remove(&(func.function_name.clone(), qualifier.clone()))
            .is_none()
        {
            return AwsResponse::error(
                404,
                "ProvisionedConcurrencyConfigNotFoundException",
                &format!("There is no provisioned concurrency config for {name}:{qualifier}"),
            );
        }
        AwsResponse::empty(204)
    }

    fn list_provisioned_concurrency_configs(
        &self,
        state: &LambdaState,
        req: &AwsRequest,
    ) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let configs: Vec<Value> = state
            .provisioned
            .read()
            .iter()
            .filter(|(fn_key, _)| fn_key.0.as_str() == func.function_name)
            .map(|(_, v)| v.clone())
            .collect();
        AwsResponse::json(200, json!({ "ProvisionedConcurrencyConfigs": configs }))
    }

    // ---------------------------------------------------------------
    // Event invoke config
    // ---------------------------------------------------------------

    fn put_event_invoke_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let mut config = serde_json::Map::new();
        for key in [
            "MaximumRetryAttempts",
            "MaximumEventAgeInSeconds",
            "DestinationConfig",
        ] {
            if let Some(v) = req.params.get(key) {
                config.insert(key.to_string(), v.clone());
            }
        }
        if let Some(mra) = config.get("MaximumRetryAttempts").and_then(Value::as_i64) {
            if !(0..=2).contains(&mra) {
                return AwsResponse::error(
                    400,
                    "ValidationException",
                    &format!("MaximumRetryAttempts {mra} must be between 0 and 2"),
                );
            }
        }
        if let Some(age) = config
            .get("MaximumEventAgeInSeconds")
            .and_then(Value::as_i64)
        {
            if age > 21600 {
                return AwsResponse::error(
                    400,
                    "ValidationException",
                    &format!("MaximumEventAgeInSeconds {age} must be less than or equal to 21600"),
                );
            }
        }
        let stored: Value = config.into();
        *func.event_invoke_config.write() = Some(stored.clone());
        let mut body = json!({
            "FunctionArn": func.function_arn,
            "LastModified": *func.last_modified.read(),
        });
        if let Some(Value::Object(map)) = Some(stored) {
            for (k, v) in map {
                body[k.as_str()] = v;
            }
        }
        AwsResponse::json(200, body)
    }

    fn get_event_invoke_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let config_stored = func.event_invoke_config.read().clone();
        match config_stored {
            Some(config) => {
                let mut body = json!({
                    "FunctionArn": func.function_arn,
                    "LastModified": *func.last_modified.read(),
                });
                if let Value::Object(map) = config {
                    for (k, v) in map {
                        body[k.as_str()] = v;
                    }
                }
                AwsResponse::json(200, body)
            }
            None => AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!(
                    "The event invoke config for the function {} does not exist.",
                    func.function_arn
                ),
            ),
        }
    }

    fn delete_event_invoke_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        if func.event_invoke_config.read().is_none() {
            return AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!(
                    "The event invoke config for the function {} does not exist.",
                    func.function_arn
                ),
            );
        }
        *func.event_invoke_config.write() = None;
        AwsResponse::empty(204)
    }

    fn list_event_invoke_configs(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let configs = match func.event_invoke_config.read().clone() {
            Some(config) => {
                let mut body = json!({
                    "FunctionArn": func.function_arn,
                    "LastModified": *func.last_modified.read(),
                });
                if let Value::Object(map) = config {
                    for (k, v) in map {
                        body[k.as_str()] = v;
                    }
                }
                vec![body]
            }
            None => Vec::new(),
        };
        AwsResponse::json(200, json!({ "FunctionEventInvokeConfigs": configs }))
    }

    // ---------------------------------------------------------------
    // Function code signing config
    // ---------------------------------------------------------------

    fn put_function_code_signing_config(
        &self,
        state: &LambdaState,
        req: &AwsRequest,
    ) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let csc_arn = req.param_str("CodeSigningConfigArn").unwrap_or_default();
        *func.code_signing_config_arn.write() = Some(csc_arn.clone());
        AwsResponse::json(
            200,
            json!({"CodeSigningConfigArn": csc_arn, "FunctionName": func.function_name}),
        )
    }

    fn get_function_code_signing_config(
        &self,
        state: &LambdaState,
        req: &AwsRequest,
    ) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let csc_arn_opt = func.code_signing_config_arn.read().clone();
        match csc_arn_opt {
            Some(arn) => AwsResponse::json(
                200,
                json!({"CodeSigningConfigArn": arn, "FunctionName": func.function_name}),
            ),
            // moto answers 200 with ONLY {FunctionName} when the function
            // has no code-signing config at all (no CodeSigningConfigArn
            // member — live-probed) — the twin's ResourceNotFoundException
            // aborted the rest_api drift apply (lambda describe).
            None => AwsResponse::json(200, json!({"FunctionName": func.function_name})),
        }
    }

    fn delete_function_code_signing_config(
        &self,
        state: &LambdaState,
        req: &AwsRequest,
    ) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        *func.code_signing_config_arn.write() = None;
        AwsResponse::empty(204)
    }

    // ---------------------------------------------------------------
    // Recursion / scaling / runtime management
    // ---------------------------------------------------------------

    fn get_function_recursion_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        AwsResponse::json(200, json!({"RecursiveLoop": *func.recursion_config.read()}))
    }

    fn put_function_recursion_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let allowed = ["Allow", "Terminate"];
        let value = req
            .param_str("RecursiveLoop")
            .unwrap_or_else(|| "Terminate".to_string());
        if !allowed.contains(&value.as_str()) {
            return AwsResponse::error(
                400,
                "InvalidParameterValueException",
                &format!("Invalid value for RecursiveLoop: {value}. Must be Allow or Terminate."),
            );
        }
        *func.recursion_config.write() = value.clone();
        AwsResponse::json(200, json!({"RecursiveLoop": value}))
    }

    fn get_function_scaling_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let qualifier = req
            .query_param("Qualifier")
            .unwrap_or_else(|| "$LATEST".to_string());
        let config = func
            .scaling_configs
            .read()
            .get(&qualifier)
            .cloned()
            .unwrap_or_else(|| json!({}));
        AwsResponse::json(
            200,
            json!({
                "FunctionArn": func.function_arn,
                "AppliedFunctionScalingConfig": config.clone(),
                "RequestedFunctionScalingConfig": config,
            }),
        )
    }

    fn put_function_scaling_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let qualifier = req
            .query_param("Qualifier")
            .unwrap_or_else(|| "$LATEST".to_string());
        let config = req
            .params
            .get("FunctionScalingConfig")
            .cloned()
            .unwrap_or_else(|| json!({}));
        func.scaling_configs
            .write()
            .insert(qualifier, config.clone());
        AwsResponse::json(
            200,
            json!({
                "FunctionArn": func.function_arn,
                "FunctionState": "Active",
                "RequestedFunctionScalingConfig": config,
            }),
        )
    }

    fn get_runtime_management_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let config = func
            .runtime_mgmt_config
            .read()
            .clone()
            .unwrap_or_else(|| json!({"UpdateRuntimeOn": "Auto"}));
        let mut body = config.clone();
        if body.get("UpdateRuntimeOn").is_none() {
            body["UpdateRuntimeOn"] = json!("Auto");
        }
        body["FunctionArn"] = json!(func.function_arn);
        AwsResponse::json(200, body)
    }

    fn put_runtime_management_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let name = req.path_fn_name();
        let func = match resolve_fn(state, req, &name) {
            Ok(f) => f,
            Err(resp) => return resp,
        };
        let update_on = req
            .param_str("UpdateRuntimeOn")
            .unwrap_or_else(|| "Auto".to_string());
        let mut config = json!({"UpdateRuntimeOn": update_on});
        if config["UpdateRuntimeOn"] == json!("Manual") {
            if let Some(arn) = req.param_str("RuntimeVersionArn") {
                config["RuntimeVersionArn"] = json!(arn);
            }
        }
        *func.runtime_mgmt_config.write() = Some(config.clone());
        config["FunctionArn"] = json!(func.function_arn);
        AwsResponse::json(200, config)
    }

    // ---------------------------------------------------------------
    // Account settings & durable executions
    // ---------------------------------------------------------------

    fn get_account_settings(&self, state: &LambdaState) -> AwsResponse {
        let funcs = state.functions.read();
        let mut total_code = 0u64;
        let mut total_reserved = 0i64;
        let mut count = 0u64;
        for entry in funcs.values() {
            if let Some(f) = entry.latest.as_ref() {
                count += 1;
                total_code += *f.code_size.read();
                if let Some(rc) = *f.reserved_concurrency.read() {
                    total_reserved += rc;
                }
            }
        }
        AwsResponse::json(
            200,
            json!({
                "AccountLimit": {
                    "TotalCodeSize": 80 * 1024 * 1024 * 1024u64,
                    "CodeSizeUnzipped": 250 * 1024 * 1024u64,
                    "CodeSizeZipped": 50 * 1024 * 1024u64,
                    "ConcurrentExecutions": 1000u64,
                    "UnreservedConcurrentExecutions": 1000u64.saturating_sub(total_reserved.max(0) as u64),
                },
                "AccountUsage": {
                    "TotalCodeSize": total_code,
                    "FunctionCount": count,
                }
            }),
        )
    }

    fn list_durable_executions(&self) -> AwsResponse {
        AwsResponse::json(200, json!({ "DurableExecutions": [] }))
    }

    // ---------------------------------------------------------------
    // Code signing configs (2020-04-22)
    // ---------------------------------------------------------------

    fn csc_dict(c: &crate::models::CodeSigningConfig) -> Value {
        let mut v = json!({
            "CodeSigningConfigArn": c.arn,
            "CodeSigningPolicies": c.policies.clone().unwrap_or_else(|| {
                json!({"UntrustedArtifactOnDeployment": "Warn"})
            }),
            "AllowedPublishers": c.allowed_publishers.clone(),
            "Description": c.description,
            "LastModified": c.last_modified,
        });
        if v["Description"] == json!("") {
            v["Description"] = Value::Null;
        }
        v
    }

    fn create_code_signing_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let Some(allowed_publishers) = req.params.get("AllowedPublishers").cloned() else {
            return AwsResponse::error(
                400,
                "InvalidParameterValueException",
                "Missing AllowedPublishers",
            );
        };
        let arn = format!(
            "arn:aws:lambda:{}:{}:code-signing-config:csc-{}",
            req.region,
            req.account,
            uuid::Uuid::new_v4().simple(),
        );
        let csc = Arc::new(crate::models::CodeSigningConfig {
            arn: arn.clone(),
            description: req.param_str("Description").unwrap_or_default(),
            allowed_publishers,
            policies: req.params.get("CodeSigningPolicies").cloned(),
            last_modified: layer_date_now(),
        });
        state
            .code_signing_configs
            .write()
            .insert(arn, Arc::clone(&csc));
        AwsResponse::json(201, json!({ "CodeSigningConfig": Self::csc_dict(&csc) }))
    }

    fn get_code_signing_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let arn = req.path_code_signing_arn();
        match state.code_signing_configs.read().get(&arn).cloned() {
            Some(csc) => {
                AwsResponse::json(200, json!({ "CodeSigningConfig": Self::csc_dict(&csc) }))
            }
            None => AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("The code signing configuration {arn} does not exist."),
            ),
        }
    }

    fn update_code_signing_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let arn = req.path_code_signing_arn();
        let existing = state.code_signing_configs.read().get(&arn).cloned();
        let Some(csc) = existing else {
            return AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("The code signing configuration {arn} does not exist."),
            );
        };
        let mut updated = crate::models::CodeSigningConfig {
            arn: csc.arn.clone(),
            description: csc.description.clone(),
            allowed_publishers: csc.allowed_publishers.clone(),
            policies: csc.policies.clone(),
            last_modified: csc.last_modified.clone(),
        };
        if let Some(desc) = req.param_str("Description") {
            updated.description = desc;
        }
        if let Some(ap) = req.params.get("AllowedPublishers").cloned() {
            updated.allowed_publishers = ap;
        }
        let code_signing_config = Arc::new(updated);
        state
            .code_signing_configs
            .write()
            .insert(arn, Arc::clone(&code_signing_config));
        AwsResponse::json(
            200,
            json!({ "CodeSigningConfig": Self::csc_dict(&code_signing_config) }),
        )
    }

    fn delete_code_signing_config(&self, state: &LambdaState, req: &AwsRequest) -> AwsResponse {
        let arn = req.path_code_signing_arn();
        if state.code_signing_configs.write().remove(&arn).is_none() {
            return AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("The code signing configuration {arn} does not exist."),
            );
        }
        AwsResponse::empty(204)
    }

    fn list_code_signing_configs(&self, state: &LambdaState) -> AwsResponse {
        let configs: Vec<Value> = state
            .code_signing_configs
            .read()
            .values()
            .map(|c| Self::csc_dict(c))
            .collect();
        AwsResponse::json(200, json!({ "CodeSigningConfigs": configs }))
    }

    fn list_functions_by_code_signing_config(
        &self,
        state: &LambdaState,
        req: &AwsRequest,
    ) -> AwsResponse {
        let arn = req.path_code_signing_arn();
        if !state.code_signing_configs.read().contains_key(&arn) {
            return AwsResponse::error(
                404,
                "ResourceNotFoundException",
                &format!("The code signing configuration {arn} does not exist."),
            );
        }
        let arns: Vec<Value> = state
            .functions
            .read()
            .values()
            .filter_map(|e| e.latest.as_ref())
            .filter(|f| f.code_signing_config_arn.read().as_deref() == Some(arn.as_str()))
            .map(|f| json!(format!("{}:$LATEST", f.function_arn)))
            .collect();
        AwsResponse::json(200, json!({ "FunctionArns": arns }))
    }
}

enum UrlVerb {
    Create,
    Get,
    Update,
    Delete,
}

// ----------------------------------------------------------------------
// Helpers
// ----------------------------------------------------------------------

/// Epoch seconds as the ESM LastModified mirror of the Python store.
fn epoch_now() -> f64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// The ESM event source a `CreateEventSourceMapping` / stored
/// `EventSourceArn` names, mirroring moto's `EventSourceMapping.
/// event_source_arn` setter: exactly three ARN families attach, with the
/// `.fifo` SQS artifacts in their own sub-family because the batch-size
/// table gives them their own max.
#[derive(Debug, Clone, PartialEq)]
enum EsmSource {
    Kinesis { stream_name: String },
    DynamoDb { table_name: String },
    Sqs,
    SqsFifo,
}

/// Parse an EventSourceArn into its [`EsmSource`] (never an error — the
/// caller 404s an unclassifiable ARN with `ResourceNotFoundException
/// "Invalid EventSourceArn"`, moto's `create_event_source_mapping` family
/// gate).
fn esm_source(event_source_arn: &str) -> Option<EsmSource> {
    let parts: Vec<&str> = event_source_arn.split(':').collect();
    if parts.len() < 6 || parts[0] != "arn" {
        return None;
    }
    match parts[2] {
        "kinesis" => Some(EsmSource::Kinesis {
            stream_name: parts[5].strip_prefix("stream/")?.to_string(),
        }),
        // arn:aws:dynamodb:{region}:{account}:table/{name}[/stream/{label}]
        // — the stream-suffix parse mirrors the engine's classify_arn: the
        // table family attaches whether or not a stream label rides the
        // ARN (a missing label just leaves the TRIM default).
        "dynamodb" => Some(EsmSource::DynamoDb {
            table_name: parts[5]
                .strip_prefix("table/")?
                .split("/stream/")
                .next()?
                .to_string(),
        }),
        "sqs" if event_source_arn.ends_with(".fifo") => Some(EsmSource::SqsFifo),
        "sqs" => Some(EsmSource::Sqs),
        _ => None,
    }
}

impl EsmSource {
    /// (family name, default BatchSize, wire max) per moto's
    /// `awslambda/models.py batch_size_service_map` +
    /// `batch_size_max_map`: the stream-ish sources default 100 and cap at
    /// 10000, plain SQS defaults 10 capping at 10000, and the FIFO sub-
    /// family caps at 10 (its own batch semantics carry one group at a
    /// time).
    fn batch_rules(&self) -> (&'static str, u64, u64) {
        match self {
            Self::Kinesis { .. } => ("kinesis", 100, 10_000),
            Self::DynamoDb { .. } => ("dynamodb", 100, 10_000),
            Self::Sqs => ("sqs", 10, 10_000),
            Self::SqsFifo => ("sqs-fifo", 10, 10),
        }
    }

    /// Starting-position default: stream sources default TRIM_HORIZON,
    /// SQS sources start with none (moto `EventSourceMapping`).
    fn is_sqs(&self) -> bool {
        !matches!(self, Self::Kinesis { .. } | Self::DynamoDb { .. })
    }
}

/// `arn:aws:lambda:{region}:{account}:event-source-mapping:{uuid}` — moto's
/// `EventSourceMapping.arn` (computed off the owning function's scope).
fn esm_mapping_arn(function_arn: &str, uuid: &str) -> String {
    let parts: Vec<&str> = function_arn.split(':').collect();
    if parts.len() >= 5 && parts[0] == "arn" && parts[2] == "lambda" {
        format!(
            "arn:aws:lambda:{}:{}:event-source-mapping:{}",
            parts[3], parts[4], uuid
        )
    } else {
        format!("arn:aws:lambda:::event-source-mapping:{uuid}")
    }
}

/// Base function name of a mapping's FunctionArn (the ARN's `:function:`
/// record; qualifier dropped — ESM delivery invokes unversioned).
fn esm_function_name(function_arn: &str) -> Option<&str> {
    function_arn
        .split(":function:")
        .nth(1)?
        .split(':')
        .next()
        .filter(|s| !s.is_empty())
}

/// Last `max` BYTES of `s`, snapped forward to a UTF-8 char boundary so the
/// tail never ends in a partial multi-byte code point.
fn tail_utf8(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut start = s.len() - max;
    while !s.is_char_boundary(start) {
        start += 1;
    }
    &s[start..]
}

fn decode_zip(v: Option<&Value>) -> Vec<u8> {
    match v {
        Some(Value::String(s)) => decode_b64(s),
        _ => Vec::new(),
    }
}

/// Resolve a deployment package: keep an inline (ZipFile) package as-is and
/// otherwise read the object content from the S3 crate's store for the
/// request's (account, region, S3Bucket, S3Key). Mirrors moto: a missing
/// bucket fails the operation as InvalidParameterValueException; a missing
/// key in an existing bucket yields empty code.
fn resolve_code_source(
    req: &AwsRequest,
    zip: Vec<u8>,
    s3_bucket: Option<&Value>,
    s3_key: Option<&Value>,
) -> Result<Vec<u8>, AwsResponse> {
    if !zip.is_empty() {
        return Ok(zip);
    }
    let (Some(bucket), Some(key)) = (
        s3_bucket.and_then(Value::as_str),
        s3_key.and_then(Value::as_str),
    ) else {
        return Ok(zip);
    };
    if bucket.is_empty() || key.is_empty() {
        return Ok(Vec::new());
    }
    if !s3::bridge::bucket_exists(req.account, &req.region, bucket) {
        return Err(AwsResponse::error(
            400,
            "InvalidParameterValueException",
            "Error occurred while GetObject. S3 Error Code: NoSuchBucket. S3 Error Message: The specified bucket does not exist",
        ));
    }
    Ok(s3::bridge::get_object_body(req.account, &req.region, bucket, key).unwrap_or_default())
}

fn decode_b64(s: &str) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(s.trim())
        .unwrap_or_else(|_| s.as_bytes().to_vec())
}

fn sha_b64(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    base64::engine::general_purpose::STANDARD.encode(digest)
}

fn str_list(v: Option<&Value>) -> Vec<String> {
    v.and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(String::from)
                .collect()
        })
        .unwrap_or_default()
}

/// Resolve a function by name/ARN with an optional qualifier from the query
/// string; 404 on miss.
fn uuid_of_path(req: &AwsRequest) -> String {
    req.path_fn_uuid()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn make_req(method: &str, params: Value, path: &str) -> AwsRequest {
        make_req_acct(123456789012, method, params, path)
    }

    /// make_req with a pinned account — the role-gate pins register their
    /// IAM state under a unique per-test account so the process-global
    /// bridge's clobbering does not chase them across tests.
    fn make_req_acct(account: u64, method: &str, params: Value, path: &str) -> AwsRequest {
        AwsRequest {
            service: "lambda".to_string(),
            operation: String::new(),
            account,
            region: "us-east-1".to_string(),
            params,
            body: Bytes::new(),
            method: method.to_string(),
            path: path.to_string(),
            query_string: String::new(),
            headers: std::collections::HashMap::new(),
        }
    }

    fn make_s3_req(req: s3::AwsRequest) -> s3::AwsResponse {
        s3::DefaultS3Handler::new().handle(req)
    }

    #[test]
    fn test_create_function_from_s3_source() {
        // Store a package in S3, then create a function whose code points at
        // it (S3Bucket + S3Key) — the body is read via s3::bridge.
        let s3_resp = make_s3_req(s3::AwsRequest {
            service: "s3".to_string(),
            operation: "CreateBucket".to_string(),
            account: 123456789012,
            region: "us-east-1".to_string(),
            bucket: Some("lam-bridge-bkt".to_string()),
            key: None,
            query_params: std::collections::HashMap::new(),
            headers: std::collections::HashMap::new(),
            method: "PUT".to_string(),
            body: Bytes::new(),
            params: serde_json::Value::Null,
        });
        assert_eq!(s3_resp.status, 200, "bucket create failed");

        let handler = LambdaHandler::new();
        let resp = handler.handle(make_req(
            "POST",
            json!({
                "FunctionName": "s3-src-fn",
                "Runtime": "python3.12",
                "Handler": "lambda_function.handler",
                "Code": {
                    "S3Bucket": "lam-bridge-bkt",
                    "S3Key": "missing-with-bucket-is-ok.zip",
                }
            }),
            "/2015-03-31/functions",
        ));
        assert_eq!(resp.status, 201, "body: {}", resp.body);

        // Missing bucket is rejected like moto's GetObject failure.
        let resp = handler.handle(make_req(
            "POST",
            json!({
                "FunctionName": "s3-src-bad",
                "Runtime": "python3.12",
                "Handler": "lambda_function.handler",
                "Code": {"S3Bucket": "lam-no-such-bkt", "S3Key": "k.zip"}
            }),
            "/2015-03-31/functions",
        ));
        assert_eq!(resp.status, 400, "body: {}", resp.body);
        assert!(resp.body.contains("NoSuchBucket"), "body: {}", resp.body);
    }

    /// Register a role in the process-global IAM bridge for `account` so
    /// the create-path role gate can find it (moto resolves the Role ARN
    /// against its own IAM backend). Each pin passes its own account so
    /// the shared registry cannot bleed tests into each other.
    fn mint_role(account: u64, role_name: &str) -> String {
        let role = iam::models::Role::new(account, role_name.to_string(), "{}".to_string());
        let arn = role.arn.clone();
        let state = iam::models::IamState::default();
        state
            .roles
            .write()
            .insert(role_name.to_string(), Arc::new(role));
        iam::bridge::register_state(account, &state);
        arn
    }

    // ==== create-path role gate pins (moto LambdaBackend.put_function,
    // awslambda/models.py:1753-1772; 2026-11-10 differential runs) ====

    /// Valid-shape ARN the IAM bridge does not know → moto's
    /// InvalidParameterValueException wording (errors/exceptions.py).
    #[test]
    fn create_function_rejects_unknown_role_arn() {
        let acct = 778100000001u64;
        let handler = LambdaHandler::new();
        let resp = handler.handle(make_req_acct(
            acct,
            "POST",
            json!({"FunctionName": "gate-fn", "Runtime": "python3.12",
                   "Role": "arn:aws:iam::778100000001:role/no-such-role", "Code": {}}),
            "/2015-03-31/functions",
        ));
        assert_eq!(resp.status, 400, "body: {}", resp.body);
        assert!(
            resp.body
                .contains("\"__type\":\"InvalidParameterValueException\""),
            "body: {}",
            resp.body
        );
        assert!(
            resp.body
                .contains("The role defined for the function cannot be assumed by Lambda."),
            "body: {}",
            resp.body
        );
    }

    /// The positive control: a role the IAM bridge registered → creation
    /// proceeds and the role echoes back (the 2026-11-10 live census row).
    #[test]
    fn create_function_accepts_role_in_the_iam_bridge() {
        let acct = 778100000002u64;
        let arn = mint_role(acct, "gate-ok-role");
        let handler = LambdaHandler::new();
        let resp = handler.handle(make_req_acct(
            acct,
            "POST",
            json!({"FunctionName": "gate-ok-fn", "Runtime": "python3.12",
                   "Role": arn, "Code": {}}),
            "/2015-03-31/functions",
        ));
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        assert!(resp.body.contains(&arn), "body: {}", resp.body);
    }

    /// moto's InvalidRoleFormat split: a rejected role answers the
    /// ValidationException shape with the pattern spelled out
    /// (exceptions.py:35-39), not the generic "cannot be assumed" text.
    #[test]
    fn create_function_rejects_role_off_the_arn_pattern() {
        let handler = LambdaHandler::new();
        let resp = handler.handle(make_req(
            "POST",
            json!({"FunctionName": "gate-bare-fn", "Runtime": "python3.12",
                   "Role": "bogus-role", "Code": {}}),
            "/2015-03-31/functions",
        ));
        assert_eq!(resp.status, 400, "body: {}", resp.body);
        assert!(
            resp.body.contains("\"__type\":\"ValidationException\""),
            "body: {}",
            resp.body
        );
        assert!(
            resp.body
                .contains("1 validation error detected: Value 'bogus-role' at 'role'"),
            "body: {}",
            resp.body
        );
        assert!(
            resp.body
                .contains("Member must satisfy regular expression pattern"),
            "body: {}",
            resp.body
        );
    }

    /// The ARN's account slot decides before IAM is consulted: a
    /// well-formed ARN for the wrong account is AccessDeniedException
    /// "Cross-account pass role is not allowed." even when such a role
    /// exists nowhere (2026-11-10 differential, cross-account-missing).
    #[test]
    fn create_function_rejects_cross_account_role() {
        let handler = LambdaHandler::new();
        let resp = handler.handle(make_req(
            "POST",
            json!({"FunctionName": "gate-xa-fn", "Runtime": "python3.12",
                   "Role": "arn:aws:iam::999999999999:role/x", "Code": {}}),
            "/2015-03-31/functions",
        ));
        assert_eq!(resp.status, 400, "body: {}", resp.body);
        assert!(
            resp.body.contains("\"__type\":\"AccessDeniedException\""),
            "body: {}",
            resp.body
        );
        assert!(
            resp.body
                .contains("Cross-account pass role is not allowed."),
            "body: {}",
            resp.body
        );
    }

    /// Existing function + unknown role → moto answers the conflict BEFORE
    /// the role gate (responses.py get_function precedes put_function;
    /// the measured dup-beats-role differential rows both report 409).
    #[test]
    fn create_function_dup_conflict_precedes_the_role_gate() {
        let acct = 778100000003u64;
        let arn = mint_role(acct, "gate-dup-role");
        let handler = LambdaHandler::new();
        let first = handler.handle(make_req_acct(
            acct,
            "POST",
            json!({"FunctionName": "gate-dup-fn", "Runtime": "python3.12",
                   "Role": arn, "Code": {}}),
            "/2015-03-31/functions",
        ));
        assert_eq!(first.status, 201, "body: {}", first.body);
        let second = handler.handle(make_req_acct(
            acct,
            "POST",
            json!({"FunctionName": "gate-dup-fn", "Runtime": "python3.12",
                   "Role": "arn:aws:iam::778100000003:role/absent-role", "Code": {}}),
            "/2015-03-31/functions",
        ));
        assert_eq!(second.status, 409, "body: {}", second.body);
        assert!(
            second
                .body
                .contains("\"__type\":\"ResourceConflictException\""),
            "body: {}",
            second.body
        );
    }

    // ==== alias + layer miss-wording pins (2026-11-12 differential; moto
    // models.py:1554-1565, 1879-1907 + exceptions.py UnknownAlias/UnknownLayer) ====

    fn create_fn_for(handler: &LambdaHandler, name: &str, account: u64) {
        let arn = mint_role(account, name);
        let resp = handler.handle(make_req_acct(
            account,
            "POST",
            json!({"FunctionName": name, "Runtime": "python3.12", "Role": arn, "Code": {}}),
            "/2015-03-31/functions",
        ));
        assert_eq!(resp.status, 201, "body: {}", resp.body);
    }

    /// get_alias resolves the FUNCTION first (moto _get_function_aliases)
    /// — a missing function carries the Function-not-found arn wording,
    /// not an alias-flavored one; then the miss is moto's constant
    /// "Cannot find alias arn: <full alias arn>".
    #[test]
    fn get_alias_follows_the_function_then_moto_wording() {
        let handler = LambdaHandler::new();
        let acct = 778200000101u64;
        let resp = handler.handle(make_req_acct(
            acct,
            "GET",
            json!({}),
            "/2015-03-31/functions/missing-fn/aliases/a1",
        ));
        assert_eq!(resp.status, 404, "body: {}", resp.body);
        assert!(
            resp.body.contains(
                "Function not found: arn:aws:lambda:us-east-1:778200000101:function:missing-fn",
            ),
            "body: {}",
            resp.body
        );

        create_fn_for(&handler, "alias-fn-ok", acct);
        let resp = handler.handle(make_req_acct(
            acct,
            "GET",
            json!({}),
            "/2015-03-31/functions/alias-fn-ok/aliases/absent",
        ));
        assert_eq!(resp.status, 404, "body: {}", resp.body);
        assert!(
            resp.body.contains("Cannot find alias arn: arn:aws:lambda:us-east-1:778200000101:function:alias-fn-ok:absent"),
            "body: {}",
            resp.body
        );
    }

    /// moto delete_alias pops with `pop(name, None)` — a missing alias is
    /// a silent no-op (the twin used to 404).
    #[test]
    fn delete_alias_missing_alias_is_a_silent_noop() {
        let handler = LambdaHandler::new();
        let acct = 778200000102u64;
        create_fn_for(&handler, "dak-fn", acct);
        let resp = handler.handle(make_req_acct(
            acct,
            "DELETE",
            json!({}),
            "/2015-03-31/functions/dak-fn/aliases/absent",
        ));
        assert_eq!(resp.status, 204, "body: {}", resp.body);
    }

    /// update_alias resolves the function first (the measured row).
    #[test]
    fn update_alias_missing_fn_is_function_not_found() {
        let handler = LambdaHandler::new();
        let resp = handler.handle(make_req(
            "PUT",
            json!({"FunctionVersion": "1"}),
            "/2015-03-31/functions/dalk-missing/aliases/a1",
        ));
        assert_eq!(resp.status, 404, "body: {}", resp.body);
        assert!(
            resp.body.contains(
                "Function not found: arn:aws:lambda:us-east-1:123456789012:function:dalk-missing"
            ),
            "body: {}",
            resp.body
        );
    }

    /// The layer-miss family answers moto's UnknownLayerException
    /// constant "Cannot find layer" (models.py:1879-1907), replacing the
    /// twin's structural messages.
    #[test]
    fn layer_misses_carry_the_unknown_layer_constant() {
        let handler = LambdaHandler::new();
        let resp = handler.handle(make_req(
            "GET",
            json!({}),
            "/2018-10-31/layers/no-such-layer/versions/1",
        ));
        assert_eq!(resp.status, 404, "body: {}", resp.body);
        assert!(
            resp.body.contains("Cannot find layer"),
            "body: {}",
            resp.body
        );
        let resp = handler.handle(make_req(
            "DELETE",
            json!({}),
            "/2018-10-31/layers/no-such-layer/versions/1",
        ));
        assert_eq!(resp.status, 404, "body: {}", resp.body);
        assert!(
            resp.body.contains("Cannot find layer"),
            "body: {}",
            resp.body
        );
    }

    /// Build a minimal (python-zipfile) deployment package for handler tests.

    #[test]
    fn test_create_rejects_unknown_runtime() {
        // Create-time rejection matches AWS: an unknown runtime errors with
        // 400 before entering state; label mode still accepts create-blocked
        // names (python3.10 blocks create in 2027).
        let handler = LambdaHandler::new();
        let resp = handler.handle(make_req(
            "POST",
            json!({
                "FunctionName": "node-fn",
                "Runtime": "bogus10",
                "Handler": "app.handler",
                "Code": {"ZipFile": ""}
            }),
            "/2015-03-31/functions",
        ));
        assert_eq!(resp.status, 400);
        assert!(resp.body.contains("bogus10"), "{}", resp.body);
        // In label mode (the default) create-blocked names still succeed —
        // only unknown names are rejected here.
        let ok = handler.handle(make_req(
            "POST",
            json!({"FunctionName": "node-fn", "Runtime": "python3.10", "Handler": "app.handler", "Code": {"ZipFile": ""}}),
            "/2015-03-31/functions",
        ));
        assert_eq!(ok.status, 201, "{}", ok.body); // twin mirrors real AWS 201
    }

    #[test]
    fn test_tail_utf8_bytes_boundary() {
        // 100 × 'é' = 200 bytes; an odd cap cuts mid code point and must
        // snap forward to the next boundary.
        let s = "é".repeat(100);
        let tail = tail_utf8(&s, 149);
        assert_eq!(tail.len(), 148); // snapped from 149 up to 2-byte alignment
        assert!(tail.chars().all(|c| c == 'é'));
        assert_eq!(tail, &s[52..]); // the final 74 code points (148 bytes)
                                    // Short strings pass through whole.
        assert_eq!(tail_utf8("abc", 10), "abc");
        // ASCII walks back exactly to the cap.
        assert_eq!(tail_utf8(&"x".repeat(10), 4), "xxxx");
        // An even cap on a 2-byte-wide string is already a boundary.
        assert_eq!(tail_utf8(&s, 150).len(), 150);
    }

    #[test]
    fn test_create_and_get_function() {
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "test-func", "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        let resp = handler.handle(make_req(
            "GET",
            json!({}),
            "/2015-03-31/functions/test-func",
        ));
        assert_eq!(resp.status, 200);
        assert!(resp.body.contains("test-func"));
    }

    #[test]
    fn test_list_functions() {
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "func1", "Runtime": "python3.12"}),
            "/2015-03-31/functions",
        ));
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "func2", "Runtime": "python3.12"}),
            "/2015-03-31/functions",
        ));
        let resp = handler.handle(make_req("GET", json!({}), "/2015-03-31/functions"));
        assert_eq!(resp.status, 200);
        let funcs: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(funcs["Functions"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn test_publish_version_sequence() {
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "ver-func", "Runtime": "python3.12"}),
            "/2015-03-31/functions",
        ));
        let resp = handler.handle(make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/ver-func/versions",
        ));
        assert_eq!(resp.status, 201);
        let body: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(body["Version"], json!("1"));
        let resp = handler.handle(make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/ver-func/versions",
        ));
        let body: Value = serde_json::from_str(&resp.body).unwrap();
        // Idempotent: nothing changed since last publish, same version returned
        assert_eq!(body["Version"], json!("1"));
    }

    #[test]
    fn test_invoke_event_type() {
        let handler = LambdaHandler::new();
        let payload = json!({"FunctionName": "inv-func", "Runtime": "python3.12", "Code": {"ZipFile": ""}, "Handler": "lambda_function.handler"});
        handler.handle(make_req("POST", payload, "/2015-03-31/functions"));
        let mut req = make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/inv-func/invocations",
        );
        req.headers
            .insert("x-amz-invocation-type".to_string(), "Event".to_string());
        let resp = handler.handle(req);
        assert_eq!(resp.status, 202);
    }

    // ------------------------------------------------------------------
    // Event source mappings: family batch rules + source validation
    // ------------------------------------------------------------------

    fn create_esm(handler: &LambdaHandler, params: Value) -> AwsResponse {
        handler.handle(make_req(
            "POST",
            params,
            "/2015-03-31/event-source-mappings",
        ))
    }

    fn get_esm(handler: &LambdaHandler, uuid: &str) -> AwsResponse {
        handler.handle(make_req(
            "GET",
            json!({}),
            &format!("/2015-03-31/event-source-mappings/{uuid}"),
        ))
    }

    /// moto's `batch_size_service_map` + `batch_size_max_map` shape the
    /// CreateEventSourceMapping contract: family defaults (kinesis/dynamodb
    /// 100, sqs incl. `.fifo` 10), a 400 InvalidParameterValueException
    /// above the family max, the three-family ARN gate ("Unsupported event
    /// source type"), the 404 for a kinesis source that does not resolve
    /// ("Invalid EventSourceArn"), and the shape-filtered dict (mapping
    /// ARN, NO LastProcessingResult — moto's None-filter drops it,
    /// MaximumBatchingWindowInSeconds only when configured). The
    /// source-existence probes are process-global,
    /// so every probe-dependent assertion lives in this single
    /// sole-registrant test (the surge-guard style of the cloudwatch hook
    /// tests).
    #[test]
    fn esm_create_batch_rules_and_source_validation() {
        crate::bridge::register_kinesis_stream_probe(Arc::new(
            |_: u64, _: &str, stream_name: &str| stream_name != "missing-stream",
        ));
        crate::bridge::register_dynamodb_stream_probe(Arc::new(|_: u64, _, _: &str| true));

        let handler = LambdaHandler::new();
        let fn_name = "esm-fn";
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": fn_name, "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));

        // (a) kinesis family default: 100 (moto batch_size_service_map).
        let kinesis_arn = "arn:aws:kinesis:us-east-1:123456789012:stream/esm-batch-stream";
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": kinesis_arn, "FunctionName": fn_name, "StartingPosition": "LATEST"}),
        );
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let esm: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(esm["BatchSize"], json!(100));

        // (b) above the family max → 400 with moto's wording. The same map
        // governs SQS FIFO's max of 10.
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": kinesis_arn, "FunctionName": fn_name,
                   "StartingPosition": "LATEST", "BatchSize": 100001}),
        );
        assert_eq!(resp.status, 400, "body: {}", resp.body);
        assert!(
            resp.body
                .contains("BatchSize 100001 exceeds the max of 10000"),
            "body: {}",
            resp.body
        );
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:src.fifo",
                   "FunctionName": fn_name, "BatchSize": 50}),
        );
        assert_eq!(resp.status, 400, "body: {}", resp.body);
        assert!(
            resp.body.contains("BatchSize 50 exceeds the max of 10"),
            "body: {}",
            resp.body
        );
        // Values 0 and 1 stay legal on both sides of the default logic.
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:q0", "FunctionName": fn_name, "BatchSize": 0}),
        );
        assert_eq!(resp.status, 201);
        assert_eq!(
            serde_json::from_str::<Value>(&resp.body).unwrap()["BatchSize"],
            json!(0)
        );

        // (c) ARN families outside dynamodb/kinesis/sqs → 404
        // ResourceNotFoundException "Invalid EventSourceArn" — moto's
        // create path resolves EVERY unmatched ARN (SNS included) to that
        // 404 (models.py:2111-2165), not a 400 unsupported-type.
        for bad_arn in [
            "arn:aws:sns:us-east-1:123456789012:topic",
            "arn:aws:mq:us-east-1:123456789012:q",
        ] {
            let resp = create_esm(
                &handler,
                json!({"EventSourceArn": bad_arn, "FunctionName": fn_name}),
            );
            assert_eq!(resp.status, 404, "{bad_arn}: {}", resp.body);
            assert!(
                resp.body.contains("Invalid EventSourceArn"),
                "body: {}",
                resp.body
            );
        }

        // (d) a kinesis source that does not resolve → 404
        // ResourceNotFoundException "Invalid EventSourceArn".
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:kinesis:us-east-1:123456789012:stream/missing-stream",
                   "FunctionName": fn_name, "StartingPosition": "TRIM_HORIZON"}),
        );
        assert_eq!(resp.status, 404, "body: {}", resp.body);
        assert!(
            resp.body.contains("Invalid EventSourceArn"),
            "body: {}",
            resp.body
        );
        assert!(
            resp.body.contains("ResourceNotFoundException"),
            "body: {}",
            resp.body
        );

        // (e) the wire dict: the mapping ARN rides every response and
        // LastProcessingResult is ABSENT (moto's None-filter drops its
        // always-None member); the optional windows appear only when set.
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:kinesis:us-east-1:123456789012:stream/esm-dict-stream",
                   "FunctionName": fn_name, "StartingPosition": "LATEST",
                   "MaximumBatchingWindowInSeconds": 5, "MaximumRecordAgeInSeconds": 60}),
        );
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let configured: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let uuid = configured["UUID"].as_str().unwrap().to_string();
        assert_eq!(
            configured["EventSourceMappingArn"],
            json!(format!(
                "arn:aws:lambda:us-east-1:123456789012:event-source-mapping:{uuid}"
            ))
        );
        assert!(
            configured.get("LastProcessingResult").is_none(),
            "LastProcessingResult must be absent (moto None-filters it): {configured}"
        );
        assert_eq!(
            configured.get("MaximumBatchingWindowInSeconds"),
            Some(&json!(5))
        );
        assert_eq!(
            configured.get("MaximumRecordAgeInSeconds"),
            Some(&json!(60))
        );
        let dict: Value = serde_json::from_str(&get_esm(&handler, &uuid).body).unwrap();
        assert_eq!(
            dict["EventSourceMappingArn"],
            configured["EventSourceMappingArn"]
        );

        // Unconfigured: no MaximumBatchingWindowInSeconds key at all (the
        // hardcoded 0 used to leak; moto shape-filters unset members).
        let resp = get_esm(&handler, &uuid);
        let _ = serde_json::from_str::<Value>(&resp.body).unwrap();
        let bare_esm = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:dynamodb:us-east-1:123456789012:table/ddb-stream-x/stream/2026",
                   "FunctionName": fn_name, "StartingPosition": "LATEST"}),
        );
        assert_eq!(bare_esm.status, 201, "body: {}", bare_esm.body);
        let bare: Value = serde_json::from_str(&bare_esm.body).unwrap();
        // dynamodb family default BatchSize is 100 too.
        assert_eq!(bare["BatchSize"], json!(100));
        assert!(
            bare.get("MaximumBatchingWindowInSeconds").is_none()
                && bare.get("MaximumRecordAgeInSeconds").is_none(),
            "unconfigured windows must be omitted: {bare}"
        );
        assert_eq!(bare["StartingPosition"], json!("LATEST"));

        // (e3) create-path error shapes (live-probed both engines):
        // moto's guard answers 400 InvalidParameterValueException
        // "Missing {param}" for a missing/EMPTY required param BEFORE
        // the resolver (models.py:2111-2115) — the twin previously fell
        // through to the resolver's 404 — and every unknown-function
        // message ARN is built from the BACKEND context per
        // construct_unknown_function_exception (1740-1753) +
        // split_function_arn (1687-1702): a wrong-service ARN's name
        // slot mangles to the final colon token; a foreign-account ARN
        // drops the input's region/account. The twin used to echo the
        // input ARN verbatim.
        let resp = create_esm(&handler, json!({"FunctionName": fn_name}));
        assert_eq!(resp.status, 400);
        let err: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(err["__type"], json!("InvalidParameterValueException"));
        assert_eq!(err["message"], json!("Missing EventSourceArn"));

        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:e3-q", "StartingPosition": "LATEST"}),
        );
        assert_eq!(resp.status, 400);
        let err: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(err["message"], json!("Missing FunctionName"));

        let resp = create_esm(
            &handler,
            json!({"FunctionName": "arn:aws:lambda:eu-west-2:111111111111:function:ghost-x-e3",
                   "EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:e3-q",
                   "StartingPosition": "LATEST"}),
        );
        assert_eq!(resp.status, 404);
        let err: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(
            err["message"],
            json!("Function not found: arn:aws:lambda:us-east-1:123456789012:function:ghost-x-e3")
        );

        let resp = create_esm(
            &handler,
            json!({"FunctionName": "arn:aws:s3:us-east-1:123456789012:bucket/x",
                   "EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:e3-q",
                   "StartingPosition": "LATEST"}),
        );
        assert_eq!(resp.status, 404);
        let err: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(
            err["message"],
            json!("Function not found: arn:aws:lambda:us-east-1:123456789012:function:123456789012:bucket/x")
        );

        // (e2) RAW create-time FunctionName filter key: moto stores the
        // raw string (models.py:1306-1313) and lists compare against it
        // exactly (2274-2275), so an ARN-created mapping is found by its
        // ARN and NOT by the short name, and a qualifier-created mapping
        // matches only that qualifier form. Updates re-point
        // function_arn only (2225-2229) — the raw key is frozen.
        let fn_b = "esm-fn-arnform";
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": fn_b, "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:kinesis:us-east-1:123456789012:stream/raw-km1",
                   "FunctionName": format!("arn:aws:lambda:us-east-1:123456789012:function:{fn_b}"),
                   "StartingPosition": "LATEST"}),
        );
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let arn_created: Value = serde_json::from_str(&resp.body).unwrap();
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:kinesis:us-east-1:123456789012:stream/raw-km2",
                   "FunctionName": format!("{fn_b}:$LATEST"), "StartingPosition": "LATEST"}),
        );
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let qualified: Value = serde_json::from_str(&resp.body).unwrap();

        let req = AwsRequest {
            service: "lambda".to_string(),
            operation: String::new(),
            account: 123456789012,
            region: "us-east-1".to_string(),
            params: json!({}),
            body: Bytes::new(),
            method: "GET".to_string(),
            path: "/2015-03-31/event-source-mappings".to_string(),
            query_string: format!(
                "FunctionName=arn:aws:lambda:us-east-1:123456789012:function:{fn_b}"
            ),
            headers: std::collections::HashMap::new(),
        };
        let listed: Value = serde_json::from_str(&handler.handle(req).body).unwrap();
        let uuids: Vec<&str> = listed["EventSourceMappings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["UUID"].as_str().unwrap())
            .collect();
        assert_eq!(
            uuids,
            vec![arn_created["UUID"].as_str().unwrap()],
            "ARN-created mapping must match only by its raw create-time name"
        );
        let req = AwsRequest {
            query_string: format!("FunctionName={fn_b}"),
            ..make_req("GET", json!({}), "/2015-03-31/event-source-mappings")
        };
        let listed: Value = serde_json::from_str(&handler.handle(req).body).unwrap();
        let uuids: Vec<&str> = listed["EventSourceMappings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["UUID"].as_str().unwrap())
            .collect();
        assert!(
            uuids.is_empty(),
            "the short form must not match the ARN-created raw key: {uuids:?}"
        );
        let req = AwsRequest {
            query_string: format!("FunctionName={fn_b}:$LATEST"),
            ..make_req("GET", json!({}), "/2015-03-31/event-source-mappings")
        };
        let listed: Value = serde_json::from_str(&handler.handle(req).body).unwrap();
        let uuids: Vec<&str> = listed["EventSourceMappings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["UUID"].as_str().unwrap())
            .collect();
        assert_eq!(
            uuids,
            vec![qualified["UUID"].as_str().unwrap()],
            "the qualifier-created mapping matches only by its raw form"
        );

        // (f) list_event_source_mappings walks INSERTION order like moto's
        // ordered backend dict (live-probed alpha..echo listed back in
        // create order); the twin's HashMap iteration was random and a
        // cross-engine list-compare reviewer hit it live (#483's note).
        // The tail-4 are fresh creations; their order must match.
        for q in ["alpha", "bravo", "charlie", "delta"] {
            let resp = create_esm(
                &handler,
                json!({"EventSourceArn": format!("arn:aws:kinesis:us-east-1:123456789012:stream/{q}"),
                       "FunctionName": fn_name, "StartingPosition": "LATEST"}),
            );
            assert_eq!(resp.status, 201, "body: {}", resp.body);
        }
        let req = AwsRequest {
            service: "lambda".to_string(),
            operation: String::new(),
            account: 123456789012,
            region: "us-east-1".to_string(),
            params: json!({}),
            body: Bytes::new(),
            method: "GET".to_string(),
            path: "/2015-03-31/event-source-mappings".to_string(),
            query_string: "FunctionName=esm-fn".to_string(),
            headers: std::collections::HashMap::new(),
        };
        let listed: Value = serde_json::from_str(&handler.handle(req).body).unwrap();
        let names: Vec<String> = listed["EventSourceMappings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                e["EventSourceArn"]
                    .as_str()
                    .unwrap()
                    .rsplit('/')
                    .next()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(
            &names[names.len() - 4..],
            &[
                "alpha".to_string(),
                "bravo".to_string(),
                "charlie".to_string(),
                "delta".to_string()
            ]
        );
        // Update the middle one of the tail (bravo): moto's update does
        // not re-insert into the dict, so the order holds and the patch
        // lands in-place (BatchSize kinesis max allows 7).
        let bravo_uuid = listed["EventSourceMappings"][names.len() - 3]["UUID"]
            .as_str()
            .unwrap()
            .to_string();
        let resp = handler.handle(make_req(
            "PUT",
            json!({"BatchSize": 7}),
            &format!("/2015-03-31/event-source-mappings/{bravo_uuid}"),
        ));
        assert_eq!(resp.status, 202, "body: {}", resp.body);
        let req = AwsRequest {
            service: "lambda".to_string(),
            operation: String::new(),
            account: 123456789012,
            region: "us-east-1".to_string(),
            params: json!({}),
            body: Bytes::new(),
            method: "GET".to_string(),
            path: "/2015-03-31/event-source-mappings".to_string(),
            query_string: "FunctionName=esm-fn".to_string(),
            headers: std::collections::HashMap::new(),
        };
        let listed: Value = serde_json::from_str(&handler.handle(req).body).unwrap();
        let names2: Vec<String> = listed["EventSourceMappings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                e["EventSourceArn"]
                    .as_str()
                    .unwrap()
                    .rsplit('/')
                    .next()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(
            names2, names,
            "update must not reorder the list: {names2:?} vs {names:?}"
        );
        assert_eq!(
            listed["EventSourceMappings"][names.len() - 3]["BatchSize"],
            json!(7)
        );

        // And the delete path returns the same shape filters.
        let resp = handler.handle(make_req(
            "DELETE",
            json!({}),
            &format!(
                "/2015-03-31/event-source-mappings/{}",
                bare["UUID"].as_str().unwrap()
            ),
        ));
        assert_eq!(resp.status, 202);
        let deleted: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(deleted["State"], json!("Deleting"));
    }

    /// The optional configuration members moto carries via `spec.get` and
    /// its None-filtered configuration dict (models.py:1327-1350,
    /// 1413-1431): ParallelizationFactor, DestinationConfig, ScalingConfig,
    /// TumblingWindowInSeconds — and StartingPositionTimestamp, which moto
    /// STORES (models.py:1327) but whose member its configuration dict
    /// simply lacks (1413-1431; raw-HTTP-verified by the #467 review) —
    /// so the twin stores it for snapshots but renders nothing. moto's
    /// update loop (models.py:2238-2260) mutates the four updatable ones
    /// only when provided and preserves them otherwise;
    /// StartingPositionTimestamp has NO update handler (botocore's update
    /// input omits it) — create-immutable.
    #[test]
    fn esm_optional_config_members_store_render_and_update() {
        let handler = LambdaHandler::new();
        let fn_name = "esm-optional-fn";
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": fn_name, "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        let dest =
            json!({"OnFailure": {"Destination": "arn:aws:sqs:us-east-1:123456789012:dlq-x"}});
        let scaling = json!({"MaximumConcurrency": 5});
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:kinesis:us-east-1:123456789012:stream/optional-stream",
                   "FunctionName": fn_name, "StartingPosition": "LATEST",
                   "ParallelizationFactor": 7,
                   "TumblingWindowInSeconds": 60,
                   "DestinationConfig": dest,
                   "ScalingConfig": scaling,
                   "KMSKeyArn": "arn:aws:kms:us-east-1:123456789012:key/k1",
                   "MetricsConfig": {"Metrics": ["EventCount"]},
                   "Queues": ["mq-q"]}),
        );
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let created: Value = serde_json::from_str(&resp.body).unwrap();
        let uuid = created["UUID"].as_str().unwrap().to_string();
        assert_eq!(created["ParallelizationFactor"], json!(7));
        assert_eq!(created["TumblingWindowInSeconds"], json!(60));
        assert_eq!(created["DestinationConfig"], dest);
        assert_eq!(created["ScalingConfig"], scaling);
        assert_eq!(
            created["KMSKeyArn"],
            json!("arn:aws:kms:us-east-1:123456789012:key/k1")
        );
        assert_eq!(created["MetricsConfig"], json!({"Metrics": ["EventCount"]}));
        assert_eq!(created["Queues"], json!(["mq-q"]));
        assert!(
            created.get("StartingPositionTimestamp").is_none(),
            "no timestamp without AT_TIMESTAMP: {created}"
        );

        // update: provided members mutate; omitted members are preserved
        // (moto's elif loop); StartingPositionTimestamp rides regardless
        // of what the update carries (create-immutable).
        let resp = handler.handle(make_req(
            "PUT",
            json!({"ParallelizationFactor": 8}),
            &format!("/2015-03-31/event-source-mappings/{uuid}"),
        ));
        assert_eq!(resp.status, 202, "body: {}", resp.body);
        let updated: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(updated["ParallelizationFactor"], json!(8));
        assert_eq!(updated["TumblingWindowInSeconds"], json!(60));
        assert_eq!(updated["DestinationConfig"], dest);
        assert_eq!(updated["ScalingConfig"], scaling);
        // wave-2: KMSKeyArn + MetricsConfig mutate when provided; Queues
        // has no moto update handler (create-immutable) — the wire value
        // is ignored and the stored one rides.
        assert!(updated.get("StartingPositionTimestamp").is_none());
        let resp = handler.handle(make_req(
            "PUT",
            json!({"KMSKeyArn": "arn:aws:kms:us-east-1:123456789012:key/k2",
                   "MetricsConfig": {"Metrics": []},
                   "Queues": ["other-q"]}),
            &format!("/2015-03-31/event-source-mappings/{uuid}"),
        ));
        assert_eq!(resp.status, 202, "body: {}", resp.body);
        let wave2: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(
            wave2["KMSKeyArn"],
            json!("arn:aws:kms:us-east-1:123456789012:key/k2")
        );
        assert_eq!(wave2["MetricsConfig"], json!({"Metrics": []}));
        assert_eq!(wave2["Queues"], json!(["mq-q"]));

        // an AT_TIMESTAMP create: moto STORES the timestamp (models.py:1327
        // spec.get) but its configuration dict has no member for it —
        // moto bodies (raw-HTTP-verified by the #467 review) never render
        //StartingPositionTimestamp, so the twin renders nothing either
        // (storage still backs state snapshots; the update call below
        // cannot mutate it — botocore omits the member from the update
        // input and moto has no handler).
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:kinesis:us-east-1:123456789012:stream/attime-stream",
                   "FunctionName": fn_name, "StartingPosition": "AT_TIMESTAMP",
                   "StartingPositionTimestamp": 1_700_000_000.0}),
        );
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let at: Value = serde_json::from_str(&resp.body).unwrap();
        assert!(
            at.get("StartingPositionTimestamp").is_none(),
            "moto's configuration dict never carries the member: {at}"
        );
        let resp = handler.handle(make_req(
            "PUT",
            json!({"StartingPositionTimestamp": 1_800_000_000.0}),
            &format!(
                "/2015-03-31/event-source-mappings/{}",
                at["UUID"].as_str().unwrap()
            ),
        ));
        assert_eq!(resp.status, 202, "body: {}", resp.body);
        let ignored: Value = serde_json::from_str(&resp.body).unwrap();
        assert!(
            ignored.get("StartingPositionTimestamp").is_none(),
            "still absent after an update attempt: {ignored}"
        );
    }

    #[test]
    fn esm_kafka_mq_members_verbatim_and_create_immutable() {
        // Live-probed moto 5.2.5: Topics, SelfManagedEventSource,
        // SelfManagedKafkaEventSourceConfig (with nested
        // SchemaRegistryConfig) and AmazonManagedKafkaEventSourceConfig are
        // stored verbatim at create and rendered member-for-member; none is
        // updatable (botocore rejects Topics/SelfManagedEventSource in the
        // update input; moto's update loop ignores both *EventSourceConfig
        // groups), so the twin must freeze them too.
        let handler = LambdaHandler::new();
        let fn_name = "esm-km-fn";
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": fn_name, "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));

        let desktop = json!({"EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:km-q",
            "FunctionName": fn_name, "StartingPosition": "LATEST",
            "Topics": ["t1", "t2"],
            "SelfManagedEventSource": {"Endpoints": {"KAFKA_BOOTSTRAP_SERVERS": ["broker:9092"]}},
            "SelfManagedKafkaEventSourceConfig": {
                "ConsumerGroupId": "cg-self",
                "SchemaRegistryConfig": {"SchemaRegistryURI": "https://reg:8081"}},
            "AmazonManagedKafkaEventSourceConfig": {"ConsumerGroupId": "cg-amz"}});
        let resp = create_esm(&handler, desktop);
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let created: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(created["Topics"], json!(["t1", "t2"]));
        assert_eq!(
            created["SelfManagedEventSource"],
            json!({"Endpoints": {"KAFKA_BOOTSTRAP_SERVERS": ["broker:9092"]}})
        );
        assert_eq!(
            created["SelfManagedKafkaEventSourceConfig"],
            json!({"ConsumerGroupId": "cg-self",
                   "SchemaRegistryConfig": {"SchemaRegistryURI": "https://reg:8081"}})
        );
        assert_eq!(
            created["AmazonManagedKafkaEventSourceConfig"],
            json!({"ConsumerGroupId": "cg-amz"})
        );

        // GET renders the same members.
        let uuid = created["UUID"].as_str().unwrap().to_string();
        let resp = get_esm(&handler, &uuid);
        assert_eq!(resp.status, 200, "body: {}", resp.body);
        let got: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(got["Topics"], json!(["t1", "t2"]));
        assert_eq!(
            got["AmazonManagedKafkaEventSourceConfig"],
            json!({"ConsumerGroupId": "cg-amz"})
        );

        // Update calls DO NOT mutate any of the four (moto's update loop
        // has no case; configs ride the update shape only botocore-side).
        let resp = handler.handle(make_req(
            "PUT",
            json!({"AmazonManagedKafkaEventSourceConfig": {"ConsumerGroupId": "hack"}}),
            &format!("/2015-03-31/event-source-mappings/{uuid}"),
        ));
        assert_eq!(resp.status, 202, "body: {}", resp.body);
        let after: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(
            after["AmazonManagedKafkaEventSourceConfig"],
            json!({"ConsumerGroupId": "cg-amz"})
        );

        // Absent on a mapping created without them (moto renders nothing).
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:km-plain",
                   "FunctionName": fn_name, "StartingPosition": "LATEST"}),
        );
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let plain: Value = serde_json::from_str(&resp.body).unwrap();
        assert!(plain.get("Topics").is_none(), ": {}", plain);
        assert!(
            plain.get("SelfManagedEventSource").is_none(),
            "plain esm had SelfManagedEventSource: {plain}"
        );
        assert!(
            plain.get("SelfManagedKafkaEventSourceConfig").is_none(),
            "plain esm had Self-managed config: {plain}"
        );
        assert!(
            plain.get("AmazonManagedKafkaEventSourceConfig").is_none(),
            "plain esm had Amazon-managed config: {plain}"
        );
    }

    // NOTE for future ESM tests: the global kinesis/dynamodb source probes
    // are process-global and their registrations override each other, so
    // every probe-dependent assertion lives in the sole-registrant test
    // above. The list-ordering legs below live in it too for that reason.

    #[test]
    fn esm_snapshot_carries_the_execution_role() {
        // moto builds the kinesis envelope's invokeIdentityArn from the
        // function's execution role (func.role); the snapshot is the only
        // channel the engine thread has, so it must ride along. The role
        // gate needs the execution role in the process-global IAM bridge.
        mint_role(123456789012, "executor");
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "role-fn", "Runtime": "python3.12",
                   "Role": "arn:aws:iam::123456789012:role/executor", "Code": {}}),
            "/2015-03-31/functions",
        ));
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:role-q",
                   "FunctionName": "role-fn"}),
        );
        assert_eq!(resp.status, 201);

        let entries = handler.esm_snapshot();
        let entry = entries
            .iter()
            .find(|e| e.mapping.event_source_arn.contains(":sqs:"))
            .expect("the mapping shows up in the snapshot");
        assert_eq!(
            entry.role.as_deref(),
            Some("arn:aws:iam::123456789012:role/executor"),
            "the execution role must ride the snapshot"
        );

        // A function without a configured role snapshots None — the engine
        // substitutes the function ARN for the envelope then.
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "role-less-fn", "Runtime": "python3.12"}),
            "/2015-03-31/functions",
        ));
        let esm: Value = serde_json::from_str(&resp.body).unwrap();
        handler.handle(make_req(
            "DELETE",
            json!({}),
            &format!(
                "/2015-03-31/event-source-mappings/{}",
                esm["UUID"].as_str().unwrap()
            ),
        ));
        let resp2 = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:role-less-q",
                   "FunctionName": "role-less-fn"}),
        );
        assert_eq!(resp2.status, 201);
        let entries = handler.esm_snapshot();
        let bare_entry = entries
            .iter()
            .find(|e| e.mapping.event_source_arn.contains("role-less-q"))
            .expect("the bare mapping shows up");
        assert_eq!(bare_entry.role, None, "an unconfigured role stays None");
    }

    // ------------------------------------------------------------------
    // Request-scoped dispatch-timeout hint (docker blanket)
    // ------------------------------------------------------------------

    /// The hint is mode-injected (never reads LAMBDA_EXECUTOR) so unit
    /// tests cannot spark a real docker invocation: docker mode + Invoke +
    /// a mapped runtime asks for max(30, Timeout + 15).
    #[test]
    fn request_timeout_hint_docker_invoke_once() {
        static GUARD: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
        let _g = GUARD.lock();
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "hint-func", "Runtime": "python3.12", "Timeout": 15, "Code": {"ZipFile": ""}}),
            "/2015-03-31/functions",
        ));
        let req = make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/hint-func/invocations",
        );
        // 15s timeout + 15 grace = 30s floor.
        assert_eq!(
            handler.request_timeout_hint_for_mode(&req, "docker"),
            Some(30)
        );
        // Raise the stored timeout past the floor: docker mode serves it.
        handler.handle(make_req(
            "PUT",
            json!({"Timeout": 900}),
            "/2015-03-31/functions/hint-func/configuration",
        ));
        let req = make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/hint-func/invocations",
        );
        assert_eq!(
            handler.request_timeout_hint_for_mode(&req, "docker"),
            Some(915)
        );
        // Default (local) mode keeps the gateway blanket.
        assert_eq!(handler.request_timeout_hint_for_mode(&req, "local"), None);
    }

    /// Non-executing operations, unknown functions and docker mode without
    /// a mapped runtime never raise the blanket.
    #[test]
    fn request_timeout_hint_none_for_uninvolved_requests() {
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "hint-func2", "Runtime": "python3.12", "Code": {"ZipFile": ""}}),
            "/2015-03-31/functions",
        ));
        // ListFunctions: fast regardless of docker mode.
        let req = make_req("GET", json!({}), "/2015-03-31/functions");
        assert_eq!(handler.request_timeout_hint_for_mode(&req, "docker"), None);
        // Invoke against a runtime with no mapped image.
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "hint-func3", "Runtime": "cobol99", "Code": {"ZipFile": ""}}),
            "/2015-03-31/functions",
        ));
        let req = make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/hint-func3/invocations",
        );
        assert_eq!(handler.request_timeout_hint_for_mode(&req, "docker"), None);
        // Invoke against a function that does not exist.
        let req = make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/no-such-func/invocations",
        );
        assert_eq!(handler.request_timeout_hint_for_mode(&req, "docker"), None);
    }

    // ------------------------------------------------------------------
    // Qualified deletes, forbid-qualifier publish/list, ESM re-point
    // ------------------------------------------------------------------

    /// A version-qualified DELETE (`:qualifier` in the expression or an
    /// explicit `Qualifier` query param) removes only that published
    /// version (moto "qualifier may be explicitly passed or part of
    /// function name or ARN", models.py:1803-1832). The function, $LATEST,
    /// the other published version and an alias pinned to the deleted
    /// version all survive.
    #[test]
    fn delete_function_qualified_removes_only_that_version() {
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "delq-fn", "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        let pub1 = handler.handle(make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/delq-fn/versions",
        ));
        assert_eq!(pub1.status, 201, "body: {}", pub1.body);
        let v1: Value = serde_json::from_str(&pub1.body).unwrap();
        assert_eq!(v1["Version"], json!("1"));
        // The second publish needs the config-dirty flag (update_function_configuration).
        handler.handle(make_req(
            "PUT",
            json!({"Description": "bump"}),
            "/2015-03-31/functions/delq-fn/configuration",
        ));
        let pub2 = handler.handle(make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/delq-fn/versions",
        ));
        assert_eq!(pub2.status, 201, "body: {}", pub2.body);
        let v2: Value = serde_json::from_str(&pub2.body).unwrap();
        assert_eq!(v2["Version"], json!("2"));

        // An alias pinned to version 1 dangles, never disappears.
        let alias = handler.handle(make_req(
            "POST",
            json!({"Name": "live", "FunctionVersion": "1"}),
            "/2015-03-31/functions/delq-fn/aliases",
        ));
        assert_eq!(alias.status, 201, "body: {}", alias.body);

        // Expression-suffix qualifier: only version 1 goes away.
        let resp = handler.handle(make_req(
            "DELETE",
            json!({}),
            "/2015-03-31/functions/delq-fn:1",
        ));
        assert_eq!(resp.status, 204, "body: {}", resp.body);
        assert_eq!(
            handler
                .handle(make_req("GET", json!({}), "/2015-03-31/functions/delq-fn"))
                .status,
            200,
            "the function itself must survive a qualified delete"
        );
        let resp = handler.handle(make_req(
            "GET",
            json!({}),
            "/2015-03-31/functions/delq-fn/versions",
        ));
        assert_eq!(resp.status, 200, "body: {}", resp.body);
        let vs: Value = serde_json::from_str(&resp.body).unwrap();
        let version_set: Vec<&str> = vs["Versions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["Version"].as_str().unwrap())
            .collect();
        assert!(
            version_set.contains(&"$LATEST") && version_set.contains(&"2"),
            "versions must survive: {version_set:?}"
        );
        assert!(
            !version_set.contains(&"1"),
            "version 1 was removed: {version_set:?}"
        );
        // The dangling alias survives the version delete (moto does not cascade).
        assert_eq!(
            handler
                .handle(make_req(
                    "GET",
                    json!({}),
                    "/2015-03-31/functions/delq-fn/aliases/live"
                ))
                .status,
            200
        );

        // Explicit Qualifier query param: only version 2 goes away.
        let mut req = make_req("DELETE", json!({}), "/2015-03-31/functions/delq-fn");
        req.query_string = "Qualifier=2".to_string();
        assert_eq!(handler.handle(req).status, 204);
        let resp = handler.handle(make_req(
            "GET",
            json!({}),
            "/2015-03-31/functions/delq-fn/versions",
        ));
        let vs: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(
            vs["Versions"].as_array().unwrap().len(),
            1,
            "only $LATEST remains: {}",
            resp.body
        );

        // The unqualified delete still removes the whole function.
        assert_eq!(
            handler
                .handle(make_req(
                    "DELETE",
                    json!({}),
                    "/2015-03-31/functions/delq-fn"
                ))
                .status,
            204
        );
        assert_eq!(
            handler
                .handle(make_req("GET", json!({}), "/2015-03-31/functions/delq-fn"))
                .status,
            404
        );
    }

    /// PublishVersion rejects qualifier-bearing names and ARNs (including
    /// the EMPTY-qualifier suffixes — bare `fn:` and ARN trailing colon) with
    /// moto's 400 (the forbid-qualifier resolver + shape-based emptiness,
    /// models.py:1704-1722 + 1610-1622 + 1697-1700/1617-1618), instead of
    /// silently stripping. ListVersionsByFunction carries no such guard
    /// (moto a plain map get; w6 F2).
    #[test]
    fn publish_and_list_versions_forbid_qualifiers() {
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "fq-fn", "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        // PublishVersion keeps the forbid guard: every qualifier shape 400s
        // (moto forbid resolver, models.py:1704-1722).
        for path in [
            "/2015-03-31/functions/fq-fn:1/versions",
            "/2015-03-31/functions/arn%3Aaws%3Alambda%3Aus-east-1%3A123456789012%3Afunction%3Afq-fn%3A1/versions",
            // F3: the EMPTY-qualifier suffixes refuse on shape, before any
            // existence check (bare single-colon, models.py:1617-1618; ARN
            // trailing colon → qualifier "" not None, models.py:1697-1700).
            "/2015-03-31/functions/fq-fn:/versions",
            "/2015-03-31/functions/arn%3Aaws%3Alambda%3Aus-east-1%3A123456789012%3Afunction%3Afq-fn%3A/versions",
        ] {
            let resp = handler
                .handle(make_req("POST", json!({}), path));
            assert_eq!(resp.status, 400, "POST {path}: {}", resp.body);
            assert!(
                resp.body.contains("Cannot provide qualifier"),
                "POST {path}: {}",
                resp.body
            );
        }

        // ListVersionsByFunction has NO forbid guard: moto answers from a
        // plain map get (responses.py:114-123 → models.py:1671-1677), so a
        // qualified expression resolves (real-AWS posture) instead of 400ing.
        assert_eq!(
            handler
                .handle(make_req(
                    "GET",
                    json!({}),
                    "/2015-03-31/functions/fq-fn:$LATEST/versions"
                ))
                .status,
            200
        );

        // The unqualified surface keeps working.
        assert_eq!(
            handler
                .handle(make_req(
                    "GET",
                    json!({}),
                    "/2015-03-31/functions/fq-fn/versions"
                ))
                .status,
            200
        );
    }

    /// Delete a function through an ALIAS qualifier: moto's with-qualifier
    /// resolver (models.py:1655-1667) hands back the version the alias pins
    /// and del_function removes THAT version (models.py:1832); an unknown
    /// qualifier is moto's UnknownFunctionException 404 ("Function not
    /// found: arn:…:function:{fn}:{qual}", exceptions.py:60-64); `$LATEST`
    /// removes no version (moto only nulls its broken-on-return latest
    /// pointer, models.py:1829-1830 — the twin keeps function + latest
    /// intact; the wave-5 silent-204 no-op for `fn:99` is now moto's 404).
    #[test]
    fn delete_function_resolves_alias_and_latest_qualifiers() {
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "delq2-fn", "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        handler.handle(make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/delq2-fn/versions",
        ));
        handler.handle(make_req(
            "PUT",
            json!({"Description": "bump"}),
            "/2015-03-31/functions/delq2-fn/configuration",
        ));
        handler.handle(make_req(
            "POST",
            json!({}),
            "/2015-03-31/functions/delq2-fn/versions",
        ));
        handler.handle(make_req(
            "POST",
            json!({"Name": "live", "FunctionVersion": "2"}),
            "/2015-03-31/functions/delq2-fn/aliases",
        ));

        // Alias-name qualifier: deletes the version the alias pins (v2).
        let mut req = make_req("DELETE", json!({}), "/2015-03-31/functions/delq2-fn");
        req.query_string = "Qualifier=live".to_string();
        assert_eq!(handler.handle(req).status, 204);
        let resp = handler.handle(make_req(
            "GET",
            json!({}),
            "/2015-03-31/functions/delq2-fn/versions",
        ));
        let vs: Value = serde_json::from_str(&resp.body).unwrap();
        let version_set: Vec<&str> = vs["Versions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["Version"].as_str().unwrap())
            .collect();
        assert!(
            !version_set.contains(&"2"),
            "the alias-pointed version is gone: {version_set:?}"
        );
        assert_eq!(
            handler
                .handle(make_req("GET", json!({}), "/2015-03-31/functions/delq2-fn"))
                .status,
            200,
            "the function itself survives the alias-qualified delete"
        );

        // $LATEST: no version removal, function + $LATEST intact.
        let mut req = make_req("DELETE", json!({}), "/2015-03-31/functions/delq2-fn");
        req.query_string = "Qualifier=$LATEST".to_string();
        assert_eq!(handler.handle(req).status, 204);
        let vs: Value = serde_json::from_str(
            &handler
                .handle(make_req(
                    "GET",
                    json!({}),
                    "/2015-03-31/functions/delq2-fn/versions",
                ))
                .body,
        )
        .unwrap();
        assert_eq!(
            vs["Versions"].as_array().unwrap().len(),
            2,
            "$LATEST + version 1 survive: {vs}"
        );

        // Unknown qualifier / unpublished version → moto's 404.
        let mut req = make_req("DELETE", json!({}), "/2015-03-31/functions/delq2-fn");
        req.query_string = "Qualifier=nosuchalias".to_string();
        let resp = handler.handle(req);
        assert_eq!(resp.status, 404, "body: {}", resp.body);
        assert!(
            resp.body
                .contains("Function not found: arn:aws:lambda:us-east-1:123456789012:function:delq2-fn:nosuchalias"),
            "body: {}",
            resp.body
        );
        let mut req = make_req("DELETE", json!({}), "/2015-03-31/functions/delq2-fn");
        req.query_string = "Qualifier=99".to_string();
        assert_eq!(handler.handle(req).status, 404, "unpublished version 404s");
    }

    /// The EMPTY-qualifier EXPRESSION shapes on DELETE (`fn:` /
    /// ARN trailing colon / explicit `?Qualifier=`-empty) are moto's
    /// unknown-function 404 — the with-qualifier resolver runs before the
    /// falsy whole-delete branch (models.py:1804-1818), so nothing is
    /// deleted and the function + cascades survive (w7-gates N-7: the
    /// expression morph used to mass-delete).
    #[test]
    fn delete_function_empty_qualifier_expressions_404_and_delete_nothing() {
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "brecol-fn", "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        // An alias to survive proves no cascade ran.
        handler.handle(make_req(
            "POST",
            json!({"Name": "live"}),
            "/2015-03-31/functions/brecol-fn/aliases",
        ));

        for path in [
            "/2015-03-31/functions/brecol-fn:",
            "/2015-03-31/functions/arn%3Aaws%3Alambda%3Aus-east-1%3A123456789012%3Afunction%3Abrecol-fn%3A",
        ] {
            let resp = handler.handle(make_req("DELETE", json!({}), path));
            assert_eq!(resp.status, 404, "{path}: {}", resp.body);
            assert!(
                resp.body.contains("Function not found: arn:aws:lambda:us-east-1:123456789012:function:brecol-fn"),
                "{path}: {}",
                resp.body
            );
            // The whole function + cascades must survive.
            assert_eq!(
                handler
                    .handle(make_req("GET", json!({}), "/2015-03-31/functions/brecol-fn"))
                    .status,
                200,
                "the function must survive an empty-qualifier delete: {path}"
            );
            assert_eq!(
                handler
                    .handle(make_req(
                        "GET",
                        json!({}),
                        "/2015-03-31/functions/brecol-fn/aliases"
                    ))
                    .status,
                200,
                "aliases must survive: {path}"
            );
        }

        // Explicit `?Qualifier=`-empty: the with-qualifier arm 404s too.
        let mut req = make_req("DELETE", json!({}), "/2015-03-31/functions/brecol-fn");
        req.query_string = "Qualifier=".to_string();
        let resp = handler.handle(req);
        assert_eq!(resp.status, 404, "body: {}", resp.body);
        assert!(
            resp.body.contains(
                "Function not found: arn:aws:lambda:us-east-1:123456789012:function:brecol-fn"
            ),
            "body: {}",
            resp.body
        );
        // Still alive.
        assert_eq!(
            handler
                .handle(make_req(
                    "GET",
                    json!({}),
                    "/2015-03-31/functions/brecol-fn"
                ))
                .status,
            200
        );
    }

    /// UpdateEventSourceMapping re-points the mapping when FunctionName
    /// names a different function (moto models.py:2224-2229) and rejects
    /// an unknown function through the same resolve_fn gate the create
    /// path uses.
    #[test]
    fn esm_update_repoints_function() {
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "esm-fn-a", "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "esm-fn-b", "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:repoint-q",
                   "FunctionName": "esm-fn-a", "StartingPosition": "LATEST"}),
        );
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let configured: Value = serde_json::from_str(&resp.body).unwrap();
        let uuid = configured["UUID"].as_str().unwrap().to_string();
        assert!(
            configured["FunctionArn"]
                .as_str()
                .unwrap()
                .ends_with(":function:esm-fn-a"),
            "body: {}",
            resp.body
        );

        // Re-point to fn-b: the FunctionArn follows the new function.
        let resp = handler.handle(make_req(
            "PUT",
            json!({"FunctionName": "esm-fn-b"}),
            &format!("/2015-03-31/event-source-mappings/{uuid}"),
        ));
        assert_eq!(resp.status, 202, "body: {}", resp.body);
        let updated: Value = serde_json::from_str(&resp.body).unwrap();
        assert!(
            updated["FunctionArn"]
                .as_str()
                .unwrap()
                .ends_with(":function:esm-fn-b"),
            "mapping must re-point: {}",
            resp.body
        );
        // And the stored mapping exposes the re-pointed function_arn.
        let dict: Value = serde_json::from_str(
            &handler
                .handle(make_req(
                    "GET",
                    json!({}),
                    &format!("/2015-03-31/event-source-mappings/{uuid}"),
                ))
                .body,
        )
        .unwrap();
        assert!(
            dict["FunctionArn"]
                .as_str()
                .unwrap()
                .ends_with(":function:esm-fn-b"),
            "stored mapping must re-point: {dict}"
        );

        // An unknown FunctionName still 404s through resolve_fn.
        let resp = handler.handle(make_req(
            "PUT",
            json!({"FunctionName": "esm-fn-missing"}),
            &format!("/2015-03-31/event-source-mappings/{uuid}"),
        ));
        assert_eq!(resp.status, 404, "body: {}", resp.body);
    }

    /// The ESM body carries the per-mapping tags UNFILTERED (moto's
    /// get_configuration shares `Tags`, and `{}` survives its None-filter,
    /// models.py:1429/1433-1434). Pinned IN-PROCESS on purpose: botocore's
    /// EventSourceMappingConfiguration model has no `Tags` member, so its
    /// response parser silently drops it — no boto3-level test can
    /// observe the member on either side.
    #[test]
    fn esm_wire_dict_carries_tags_member() {
        let handler = LambdaHandler::new();
        let fn_name = "esm-wire-fn";
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": fn_name, "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        let resp = create_esm(
            &handler,
            json!({"EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:wire-q",
                   "FunctionName": fn_name,
                   "Tags": {"team": "red"}}),
        );
        assert_eq!(resp.status, 201, "body: {}", resp.body);
        let esm: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(
            esm["Tags"],
            json!({"team": "red"}),
            "create body: {}",
            resp.body
        );
        let got = get_esm(&handler, esm["UUID"].as_str().unwrap());
        assert_eq!(got.status, 200, "body: {}", got.body);
        let got_value: Value = serde_json::from_str(&got.body).unwrap();
        assert_eq!(
            got_value["Tags"],
            json!({"team": "red"}),
            "get body: {}",
            got.body
        );
    }
    #[test]
    fn test_update_function_configuration_changes_runtime() {
        // The invoke planner derives from the function's *current* runtime on
        // every invoke (no plan caching) — a runtime update takes effect for
        // the next call by construction. This guards the observable surface.
        let handler = LambdaHandler::new();
        handler.handle(make_req(
            "POST",
            json!({"FunctionName": "upd-fn", "Runtime": "python3.12", "Handler": "index.handler"}),
            "/2015-03-31/functions",
        ));
        let upd = handler.handle(make_req(
            "PUT",
            json!({"Runtime": "nodejs22.x"}),
            "/2015-03-31/functions/upd-fn/configuration",
        ));
        assert_eq!(upd.status, 200, "{}", upd.body);
        assert!(upd.body.contains("nodejs22.x"), "{}", upd.body);
        let get = handler.handle(make_req(
            "GET",
            json!({}),
            "/2015-03-31/functions/upd-fn/configuration",
        ));
        assert!(get.body.contains("nodejs22.x"), "{}", get.body);
    }
}
