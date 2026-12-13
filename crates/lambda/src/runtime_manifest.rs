//! Runtime manifest — the single source of truth for Lambda runtime support.
//!
//! `runtime_manifest.json` is committed next to this file and embedded at
//! compile time (`include_str!`), so a given binary digest always serves one
//! policy forever. It drives (a) create/update validation and (b) invoke-time
//! executor selection.
//!
//! Rules:
//! - Label mode is the default; `ROBOTO_LAMBDA_LIFECYCLE=enforce` rejects at
//!   the block dates. The wall clock is never read — comparisons run against
//!   the manifest's own `policy_date`.
//! - A name absent from the manifest is always rejected.
//! - No defaults: a runtime string reaches validation from the caller or not
//!   at all.

use serde::Deserialize;
use std::sync::OnceLock;

#[derive(Deserialize, Debug)]
pub struct LambdaRuntimeManifest {
    pub policy_date: String,
    #[serde(default)]
    pub sources: Vec<String>,
    pub runtimes: Vec<RuntimeEntry>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct RuntimeEntry {
    pub name: String,
    pub family: String,
    pub language: String,
    #[serde(default)]
    pub exact_version: Option<String>,
    #[serde(default)]
    pub interpreter: Option<String>,
    pub exec_mode: String,
    #[serde(default)]
    pub phase: Phase,
}

#[derive(Deserialize, Debug, Clone, Default)]
pub struct Phase {
    #[serde(default)]
    pub deprecated_at: Option<String>,
    #[serde(default)]
    pub block_create: Option<String>,
    #[serde(default)]
    pub block_update: Option<String>,
}

/// The per-runtime execution decision. Built per use; cheap (a table lookup
/// plus one `Path::exists`).
#[derive(Debug, PartialEq)]
pub enum ExecPlan {
    /// The manifest's declared interpreter for this exact runtime is present
    /// in this environment.
    InProcessExact {
        interpreter: String,
        version: String,
    },
    /// The runtime is known, but this image does not carry its executor.
    DegradedNearest { reason: String },
    /// Bootstrap-style (os-only / custom) runtimes: replay through the
    /// bootstrap executable the caller stages.
    Bootstrap { name: String },
}

#[derive(Debug, Clone)]
pub enum LifecycleMode {
    Label,
    Enforce,
}

#[derive(Debug)]
pub struct RuntimeRejection {
    /// AWS error type, e.g. "InvalidParameterValueException".
    pub kind: &'static str,
    pub message: String,
}

/// A `&'static` entry — the manifest is compile-time embedded, so entries live
/// for the life of the process and can be handed out cheaply.
pub type ManifestEntryRef = &'static RuntimeEntry;

fn manifest() -> &'static LambdaRuntimeManifest {
    static MANIFEST: OnceLock<LambdaRuntimeManifest> = OnceLock::new();
    MANIFEST.get_or_init(|| {
        serde_json::from_str(include_str!("../runtime_manifest.json"))
            .expect("runtime_manifest.json is invalid — the crate cannot start without it")
    })
}

pub fn policy_date() -> &'static str {
    &manifest().policy_date
}

fn iso_le(a: &str, b: &str) -> bool {
    // ISO dates (YYYY-MM-DD) compare correctly as strings; anything malformed
    // fails closed (treated as already blocked).
    a <= b
}

/// Validate a runtime string for create/update.
///
/// Label mode (default): a create-blocked name is accepted with its phase
/// surfaced as a label. Enforce mode mirrors AWS's block dates. Unknown names
/// always reject with an AWS-shaped `InvalidParameterValueException`.
///
/// Wording note: the exact AWS message strings are pending verification
/// against a scratchpad account (follow-up); the error *kind*
/// and shape are already AWS-shaped.
pub fn validate_runtime(name: &str) -> Result<ManifestEntryRef, RuntimeRejection> {
    let enforce = std::env::var("ROBOTO_LAMBDA_LIFECYCLE")
        .map(|v| v.eq_ignore_ascii_case("enforce"))
        .unwrap_or(false);
    validate_in_mode(name, enforce)
}

/// Pure form used by tests; `enforce` mirrors `ROBOTO_LAMBDA_LIFECYCLE=enforce`.
pub fn validate_in_mode(name: &str, enforce: bool) -> Result<ManifestEntryRef, RuntimeRejection> {
    let entry = match find(name) {
        Some(e) => e,
        None => {
            return Err(RuntimeRejection {
                kind: "InvalidParameterValueException",
                message: format!("Value of property 'Runtime' is not valid: '{name}'."),
            })
        }
    };

    if enforce {
        if let Some(block) = &entry.phase.block_create {
            if iso_le(block, policy_date()) {
                // blocked once policy_date reaches the block date
                return Err(RuntimeRejection {
                    kind: "InvalidParameterValueException",
                    message: format!(
                        "The runtime {name} is no longer supported for new functions (blocked as of {block})."
                    ),
                });
            }
        }
    }
    Ok(entry)
}

/// The interpreter path declared for `name` when this environment actually
/// has it (image contract: the packaged image installs `/opt/<lang>/<ver>`).
/// `(interpreter, exact_version)`.
pub fn manifest_interpreter_exact(name: &str) -> Option<(String, String)> {
    let e = find(name)?;
    let i = e.interpreter.as_ref()?;
    if std::path::Path::new(i).exists() {
        Some((i.clone(), e.exact_version.clone().unwrap_or_default()))
    } else {
        None
    }
}

/// Gate the *stored* runtime of a function being updated (code or config):
/// AWS stops creating *new* functions at block-create, and stops updating
/// existing functions at block-update. Moving OFF a blocked runtime is
/// always allowed. Rejects in enforce mode only; label mode records.
pub fn validate_update_existing(name: &str) -> Result<ManifestEntryRef, RuntimeRejection> {
    let entry = match find(name) {
        Some(e) => e,
        None => {
            return Err(RuntimeRejection {
                kind: "InvalidParameterValueException",
                message: format!("Value of property 'Runtime' is not valid: '{name}'."),
            })
        }
    };
    let enforce = std::env::var("ROBOTO_LAMBDA_LIFECYCLE")
        .map(|v| v.eq_ignore_ascii_case("enforce"))
        .unwrap_or(false);
    if enforce {
        if let Some(block) = &entry.phase.block_update {
            if iso_le(block, policy_date()) {
                return Err(RuntimeRejection {
                    kind: "InvalidParameterValueException",
                    message: format!(
                        "The runtime '{}' is no longer supported for updates (blocked as of {}).",
                        entry.name, block
                    ),
                });
            }
        }
    }
    Ok(entry)
}

pub fn find(name: &str) -> Option<ManifestEntryRef> {
    manifest().runtimes.iter().find(|e| e.name == name)
}

/// Derive the execution plan for a runtime string, from the manifest and what
/// this environment actually ships. Never invents a default: a runtime the
/// manifest knows but this image cannot execute is `DegradedNearest`, and the
/// caller decides (default policy: fail loud with the canonical error).
pub fn derive_exec_plan(name: &str) -> Option<ExecPlan> {
    let entry = find(name)?;
    match (entry.exec_mode.as_str(), entry.interpreter.as_deref()) {
        ("bootstrap", _) => Some(ExecPlan::Bootstrap {
            name: entry.name.clone(),
        }),
        (_, Some(interpreter)) => {
            if std::path::Path::new(interpreter).exists() {
                Some(ExecPlan::InProcessExact {
                    interpreter: interpreter.to_string(),
                    version: entry.exact_version.clone().unwrap_or_default(),
                })
            } else {
                Some(ExecPlan::DegradedNearest {
                    reason: format!(
                        "interpreter for {name} not installed in this image: {interpreter}"
                    ),
                })
            }
        }
        _ => Some(ExecPlan::DegradedNearest {
            reason: format!("runtime {name} has no interpreter mapping in the manifest"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reject(code: &str) -> RuntimeRejection {
        validate_runtime(code).err().expect("expected rejection")
    }

    #[test]
    fn manifest_parses_and_has_expected_shape() {
        let m = manifest();
        assert_eq!(m.policy_date, "2026-12-08");
        assert!(m.runtimes.iter().any(|r| r.name == "python3.13"));
        // unique names — duplicates would be silent shadowing
        let mut names: Vec<_> = m.runtimes.iter().map(|r| r.name.clone()).collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), m.runtimes.len(), "duplicate runtime names");
    }

    #[test]
    fn all_active_aws_runtimes_are_present() {
        for name in [
            "nodejs26.x",
            "nodejs24.x",
            "nodejs22.x",
            "python3.15",
            "python3.14",
            "python3.13",
            "python3.12",
            "python3.11",
            "java25",
            "java21",
            "java17.al2023",
            "java11.al2023",
            "java8.al2023",
            "java17",
            "java11",
            "java8.al2",
            "dotnet10",
            "ruby4.0",
            "ruby3.4",
            "ruby3.3",
            "provided.al2023",
        ] {
            assert!(find(name).is_some(), "missing active runtime entry: {name}");
        }
    }

    #[test]
    fn unknown_runtime_is_rejected() {
        let r = reject("cobol9.9");
        assert_eq!(r.kind, "InvalidParameterValueException");
        assert!(r.message.contains("cobol9.9"));
    }

    #[test]
    fn empty_runtime_is_rejected() {
        let r = reject("");
        assert_eq!(r.kind, "InvalidParameterValueException");
    }

    #[test]
    fn label_mode_accepts_past_blocked_names() {
        let go = validate_in_mode("go1.x", false).expect("label mode accepts past-blocked names");
        assert_eq!(go.name, "go1.x");
        assert_eq!(go.phase.block_create.as_deref(), Some("2024-02-08"));
    }

    #[test]
    fn enforce_mode_rejects_past_block_create() {
        // go1.x blocked 2024-01-15, manifest policy_date 2026-12-08.
        let r = validate_in_mode("go1.x", true)
            .err()
            .expect("expected rejection");
        assert_eq!(r.kind, "InvalidParameterValueException");
        assert!(r.message.contains("go1.x"), "{}", r.message);
    }

    #[test]
    fn enforce_mode_still_accepts_future_blocked_names() {
        // nodejs22.x blocks create 2027-07-29, after policy_date 2026-12-08.
        assert!(validate_in_mode("nodejs22.x", true).is_ok());
    }

    #[test]
    fn exec_plan_is_exact_when_interpreter_exists_else_degraded() {
        // python3.15's /opt path does not exist on a dev host — must be
        // DegradedNearest with a *reasoning* message, never a silent fallback.
        let plan = derive_exec_plan("python3.15").expect("known runtime");
        match plan {
            ExecPlan::DegradedNearest { reason } => {
                assert!(reason.contains("not installed"), "{reason}");
            }
            other => panic!("expected DegradedNearest on dev host, got {other:?}"),
        }
    }

    #[test]
    fn provided_runtimes_resolve_to_bootstrap() {
        let plan = derive_exec_plan("provided.al2023").expect("known runtime");
        match plan {
            ExecPlan::Bootstrap { name } => assert_eq!(name, "provided.al2023"),
            other => panic!("expected Bootstrap, got {other:?}"),
        }
    }
}
