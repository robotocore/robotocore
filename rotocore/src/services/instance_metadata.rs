//! AWS Instance Metadata Service — moto-equivalent (the IMDS surface).
//!
//! Mirrors `moto/instance_metadata/{responses,urls}.py` in the deployed
//! fork `2016563fd`. The fork serves the link-local base
//! `http://169.254.169.254` but (measured live) answers the `/latest/…`
//! paths on the harness host too, so the routing arm matches by path —
//! IMDS requests carry no signature and no service marker.
//!
//! Paths (moto's `metadata_response` walk):
//! - `/latest/api/token` → `fake-imdsv2-token` (IMDSv2 token).
//! - `/latest/meta-data/` (empty after the strip) → `iam`.
//! - `iam` → the security-credentials catalog JSON
//!   (`{"security-credentials": {"default-role": {…}}}`).
//! - `iam/security-credentials/` → `default-role`.
//! - `iam/security-credentials/default-role` → the credential fields
//!   (`test-key` / `test-secret-key` / `test-session-token`, and an
//!   `Expiration` stamped UTC+1 day in `%Y-%m-%dT%H:%M:%SZ`).
//! - any member of moto's `INSTANCE_METADATA` map → its constant:
//!   ami-id `ami-moto-virtual`, instance-id `i-fake`,
//!   placement/availability-zone `us-east-1a`, mac `00:de:ad:be:ef:00`,
//!   local-ipv4 `127.0.0.1`, et cetera (the whole fork map).
//! - everything else rides moto's `NotImplementedError` → the werkzeug
//!   500 crash html (the twin's moto-crash-faithful mirror).
//!
//! Constants are the fork's, region-independent by design.

use once_cell::sync::Lazy;
use std::collections::HashMap;

use crate::proto::moto_crash_response;
use crate::{Request, Response};
use chrono::Utc;

const TOKEN: &str = "fake-imdsv2-token";

static METADATA: Lazy<HashMap<&'static str, &'static str>> = Lazy::new(|| {
    HashMap::from([
        ("ami-id", "ami-moto-virtual"),
        ("ami-launch-index", "0"),
        ("ami-manifest-path", "(unknown)"),
        ("hostname", "moto-instance.ec2.internal"),
        ("instance-action", "none"),
        ("instance-id", "i-fake"),
        ("instance-life-cycle", "on-demand"),
        ("instance-type", "moto.virtual"),
        ("local-hostname", "moto-instance.ec2.internal"),
        ("local-ipv4", "127.0.0.1"),
        ("mac", "00:de:ad:be:ef:00"),
        (
            "placement/availability-zone",
            "us-east-1a",
        ),
        ("placement/availability-zone-id", "use1-az1"),
        ("placement/region", "us-east-1"),
        ("profile", "default-hvm"),
        ("public-hostname", "moto-instance.compute-1.amazonaws.com"),
        ("public-ipv4", "198.51.100.1"),
        ("reservation-id", "r-moto-virtual"),
        ("security-groups", "moto-default"),
        // moto keeps `security-groups` last; the LEADING map order is
        // irrelevant on the wire (single-valued row look-ups).
    ])
});

pub fn dispatch(req: &Request) -> Option<Response> {
    match req.method.as_str() {
        "GET" | "PUT" | "POST" | "HEAD" => {}
        _ => return None,
    }
    let path = req.path.as_str();
    if path == "/latest/api/token" {
        // IMDSv2 token: any method rides moto's static token string
        let mut resp = Response::new(200, "text/plain", TOKEN.as_bytes().to_vec());
        return Some(resp);
    }
    if !req.path.starts_with("/latest/meta-data/") {
        return None;
    }
    let key = path
        .strip_prefix("/latest/meta-data/")
        .unwrap_or_default()
        .trim_end_matches('/')
        .to_string();

    let payload = if key.is_empty() {
        "iam".to_string()
    } else if key == "iam" {
        let tomorrow = Utc::now() + chrono::Duration::days(1);
        serde_json::json!({
            "security-credentials": {
                "default-role": credentials_json(&tomorrow.format("%Y-%m-%dT%H:%M:%SZ").to_string())
            }
        })
        .to_string()
    } else if key == "iam/security-credentials" || key == "iam/security-credentials/" {
        "default-role".to_string()
    } else if key == "iam/security-credentials/default-role" {
        let tomorrow = Utc::now() + chrono::Duration::days(1);
        serde_json::to_string(&credentials_json(
            &tomorrow.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        ))
        .unwrap_or_default()
    } else if let Some(&text) = METADATA.get(key.as_str()) {
        text.to_string()
    } else {
        // moto raises NotImplementedError → werkzeug's 500 crash html
        // (measured live); the twin mirrors the crash shape.
        return Some(moto_crash_response());
    };
    Some(Response::new(200, "text/plain", payload))
}

/// moto's IMDS credential skeleton (the fork's constant keys).
fn credentials_json(expiration: &str) -> serde_json::Value {
    serde_json::json!({
        "AccessKeyId": "test-key",
        "SecretAccessKey": "test-secret-key",
        "Token": "test-session-token",
        "Expiration": expiration,
    })
}

// wire helper re-exports for the test-only probes
#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap as Map;

    fn req(method: &str, path: &str) -> Request {
        Request {
            service: "instance-metadata".into(),
            operation: String::new(),
            method: method.into(),
            path: path.into(),
            query_string: String::new(),
            headers: Map::new(),
            body: Bytes::new(),
            account: 123456789012,
            region: "us-east-1".into(),
        }
    }

    #[test]
    fn imds_token_and_root_riders() {
        let token = dispatch(&req("PUT", "/latest/api/token")).unwrap();
        assert_eq!(std::str::from_utf8(&token.body).unwrap(), "fake-imdsv2-token");
        let root = dispatch(&req("GET", "/latest/meta-data/")).unwrap();
        assert_eq!(std::str::from_utf8(&root.body).unwrap(), "iam");
    }

    #[test]
    fn imds_map_members_and_credentials() {
        let id = dispatch(&req("GET", "/latest/meta-data/instance-id")).unwrap();
        assert_eq!(std::str::from_utf8(&id.body).unwrap(), "i-fake");
        let az = dispatch(&req(
            "GET",
            "/latest/meta-data/placement/availability-zone",
        ))
        .unwrap();
        assert_eq!(std::str::from_utf8(&az.body).unwrap(), "us-east-1a");

        let catalog = dispatch(&req("GET", "/latest/meta-data/iam")).unwrap();
        let body: serde_json::Value = serde_json::from_slice(&catalog.body).unwrap();
        assert_eq!(
            body["security-credentials"]["default-role"]["AccessKeyId"],
            "test-key"
        );
        let role = dispatch(&req(
            "GET",
            "/latest/meta-data/iam/security-credentials/default-role",
        ))
        .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&role.body).unwrap();
        assert!(body["Expiration"]
            .as_str()
            .unwrap()
            .ends_with("Z"));
    }

    #[test]
    fn imds_unknown_path_answers_the_fork_crash() {
        let resp = dispatch(&req("GET", "/latest/meta-data/never-path")).unwrap();
        assert_eq!(resp.status, 500);
    }
}
