//! AWS Marketplace Metering backend — moto-equivalent (json-1.1).
//!
//! Mirrors `moto/meteringmarketplace/{models,responses,urls}.py` in the
//! deployed fork `2016563fd`. One JSON-1.1 operation rides the bare root
//! path (the fork's `urls.py` routes `/` to the response class, which
//! dispatches by the protocol action):
//!
//! - **BatchMeterUsage** — posts a `ProductCode` + `UsageRecords` list;
//!   every record answers a `Result` of `{UsageRecord, MeteringRecordId,
//!   Status}`. The fork's `customers_by_product` maps are only fillable
//!   through moto's mock-api admin surface, which this backend does not
//!   serve — so live semantics are always `CustomerNotSubscribed` (the
//!   `DuplicateRecord` walk sits behind the subscription check and is
//!   therefore unreachable; ported verbatim, dead arms and all).
//!   The timestamp rides moto's datetime round-trip:
//!   `2026-12-07T00:00:00Z` re-emits as `2026-12-07 00:00:00+00:00`.
//!   `MeteringRecordId` is a dash-free v4 uuid hex.
//!
//! State is per (account, region).

use once_cell::sync::Lazy;
use std::collections::BTreeMap;
use uuid::Uuid;

use crate::proto::parse_json_body;
use crate::store;
use crate::{Request, Response};

#[derive(Default)]
struct MeteringMarketplaceState {
    /// product code → subscribed customer identifiers. Only moto's
    /// mock-api admin surface can populate these, which this backend
    /// does not serve — so every record lands CustomerNotSubscribed.
    customers: BTreeMap<String, Vec<String>>,
    /// product code → recorded echoes (the fork's ResultDeque — kept
    /// for model parity; the duplicate walk is unreachable live).
    records: BTreeMap<String, Vec<serde_json::Value>>,
}

static SLOT: Lazy<store::Slot<MeteringMarketplaceState>> =
    Lazy::new(|| store::slot::<MeteringMarketplaceState>("meteringmarketplace"));

pub fn dispatch(req: &Request) -> Option<Response> {
    match req.operation.as_str() {
        "BatchMeterUsage" => Some(op_batch_meter_usage(req)),
        _ => None,
    }
}

/// moto's datetime round-trip: an ISO-8601 `Z` stamp re-emits as
/// `YYYY-MM-DD HH:MM:SS+00:00`; a json-1.1 client sends the stamp as an
/// epoch float and the fork's parse re-emits the same shape (measured
/// on the live fork).
fn normalize_timestamp_value(value: &serde_json::Value) -> String {
    if let Some(secs) = value.as_i64() {
        return chrono::DateTime::from_timestamp(secs, 0)
            .map(|dt| dt.format("%Y-%m-%d %H:%M:%S%:z").to_string())
            .unwrap_or_default();
    }
    if let Some(raw) = value.as_str() {
        return normalize_timestamp(raw);
    }
    value.to_string()
}

fn normalize_timestamp(raw: &str) -> String {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) {
        return dt.format("%Y-%m-%d %H:%M:%S%:z").to_string();
    }
    raw.to_string()
}

/// moto's `UsageRecord` echo members (the normalized stamp).
fn usage_record_json(usage: &serde_json::Value, timestamp: &str) -> serde_json::Value {
    serde_json::json!({
        "Timestamp": timestamp,
        "CustomerIdentifier": usage.get("CustomerIdentifier").cloned().unwrap_or(serde_json::Value::Null),
        "Dimension": usage.get("Dimension").cloned().unwrap_or(serde_json::Value::Null),
        "Quantity": usage.get("Quantity").cloned().unwrap_or(serde_json::Value::Null),
    })
}

fn op_batch_meter_usage(req: &Request) -> Response {
    let account = req.account;
    let region = req.region.clone();
    let body = parse_json_body(&req.body);
    let product_code = body
        .get("ProductCode")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let usage_records = body
        .get("UsageRecords")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    let mut slot_guard = SLOT.write();
    let s = slot_guard.entry((account, region)).or_default();
    let mut results = Vec::with_capacity(usage_records.len());
    for usage in &usage_records {
        let timestamp = normalize_timestamp_value(usage.get("Timestamp").unwrap_or(&serde_json::Value::Null));
        let customer = usage
            .get("CustomerIdentifier")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        // The fork's walk: `if not subscribed { CustomerNotSubscribed }
        // elif is_duplicate { DuplicateRecord }`. The subscription maps
        // are unreachable through this surface, so the status stays
        // CustomerNotSubscribed and the duplicate arm never fires.
        let is_subscribed = s
            .customers
            .entry(product_code.clone())
            .or_default()
            .iter()
            .any(|c| c == &customer);
        let status = if is_subscribed {
            "Success"
        } else {
            "CustomerNotSubscribed"
        };
        let record_id = Uuid::new_v4().simple().to_string();
        let record = usage_record_json(usage, &timestamp);
        results.push(serde_json::json!({
            "UsageRecord": record,
            "MeteringRecordId": record_id,
            "Status": status,
        }));
        s.records
            .entry(product_code.clone())
            .or_default()
            .push(record);
    }
    Response::json(
        200,
        serde_json::to_vec(&serde_json::json!({
            "Results": results,
            "UnprocessedRecords": [],
        }))
        .unwrap_or_else(|_| b"{}".to_vec()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use serde_json::json;

    fn request(body: serde_json::Value) -> Request {
        Request {
            service: "meteringmarketplace".into(),
            operation: "BatchMeterUsage".into(),
            method: "POST".into(),
            path: "/".into(),
            query_string: String::new(),
            headers: std::collections::HashMap::new(),
            body: Bytes::from(serde_json::to_vec(&body).unwrap()),
            account: 123456789012,
            region: "us-east-1".into(),
        }
    }

    /// The fork's live shape: the epoch-serialized json-1.1 stamp cold
    /// pads back as `YYYY-MM-DD HH:MM:SS+00:00`, statuses ride the
    /// unreachable subscription map, `MeteringRecordId` is a dash-free
    /// v4 hex, and the body wraps {Results, UnprocessedRecords}.
    #[test]
    fn batch_meter_usage_rides_the_fork_semantics() {
        let resp = dispatch(&request(json!({
            "ProductCode": "prod-1",
            "UsageRecords": [
                {"Timestamp": "2026-12-07T00:00:00Z", "CustomerIdentifier": "cust-1",
                 "Dimension": "users", "Quantity": 1},
                {"Timestamp": 1769904000i64, "CustomerIdentifier": "cust-2",
                 "Dimension": "seats", "Quantity": 3},
            ],
        })))
        .expect("BatchMeterUsage dispatches");
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        let results = body["Results"].as_array().unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(
            results[0]["UsageRecord"]["Timestamp"],
            "2026-12-07 00:00:00+00:00",
            "the ISO-Z stamp re-emits in moto's format"
        );
        // the epoch-seconds json-1.1 form parses to the same shape
        let stamp = chrono::DateTime::from_timestamp(1_769_904_000, 0)
            .map(|dt| dt.format("%Y-%m-%d %H:%M:%S%:z").to_string())
            .unwrap_or_default();
        assert_eq!(results[1]["UsageRecord"]["Timestamp"], stamp);
        for r in results {
            assert_eq!(r["Status"], "CustomerNotSubscribed");
            let id = r["MeteringRecordId"].as_str().unwrap();
            assert_eq!(id.len(), 32, "dash-free v4 uuid hex");
        }
        assert_eq!(body["UnprocessedRecords"], json!([]));
    }

    /// An empty UsageRecords list answers the empty Results envelope.
    #[test]
    fn batch_meter_usage_empty_batch() {
        let resp = dispatch(&request(json!({
            "ProductCode": "prod-1",
            "UsageRecords": [],
        })));
        let body: serde_json::Value =
            serde_json::from_slice(&dispatch(&request(json!({
                "ProductCode": "prod-1",
                "UsageRecords": [],
            })))
            .expect("dispatched")
            .body)
            .unwrap();
        assert_eq!(body["Results"], json!([]));
        assert_eq!(body["UnprocessedRecords"], json!([]));
        let _ = resp;
    }
}
