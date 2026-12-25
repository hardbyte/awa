//! Odd values in a request get a 4xx that says what is wrong, never a 500:
//! a 500 reads as "the server is broken" and pages an operator.
//!
//! Requires DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use axum::body::{to_bytes, Body};
use axum::http::Request;
use serde_json::json;
use tower::util::ServiceExt;

const BIG: &str = "9223372036854775807";
const SMALL: &str = "-9223372036854775808";
const LATE: &str = "%2B262142-12-31T23:59:59Z";
const UUID: &str = "00000000-0000-0000-0000-000000000000";

fn reads() -> Vec<String> {
    let long = "x".repeat(4_000);
    let mut uris: Vec<String> = [
        "/api/jobs/0",
        "/api/jobs/-1",
        "/api/jobs/99999999999999999999",
        "/api/jobs/abc",
        "/api/dlq/0",
        "/api/dlq/abc",
        "/api/queues/%00",
        "/api/queues/%FF",
        "/api/queues/%2F..%2F",
        "/api/batch-ops/x",
        "/api/batch-ops?limit=0",
        "/api/batch-ops?limit=-1",
        "/api/batch-ops?limit=abc",
        "/api/stats/timeseries?minutes=0",
        "/api/stats/timeseries?minutes=-1",
        "/api/stats/timeseries?minutes=2147483647",
        "/api/stats/timeseries?minutes=-2147483648",
        "/api/stats/outcomes?minutes=1440&bucket=60s&queue=%00",
        "/api/stats/outcomes?kind=%00",
        "/api/storage?history=maybe",
    ]
    .iter()
    .map(ToString::to_string)
    .collect();
    for id in [BIG, SMALL] {
        uris.push(format!("/api/jobs/{id}"));
        uris.push(format!("/api/dlq/{id}"));
        uris.push(format!("/api/batch-ops?limit={id}"));
    }
    uris.push(format!("/api/queues/{long}"));
    uris.push(format!(
        "/api/batch-ops?before_id={UUID}&before_submitted_at={LATE}"
    ));
    for path in ["/api/jobs", "/api/jobs/count", "/api/dlq"] {
        for query in [
            "limit=0".to_string(),
            "limit=-1".to_string(),
            format!("limit={BIG}"),
            format!("limit={SMALL}"),
            "before_id=0".to_string(),
            format!("before_id={BIG}"),
            format!("before_id={SMALL}"),
            format!("ids={BIG},{SMALL},0"),
            "ids=,,".to_string(),
            "kind=%00".to_string(),
            "queue=a%00b".to_string(),
            "tag=%00".to_string(),
            "cron=%00".to_string(),
            "reason=%00".to_string(),
            "kind=%FF".to_string(),
            format!("kind={long}"),
            format!("queue={long}"),
            format!("tag={long}"),
            format!("created_at_gte={LATE}"),
            format!("created_at_lt={LATE}"),
            "created_at_lt=-262143-01-01T00:00:00Z".to_string(),
            "created_at_gte=-4800-01-01T00:00:00Z".to_string(),
            "created_at_gte=2030-01-01T00:00:00Z&created_at_lt=2020-01-01T00:00:00Z".to_string(),
            format!("before_dlq_at={LATE}&before_id=1"),
            "before_dlq_at=2030-01-01T00:00:00Z".to_string(),
        ] {
            uris.push(format!("{path}?{query}"));
        }
    }
    uris
}

fn writes() -> Vec<(&'static str, String, serde_json::Value)> {
    let nul = "a\u{0}b";
    let ids = json!({ "ids": [i64::MAX, i64::MIN, 0] });
    let mut requests = vec![
        ("POST", format!("/api/jobs/{BIG}/retry"), json!({})),
        ("POST", format!("/api/jobs/{SMALL}/cancel"), json!({})),
        ("POST", "/api/jobs/bulk-retry".into(), ids.clone()),
        ("POST", "/api/jobs/bulk-cancel".into(), ids.clone()),
        ("POST", "/api/jobs/bulk-cancel".into(), json!({ "ids": [] })),
        (
            "POST",
            "/api/jobs/bulk-retry".into(),
            json!({ "ids": vec![1; 200_000] }),
        ),
        ("POST", "/api/queues/%00/pause".into(), json!({})),
        (
            "POST",
            "/api/queues/edge_q/pause".into(),
            json!({ "paused_by": nul }),
        ),
        ("POST", "/api/queues/%00/resume".into(), json!({})),
        ("POST", "/api/queues/%00/drain".into(), json!({})),
        ("POST", "/api/cron/%00/trigger".into(), json!({})),
        ("POST", "/api/cron/none/trigger".into(), json!({})),
        ("POST", "/api/cron/%00/pause".into(), json!({})),
        (
            "POST",
            "/api/cron/none/pause".into(),
            json!({ "paused_by": nul }),
        ),
        ("POST", "/api/cron/%00/resume".into(), json!({})),
        ("DELETE", format!("/api/dlq/{BIG}"), json!({})),
        (
            "POST",
            format!("/api/dlq/{BIG}/retry"),
            json!({ "priority": i16::MAX, "queue": nul }),
        ),
        (
            "POST",
            "/api/dlq/1/retry".into(),
            json!({ "run_at": "+262142-12-31T23:59:59Z" }),
        ),
        (
            "POST",
            "/api/dlq/bulk-move".into(),
            json!({ "queue": "edge_q", "reason": nul }),
        ),
        (
            "POST",
            "/api/dlq/bulk-move".into(),
            json!({ "queue": nul, "reason": "r" }),
        ),
        (
            "PATCH",
            format!("/api/batch-ops/{UUID}"),
            json!({ "state": "cancelling" }),
        ),
        (
            "POST",
            "/api/cron/owner-action".into(),
            json!({ "action": "adopt", "owner_id": nul, "name": nul }),
        ),
        (
            "POST",
            "/api/cron/owner-action".into(),
            json!({ "action": "retire", "name": nul, "apply": true }),
        ),
        (
            "POST",
            "/api/cron/owner-action".into(),
            json!({ "action": "restore_owner", "owner_id": "x", "actor": nul, "apply": true }),
        ),
    ];
    for path in ["bulk-retry", "bulk-purge"] {
        requests.push(("POST", format!("/api/dlq/{path}"), json!({ "queue": nul })));
        requests.push(("POST", format!("/api/dlq/{path}"), json!({ "tag": nul })));
    }
    for path in ["retry-matching", "purge-matching"] {
        requests.push((
            "POST",
            format!("/api/dlq/{path}"),
            json!({ "filter": { "queue": nul } }),
        ));
    }
    for path in ["/api/batch-ops", "/api/batch-ops/preview"] {
        for (kind, spec) in [
            ("cancel", json!({})),
            ("retry", json!({})),
            ("set_priority", json!({ "priority": i16::MAX })),
            ("set_priority", json!({ "priority": 0 })),
            ("move_queue", json!({ "queue": nul })),
            ("move_queue", json!({ "queue": "x".repeat(4_000) })),
            ("move_queue", json!({ "queue": "" })),
            ("move_to_dlq", json!({ "reason": nul })),
            ("discard", json!({})),
            ("retry_from_dlq", json!({})),
            ("purge_dlq", json!({})),
        ] {
            for filter in [
                json!({ "queue": "edge_q" }),
                json!({ "queue": nul }),
                json!({ "tag": [nul] }),
                json!({ "ids": [i64::MAX, i64::MIN] }),
                json!({ "created_at_lt": "+262142-12-31T23:59:59Z" }),
                json!({ "created_at_gte": "-200000-01-01T00:00:00Z" }),
            ] {
                requests.push((
                    "POST",
                    path.to_string(),
                    json!({
                        "op_kind": kind, "filter": filter, "spec": spec, "submitted_by": "edge"
                    }),
                ));
            }
        }
    }
    requests.push((
        "POST",
        "/api/batch-ops".into(),
        json!({
            "op_kind": "cancel", "filter": { "queue": "edge_q" }, "spec": {}, "submitted_by": nul
        }),
    ));
    for path in ["complete", "fail", "heartbeat"] {
        for id in [UUID, "x"] {
            requests.push((
                "POST",
                format!("/api/callbacks/{id}/{path}"),
                json!({
                    "payload": { "a": nul }, "error": nul, "timeout_seconds": 1e300
                }),
            ));
        }
    }
    requests
}

#[tokio::test]
async fn odd_values_are_never_a_server_error() {
    let pool = awa_testing::setup::setup(4).await;
    awa_testing::setup::activate_queue_storage(&pool).await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let mut requests: Vec<_> = reads()
        .into_iter()
        .map(|uri| ("GET", uri, serde_json::Value::Null))
        .collect();
    requests.extend(writes());

    let mut broken = Vec::new();
    for (method, uri, body) in requests {
        let shown: String = format!("{method} {uri} {body}").chars().take(200).collect();
        let request = Request::builder()
            .method(method)
            .uri(&uri)
            .header("content-type", "application/json")
            .body(if body.is_null() {
                Body::empty()
            } else {
                Body::from(body.to_string())
            })
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        println!(
            "{status} {shown}  =>  {}",
            String::from_utf8_lossy(&bytes[..bytes.len().min(160)])
        );
        if status.is_server_error() {
            broken.push(format!("{status} {shown}"));
        }
    }
    assert!(broken.is_empty(), "server errors:\n{}", broken.join("\n"));
}
