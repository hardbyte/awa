#!/usr/bin/env bash
# Build an application on one opentelemetry version against this checkout's
# awa crates, pin awa onto the application's copy, and check that a metric awa
# records through the global meter provider reaches the application's
# exporter.
#
# Usage: scripts/check-otel-range.sh <lowest | highest | opentelemetry minor, e.g. 0.30>
# lowest and highest are the first and last minors the workspace's
# opentelemetry requirement allows.
set -euo pipefail

usage="usage: $0 <lowest | highest | opentelemetry minor, e.g. 0.30>"
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
case "${1:?$usage}" in
    lowest)
        minor="$(sed -nE 's/^opentelemetry = \{ version = ">=([0-9]+\.[0-9]+).*/\1/p' "$repo/Cargo.toml")" ;;
    highest)
        below="$(sed -nE 's/^opentelemetry = \{ version = ">=[0-9.]+, <0\.([0-9]+)".*/\1/p' "$repo/Cargo.toml")"
        minor="${below:+0.$(( below - 1 ))}" ;;
    *) minor="$1" ;;
esac
[[ "$minor" =~ ^0\.[0-9]+$ ]] || { echo "could not resolve an opentelemetry minor from '$1'" >&2; exit 2; }
echo "checking opentelemetry $minor ($1)"
# tracing-opentelemetry 0.(N+1) is the release built on opentelemetry 0.N.
tracing_minor="0.$(( ${minor#0.} + 1 ))"
app="$(mktemp -d)"
trap 'rm -rf "$app"' EXIT

mkdir -p "$app/src"
cat > "$app/Cargo.toml" <<EOF
[package]
name = "otel-range-app"
version = "0.0.0"
edition = "2021"
publish = false

[dependencies]
awa-metrics = { path = "$repo/awa-metrics" }
awa-worker = { path = "$repo/awa-worker" }
opentelemetry = { version = "$minor", features = ["metrics"] }
opentelemetry_sdk = { version = "$minor", features = ["metrics", "testing"] }
sqlx = { version = "0.9", default-features = false, features = ["postgres"] }

[workspace]
EOF
cat > "$app/src/main.rs" <<'EOF'
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use std::time::Duration;

// Passing the application's provider to the client builder only compiles
// when awa and the application share one opentelemetry copy.
#[allow(dead_code)]
fn client_with_application_provider(pool: sqlx::PgPool, provider: &SdkMeterProvider) {
    let _ = awa_worker::Client::builder(pool).meter_provider(provider);
}

fn main() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_meter_provider(provider.clone());

    let metrics = awa_metrics::AwaMetrics::from_global();
    metrics.record_job_completed("otel_range_kind", "otel_range_queue", Duration::from_millis(5));
    provider.force_flush().expect("flush metrics");

    let exported = exporter.get_finished_metrics().expect("read metrics");
    let found = exported.iter().any(|resource| {
        resource.scope_metrics().any(|scope| {
            scope
                .metrics()
                .any(|metric| metric.name() == awa_metrics::names::JOB_COMPLETED)
        })
    });
    assert!(
        found,
        "awa's {} never reached the application's exporter",
        awa_metrics::names::JOB_COMPLETED
    );
    println!("awa metrics reach the application's provider");
}
EOF

cd "$app"
cargo generate-lockfile --quiet

version_of() {
    awk -v name="$1" '$0 == "name = \"" name "\"" { getline; gsub(/version = |"/, ""); print }' Cargo.lock
}

app_otel="$(version_of opentelemetry | grep "^$minor\." | head -1)"
# Cargo resolves awa's range to its newest version; pin awa's copies onto the
# application's, as the dashboard guide tells users to.
tracing_locked="$(version_of tracing-opentelemetry | head -1)"
if [[ -n "$tracing_locked" && "$tracing_locked" != "$tracing_minor".* ]]; then
    cargo update --quiet -p tracing-opentelemetry --precise "$tracing_minor.0"
fi
for other in $(version_of opentelemetry | grep -v "^$minor\."); do
    cargo update --quiet -p "opentelemetry@$other" --precise "$app_otel"
done

copies="$(version_of opentelemetry | wc -l)"
if [[ "$copies" -ne 1 ]]; then
    echo "awa and the application still use different opentelemetry copies: $(version_of opentelemetry | tr '\n' ' ')" >&2
    exit 1
fi
echo "opentelemetry $(version_of opentelemetry)${tracing_locked:+, tracing-opentelemetry $(version_of tracing-opentelemetry)}"

cargo run --quiet
