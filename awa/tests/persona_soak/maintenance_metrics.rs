//! Captures the maintenance leader's OpenTelemetry metrics, the due-work gauges it
//! publishes and the ring generation gauge of every runtime that may lead, and writes them to
//! `maintenance-metrics.jsonl`, one cumulative data point per line. The python persona runs
//! in its own process: it exports over OTLP to a receiver in this one, and its rows carry
//! that process's name as `process`. The claim-and-abandon process never leads and is not
//! covered.
//!
//! This process is also the one whose resident memory the soak gates, so the exporter
//! keeps no history: each export's selected data points are appended to the file as they
//! arrive, and only the latest point of each series is held for the summary.

use awa::model::{QueueStorage, QueueStorageConfig};
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::{
    MetricsService, MetricsServiceServer,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{any_value, KeyValue as ProtoKeyValue};
use opentelemetry_proto::tonic::metrics::v1::{metric, number_data_point, NumberDataPoint};
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const PREFIXES: [&str; 2] = ["awa.maintenance.", "awa.queue.due."];
const RING_GENERATION: &str = "awa.ring.generation";
const PRUNE_ATTEMPTS: &str = "awa.maintenance.prune.attempts";
const ROTATE_ATTEMPTS: &str = "awa.maintenance.rotate.attempts";
const PINNED_READY_AGE: &str = "awa.maintenance.prune.pinned_ready_age";
const CLAIM_CURSOR_ADVANCES: &str = "awa.maintenance.prune.claim_cursor_advances";
const EXPORT_EVERY: Duration = Duration::from_secs(10);
const FILE_NAME: &str = "maintenance-metrics.jsonl";
/// Where a runtime in another process sends its metrics; passed to that process.
pub const ENV_CHILD_ENDPOINT: &str = "SOAK_MAINTENANCE_METRICS_ENDPOINT";
/// A leader of hundreds of queues exports more than tonic's default of 4 MiB.
const MAX_EXPORT_BYTES: usize = 64 * 1024 * 1024;

static CHILD_ENDPOINT: OnceLock<String> = OnceLock::new();

/// The receiver's endpoint, once [`install`] has started it.
pub fn child_endpoint() -> Option<&'static str> {
    CHILD_ENDPOINT.get().map(String::as_str)
}

struct Sink {
    file: BufWriter<std::fs::File>,
    /// The first write error; later exports are dropped once the file is incomplete.
    error: Option<String>,
    /// Set by [`Capture::finish`]. The periodic reader keeps exporting after it, and a
    /// row half written while [`Capture::rows`] reads the file would fail the read.
    finished: bool,
    summary: Accumulator,
}

impl Sink {
    fn append(&mut self, rows: &[Value]) {
        if self.finished || self.error.is_some() {
            return;
        }
        for row in rows {
            if let Err(error) = writeln!(self.file, "{row}") {
                self.error = Some(error.to_string());
                return;
            }
            self.summary.add(row);
        }
    }
}

/// Appends each export's selected data points to the file and folds them into the
/// summary, then drops them.
#[derive(Clone)]
struct StreamingExporter(Arc<Mutex<Sink>>);

impl PushMetricExporter for StreamingExporter {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        self.0
            .lock()
            .map_err(|_| OTelSdkError::InternalFailure("metrics sink poisoned".into()))?
            .append(&selected_rows(metrics));
        Ok(())
    }

    fn force_flush(&self) -> OTelSdkResult {
        let mut sink = self
            .0
            .lock()
            .map_err(|_| OTelSdkError::InternalFailure("metrics sink poisoned".into()))?;
        sink.file
            .flush()
            .map_err(|error| OTelSdkError::InternalFailure(error.to_string()))
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        self.force_flush()
    }

    fn temporality(&self) -> Temporality {
        Temporality::Cumulative
    }
}

/// Takes the OTLP exports of runtimes in other processes.
struct Receiver(Arc<Mutex<Sink>>);

#[tonic::async_trait]
impl MetricsService for Receiver {
    async fn export(
        &self,
        request: tonic::Request<ExportMetricsServiceRequest>,
    ) -> Result<tonic::Response<ExportMetricsServiceResponse>, tonic::Status> {
        let rows = received_rows(&request.into_inner());
        self.0
            .lock()
            .map_err(|_| tonic::Status::internal("metrics sink poisoned"))?
            .append(&rows);
        Ok(tonic::Response::new(ExportMetricsServiceResponse::default()))
    }
}

/// Serves [`Receiver`] on a free local port and returns its endpoint.
fn receive(sink: Arc<Mutex<Sink>>) -> std::io::Result<String> {
    let incoming = tonic::transport::server::TcpIncoming::bind(([127, 0, 0, 1], 0).into())?;
    let endpoint = format!("http://{}", incoming.local_addr()?);
    let service =
        MetricsServiceServer::new(Receiver(sink)).max_decoding_message_size(MAX_EXPORT_BYTES);
    tokio::spawn(async move {
        if let Err(error) = tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await
        {
            eprintln!("maintenance metrics receiver stopped: {error}");
        }
    });
    Ok(endpoint)
}

pub struct Capture {
    dir: PathBuf,
    sink: Arc<Mutex<Sink>>,
    provider: SdkMeterProvider,
}

/// Creates `maintenance-metrics.jsonl` in `dir` and installs the global meter provider
/// that streams into it, and the receiver for runtimes in other processes. Call inside a
/// tokio runtime, before any awa runtime is built.
pub fn install(dir: &Path) -> std::io::Result<Capture> {
    let capture = capture(dir)?;
    let endpoint = receive(capture.sink.clone())?;
    let _ = CHILD_ENDPOINT.set(endpoint);
    opentelemetry::global::set_meter_provider(capture.provider.clone());
    Ok(capture)
}

fn capture(dir: &Path) -> std::io::Result<Capture> {
    std::fs::create_dir_all(dir)?;
    let sink = Arc::new(Mutex::new(Sink {
        file: BufWriter::new(std::fs::File::create(dir.join(FILE_NAME))?),
        error: None,
        finished: false,
        summary: Accumulator::default(),
    }));
    let reader = PeriodicReader::builder(StreamingExporter(sink.clone()))
        .with_interval(EXPORT_EVERY)
        .build();
    let provider = SdkMeterProvider::builder().with_reader(reader).build();
    Ok(Capture {
        dir: dir.to_path_buf(),
        sink,
        provider,
    })
}

fn epoch_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

fn attributes<'a>(attributes: impl Iterator<Item = &'a opentelemetry::KeyValue>) -> Value {
    let mut map = Map::new();
    for attribute in attributes {
        map.insert(
            attribute.key.as_str().to_string(),
            Value::String(attribute.value.as_str().into_owned()),
        );
    }
    Value::Object(map)
}

macro_rules! rows {
    ($name:expr, $data:expr, $rows:expr) => {
        match $data {
            MetricData::Sum(sum) => {
                let at = epoch_ms(sum.time());
                for point in sum.data_points() {
                    $rows.push(json!({
                        "at_ms": at, "name": $name, "kind": "sum",
                        "attributes": attributes(point.attributes()),
                        "value": point.value(),
                    }));
                }
            }
            MetricData::Gauge(gauge) => {
                let at = epoch_ms(gauge.time());
                for point in gauge.data_points() {
                    $rows.push(json!({
                        "at_ms": at, "name": $name, "kind": "gauge",
                        "attributes": attributes(point.attributes()),
                        "value": point.value(),
                    }));
                }
            }
            MetricData::Histogram(histogram) => {
                let at = epoch_ms(histogram.time());
                for point in histogram.data_points() {
                    $rows.push(json!({
                        "at_ms": at, "name": $name, "kind": "histogram",
                        "attributes": attributes(point.attributes()),
                        "count": point.count(), "sum": point.sum(),
                        "max": point.max(),
                        "bounds": point.bounds().collect::<Vec<_>>(),
                        "bucket_counts": point.bucket_counts().collect::<Vec<_>>(),
                    }));
                }
            }
            MetricData::ExponentialHistogram(_) => {}
        }
    };
}

/// The selected data points of one export, one JSON row each.
fn selected_rows(metrics: &ResourceMetrics) -> Vec<Value> {
    let mut rows: Vec<Value> = Vec::new();
    for scope in metrics.scope_metrics() {
        for metric in scope.metrics() {
            let name = metric.name();
            if !selected(name) {
                continue;
            }
            match metric.data() {
                AggregatedMetrics::F64(data) => rows!(name, data, rows),
                AggregatedMetrics::U64(data) => rows!(name, data, rows),
                AggregatedMetrics::I64(data) => rows!(name, data, rows),
            }
        }
    }
    rows
}

fn selected(name: &str) -> bool {
    name == RING_GENERATION || PREFIXES.iter().any(|prefix| name.starts_with(prefix))
}

fn proto_text(value: &any_value::Value) -> String {
    match value {
        any_value::Value::StringValue(text) => text.clone(),
        any_value::Value::BoolValue(value) => value.to_string(),
        any_value::Value::IntValue(value) => value.to_string(),
        any_value::Value::DoubleValue(value) => value.to_string(),
        other => format!("{other:?}"),
    }
}

/// `attributes` in the shape and key order the in-process rows have.
fn proto_attributes(attributes: &[ProtoKeyValue]) -> Value {
    let mut map = Map::new();
    for attribute in attributes {
        if let Some(value) = attribute.value.as_ref().and_then(|any| any.value.as_ref()) {
            map.insert(attribute.key.clone(), Value::String(proto_text(value)));
        }
    }
    Value::Object(map)
}

fn proto_number(point: &NumberDataPoint) -> Value {
    match point.value {
        Some(number_data_point::Value::AsInt(value)) => json!(value),
        Some(number_data_point::Value::AsDouble(value)) => json!(value),
        None => Value::Null,
    }
}

/// The selected data points of one OTLP export, in the shape of [`selected_rows`] plus the
/// exporting process's `service.name`.
fn received_rows(request: &ExportMetricsServiceRequest) -> Vec<Value> {
    let mut rows = Vec::new();
    for resource in &request.resource_metrics {
        let process = resource
            .resource
            .iter()
            .flat_map(|resource| &resource.attributes)
            .find(|attribute| attribute.key == "service.name")
            .and_then(|attribute| attribute.value.as_ref()?.value.as_ref())
            .map_or_else(|| "unnamed".to_string(), proto_text);
        for metric in resource
            .scope_metrics
            .iter()
            .flat_map(|scope| &scope.metrics)
            .filter(|metric| selected(&metric.name))
        {
            let mut numbers = |kind: &str, points: &[NumberDataPoint]| {
                rows.extend(points.iter().map(|point| {
                    json!({
                        "at_ms": point.time_unix_nano / 1_000_000, "process": process,
                        "name": metric.name, "kind": kind,
                        "attributes": proto_attributes(&point.attributes),
                        "value": proto_number(point),
                    })
                }));
            };
            match &metric.data {
                Some(metric::Data::Sum(sum)) => numbers("sum", &sum.data_points),
                Some(metric::Data::Gauge(gauge)) => numbers("gauge", &gauge.data_points),
                Some(metric::Data::Histogram(histogram)) => {
                    rows.extend(histogram.data_points.iter().map(|point| {
                        json!({
                            "at_ms": point.time_unix_nano / 1_000_000, "process": process,
                            "name": metric.name, "kind": "histogram",
                            "attributes": proto_attributes(&point.attributes),
                            "count": point.count, "sum": point.sum, "max": point.max,
                            "bounds": point.explicit_bounds,
                            "bucket_counts": point.bucket_counts,
                        })
                    }));
                }
                _ => {}
            }
        }
    }
    rows
}

impl Capture {
    /// Exports once more, completes `maintenance-metrics.jsonl` and returns the summary of
    /// its rows. `pinning_lanes_at_end` is left for the caller to read from storage.
    pub fn finish(&self) -> Result<Summary, String> {
        let _ = self.provider.force_flush();
        let mut sink = self.sink.lock().map_err(|_| "metrics sink poisoned")?;
        if let Err(error) = sink.file.flush() {
            sink.error.get_or_insert(error.to_string());
        }
        sink.finished = true;
        match &sink.error {
            Some(error) => Err(format!("could not write {FILE_NAME}: {error}")),
            None => Ok(sink.summary.summary()),
        }
    }

    /// The rows of the completed file, read one at a time: after a 12-hour run the file
    /// holds gigabytes, and its rows as JSON values take several times that.
    pub fn rows(&self) -> Result<impl Iterator<Item = Result<Value, String>>, String> {
        fn read(error: impl std::fmt::Display) -> String {
            format!("could not read {FILE_NAME}: {error}")
        }
        let file = std::fs::File::open(self.dir.join(FILE_NAME)).map_err(read)?;
        Ok(BufReader::new(file)
            .lines()
            .map(|line| serde_json::from_str(&line.map_err(read)?).map_err(read)))
    }
}

/// Lanes holding ready rows at or past their claim cursor in the oldest sealed queue ring
/// slot, read from storage. The pinned-age gauge cannot answer this at the end of a run:
/// a leader zeroes it when it gives up leadership, pinned or not.
pub async fn pinning_lanes_now(pool: &sqlx::PgPool, schema: &str) -> Result<usize, String> {
    let store = QueueStorage::new(QueueStorageConfig {
        schema: schema.to_string(),
        ..QueueStorageConfig::default()
    })
    .map_err(|error| error.to_string())?;
    let pin = store
        .queue_ring_pin(pool)
        .await
        .map_err(|error| error.to_string())?;
    Ok(pin.map_or(0, |pin| pin.lanes.len()))
}

/// The ring metrics of a run, read from the captured cumulative data points.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Summary {
    /// `awa.maintenance.prune.attempts` by `ring/outcome`, summed over reasons.
    pub prune_attempts: BTreeMap<String, u64>,
    /// `awa.maintenance.rotate.attempts` by `ring/outcome`, summed over blockers, so a
    /// busy skip counts once per kind of row that blocked it.
    pub rotate_attempts: BTreeMap<String, u64>,
    /// `awa.ring.generation` by ring: the lowest and the highest value recorded. A runtime
    /// that no longer leads repeats its last value, so the latest row is not the newest.
    pub ring_generation: BTreeMap<String, (i64, i64)>,
    /// `awa.maintenance.prune.claim_cursor_advances` by `awa.ring.outcome`, summed over
    /// lanes; `None` when no runtime recorded it.
    pub claim_cursor_advances: Option<BTreeMap<String, u64>>,
    /// Lanes `awa.maintenance.prune.pinned_ready_age` reported pinning the queue ring at
    /// any export.
    pub pinning_lanes: usize,
    /// Lanes pinning the queue ring once the runtimes had stopped, read from storage;
    /// `None` when that read failed.
    pub pinning_lanes_at_end: Option<usize>,
    /// The largest `awa.maintenance.prune.pinned_ready_age` recorded, in seconds.
    pub oldest_pinned_ready_age_seconds: Option<f64>,
}

fn attribute<'a>(row: &'a Value, key: &str) -> &'a str {
    row["attributes"][key].as_str().unwrap_or("none")
}

fn ring_and_outcome(row: &Value) -> String {
    format!(
        "{}/{}",
        attribute(row, "awa.ring"),
        attribute(row, "awa.ring.outcome")
    )
}

/// Folds rows into a [`Summary`] one at a time. It holds a hash and the latest count of each
/// series, so its size follows the number of series, not the length of the run. Every
/// restart of the python process adds its series once more.
#[derive(Default)]
struct Accumulator {
    ring_generation: BTreeMap<String, (i64, i64)>,
    pinning_lanes: BTreeSet<String>,
    oldest_pinned_ready_age_seconds: Option<f64>,
    /// (metric, ring and outcome) -> count over all processes.
    totals: BTreeMap<(String, String), u64>,
    /// Each export repeats every series cumulatively, in export order, so a row adds to its
    /// total what the series grew by since its last one.
    last: HashMap<u64, u64>,
}

impl Accumulator {
    fn add(&mut self, row: &Value) {
        let name = row["name"].as_str().unwrap_or_default();
        let series = row["attributes"].to_string();
        match name {
            RING_GENERATION => {
                let generation = row["value"].as_i64().unwrap_or_default();
                self.ring_generation
                    .entry(attribute(row, "awa.ring").to_string())
                    .and_modify(|(lowest, highest)| {
                        *lowest = generation.min(*lowest);
                        *highest = generation.max(*highest);
                    })
                    .or_insert((generation, generation));
            }
            PINNED_READY_AGE => {
                let age_seconds = row["value"].as_f64().unwrap_or_default();
                if age_seconds > 0.0 {
                    self.pinning_lanes.insert(series.clone());
                    self.oldest_pinned_ready_age_seconds = Some(
                        self.oldest_pinned_ready_age_seconds
                            .unwrap_or_default()
                            .max(age_seconds),
                    );
                }
            }
            _ => {}
        }
        if matches!(
            name,
            PRUNE_ATTEMPTS | ROTATE_ATTEMPTS | CLAIM_CURSOR_ADVANCES
        ) {
            let group = if name == CLAIM_CURSOR_ADVANCES {
                attribute(row, "awa.ring.outcome").to_string()
            } else {
                ring_and_outcome(row)
            };
            let value = row["value"].as_u64().unwrap_or_default();
            let mut hasher = DefaultHasher::new();
            (row["process"].as_str(), name, &series).hash(&mut hasher);
            let last = self.last.insert(hasher.finish(), value).unwrap_or_default();
            *self.totals.entry((name.to_string(), group)).or_default() +=
                value.saturating_sub(last);
        }
    }

    fn summary(&self) -> Summary {
        let mut summary = Summary {
            ring_generation: self.ring_generation.clone(),
            pinning_lanes: self.pinning_lanes.len(),
            oldest_pinned_ready_age_seconds: self.oldest_pinned_ready_age_seconds,
            ..Summary::default()
        };
        for ((name, group), total) in &self.totals {
            let counts = match name.as_str() {
                PRUNE_ATTEMPTS => &mut summary.prune_attempts,
                ROTATE_ATTEMPTS => &mut summary.rotate_attempts,
                _ => summary
                    .claim_cursor_advances
                    .get_or_insert_with(BTreeMap::new),
            };
            counts.insert(group.clone(), *total);
        }
        summary
    }
}

impl Summary {
    #[cfg(test)]
    fn from_rows(rows: &[Value]) -> Self {
        let mut accumulator = Accumulator::default();
        for row in rows {
            accumulator.add(row);
        }
        accumulator.summary()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(name: &str, attributes: Value, value: Value) -> Value {
        json!({"at_ms": 0, "name": name, "kind": "sum", "attributes": attributes, "value": value})
    }

    #[test]
    fn summary_reads_the_last_cumulative_point_of_each_series() {
        let pruned =
            json!({"awa.ring": "queue", "awa.ring.outcome": "pruned", "awa.ring.reason": "none"});
        let skipped = json!({"awa.ring": "queue", "awa.ring.outcome": "skipped_active", "awa.ring.reason": "queue.pending_ready"});
        let lane = |queue: &str| json!({"awa.ring": "queue", "awa.job.queue": queue, "awa.job.priority": "2", "awa.queue.enqueue_shard": "0"});
        let rows = [
            row(PRUNE_ATTEMPTS, pruned.clone(), json!(3)),
            row(PRUNE_ATTEMPTS, skipped.clone(), json!(1)),
            row(RING_GENERATION, json!({"awa.ring": "queue"}), json!(7)),
            row(PINNED_READY_AGE, lane("paused"), json!(12.5)),
            row(PINNED_READY_AGE, lane("starved"), json!(40.0)),
            row(PRUNE_ATTEMPTS, pruned, json!(5)),
            row(PRUNE_ATTEMPTS, skipped, json!(4)),
            row(RING_GENERATION, json!({"awa.ring": "queue"}), json!(19)),
            row(PINNED_READY_AGE, lane("paused"), json!(30.0)),
            row(PINNED_READY_AGE, lane("starved"), json!(0.0)),
        ];
        let summary = Summary::from_rows(&rows);
        assert_eq!(
            summary.prune_attempts,
            BTreeMap::from([
                ("queue/pruned".to_string(), 5),
                ("queue/skipped_active".to_string(), 4),
            ])
        );
        assert_eq!(
            summary.ring_generation,
            BTreeMap::from([("queue".to_string(), (7, 19))])
        );
        assert_eq!(summary.pinning_lanes, 2);
        assert_eq!(summary.pinning_lanes_at_end, None);
        assert_eq!(summary.oldest_pinned_ready_age_seconds, Some(40.0));
        assert_eq!(summary.claim_cursor_advances, None);
    }

    #[test]
    fn capture_streams_only_the_selected_metrics_to_the_file() {
        use opentelemetry::metrics::MeterProvider;
        let dir = std::env::temp_dir().join(format!(
            "awa-soak-maintenance-metrics-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let capture = capture(&dir).expect("create the capture");
        let meter = capture.provider.meter("soak-test");
        let attempts = meter.u64_counter(PRUNE_ATTEMPTS).build();
        let other = meter.u64_counter("awa.job.completed").build();
        let pruned = [
            opentelemetry::KeyValue::new("awa.ring", "queue"),
            opentelemetry::KeyValue::new("awa.ring.outcome", "pruned"),
        ];
        for _ in 0..3 {
            attempts.add(2, &pruned);
            other.add(1, &[]);
            capture.provider.force_flush().expect("export");
        }
        let summary = capture.finish().expect("finish the capture");
        assert_eq!(
            summary.prune_attempts,
            BTreeMap::from([("queue/pruned".to_string(), 6)])
        );
        attempts.add(2, &pruned);
        capture
            .provider
            .force_flush()
            .expect("export after the finish");
        let rows: Vec<Value> = capture
            .rows()
            .expect("open the file")
            .collect::<Result<_, _>>()
            .expect("read the file");
        assert!(rows.len() >= 3, "one row per export: {rows:?}");
        assert!(rows.iter().all(|row| row["name"] == PRUNE_ATTEMPTS));
        assert_eq!(rows.last().expect("a row")["value"], 6);
        let sink = capture.sink.lock().expect("sink");
        assert_eq!(
            sink.summary.last.len(),
            1,
            "one series, however many exports"
        );
        drop(sink);
        let _ = capture.provider.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn another_process_reaches_the_file_over_otlp() {
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_otlp::WithExportConfig;
        let dir = std::env::temp_dir().join(format!(
            "awa-soak-maintenance-receiver-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let capture = capture(&dir).expect("create the capture");
        let endpoint = receive(capture.sink.clone()).expect("start the receiver");
        let export_from = |process: &'static str, attempts: u64| {
            let exporter = opentelemetry_otlp::MetricExporter::builder()
                .with_tonic()
                .with_endpoint(&endpoint)
                .build()
                .expect("build the exporter");
            let provider = SdkMeterProvider::builder()
                .with_reader(PeriodicReader::builder(exporter).build())
                .with_resource(
                    opentelemetry_sdk::Resource::builder()
                        .with_service_name(process)
                        .build(),
                )
                .build();
            let meter = provider.meter("soak-test");
            let pruned = [
                opentelemetry::KeyValue::new("awa.ring", "queue"),
                opentelemetry::KeyValue::new("awa.ring.outcome", "pruned"),
            ];
            meter
                .u64_counter(PRUNE_ATTEMPTS)
                .build()
                .add(attempts, &pruned);
            meter
                .f64_gauge(PINNED_READY_AGE)
                .build()
                .record(12.5, &pruned);
            meter
                .f64_histogram("awa.maintenance.duration")
                .build()
                .record(0.25, &[]);
            meter.u64_counter("awa.job.completed").build().add(1, &[]);
            tokio::task::spawn_blocking(move || {
                provider.force_flush().expect("first export");
                provider.force_flush().expect("second export");
                let _ = provider.shutdown();
            })
        };
        export_from("python-1", 2).await.expect("first process");
        export_from("python-2", 3).await.expect("second process");
        let summary = capture.finish().expect("finish the capture");
        assert_eq!(
            summary.prune_attempts,
            BTreeMap::from([("queue/pruned".to_string(), 5)]),
            "repeated exports count once, and each process adds its own"
        );
        assert_eq!(summary.oldest_pinned_ready_age_seconds, Some(12.5));
        let rows: Vec<Value> = capture
            .rows()
            .expect("open the file")
            .collect::<Result<_, _>>()
            .expect("read the file");
        assert!(rows.iter().all(|row| row["name"] != "awa.job.completed"));
        assert!(rows
            .iter()
            .all(|row| row["at_ms"].as_u64().is_some_and(|at| at > 0)));
        let processes: BTreeSet<&str> = rows
            .iter()
            .filter_map(|row| row["process"].as_str())
            .collect();
        assert_eq!(processes, BTreeSet::from(["python-1", "python-2"]));
        assert!(rows
            .iter()
            .any(|row| row["kind"] == "histogram" && row["count"] == 1));
        let _ = capture.provider.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
