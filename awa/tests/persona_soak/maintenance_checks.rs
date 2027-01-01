//! Maintenance progress, judged from the captured maintenance metrics
//! (`maintenance-metrics.jsonl`) against the declared intents:
//!
//! - every ring's `awa.ring.generation` keeps advancing, unless rotation reports the ring
//!   idle or filling, or the ready lanes pinning it are explained. A captured leader
//!   that records no rotation outcome at all is stuck, not idle;
//! - prune `blocked` does not rise while `pruned` stays flat (#721);
//! - a ready lane pinning the queue ring for longer than a bound is explained by declared
//!   intent on its queue or by claims still moving through that lane;
//! - after an operator operation on a pinning lane, the pin clears within a bound.
//!
//! The capture covers the runtimes in this process and the python persona's. Each process
//! repeats its last gauge values after it stops leading, so a lane is judged only at
//! exports where the process reporting it was pruning, and a ring's generation is the
//! highest any process has reported. A leader also zeroes the pinned-age gauge as it steps
//! down, so whether a pin cleared is read from storage ([`sample`]), as is which session
//! leads.

use super::intent::{logical, Intent, IntentSpan};
use super::shared::Shared;
use super::stop::Stop;
use awa::model::{QueueStorage, QueueStorageConfig};
use serde::Serialize;
use serde_json::Value;
use sqlx::PgPool;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// When the oracle saw each lane's claim cursor move.
pub type Moves = HashMap<Lane, Vec<i64>>;

#[derive(Default)]
pub struct ProgressLog {
    /// lane -> (last cursor, when it moved)
    lanes: Mutex<HashMap<Lane, (i64, Vec<i64>)>>,
}

impl ProgressLog {
    pub fn observe(&self, lane: Lane, cursor: i64, at_ms: i64) {
        let mut lanes = self.lanes.lock().expect("progress log");
        let (last, moves) = lanes.entry(lane).or_insert_with(|| (cursor, Vec::new()));
        if *last != cursor {
            *last = cursor;
            moves.push(at_ms);
        }
    }

    pub fn snapshot(&self) -> Moves {
        self.lanes
            .lock()
            .expect("progress log")
            .iter()
            .map(|(lane, (_, moves))| (lane.clone(), moves.clone()))
            .collect()
    }
}

/// The oldest sealed queue ring slot and the lanes pinning it, read from storage.
#[derive(Debug, Clone, Default)]
pub struct PinSample {
    pub at_ms: i64,
    pub generation: i64,
    pub lanes: BTreeSet<Lane>,
}

/// Which kind of session held the maintenance lock at a sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Leader {
    /// A runtime whose metrics the capture covers.
    Captured,
    Elsewhere,
    None,
}

#[derive(Default)]
pub struct RingLog {
    pins: Mutex<Vec<PinSample>>,
    leaders: Mutex<Vec<(i64, Leader)>>,
}

const SAMPLE_EVERY: Duration = Duration::from_secs(10);
/// `MaintenanceService`'s leader election lock.
pub const LEADER_LOCK_KEY: i64 = 0x4157_415f_4d41_494e;

/// Reads the queue ring's pin and the maintenance leader every ten seconds until `stop`.
pub async fn sample(shared: Arc<Shared>, pool: PgPool, stop: Stop) {
    let store = QueueStorage::new(QueueStorageConfig {
        schema: shared
            .info
            .queue_storage_schema
            .clone()
            .unwrap_or_else(|| "awa".into()),
        ..QueueStorageConfig::default()
    });
    let store = match store {
        Ok(store) => store,
        Err(error) => {
            shared.incomplete(format!("queue ring sampler: {error}"), vec![]);
            return;
        }
    };
    loop {
        match store.queue_ring_pin(&pool).await {
            Ok(pin) => {
                shared.check_answered("queue_ring_pin");
                let at_ms = shared.now_ms();
                let pin = pin.map_or_else(PinSample::default, |pin| PinSample {
                    at_ms,
                    generation: pin.generation,
                    lanes: pin
                        .lanes
                        .into_iter()
                        .map(|lane| Lane::new(lane.queue, lane.priority, lane.enqueue_shard))
                        .collect(),
                });
                shared
                    .rings
                    .pins
                    .lock()
                    .expect("ring pins")
                    .push(PinSample { at_ms, ..pin });
            }
            Err(awa::AwaError::Database(error)) => {
                shared.oracle_query_failed("queue_ring_pin", &error)
            }
            Err(error) => shared.incomplete(format!("queue ring pin: {error}"), vec![]),
        }
        let leader: Result<Option<String>, _> = sqlx::query_scalar(
            "SELECT a.application_name
             FROM pg_locks l JOIN pg_stat_activity a USING (pid)
             WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
               AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
               AND l.classid::bigint = $1 AND l.objid::bigint = $2
             LIMIT 1",
        )
        .bind(LEADER_LOCK_KEY >> 32)
        .bind(LEADER_LOCK_KEY & 0xffff_ffff)
        .fetch_optional(&pool)
        .await;
        match leader {
            Ok(application) => {
                shared.check_answered("maintenance_leader");
                let fleets: Vec<String> = shared
                    .fleets
                    .lock()
                    .expect("fleets")
                    .keys()
                    .cloned()
                    .collect();
                let leader = match application {
                    None => Leader::None,
                    Some(application)
                        if application == super::personas::python::APPLICATION
                            || super::resources::runtime_host_of(&application, &fleets)
                                .is_some() =>
                    {
                        Leader::Captured
                    }
                    Some(_) => Leader::Elsewhere,
                };
                shared
                    .rings
                    .leaders
                    .lock()
                    .expect("leaders")
                    .push((shared.now_ms(), leader));
            }
            Err(error) => shared.oracle_query_failed("maintenance_leader", &error),
        }
        if stop.sleep(SAMPLE_EVERY).await {
            return;
        }
    }
}

const RING_GENERATION: &str = "awa.ring.generation";
const PRUNE_ATTEMPTS: &str = "awa.maintenance.prune.attempts";
const ROTATE_ATTEMPTS: &str = "awa.maintenance.rotate.attempts";
const PINNED_READY_AGE: &str = "awa.maintenance.prune.pinned_ready_age";
/// A process counts as leading at an export when it recorded a queue-ring prune attempt
/// within this long before it.
const LEADING_WITHIN_MS: i64 = 30_000;
/// A leader records a rotation outcome for every ring far more often than this, idle rings
/// included, so none in this long means its rotation is not running.
const ROTATION_SILENT_MS: i64 = 60_000;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct Lane {
    pub queue: String,
    pub priority: String,
    pub shard: String,
}

impl Lane {
    pub fn new(queue: String, priority: i16, shard: i16) -> Self {
        Self {
            queue,
            priority: priority.to_string(),
            shard: shard.to_string(),
        }
    }
}

/// (metric, ring, outcome).
type CounterKey = (String, String, String);

/// The captured series, in run time.
#[derive(Default, Debug)]
pub struct Series {
    /// ring -> (at_ms, highest generation any process had reported)
    generation: BTreeMap<String, Vec<(i64, i64)>>,
    /// (metric, ring, outcome) -> (at_ms, cumulative over every process and attribute set)
    counters: BTreeMap<CounterKey, Vec<(i64, f64)>>,
    /// process -> (at_ms, its cumulative queue-ring prune attempts)
    pruning: BTreeMap<String, Vec<(i64, f64)>>,
    /// lane -> process -> (at_ms, age seconds)
    pins: BTreeMap<Lane, BTreeMap<String, Vec<(i64, f64)>>>,
}

/// The sum of several cumulative series, each in any order, as one in time order.
fn summed(series: impl IntoIterator<Item = Vec<(i64, f64)>>) -> Vec<(i64, f64)> {
    let mut steps: Vec<(i64, f64)> = Vec::new();
    for mut points in series {
        points.sort_by_key(|point| point.0);
        let mut last = 0.0;
        for (at_ms, value) in points {
            steps.push((at_ms, value - last));
            last = value;
        }
    }
    steps.sort_by_key(|step| step.0);
    let mut total = 0.0;
    let mut sums: Vec<(i64, f64)> = Vec::new();
    for (at_ms, step) in steps {
        total += step;
        match sums.last_mut() {
            Some(last) if last.0 == at_ms => last.1 = total,
            _ => sums.push((at_ms, total)),
        }
    }
    sums
}

fn attribute(row: &Value, key: &str) -> String {
    match &row["attributes"][key] {
        Value::String(text) => text.clone(),
        Value::Null => "none".into(),
        other => other.to_string(),
    }
}

/// The last of `points`, which are in time order, at or before `at_ms`.
fn latest(points: &[(i64, f64)], at_ms: i64) -> Option<&(i64, f64)> {
    points[..points.partition_point(|point| point.0 <= at_ms)].last()
}

impl Series {
    /// Keeps only the points the checks read, so `rows` can come straight from the file.
    /// `epoch_offset_ms` is the epoch time of the run's start.
    pub fn from_rows(
        rows: impl IntoIterator<Item = Result<Value, String>>,
        epoch_offset_ms: i64,
    ) -> Result<Self, String> {
        let mut series = Series::default();
        // (process, attribute set) -> points, by counter.
        type Sets = BTreeMap<(String, String), Vec<(i64, f64)>>;
        let mut counters: BTreeMap<CounterKey, Sets> = BTreeMap::new();
        for row in rows {
            let row = &row?;
            let process = row["process"].as_str().unwrap_or_default().to_string();
            let at_ms = row["at_ms"].as_i64().unwrap_or_default() - epoch_offset_ms;
            let name = row["name"].as_str().unwrap_or_default();
            let value = row["value"].as_f64().unwrap_or_default();
            match name {
                RING_GENERATION => series
                    .generation
                    .entry(attribute(row, "awa.ring"))
                    .or_default()
                    .push((at_ms, value as i64)),
                PRUNE_ATTEMPTS | ROTATE_ATTEMPTS => counters
                    .entry((
                        name.to_string(),
                        attribute(row, "awa.ring"),
                        attribute(row, "awa.ring.outcome"),
                    ))
                    .or_default()
                    .entry((process, row["attributes"].to_string()))
                    .or_default()
                    .push((at_ms, value)),
                PINNED_READY_AGE => series
                    .pins
                    .entry(Lane {
                        queue: attribute(row, "awa.job.queue"),
                        priority: attribute(row, "awa.job.priority"),
                        shard: attribute(row, "awa.queue.enqueue_shard"),
                    })
                    .or_default()
                    .entry(process)
                    .or_default()
                    .push((at_ms, value)),
                _ => {}
            }
        }
        for points in series.generation.values_mut() {
            points.sort_unstable();
            let mut highest = i64::MIN;
            for (_, generation) in points {
                highest = highest.max(*generation);
                *generation = highest;
            }
        }
        for points in series
            .pins
            .values_mut()
            .flat_map(|processes| processes.values_mut())
        {
            points.sort_by_key(|point| point.0);
        }
        let mut pruning: BTreeMap<String, Vec<Vec<(i64, f64)>>> = BTreeMap::new();
        for ((metric, ring, _), sets) in &counters {
            if metric == PRUNE_ATTEMPTS && ring == "queue" {
                for ((process, _), points) in sets {
                    pruning
                        .entry(process.clone())
                        .or_default()
                        .push(points.clone());
                }
            }
        }
        series.pruning = pruning
            .into_iter()
            .map(|(process, sets)| (process, summed(sets)))
            .collect();
        series.counters = counters
            .into_iter()
            .map(|(key, sets)| (key, summed(sets.into_values())))
            .collect();
        Ok(series)
    }

    /// The cumulative `metric` count for `ring` and `outcome` as of `at_ms`.
    fn count(&self, metric: &str, ring: &str, outcome: &str, at_ms: i64) -> f64 {
        self.counters
            .get(&(metric.to_string(), ring.to_string(), outcome.to_string()))
            .and_then(|points| latest(points, at_ms))
            .map_or(0.0, |point| point.1)
    }

    /// The cumulative `metric` count for `ring` over all outcomes as of `at_ms`.
    fn total(&self, metric: &str, ring: &str, at_ms: i64) -> f64 {
        self.counters
            .keys()
            .filter(|(name, counter_ring, _)| name == metric && counter_ring == ring)
            .map(|(_, _, outcome)| self.count(metric, ring, outcome, at_ms))
            .sum()
    }

    /// Whether `process` was pruning the queue ring shortly before `at_ms`.
    fn leading(&self, process: &str, at_ms: i64) -> bool {
        self.pruning.get(process).is_some_and(|points| {
            let count = |at_ms| latest(points, at_ms).map_or(0.0, |point| point.1);
            count(at_ms) > count(at_ms - LEADING_WITHIN_MS)
        })
    }

    /// Lanes reported pinning at the export nearest before `at_ms`.
    fn pins_at(&self, at_ms: i64) -> Vec<(&Lane, f64)> {
        self.pins
            .iter()
            .filter_map(|(lane, processes)| {
                processes
                    .values()
                    .filter_map(|points| latest(points, at_ms))
                    .filter(|point| point.1 > 0.0 && at_ms - point.0 <= LEADING_WITHIN_MS)
                    .map(|point| point.1)
                    .max_by(f64::total_cmp)
                    .map(|age| (lane, age))
            })
            .collect()
    }

    fn export_times(&self, ring: &str) -> Vec<i64> {
        let mut times: BTreeSet<i64> = BTreeSet::new();
        for ((_, counter_ring, _), points) in &self.counters {
            if counter_ring == ring {
                times.extend(points.iter().map(|point| point.0));
            }
        }
        times.into_iter().collect()
    }
}

/// What the checks may treat as explained.
pub struct Context<'a> {
    pub spans: &'a [IntentSpan],
    pub progress: &'a Moves,
    /// Who held the maintenance lock, by sample time.
    pub leaders: &'a [(i64, Leader)],
    pub grace_ms: i64,
    /// A lane counts as progressing when its cursor moved within this long.
    pub progress_window_ms: i64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub enum Explanation {
    Intent { kind: String, detail: String },
    Progress { last_move_s: f64 },
    HoldsLocks { detail: String },
}

impl Context<'_> {
    fn holds_locks(&self, at_ms: i64) -> Option<Explanation> {
        super::intent::covering(self.spans, None, at_ms, self.grace_ms)
            .find(|span| span.intent == Intent::HoldsLocks)
            .map(|span| Explanation::HoldsLocks {
                detail: span.detail.clone(),
            })
    }

    /// Whether a captured runtime held the maintenance lock at every sample of the
    /// `window_ms` before `at_ms`.
    fn captured_leader(&self, at_ms: i64, window_ms: i64) -> bool {
        let mut samples = self
            .leaders
            .iter()
            .filter(|(sampled, _)| *sampled <= at_ms && *sampled > at_ms - window_ms)
            .peekable();
        samples.peek().is_some() && samples.all(|(_, leader)| *leader == Leader::Captured)
    }

    /// Why `lane` may hold a pinning ready row at `at_ms`, if anything explains it: an
    /// intent declared for its whole queue, or claims moving through the lane itself.
    /// Claims on the queue's other lanes say nothing about this one.
    pub fn explain_pin(&self, lane: &Lane, at_ms: i64) -> Option<Explanation> {
        if let Some(span) = self.spans.iter().find(|span| {
            span.queue.is_some()
                && span.applies_to(&lane.queue)
                && span.covers(at_ms, self.grace_ms)
        }) {
            return Some(Explanation::Intent {
                kind: match span.intent {
                    Intent::OperatorOp(op) => format!("operator_op:{op}"),
                    other => format!("{other:?}").to_lowercase(),
                },
                detail: span.detail.clone(),
            });
        }
        if let Some(last) = self.progress.get(lane).and_then(|moves| {
            moves
                .iter()
                .copied()
                .filter(|moved| {
                    *moved <= at_ms + 10_000 && *moved > at_ms - self.progress_window_ms
                })
                .max()
        }) {
            return Some(Explanation::Progress {
                last_move_s: last as f64 / 1000.0,
            });
        }
        None
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RingStall {
    pub ring: String,
    pub generation: i64,
    pub from_ms: i64,
    pub to_ms: i64,
    pub rotate_skipped_busy: f64,
    /// Rotation outcomes of any kind recorded over the stretch; zero means that the
    /// leader's rotation never ran or never returned.
    pub rotate_outcomes: f64,
    pub pins: Vec<String>,
}

/// Stretches of at least `window_ms` in which a ring's generation stood still while its
/// rotation was skipped busy with nothing to explain the ring being held, or recorded no
/// outcome while a captured runtime led.
pub fn ring_stalls(series: &Series, context: &Context, window_ms: i64) -> Vec<RingStall> {
    let mut stalls = Vec::new();
    for (ring, points) in &series.generation {
        let mut index = 0;
        while index < points.len() {
            let generation = points[index].1;
            let mut end = index;
            while end + 1 < points.len() && points[end + 1].1 == generation {
                end += 1;
            }
            // The longest run of unexplained exports inside the stretch.
            let mut run_start: Option<i64> = None;
            for point in &points[index..=end] {
                let at_ms = point.0;
                let busy = series.count(ROTATE_ATTEMPTS, ring, "skipped_busy", at_ms)
                    > series.count(
                        ROTATE_ATTEMPTS,
                        ring,
                        "skipped_busy",
                        at_ms - window_ms.min(60_000),
                    );
                let pins = series.pins_at(at_ms);
                let silent = series.total(ROTATE_ATTEMPTS, ring, at_ms)
                    == series.total(ROTATE_ATTEMPTS, ring, at_ms - ROTATION_SILENT_MS)
                    && context.captured_leader(at_ms, ROTATION_SILENT_MS);
                let explained = context.holds_locks(at_ms).is_some()
                    || !silent
                        && (!busy
                            || (ring == "queue"
                                && !pins.is_empty()
                                && pins
                                    .iter()
                                    .all(|(lane, _)| context.explain_pin(lane, at_ms).is_some())));
                match (explained, run_start) {
                    (true, _) => run_start = None,
                    (false, None) => run_start = Some(at_ms),
                    (false, Some(start)) if at_ms - start >= window_ms => {
                        stalls.push(RingStall {
                            ring: ring.clone(),
                            generation,
                            from_ms: start,
                            to_ms: at_ms,
                            rotate_skipped_busy: series.count(
                                ROTATE_ATTEMPTS,
                                ring,
                                "skipped_busy",
                                at_ms,
                            ) - series.count(
                                ROTATE_ATTEMPTS,
                                ring,
                                "skipped_busy",
                                start,
                            ),
                            rotate_outcomes: series.total(ROTATE_ATTEMPTS, ring, at_ms)
                                - series.total(ROTATE_ATTEMPTS, ring, start),
                            pins: pins
                                .iter()
                                .map(|(lane, age)| {
                                    format!(
                                        "{}/{}/{} {age:.0}s",
                                        lane.queue, lane.priority, lane.shard
                                    )
                                })
                                .collect(),
                        });
                        break;
                    }
                    (false, Some(_)) => {}
                }
            }
            index = end + 1;
        }
    }
    stalls
}

#[derive(Debug, Clone, Serialize)]
pub struct PruneStarvation {
    pub ring: String,
    pub from_ms: i64,
    pub to_ms: i64,
    pub blocked: f64,
    pub pruned: f64,
}

/// Windows of `window_ms` in which prune was `blocked` at least `min_blocked` times and
/// never `pruned` (#721), unless a session held locks on purpose; consecutive windows
/// merge into one episode.
pub fn prune_starvation(
    series: &Series,
    context: &Context,
    window_ms: i64,
    min_blocked: u64,
) -> Vec<PruneStarvation> {
    let rings: BTreeSet<String> = series
        .counters
        .keys()
        .filter(|(metric, _, _)| metric == PRUNE_ATTEMPTS)
        .map(|(_, ring, _)| ring.clone())
        .collect();
    let mut episodes = Vec::new();
    for ring in rings {
        let times = series.export_times(&ring);
        let mut current: Option<PruneStarvation> = None;
        for &at_ms in &times {
            let Some(&from_ms) = times.iter().rev().find(|time| **time <= at_ms - window_ms) else {
                continue;
            };
            let blocked = series.count(PRUNE_ATTEMPTS, &ring, "blocked", at_ms)
                - series.count(PRUNE_ATTEMPTS, &ring, "blocked", from_ms);
            let pruned = series.count(PRUNE_ATTEMPTS, &ring, "pruned", at_ms)
                - series.count(PRUNE_ATTEMPTS, &ring, "pruned", from_ms);
            let locked = context.spans.iter().any(|span| {
                span.intent == Intent::HoldsLocks
                    && span.queue.is_none()
                    && span.overlaps(from_ms, at_ms, context.grace_ms)
            });
            if blocked >= min_blocked as f64 && pruned == 0.0 && !locked {
                match &mut current {
                    Some(episode) => {
                        episode.to_ms = at_ms;
                        episode.blocked = series.count(PRUNE_ATTEMPTS, &ring, "blocked", at_ms)
                            - series.count(PRUNE_ATTEMPTS, &ring, "blocked", episode.from_ms);
                    }
                    None => {
                        current = Some(PruneStarvation {
                            ring: ring.clone(),
                            from_ms,
                            to_ms: at_ms,
                            blocked,
                            pruned,
                        })
                    }
                }
            } else if let Some(episode) = current.take() {
                episodes.push(episode);
            }
        }
        episodes.extend(current);
    }
    episodes
}

#[derive(Debug, Clone, Serialize)]
pub struct UnexplainedPin {
    pub lane: Lane,
    pub at_ms: i64,
    pub age_seconds: f64,
    /// `(at_s, age_s)` of the lane's exports around it.
    pub series: Vec<(f64, f64)>,
}

/// The first export per lane at which it had pinned the queue ring for more than
/// `max_age_ms` with nothing to explain it.
pub fn unexplained_pins(
    series: &Series,
    context: &Context,
    max_age_ms: i64,
) -> Vec<UnexplainedPin> {
    let mut found = Vec::new();
    for (lane, processes) in &series.pins {
        let first = processes
            .iter()
            .filter_map(|(process, points)| {
                points
                    .iter()
                    .find(|(at_ms, age)| {
                        *age * 1000.0 > max_age_ms as f64
                            && series.leading(process, *at_ms)
                            && context.explain_pin(lane, *at_ms).is_none()
                    })
                    .map(|&(at_ms, age)| (at_ms, age, points))
            })
            .min_by_key(|(at_ms, _, _)| *at_ms);
        if let Some((at_ms, age, points)) = first {
            found.push(UnexplainedPin {
                lane: lane.clone(),
                at_ms,
                age_seconds: age,
                series: points
                    .iter()
                    .filter(|point| (point.0 - at_ms).abs() <= 180_000)
                    .map(|point| (point.0 as f64 / 1000.0, point.1))
                    .collect(),
            });
        }
    }
    found
}

#[derive(Debug, Clone, Serialize)]
pub struct OpRelease {
    pub op: String,
    pub queue: String,
    pub detail: String,
    pub start_ms: i64,
    pub end_ms: i64,
    /// When the queue was free of every other declared hold after the operation.
    pub released_from_ms: i64,
    pub pinning_lanes: Vec<Lane>,
    /// Seconds from `released_from_ms` until storage no longer showed any of the lanes
    /// holding the slot generation it pinned; `None` when one still did at the last sample.
    pub release_seconds: Option<f64>,
    pub over_bound: bool,
}

/// For each operator operation, whether its queue's lanes pinned the queue ring around it
/// and how long after it (and after any hold on the queue) the pins took to clear. A lane
/// is clear once the oldest sealed slot is a later generation or no longer waits for it.
pub fn op_releases(pins: &[PinSample], spans: &[IntentSpan], bound_ms: i64) -> Vec<OpRelease> {
    let last_sample_ms = pins.last().map_or(0, |sample| sample.at_ms);
    let mut releases = Vec::new();
    for span in spans {
        let (Intent::OperatorOp(op), Some(queue), Some(end_ms)) =
            (span.intent, &span.queue, span.end_ms)
        else {
            continue;
        };
        // The other holds on the queue, `(from, until)`, in the order they began.
        let mut holds: Vec<(i64, i64)> = spans
            .iter()
            .filter(|other| {
                other.id != span.id
                    && other.queue.as_deref() == Some(queue.as_str())
                    && matches!(other.intent, Intent::Paused | Intent::Unserved)
            })
            .map(|other| (other.start_ms, other.end_ms.unwrap_or(last_sample_ms)))
            .collect();
        holds.sort_unstable();
        let mut released_from_ms = holds
            .iter()
            .filter(|(from, until)| *from <= end_ms && *until >= span.start_ms)
            .fold(end_ms, |latest, (_, until)| latest.max(*until));
        // The generation each of the queue's lanes pinned when the operation ended, or the
        // first one seen just after it. A later generation means that pin was released.
        let mut pinning: BTreeMap<&Lane, i64> = BTreeMap::new();
        for sample in pins.iter().filter(|sample| {
            sample.at_ms >= span.start_ms - 15_000 && sample.at_ms <= end_ms + 15_000
        }) {
            for lane in sample
                .lanes
                .iter()
                .filter(|lane| logical(&lane.queue) == queue)
            {
                if sample.at_ms <= end_ms {
                    pinning.insert(lane, sample.generation);
                } else {
                    pinning.entry(lane).or_insert(sample.generation);
                }
            }
        }
        let mut release_seconds = Some(0.0f64);
        let mut over_bound = false;
        for (lane, generation) in &pinning {
            let pins_it = |sample: &PinSample| {
                sample.generation == *generation && sample.lanes.contains(*lane)
            };
            // A hold that began while the pin was still within its bound restarts the wait.
            for (from, until) in &holds {
                let pending = *from > released_from_ms
                    && *from - released_from_ms <= bound_ms
                    && pins
                        .iter()
                        .filter(|sample| sample.at_ms > released_from_ms && sample.at_ms <= *from)
                        .all(pins_it);
                if pending {
                    released_from_ms = *until;
                }
            }
            let after: Vec<&PinSample> = pins
                .iter()
                .filter(|sample| sample.at_ms > released_from_ms)
                .collect();
            let cleared = after.iter().position(|sample| !pins_it(sample));
            // Judged from the last sample that still showed the pin, so a skipped sample
            // cannot stretch the release past the bound.
            over_bound |= after[..cleared.unwrap_or(after.len())]
                .last()
                .is_some_and(|sample| sample.at_ms - released_from_ms > bound_ms);
            let cleared =
                cleared.map(|index| (after[index].at_ms - released_from_ms) as f64 / 1000.0);
            release_seconds = match (release_seconds, cleared) {
                (Some(longest), Some(cleared)) => Some(longest.max(cleared)),
                _ => None,
            };
        }
        releases.push(OpRelease {
            op: op.to_string(),
            queue: queue.clone(),
            detail: span.detail.clone(),
            start_ms: span.start_ms,
            end_ms,
            released_from_ms,
            pinning_lanes: pinning.keys().map(|lane| (*lane).clone()).collect(),
            release_seconds: if pinning.is_empty() {
                None
            } else {
                release_seconds
            },
            over_bound,
        });
    }
    releases
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ProgressVerdict {
    pub not_evaluated: Option<String>,
    pub ring_stalls: Vec<RingStall>,
    pub prune_starvation: Vec<PruneStarvation>,
    pub unexplained_pins: Vec<UnexplainedPin>,
    pub op_releases: Vec<OpRelease>,
}

/// Runs the maintenance-progress checks over the captured series and raises violations.
pub fn evaluate(shared: &Shared, series: Result<&Series, &str>) -> ProgressVerdict {
    let checks = &shared.config.checks;
    let series = match series {
        Ok(series) => series,
        Err(reason) => {
            return ProgressVerdict {
                not_evaluated: Some(reason.to_string()),
                ..Default::default()
            }
        }
    };
    let spans = shared.intents.spans();
    let progress = shared.progress.snapshot();
    let leaders = shared.rings.leaders.lock().expect("leaders").clone();
    let context = Context {
        spans: &spans,
        progress: &progress,
        leaders: &leaders,
        grace_ms: checks.pin_release.as_millis() as i64,
        progress_window_ms: checks.pinned_age_max.as_millis() as i64,
    };
    let verdict = ProgressVerdict {
        not_evaluated: series
            .generation
            .is_empty()
            .then(|| "the capture holds no ring generation".to_string()),
        ring_stalls: ring_stalls(series, &context, checks.ring_stall.as_millis() as i64),
        prune_starvation: prune_starvation(
            series,
            &context,
            checks.prune_blocked_window.as_millis() as i64,
            checks.prune_blocked_min,
        ),
        unexplained_pins: unexplained_pins(
            series,
            &context,
            checks.pinned_age_max.as_millis() as i64,
        ),
        op_releases: op_releases(
            &shared.rings.pins.lock().expect("ring pins"),
            &spans,
            checks.pin_release.as_millis() as i64,
        ),
    };
    for stall in &verdict.ring_stalls {
        shared.violation_at(
            "ring_generation_stalled",
            stall.from_ms,
            format!(
                "the {} ring stayed at generation {} from {:.0}s to {:.0}s with {} rotation outcome(s) recorded, {} of them skipped busy, and no declared intent, held locks or claim progress explains it",
                stall.ring, stall.generation, stall.from_ms as f64 / 1000.0, stall.to_ms as f64 / 1000.0, stall.rotate_outcomes, stall.rotate_skipped_busy
            ),
            vec![serde_json::to_string(stall).unwrap_or_default()],
        );
    }
    for episode in &verdict.prune_starvation {
        shared.violation_at(
            "prune_starved",
            episode.from_ms,
            format!(
                "{} ring prune was blocked {} time(s) from {:.0}s to {:.0}s without pruning a slot (the #721 signature)",
                episode.ring, episode.blocked, episode.from_ms as f64 / 1000.0, episode.to_ms as f64 / 1000.0
            ),
            vec![serde_json::to_string(episode).unwrap_or_default()],
        );
    }
    for pin in &verdict.unexplained_pins {
        let intents: Vec<String> = spans
            .iter()
            .filter(|span| span.queue.is_some() && span.applies_to(&pin.lane.queue))
            .map(|span| serde_json::to_string(span).unwrap_or_default())
            .take(5)
            .collect();
        let mut rows = vec![serde_json::to_string(pin).unwrap_or_default()];
        rows.extend(intents);
        shared.violation_at(
            "unexplained_ring_pin",
            pin.at_ms,
            format!(
                "ready lane {}/{}/{} pinned the queue ring with a {:.0} s old row at {:.0}s; no declared intent covers its queue and its claim cursor had not moved for {} s",
                pin.lane.queue,
                pin.lane.priority,
                pin.lane.shard,
                pin.age_seconds,
                pin.at_ms as f64 / 1000.0,
                checks.pinned_age_max.as_secs()
            ),
            rows,
        );
    }
    for release in verdict
        .op_releases
        .iter()
        .filter(|release| release.over_bound)
    {
        shared.violation_at(
            "pin_not_released",
            release.released_from_ms,
            format!(
                "after {} on {} ({}), its lanes kept pinning the queue ring for {} (bound {} s)",
                release.op,
                release.queue,
                release.detail,
                release
                    .release_seconds
                    .map_or("the rest of the run".to_string(), |seconds| format!(
                        "{seconds:.0} s"
                    )),
                checks.pin_release.as_secs()
            ),
            vec![serde_json::to_string(release).unwrap_or_default()],
        );
    }
    verdict
}

pub fn render(out: &mut String, verdict: &ProgressVerdict, shared: &Shared) {
    let checks = &shared.config.checks;
    let _ = writeln!(out, "## Maintenance progress");
    if let Some(reason) = &verdict.not_evaluated {
        let _ = writeln!(out, "- not evaluated: {reason}\n");
        return;
    }
    let _ = writeln!(
        out,
        "- ring generation standing still while rotation is skipped busy or silent, unexplained for {} s: {}",
        checks.ring_stall.as_secs(),
        if verdict.ring_stalls.is_empty() {
            "none".to_string()
        } else {
            format!("{} episode(s)", verdict.ring_stalls.len())
        }
    );
    let _ = writeln!(
        out,
        "- prune blocked at least {} times with nothing pruned over {} s (#721): {}",
        checks.prune_blocked_min,
        checks.prune_blocked_window.as_secs(),
        if verdict.prune_starvation.is_empty() {
            "none".to_string()
        } else {
            format!("{} episode(s)", verdict.prune_starvation.len())
        }
    );
    let _ = writeln!(
        out,
        "- ready lanes pinning the queue ring past {} s with no intent or claim progress: {}",
        checks.pinned_age_max.as_secs(),
        if verdict.unexplained_pins.is_empty() {
            "none".to_string()
        } else {
            format!("{} lane(s)", verdict.unexplained_pins.len())
        }
    );
    let pinned: Vec<&OpRelease> = verdict
        .op_releases
        .iter()
        .filter(|release| !release.pinning_lanes.is_empty())
        .collect();
    let _ = writeln!(
        out,
        "- operator operations: {} recorded, {} on a lane pinning the queue ring (release bound {} s)",
        verdict.op_releases.len(),
        pinned.len(),
        checks.pin_release.as_secs()
    );
    for release in pinned.iter().take(20) {
        let _ = writeln!(
            out,
            "    - [{:.0}s] {} on {} ({}): took {:.1} s, {} lane(s) pinning, released {}",
            release.start_ms as f64 / 1000.0,
            release.op,
            release.queue,
            release.detail,
            (release.end_ms - release.start_ms) as f64 / 1000.0,
            release.pinning_lanes.len(),
            release
                .release_seconds
                .map_or("not by the last sample".to_string(), |seconds| format!(
                    "{seconds:.0} s after the queue was free"
                ))
        );
    }
    let _ = writeln!(out);
}

#[cfg(test)]
mod tests {
    use super::super::intent::IntentLog;
    use super::*;
    use serde_json::json;

    fn series_of(rows: Vec<Value>) -> Series {
        Series::from_rows(rows.into_iter().map(Ok), 0).expect("rows in memory")
    }

    fn row(at_s: i64, name: &str, attributes: Value, value: f64) -> Value {
        json!({"at_ms": at_s * 1000, "name": name, "attributes": attributes, "value": value})
    }

    fn rotate(at_s: i64, ring: &str, outcome: &str, total: f64) -> Value {
        row(
            at_s,
            ROTATE_ATTEMPTS,
            json!({"awa.ring": ring, "awa.ring.outcome": outcome, "awa.ring.blocker": "none"}),
            total,
        )
    }

    fn prune(at_s: i64, ring: &str, outcome: &str, total: f64) -> Value {
        row(
            at_s,
            PRUNE_ATTEMPTS,
            json!({"awa.ring": ring, "awa.ring.outcome": outcome, "awa.ring.reason": "none"}),
            total,
        )
    }

    fn generation(at_s: i64, ring: &str, value: f64) -> Value {
        row(at_s, RING_GENERATION, json!({"awa.ring": ring}), value)
    }

    fn pin(at_s: i64, queue: &str, age: f64) -> Value {
        row(
            at_s,
            PINNED_READY_AGE,
            json!({"awa.ring": "queue", "awa.job.queue": queue, "awa.job.priority": 2, "awa.queue.enqueue_shard": 0}),
            age,
        )
    }

    /// A queue ring stuck at one generation for `seconds`, skipped busy on every tick,
    /// with `queue` pinning it from the start.
    fn stuck_ring(seconds: i64, queue: Option<&str>) -> Vec<Value> {
        let mut rows = Vec::new();
        for (step, at_s) in (0..=seconds).step_by(10).enumerate() {
            let step = step as f64;
            rows.push(generation(at_s, "queue", 40.0));
            rows.push(rotate(at_s, "queue", "skipped_busy", step * 10.0));
            rows.push(prune(at_s, "queue", "skipped_active", step * 10.0));
            if let Some(queue) = queue {
                rows.push(pin(at_s, queue, 30.0 + at_s as f64));
            }
        }
        rows
    }

    /// The lane [`pin`] reports for `queue`.
    fn lane(queue: &str) -> Lane {
        Lane::new(queue.into(), 2, 0)
    }

    fn context<'a>(spans: &'a [IntentSpan], progress: &'a Moves) -> Context<'a> {
        Context {
            spans,
            progress,
            leaders: &[],
            grace_ms: 60_000,
            progress_window_ms: 120_000,
        }
    }

    #[test]
    fn an_unexplained_stuck_ring_fails_and_an_idle_one_passes() {
        let series = series_of(stuck_ring(300, Some("tom_7")));
        let progress = HashMap::new();
        let stalls = ring_stalls(&series, &context(&[], &progress), 180_000);
        assert_eq!(stalls.len(), 1);
        assert_eq!(stalls[0].ring, "queue");
        // The first export has no earlier busy skip to compare against.
        assert_eq!(stalls[0].from_ms, 10_000);

        let idle: Vec<Value> = (0..=30)
            .flat_map(|step| {
                [
                    generation(step * 10, "claim", 9.0),
                    rotate(step * 10, "claim", "skipped_idle", step as f64 * 10.0),
                ]
            })
            .collect();
        let series = series_of(idle);
        assert!(ring_stalls(&series, &context(&[], &progress), 180_000).is_empty());
    }

    #[test]
    fn a_ring_held_by_a_paused_queue_or_a_progressing_backlog_passes() {
        let series = series_of(stuck_ring(300, Some("alex_a")));
        let log = IntentLog::default();
        log.window(Some("alex_a"), Intent::Paused, "pause", 0, 290_000);
        let spans = log.spans();
        let progress = HashMap::new();
        assert!(ring_stalls(&series, &context(&spans, &progress), 180_000).is_empty());
        assert!(unexplained_pins(&series, &context(&spans, &progress), 120_000).is_empty());

        let moves: Vec<i64> = (0..=30).map(|step| step * 10_000).collect();
        let moving = HashMap::from([(lane("alex_a"), moves.clone())]);
        assert!(ring_stalls(&series, &context(&[], &moving), 180_000).is_empty());
        assert!(unexplained_pins(&series, &context(&[], &moving), 120_000).is_empty());

        // Claims on another priority or shard of the queue leave this lane unexplained.
        for other in [
            Lane::new("alex_a".into(), 1, 0),
            Lane::new("alex_a".into(), 2, 1),
        ] {
            let moving = HashMap::from([(other, moves.clone())]);
            assert_eq!(
                ring_stalls(&series, &context(&[], &moving), 180_000).len(),
                1
            );
            assert_eq!(
                unexplained_pins(&series, &context(&[], &moving), 120_000).len(),
                1
            );
        }
    }

    #[test]
    fn progress_is_recorded_per_lane() {
        let log = ProgressLog::default();
        log.observe(lane("q"), 5, 1_000);
        log.observe(Lane::new("q".into(), 1, 0), 5, 1_000);
        log.observe(lane("q"), 5, 2_000);
        log.observe(Lane::new("q".into(), 1, 0), 9, 2_000);
        let moves = log.snapshot();
        assert_eq!(moves[&lane("q")], Vec::<i64>::new());
        assert_eq!(moves[&Lane::new("q".into(), 1, 0)], vec![2_000]);
    }

    #[test]
    fn a_leader_whose_rotation_never_returns_is_a_stall() {
        // The ring rotates until 100 s, then a hygiene branch blocks: every export repeats
        // the last generation and the last counts.
        let rows: Vec<Value> = (0..=40)
            .flat_map(|step| {
                let done = step.min(10) as f64;
                [
                    generation(step * 10, "queue", done),
                    rotate(step * 10, "queue", "rotated", done),
                ]
            })
            .collect();
        let series = series_of(rows);
        let progress = HashMap::new();
        let judge = |leader: Leader| {
            let leaders: Vec<(i64, Leader)> =
                (0..=40).map(|step| (step * 10_000, leader)).collect();
            let context = Context {
                leaders: &leaders,
                ..context(&[], &progress)
            };
            ring_stalls(&series, &context, 180_000)
        };
        let stalls = judge(Leader::Captured);
        assert_eq!(stalls.len(), 1);
        assert_eq!(stalls[0].rotate_outcomes, 0.0);
        assert!(stalls[0].from_ms >= 100_000, "{stalls:?}");
        // A leader outside the capture leaves no outcomes, so silence is a missing
        // observation.
        assert!(judge(Leader::Elsewhere).is_empty());
    }

    /// `rows` as another process exports them.
    fn from_process(process: &str, rows: Vec<Value>) -> Vec<Value> {
        rows.into_iter()
            .map(|mut row| {
                row["process"] = json!(process);
                row
            })
            .collect()
    }

    #[test]
    fn a_stall_under_another_process_is_seen_past_the_old_leaders_stale_gauges() {
        // This process led until 90 s and repeats its last export from then on, while the
        // python process leads a ring that is stuck.
        let mut rows: Vec<Value> = (0..=40)
            .flat_map(|step| {
                let done = step.min(9) as f64;
                [
                    generation(step * 10, "queue", 20.0 + done),
                    rotate(step * 10, "queue", "rotated", done),
                    prune(step * 10, "queue", "pruned", done),
                    pin(step * 10, "tom_7", 0.0),
                ]
            })
            .collect();
        let mut stuck = stuck_ring(300, Some("tom_7"));
        for row in &mut stuck {
            row["at_ms"] = json!(row["at_ms"].as_i64().expect("time") + 103_000);
        }
        rows.extend(from_process("python-1", stuck));
        let series = series_of(rows);
        let progress = HashMap::new();
        let stalls = ring_stalls(&series, &context(&[], &progress), 180_000);
        assert_eq!(stalls.len(), 1, "{stalls:?}");
        assert_eq!(stalls[0].generation, 40);
        assert_eq!(stalls[0].pins.len(), 1);
        assert_eq!(
            unexplained_pins(&series, &context(&[], &progress), 120_000).len(),
            1
        );
    }

    #[test]
    fn counts_add_up_over_processes_that_come_and_go() {
        let mut rows = vec![prune(0, "queue", "pruned", 5.0)];
        rows.extend(from_process(
            "python-1",
            vec![
                prune(10, "queue", "pruned", 2.0),
                prune(20, "queue", "pruned", 4.0),
            ],
        ));
        rows.extend(from_process(
            "python-2",
            vec![prune(30, "queue", "pruned", 1.0)],
        ));
        let series = series_of(rows);
        let pruned = |at_ms| series.count(PRUNE_ATTEMPTS, "queue", "pruned", at_ms);
        assert_eq!(
            [0, 10_000, 25_000, 30_000].map(pruned),
            [5.0, 7.0, 9.0, 10.0]
        );
        assert!(series.leading("python-2", 30_000));
        assert!(!series.leading("python-1", 60_000));
    }

    #[test]
    fn an_old_pin_without_intent_or_progress_fails_once_per_lane() {
        let series = series_of(stuck_ring(300, Some("tom_7")));
        let log = IntentLog::default();
        log.window(Some("other"), Intent::Paused, "unrelated", 0, 300_000);
        let spans = log.spans();
        let progress = HashMap::from([(lane("tom_7"), vec![5_000])]);
        let pins = unexplained_pins(&series, &context(&spans, &progress), 120_000);
        assert_eq!(pins.len(), 1);
        assert_eq!(pins[0].lane.queue, "tom_7");
        // Age passes 120 s at t=100 s, but the cursor moved at 5 s, within the window until t=120 s.
        assert_eq!(pins[0].at_ms, 130_000);
    }

    #[test]
    fn pins_are_not_judged_while_the_reporting_process_does_not_lead() {
        let mut rows = stuck_ring(300, Some("tom_7"));
        rows.retain(|row| row["name"] != PRUNE_ATTEMPTS);
        let series = series_of(rows);
        let progress = HashMap::new();
        assert!(unexplained_pins(&series, &context(&[], &progress), 120_000).is_empty());
    }

    #[test]
    fn blocked_prunes_without_a_prune_are_the_721_signature() {
        let mut rows = Vec::new();
        for step in 0..=40 {
            let at_s = step * 10;
            let blocked = if at_s < 100 { 0.0 } else { (at_s - 100) as f64 };
            let pruned = if at_s < 100 { step as f64 } else { 10.0 };
            rows.push(prune(at_s, "queue", "blocked", blocked));
            rows.push(prune(at_s, "queue", "pruned", pruned));
        }
        let series = series_of(rows);
        let progress = HashMap::new();
        let episodes = prune_starvation(&series, &context(&[], &progress), 120_000, 10);
        assert_eq!(episodes.len(), 1);
        assert_eq!(episodes[0].ring, "queue");
        assert!(episodes[0].from_ms >= 100_000 && episodes[0].to_ms == 400_000);

        let log = IntentLog::default();
        log.window(None, Intent::Disruption, "chaos window", 0, 400_000);
        let spans = log.spans();
        assert_eq!(
            prune_starvation(&series, &context(&spans, &progress), 120_000, 10).len(),
            1,
            "a chaos window does not excuse a starved prune"
        );
        log.window(None, Intent::HoldsLocks, "completion stall", 0, 400_000);
        let spans = log.spans();
        assert!(prune_starvation(&series, &context(&spans, &progress), 120_000, 10).is_empty());
    }

    #[test]
    fn blocked_prunes_that_still_prune_pass() {
        let rows: Vec<Value> = (0..=40)
            .flat_map(|step| {
                [
                    prune(step * 10, "claim", "blocked", step as f64 * 3.0),
                    prune(step * 10, "claim", "pruned", (step / 3) as f64),
                ]
            })
            .collect();
        let series = series_of(rows);
        let progress = HashMap::new();
        assert!(prune_starvation(&series, &context(&[], &progress), 120_000, 10).is_empty());
    }

    #[test]
    fn operator_op_release_is_measured_from_the_end_of_the_last_hold() {
        let log = IntentLog::default();
        log.window(Some("alex_a"), Intent::Paused, "hold", 0, 70_000);
        log.window(
            Some("alex_a"),
            Intent::OperatorOp("move"),
            "move 900 rows",
            50_000,
            65_000,
        );
        log.window(
            Some("tom_3"),
            Intent::OperatorOp("cancel"),
            "cancel 8",
            100_000,
            101_000,
        );
        let spans = log.spans();
        let sample = |at_s: i64, generation: i64, queue: Option<&str>| PinSample {
            at_ms: at_s * 1000,
            generation,
            lanes: queue.map(lane).into_iter().collect(),
        };
        let clears: Vec<PinSample> = (0..=200)
            .step_by(10)
            .map(|at_s| sample(at_s, 7, (at_s <= 90).then_some("alex_a")))
            .collect();
        let releases = op_releases(&clears, &spans, 60_000);
        assert_eq!(releases.len(), 2);
        let moved = &releases[0];
        assert_eq!(moved.released_from_ms, 70_000);
        assert_eq!(moved.pinning_lanes.len(), 1);
        assert_eq!(moved.release_seconds, Some(30.0));
        assert!(!moved.over_bound);
        assert!(releases[1].pinning_lanes.is_empty());

        // The same lane pinning a later slot has released the one the operation found.
        let advances: Vec<PinSample> = (0..=200)
            .step_by(10)
            .map(|at_s| sample(at_s, if at_s <= 90 { 7 } else { 8 }, Some("alex_a")))
            .collect();
        let releases = op_releases(&advances, &spans, 60_000);
        assert_eq!(releases[0].release_seconds, Some(30.0));

        let stuck: Vec<PinSample> = (0..=200)
            .step_by(10)
            .map(|at_s| sample(at_s, 7, Some("alex_a")))
            .collect();
        let releases = op_releases(&stuck, &spans, 60_000);
        assert_eq!(releases[0].release_seconds, None);
        assert!(releases[0].over_bound);

        // A pause that began while the pin was still pending holds it for longer.
        log.window(Some("alex_a"), Intent::Paused, "UI pause", 100_000, 160_000);
        let releases = op_releases(&stuck, &log.spans(), 60_000);
        assert_eq!(releases[0].released_from_ms, 160_000);
        assert!(!releases[0].over_bound);

        // One that began after the bound had passed excuses nothing.
        let log = IntentLog::default();
        log.window(
            Some("alex_a"),
            Intent::OperatorOp("move"),
            "move 900 rows",
            10_000,
            20_000,
        );
        log.window(Some("alex_a"), Intent::Paused, "UI pause", 100_000, 160_000);
        let releases = op_releases(&stuck, &log.spans(), 60_000);
        assert_eq!(releases[0].released_from_ms, 20_000);
        assert!(releases[0].over_bound);
    }

    #[test]
    fn a_later_pin_of_the_same_lane_is_not_the_operations_pin() {
        let log = IntentLog::default();
        log.window(
            Some("alex_a"),
            Intent::OperatorOp("move"),
            "move 900 rows",
            50_000,
            65_000,
        );
        let samples: Vec<PinSample> = (0..=200)
            .step_by(10)
            .map(|at_s| PinSample {
                at_ms: at_s * 1000,
                generation: if at_s <= 60 { 7 } else { 8 },
                lanes: std::iter::once(lane("alex_a")).collect(),
            })
            .collect();
        let releases = op_releases(&samples, &log.spans(), 60_000);
        assert_eq!(releases[0].release_seconds, Some(5.0));
        assert!(!releases[0].over_bound);
    }
}
