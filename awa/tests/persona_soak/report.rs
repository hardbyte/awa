//! The run report and, for a failed run, the reproducer.

use super::config::{Persona, SoakConfig};
use super::pgserver::crash_excerpts;
use super::shared::Shared;
use serde_json::json;
use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;

/// Printed at the top of every report; also lets a built binary be matched to this harness.
pub const HEADER: &str = "AWA PERSONA SOAK HARNESS";

pub fn git_revision() -> String {
    Command::new("git")
        .args(["rev-parse", "--short=10", "HEAD"])
        .output()
        .ok()
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_string())
        .filter(|revision| !revision.is_empty())
        .unwrap_or_else(|| "unknown".into())
}

pub struct Outcome {
    pub quiesced: bool,
    pub elapsed_seconds: f64,
    pub crash_excerpts: Vec<String>,
    pub log_tail: Option<String>,
    /// The in-process maintenance metrics, or why there are none.
    pub maintenance: Result<super::maintenance_metrics::Summary, String>,
    pub progress: super::maintenance_checks::ProgressVerdict,
    pub admin_latency: Vec<super::admin_latency::LatencyRow>,
}

fn render_intents(out: &mut String, shared: &Shared) {
    let spans = shared.intents.spans();
    let mut by_kind: std::collections::BTreeMap<String, (usize, i64)> = Default::default();
    for span in &spans {
        let kind = match span.intent {
            super::intent::Intent::OperatorOp(op) => format!("operator_op:{op}"),
            other => format!("{other:?}").to_lowercase(),
        };
        let entry = by_kind.entry(kind).or_default();
        entry.0 += 1;
        entry.1 += span.end_ms.unwrap_or_else(|| shared.now_ms()) - span.start_ms;
    }
    let _ = writeln!(out, "## Declared intent");
    if by_kind.is_empty() {
        let _ = writeln!(out, "- none declared");
    }
    for (kind, (count, total_ms)) in by_kind {
        let _ = writeln!(
            out,
            "- {kind}: {count} span(s), {:.0} s in total",
            total_ms as f64 / 1000.0
        );
    }
    let _ = writeln!(out);
}

fn render_samplers(out: &mut String, shared: &Shared) {
    let _ = writeln!(out, "## Sampler hygiene");
    for (pool, settings) in shared.samplers.pools() {
        let _ = writeln!(out, "- pool {pool}: {settings}");
    }
    let stats = shared.samplers.stats();
    let skipped: Vec<_> = stats
        .iter()
        .filter(|(_, stats)| !stats.skipped.is_empty())
        .collect();
    if skipped.is_empty() {
        let _ = writeln!(
            out,
            "- skipped samples: none over {} sampler(s)",
            stats.len()
        );
    }
    for (sampler, stats) in skipped {
        let _ = writeln!(
            out,
            "- {sampler}: {} ok, skipped {} (last: {})",
            stats.ok,
            counts(
                &stats
                    .skipped
                    .iter()
                    .map(|(reason, count)| (reason.clone(), *count))
                    .collect()
            ),
            stats.last_skip.as_deref().unwrap_or("")
        );
    }
    let _ = writeln!(out);
}

fn counts(counts: &std::collections::BTreeMap<String, u64>) -> String {
    if counts.is_empty() {
        return "none recorded".into();
    }
    counts
        .iter()
        .map(|(key, count)| format!("{key} {count}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn render_maintenance(
    out: &mut String,
    maintenance: &Result<super::maintenance_metrics::Summary, String>,
) {
    let _ = writeln!(out, "## Maintenance");
    match maintenance {
        Ok(summary) => {
            let _ = writeln!(
                out,
                "- prune attempts: {} ([maintenance-metrics.jsonl](maintenance-metrics.jsonl))",
                counts(&summary.prune_attempts)
            );
            let _ = writeln!(
                out,
                "- rotate attempts: {}",
                counts(&summary.rotate_attempts)
            );
            let generations = summary
                .ring_generation
                .iter()
                .map(|(ring, (first, last))| format!("{ring} {first} to {last}"))
                .collect::<Vec<_>>();
            let _ = writeln!(
                out,
                "- ring generation: {}",
                if generations.is_empty() {
                    "none recorded".into()
                } else {
                    generations.join(", ")
                }
            );
            let _ = match summary.oldest_pinned_ready_age_seconds {
                Some(age) => writeln!(
                    out,
                    "- queue ring pinned by a ready lane: {} lane(s), oldest {age:.0} s",
                    summary.pinning_lanes
                ),
                None => writeln!(out, "- queue ring pinned by a ready lane: never"),
            };
            let _ = writeln!(
                out,
                "- lanes pinning the queue ring after the runtimes stopped: {}",
                summary
                    .pinning_lanes_at_end
                    .map_or("not read".into(), |lanes| lanes.to_string())
            );
            let _ = writeln!(
                out,
                "- claim cursor advances by prune: {}",
                summary
                    .claim_cursor_advances
                    .as_ref()
                    .map_or("not recorded".into(), counts)
            );
        }
        Err(reason) => {
            let _ = writeln!(out, "- not captured: {reason}");
        }
    }
    let _ = writeln!(out);
}

pub fn render(shared: &Shared, outcome: &Outcome) -> String {
    let config = &shared.config;
    let info = &shared.info;
    let violations = shared.violations.lock().expect("violations");
    let mut out = String::new();
    let _ = writeln!(out, "# {HEADER}");
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "verdict: {}",
        if violations
            .iter()
            .any(|violation| violation.kind != "oracle_incomplete")
        {
            "FAIL"
        } else if shared
            .oracle_incomplete
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            "INCONCLUSIVE"
        } else {
            "PASS"
        }
    );
    let _ = writeln!(
        out,
        "engine: {} (schema {})",
        info.engine,
        info.queue_storage_schema.as_deref().unwrap_or("-")
    );
    let _ = writeln!(out, "server: PostgreSQL {}", info.version);
    let _ = writeln!(
        out,
        "max_connections: {} (usable by personas: {})",
        info.max_connections,
        shared.budget.usable()
    );
    let _ = writeln!(out, "connections at start: {}", info.connections_at_start);
    let _ = writeln!(out, "awa: {} @ {}", info.awa_version, git_revision());
    let _ = writeln!(
        out,
        "parked slots: {}  compact claim routing: {}",
        config.ring_parking, config.claim_routes
    );
    if let Some(binary) = &config.upgrade_from {
        let _ = writeln!(
            out,
            "schema upgraded from: {}  ring switch after: {}",
            binary.display(),
            config
                .ring_switch_after
                .map_or("never".to_string(), |after| format!("{}s", after.as_secs()))
        );
    }
    let _ = writeln!(
        out,
        "seed: {}  personas: {}  load: {}s  scale: {}  elapsed: {:.0}s  quiesced: {}",
        config.seed,
        config
            .personas
            .iter()
            .map(|persona| persona.name())
            .collect::<Vec<_>>()
            .join(","),
        config.load.as_secs(),
        config.scale,
        outcome.elapsed_seconds,
        outcome.quiesced
    );
    let _ = writeln!(out, "ledger jobs: {}", shared.ledger.len());
    let _ = writeln!(out, "NO_EVENTS durable loss detection: job_id % {} = 0; other returned NO_EVENTS jobs are excluded from terminal-commit proof.", super::ledger::TERMINAL_PROOF_STRIDE);
    let _ = writeln!(out);

    let _ = writeln!(out, "## Connection budget");
    for (label, count) in shared.budget.table() {
        let _ = writeln!(out, "- {label}: {count}");
    }
    let _ = writeln!(out);

    for persona in Persona::ALL {
        if !config.has(persona) {
            continue;
        }
        let stats = shared.stats(persona);
        let counters = stats.counters();
        let _ = writeln!(out, "## {}", persona.name());
        for (name, value) in counters {
            let _ = writeln!(out, "- {name}: {value}");
        }
        for (name, summary) in stats.summaries() {
            let _ = writeln!(
                out,
                "- {name}: n={} p50={} p99={} max={}",
                summary.count, summary.p50, summary.p99, summary.max
            );
        }
        if persona == Persona::ClaimAbandon {
            let _ = writeln!(out, "{}", shared.abandon.render());
        }
        let _ = writeln!(out);
    }

    let _ = writeln!(out, "## Run");
    if shared.run.get("claim_ring_lock_capture_records") > 0 {
        let _ = writeln!(
            out,
            "Lock evidence: [claim-ring-locks.jsonl](claim-ring-locks.jsonl)"
        );
    }
    for (name, value) in shared.run.counters() {
        let _ = writeln!(out, "- {name}: {value}");
    }
    for (name, summary) in shared.run.summaries() {
        let _ = writeln!(
            out,
            "- {name}: n={} p50={} p99={} max={}",
            summary.count, summary.p50, summary.p99, summary.max
        );
    }
    let _ = writeln!(out);

    let _ = writeln!(out, "## Memory");
    match shared.memory.verdict() {
        Some(verdict) => {
            let _ = writeln!(
                out,
                "- resident: start {:.0} MiB, end {:.0} MiB, peak {:.0} MiB ([memory.csv](memory.csv))",
                verdict.start_rss_mib, verdict.end_rss_mib, verdict.peak_hwm_mib
            );
            let _ = match verdict.slope_mib_per_100k {
                Some(slope) => writeln!(
                    out,
                    "- growth after warm-up: {slope:.1} MiB per 100k executions over {} executions (limit {:.1})",
                    verdict.executions_evaluated, verdict.limit_mib_per_100k
                ),
                None => writeln!(
                    out,
                    "- growth after warm-up: not evaluated: {}",
                    verdict.not_evaluated.as_deref().unwrap_or("no slope")
                ),
            };
            if let Some(rise) = verdict.stall_rise_mib {
                let _ = writeln!(
                    out,
                    "- rise while completions were stalled: {rise:.0} MiB (limit {:.0})",
                    verdict.stall_limit_mib
                );
            }
        }
        None => {
            let _ = writeln!(out, "- not sampled");
        }
    }
    let server = shared.memory.server_samples();
    if let (Some(first), Some(last)) = (server.first(), server.last()) {
        let _ = writeln!(
            out,
            "- awa serve: start {:.0} MiB, end {:.0} MiB, peak {:.0} MiB (limit {:.0}; [awa-serve-memory.csv](awa-serve-memory.csv))",
            first.rss_kib as f64 / 1024.0,
            last.rss_kib as f64 / 1024.0,
            last.hwm_kib as f64 / 1024.0,
            shared.config.server_memory_limit_mib
        );
    }
    let _ = writeln!(out);

    render_maintenance(&mut out, &outcome.maintenance);
    super::maintenance_checks::render(&mut out, &outcome.progress, shared);
    super::resources::render(&mut out, shared.resources.verdict().as_ref(), shared);
    super::admin_latency::render(&mut out, &outcome.admin_latency, shared);
    super::drain_check::render(&mut out, &shared.drains.results(), shared);
    render_intents(&mut out, shared);
    render_samplers(&mut out, shared);

    let findings = shared.findings.lock().expect("findings");
    let _ = writeln!(out, "## Findings, not fatal ({})", findings.len());
    for finding in findings.iter() {
        let _ = writeln!(
            out,
            "- [{:.1}s] {}: {}",
            finding.at_ms as f64 / 1000.0,
            finding.kind,
            finding.summary
        );
        for row in finding.rows.iter().take(6) {
            let _ = writeln!(out, "    {row}");
        }
    }
    let _ = writeln!(out);

    let _ = writeln!(out, "## Violations ({})", violations.len());
    for violation in violations.iter() {
        let _ = writeln!(
            out,
            "- [{:.1}s{}] {}: {}",
            violation.at_ms as f64 / 1000.0,
            if violation.during_chaos {
                ", during chaos"
            } else {
                ""
            },
            violation.kind,
            violation.summary
        );
        for row in violation.rows.iter().take(10) {
            let _ = writeln!(out, "    {row}");
        }
    }
    if !outcome.crash_excerpts.is_empty() {
        let _ = writeln!(out, "\n## Server log: crash lines");
        for excerpt in &outcome.crash_excerpts {
            let _ = writeln!(out, "```\n{excerpt}\n```");
        }
    }
    out
}

/// Writes `report.md` and `report.json`, and for a failed run `reproducer.md`.
pub fn write(shared: &Shared, outcome: &Outcome) -> std::io::Result<()> {
    let dir = &shared.config.report_dir;
    std::fs::create_dir_all(dir)?;
    let markdown = render(shared, outcome);
    println!("\n{markdown}");
    std::fs::write(dir.join("report.md"), &markdown)?;

    let violations = shared.violations.lock().expect("violations").clone();
    let timeline = shared.timeline.lock().expect("timeline").clone();
    let per_persona: serde_json::Map<String, serde_json::Value> = Persona::ALL
        .into_iter()
        .filter(|persona| shared.config.has(*persona))
        .map(|persona| {
            (
                persona.name().to_string(),
                json!({ "counters": shared.stats(persona).counters(), "samples": shared.stats(persona).summaries() }),
            )
        })
        .collect();
    let summary = json!({
        "verdict": if violations.iter().any(|violation| violation.kind != "oracle_incomplete") { "fail" }
            else if shared.oracle_incomplete.load(std::sync::atomic::Ordering::Relaxed) { "inconclusive" } else { "pass" },
        "terminal_proof_sample_stride": super::ledger::TERMINAL_PROOF_STRIDE,
        "gate_proof_enabled": shared.gate_proof.get().is_some(),
        "gate_proof_policy": "when enabled: full unpruned committed completed-pair counts; per-job eventful/NO_EVENTS sample policy unchanged; handler returns are execution evidence; counts do not waive quiescence, caps or other violations",
        "oracle_complete": !shared.oracle_incomplete.load(std::sync::atomic::Ordering::Relaxed),
        "seed": shared.config.seed,
        "personas": shared.config.personas.iter().map(|p| p.name()).collect::<Vec<_>>(),
        "engine": shared.info.engine,
        "ring_parking": shared.config.ring_parking,
        "claim_routes": shared.config.claim_routes,
        "upgraded_from": shared.config.upgrade_from,
        "ring_switch_after_seconds": shared.config.ring_switch_after.map(|after| after.as_secs()),
        "server_version": shared.info.version,
        "max_connections": shared.info.max_connections,
        "awa_version": shared.info.awa_version,
        "git": git_revision(),
        "elapsed_seconds": outcome.elapsed_seconds,
        "quiesced": outcome.quiesced,
        "personas_stats": per_persona,
        "abandon": shared.abandon.to_json(),
        "run": { "counters": shared.run.counters(), "samples": shared.run.summaries() },
        "memory": shared.memory.verdict(),
        "maintenance": match &outcome.maintenance {
            Ok(summary) => json!(summary),
            Err(reason) => json!({ "not_captured": reason }),
        },
        "maintenance_progress": outcome.progress,
        "postgres_resources": shared.resources.verdict(),
        "admin_latency": outcome.admin_latency,
        "drains": shared.drains.results(),
        "intents": shared.intents.spans(),
        "samplers": { "pools": shared.samplers.pools(), "stats": shared.samplers.stats() },
        "violations": violations,
        "findings": shared.findings.lock().expect("findings").clone(),
        "timeline": timeline,
    });
    std::fs::write(
        dir.join("report.json"),
        serde_json::to_string_pretty(&summary).unwrap_or_default(),
    )?;

    if !violations.is_empty() {
        write_reproducer(dir, &shared.config, shared, outcome)?;
    }
    Ok(())
}

/// The environment that repeats an upgraded run, empty for a new database.
fn upgrade_settings(config: &SoakConfig) -> String {
    let mut out = String::new();
    if let Some(binary) = &config.upgrade_from {
        let _ = write!(out, " AWA_SOAK_UPGRADE_FROM_BIN={}", binary.display());
    }
    if let Some(after) = config.ring_switch_after {
        let _ = write!(out, " AWA_SOAK_RING_SWITCH_SECONDS={}", after.as_secs());
    }
    out
}

fn write_reproducer(
    dir: &Path,
    config: &SoakConfig,
    shared: &Shared,
    outcome: &Outcome,
) -> std::io::Result<()> {
    let violations = shared.violations.lock().expect("violations").clone();
    let timeline = shared.timeline.lock().expect("timeline").clone();
    let mut out = String::new();
    let _ = writeln!(out, "# Reproducer\n");
    let _ = writeln!(out, "Re-run with the same seed, personas and duration:\n");
    let _ = writeln!(
        out,
        "```\nAWA_SOAK_DATABASE_URL=<url of an awa_soak* database> AWA_SOAK_SEED={} AWA_SOAK_PERSONAS={} AWA_SOAK_SECONDS={} AWA_SOAK_SCALE={} AWA_SOAK_RING_PARKING={} AWA_SOAK_CLAIM_ROUTES={}{} \\\n  cargo test --release -p awa --test persona_soak_test -- --ignored --nocapture\n```\n",
        config.seed,
        config.personas.iter().map(|persona| persona.name()).collect::<Vec<_>>().join(","),
        config.load.as_secs(),
        config.scale,
        u8::from(config.ring_parking),
        u8::from(config.claim_routes),
        upgrade_settings(config)
    );
    let _ = writeln!(out, "Seed fixes the workload mix and the chaos schedule; timing of races still varies between runs.\n");
    let _ = writeln!(
        out,
        "Engine: {}; PostgreSQL {}; awa {} @ {}\n",
        shared.info.engine,
        shared.info.version,
        shared.info.awa_version,
        git_revision()
    );
    let _ = writeln!(out, "## Violations\n");
    for violation in &violations {
        let persona = violation.kind.as_str();
        let _ = writeln!(
            out,
            "### {persona} at {:.1}s{}\n{}\n",
            violation.at_ms as f64 / 1000.0,
            if violation.during_chaos {
                " (during chaos)"
            } else {
                ""
            },
            violation.summary
        );
        for row in &violation.rows {
            let _ = writeln!(out, "    {row}");
        }
        let nearby: Vec<_> = timeline
            .iter()
            .filter(|event| (event.at_ms - violation.at_ms).abs() <= 60_000)
            .collect();
        if !nearby.is_empty() {
            let _ = writeln!(out, "\nTimeline within 60s:");
            for event in nearby {
                let _ = writeln!(
                    out,
                    "- {:.1}s [{}] {}",
                    event.at_ms as f64 / 1000.0,
                    event.source,
                    event.text
                );
            }
        }
        let _ = writeln!(out);
    }
    let _ = writeln!(out, "## Full timeline\n");
    for event in &timeline {
        let _ = writeln!(
            out,
            "- {:.1}s [{}] {}",
            event.at_ms as f64 / 1000.0,
            event.source,
            event.text
        );
    }
    let _ = writeln!(out, "\n## Server log excerpt\n");
    if !outcome.crash_excerpts.is_empty() {
        for excerpt in &outcome.crash_excerpts {
            let _ = writeln!(out, "```\n{excerpt}\n```");
        }
    } else if let Some(tail) = &outcome.log_tail {
        let interesting: Vec<&str> = tail
            .lines()
            .filter(|line| {
                line.contains("ERROR")
                    || line.contains("FATAL")
                    || line.contains("PANIC")
                    || line.contains("WARNING")
            })
            .collect();
        let start = interesting.len().saturating_sub(80);
        let _ = writeln!(
            out,
            "No crash lines. Last warnings and errors ({} total):\n```",
            interesting.len()
        );
        for line in &interesting[start..] {
            let _ = writeln!(out, "{line}");
        }
        let _ = writeln!(out, "```");
    } else {
        let _ = writeln!(
            out,
            "No server log source configured (set AWA_SOAK_PG_LOG or AWA_SOAK_PG_CONTAINER)."
        );
    }
    std::fs::write(dir.join("reproducer.md"), out)
}

pub fn excerpts_of(log: &str) -> Vec<String> {
    crash_excerpts(log)
}
