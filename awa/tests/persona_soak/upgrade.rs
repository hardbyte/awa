//! A soak of a database upgraded from an earlier release. The earlier `awa` binary creates
//! the schema and this build migrates it, so the storage rings start on the cursors that
//! 0.6 workers share and move to the ledger during the run.

use super::adminserver::locate_binary;
use super::config::SoakConfig;
use super::db::setup_url;
use super::shared::Shared;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::Command;

const COLUMNS: &str = "columns";
const LEDGER: &str = "ledger";
/// A chaos step can cut the command's connection, so an operator would run it again.
const SWITCH_ATTEMPTS: u32 = 5;
const SWITCH_RETRY: Duration = Duration::from_secs(10);
const COMMAND_LIMIT: Duration = Duration::from_secs(300);

/// Runs `awa` with `args` against the soak database as the schema's owner.
async fn awa(binary: &Path, config: &SoakConfig, args: &[&str]) -> Result<String, String> {
    let command = Command::new(binary)
        .args(["--database-url", &setup_url(config)])
        .args(args)
        .kill_on_drop(true)
        .output();
    let output = tokio::time::timeout(COMMAND_LIMIT, command)
        .await
        .map_err(|_| format!("awa {} did not end in time", args.join(" ")))?
        .map_err(|error| format!("run {}: {error}", binary.display()))?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    if output.status.success() {
        Ok(text)
    } else {
        Err(format!("awa {}: {}", args.join(" "), text.trim()))
    }
}

/// Creates the schema of the release that `binary` belongs to.
pub async fn create_old_schema(config: &SoakConfig, binary: &Path) -> Result<(), String> {
    awa(binary, config, &["migrate"]).await.map(|_| ())
}

async fn authority(config: &SoakConfig) -> Result<String, sqlx::Error> {
    use sqlx::Connection;
    let mut connection = sqlx::PgConnection::connect(&config.database_url).await?;
    let authority =
        sqlx::query_scalar("SELECT authority FROM awa.ring_cursor_authority WHERE singleton")
            .fetch_one(&mut connection)
            .await?;
    connection.close().await?;
    Ok(authority)
}

/// Moves the rings to the ledger at the configured time, as an operator does who doesn't
/// wait for the maintenance leader to do it. The leader waits ten minutes, so the
/// configured time has to come first. Without one, this notes where the rings were when
/// the load ended.
pub async fn run(shared: Arc<Shared>) {
    let config = &shared.config;
    if config.upgrade_from.is_none() {
        return;
    }
    let wait = config.ring_switch_after.unwrap_or(Duration::MAX);
    let ended = shared.load_stop.sleep(wait).await;
    let authority = match read_authority(config).await {
        Ok(authority) => authority,
        Err(error) => {
            return shared.incomplete(format!("ring authority unreadable: {error}"), vec![])
        }
    };
    if config.ring_switch_after.is_none() {
        return shared.note(
            "upgrade",
            format!("the rings were on {authority:?} when the load ended"),
        );
    }
    if ended {
        return shared.incomplete("the load ended before the ring switch", vec![]);
    }
    if authority != COLUMNS {
        return shared.violation(
            "ring_authority",
            format!("the rings moved to {authority:?} before the operator asked for it"),
            vec![],
        );
    }
    let binary = match locate_binary(config) {
        Ok(binary) => binary,
        Err(error) => return shared.violation("ring_switch", error, vec![]),
    };
    let mut failures = Vec::new();
    for _ in 0..SWITCH_ATTEMPTS {
        let started = Instant::now();
        let switched = awa(&binary, config, &["storage", "flip-ring-authority"]).await;
        let authority = read_authority(config).await;
        if matches!(&authority, Ok(authority) if authority == LEDGER) {
            let took = started.elapsed().as_secs_f64();
            shared.run.add("ring_switch_ms", (took * 1000.0) as i64);
            return shared.note(
                "upgrade",
                format!(
                    "moved the rings to the ledger in {took:.1} s after {} failed attempts",
                    failures.len()
                ),
            );
        }
        let failure = format!("{switched:?}, authority {authority:?}");
        shared.note("upgrade", format!("the ring switch failed: {failure}"));
        failures.push(failure);
        tokio::time::sleep(SWITCH_RETRY).await;
    }
    shared.violation(
        "ring_switch",
        "the rings could not be moved to the ledger",
        failures,
    );
}

/// [`authority`], read again if a chaos step cut the connection.
async fn read_authority(config: &SoakConfig) -> Result<String, sqlx::Error> {
    for _ in 1..SWITCH_ATTEMPTS {
        if let Ok(authority) = authority(config).await {
            return Ok(authority);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    authority(config).await
}
