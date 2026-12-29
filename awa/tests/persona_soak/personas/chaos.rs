//! Chaos: kills a runtime without a shutdown handshake, terminates the maintenance
//! leader's connection, terminates random runtime connections, exhausts a runtime's
//! pool and holds a long idle-in-transaction session.

use super::super::config::Persona;
use super::super::db::connect_pool;
use super::super::rng::Rng;
use super::super::shared::Shared;
use sqlx::PgPool;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The advisory lock the maintenance leader holds for as long as it leads.
const MAINTENANCE_LEADER_LOCK_KEY: i64 = 0x4157_415f_4d41_494e;
const RUNTIME_FLEETS: [&str; 6] = ["mia", "tom", "priya", "sam", "sam-stripe", "fanout"];

/// Up to `$1` random runtime sessions. Producers, operators, the oracle, the samplers,
/// the Python migrate probe, chaos itself, the claim-and-abandon persona and the shard-ops
/// control sessions are left alone: they are the harness, not the system under test, and
/// cutting off a sampler or the probe in the middle leaves the oracle incomplete.
macro_rules! runtime_victims_sql {
    () => {
        "SELECT pid FROM pg_stat_activity
         WHERE application_name LIKE 'soak\\_%' AND application_name NOT LIKE '%producer%'
           AND application_name NOT LIKE '%operator%' AND application_name NOT LIKE '%oracle%'
           AND application_name NOT LIKE '%chaos%' AND application_name NOT LIKE 'soak\\_abandon\\_%'
           AND application_name NOT LIKE 'soak\\_python\\_probe\\_%'
           AND application_name NOT IN
               ('soak_shardops_owner', 'soak_shardops_migrator', 'soak_shardops_admin',
                'soak_resources', 'soak_rings')
           AND backend_type = 'client backend'
           AND pid <> pg_backend_pid()
         ORDER BY random() LIMIT $1"
    };
}

async fn kill_runtime(shared: &Arc<Shared>, rng: &mut Rng) {
    let Some(&name) = rng.pick(&RUNTIME_FLEETS) else {
        return;
    };
    let Some(fleet) = shared.fleet(name) else {
        return;
    };
    let live = fleet.live_replicas().await;
    // Never take the last runtime of a fleet down; the point is a survivor that rescues.
    if live.len() < 2 {
        return;
    }
    let Some(&index) = rng.pick(&live) else {
        return;
    };
    shared.note(
        "chaos",
        format!("killing {name} replica {index} without shutdown"),
    );
    shared.chaos_window(Duration::from_secs(45));
    match fleet.kill(index, Some(Duration::from_secs(4))).await {
        Ok(_) => shared.stats(Persona::Chaos).add("runtime_kills", 1),
        Err(error) => shared.violation(
            "restart_failed",
            format!("restarting killed {name} replica {index}: {error}"),
            vec![],
        ),
    }
}

async fn kill_python(shared: &Arc<Shared>) {
    let handle = shared.python.lock().expect("python handle").clone();
    let Some(handle) = handle else { return };
    shared.note("chaos", "killing the Python process without shutdown");
    shared.chaos_window(Duration::from_secs(45));
    if let Err(error) = handle
        .kill_and_restart(shared, Duration::from_secs(4))
        .await
    {
        shared.violation(
            "restart_failed",
            format!("restarting the Python process: {error}"),
            vec![],
        );
    }
}

/// The backend that holds maintenance leadership, an advisory lock, and its application name.
async fn leader(pool: &PgPool) -> Result<Option<(i32, String)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT l.pid, COALESCE(a.application_name, '')
         FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
         WHERE l.locktype = 'advisory' AND l.granted AND a.application_name LIKE 'soak\\_%'
           AND ((l.classid::bigint << 32) | l.objid::bigint) = $1
         ORDER BY l.pid LIMIT 1",
    )
    .bind(MAINTENANCE_LEADER_LOCK_KEY)
    .fetch_optional(pool)
    .await
}

/// The fleet and replica behind a runtime's application name, `soak_<fleet>_<replica>`, when
/// chaos may take its pool.
fn runtime_of(application: &str) -> Option<(&'static str, usize)> {
    let (name, index) = application.strip_prefix("soak_")?.rsplit_once('_')?;
    let name = RUNTIME_FLEETS.into_iter().find(|fleet| *fleet == name)?;
    Some((name, index.parse().ok()?))
}

async fn terminate_leader(shared: &Arc<Shared>, pool: &PgPool) {
    let Ok(holder) = leader(pool).await else {
        return;
    };
    let Some((pid, application)) = holder else {
        shared.note("chaos", "no advisory-lock holder found to terminate");
        return;
    };
    shared.note(
        "chaos",
        format!("terminating maintenance leader backend {pid} ({application})"),
    );
    shared.chaos_window(Duration::from_secs(40));
    let _ = sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(pool)
        .await;
    shared.stats(Persona::Chaos).add("leader_terminations", 1);
}

async fn terminate_runtime_connections(shared: &Arc<Shared>, pool: &PgPool, rng: &mut Rng) {
    let count = rng.range(3, 12) as i64;
    let terminated: Result<Vec<(i32,)>, _> = sqlx::query_as(concat!(
        "SELECT pid FROM (",
        runtime_victims_sql!(),
        ") victims WHERE pg_terminate_backend(pid)"
    ))
    .bind(count)
    .fetch_all(pool)
    .await;
    let killed = terminated.map(|rows| rows.len()).unwrap_or(0);
    shared.note(
        "chaos",
        format!("pg_terminate_backend on {killed} runtime connection(s)"),
    );
    shared.chaos_window(Duration::from_secs(30));
    shared
        .stats(Persona::Chaos)
        .add("connections_terminated", killed as i64);
}

/// How long a pool exhaustion keeps a runtime short of connections, from the first one it
/// takes to their release. No heartbeat of the runtime's jobs may be written meanwhile.
pub const POOL_HOLD: Duration = Duration::from_secs(20);

async fn exhaust_random_pool(shared: &Arc<Shared>, rng: &mut Rng, hold: Duration) {
    let Some(&name) = rng.pick(&RUNTIME_FLEETS) else {
        return;
    };
    let Some(fleet) = shared.fleet(name) else {
        return;
    };
    let live = fleet.live_replicas().await;
    let Some(&index) = rng.pick(&live) else {
        return;
    };
    exhaust_pool(shared, name, index, hold).await;
}

/// How long after its pool came back a starved leader is watched for leading again.
const LEADER_RETURN_WATCH: Duration = Duration::from_secs(60);

/// Exhausts the pool of the runtime that leads maintenance, and has [`watch_leadership`]
/// report who took over. Returns false, having done nothing, while the leader is not a
/// runtime chaos may starve.
async fn exhaust_leader_pool(shared: &Arc<Shared>, control: &PgPool, hold: Duration) -> bool {
    let Ok(Some((_, application))) = leader(control).await else {
        return false;
    };
    let Some((name, index)) = runtime_of(&application) else {
        return false;
    };
    shared
        .stats(Persona::Chaos)
        .add("leader_pool_exhaustions", 1);
    tokio::spawn(watch_leadership(
        shared.clone(),
        control.clone(),
        application,
        hold,
    ));
    exhaust_pool(shared, name, index, hold).await
}

/// Notes every move of leadership while the pool of `starved` is held and for
/// [`LEADER_RETURN_WATCH`] after: when it moved, to whom, and whether `starved` led again.
async fn watch_leadership(shared: Arc<Shared>, control: PgPool, starved: String, hold: Duration) {
    let started = Instant::now();
    let stats = shared.stats(Persona::Chaos);
    let mut current = starved.clone();
    let mut handed_over = false;
    let mut led_again = false;
    while started.elapsed() < hold + LEADER_RETURN_WATCH && !shared.load_stop.is_stopped() {
        if let Ok(Some((_, now))) = leader(&control).await {
            if now != current {
                let after = started.elapsed();
                shared.note(
                    "chaos",
                    format!(
                        "leadership moved from {current} to {now} {:.1}s after the pool of {starved} was taken",
                        after.as_secs_f64()
                    ),
                );
                if !handed_over && after <= hold {
                    stats.add("leader_pool_handovers", 1);
                    stats.observe("leader_pool_handover_ms", after.as_millis() as i64);
                }
                handed_over = true;
                led_again |= now == starved;
                current = now;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    if led_again {
        stats.add("leader_pool_returns", 1);
    }
    let watched = format!(
        "within {}s of getting its pool back",
        LEADER_RETURN_WATCH.as_secs()
    );
    let outcome = if !handed_over {
        format!("nobody took leadership from {starved} while its pool was held or {watched}")
    } else if led_again {
        format!("{starved} led again {watched}")
    } else if started.elapsed() < hold + LEADER_RETURN_WATCH {
        format!("{starved} had not led again when the load ended")
    } else {
        format!("{starved} did not lead again {watched}")
    };
    shared.note("chaos", outcome);
}

/// Takes every connection of one runtime's pool that it can get and gives them back after
/// `hold`, starving its heartbeats and claims the way a connection-pool exhaustion bug
/// would. A maintenance leader keeps the connection of its lock, so the step may never
/// have them all: `hold` includes the time spent collecting.
async fn exhaust_pool(shared: &Arc<Shared>, name: &str, index: usize, hold: Duration) -> bool {
    let Some(fleet) = shared.fleet(name) else {
        return false;
    };
    let Some(pool) = fleet.pool_of(index).await else {
        return false;
    };
    let size = pool.options().get_max_connections() as usize;
    shared.note(
        "chaos",
        format!(
            "exhausting the {size}-connection pool of {name} replica {index} for {}s",
            hold.as_secs()
        ),
    );
    shared.chaos_window(hold + Duration::from_secs(40));
    let mut held = Vec::new();
    let started = Instant::now();
    let release = started + hold;
    while held.len() < size && Instant::now() < release && !shared.load_stop.is_stopped() {
        let wait = Duration::from_secs(2).min(release.saturating_duration_since(Instant::now()));
        if let Ok(Ok(connection)) = tokio::time::timeout(wait, pool.acquire()).await {
            held.push(connection);
        }
    }
    shared.stats(Persona::Chaos).add("pool_exhaustions", 1);
    shared
        .stats(Persona::Chaos)
        .add("pool_connections_held", held.len() as i64);
    shared
        .load_stop
        .sleep(release.saturating_duration_since(Instant::now()))
        .await;
    shared.note(
        "chaos",
        format!(
            "released {} of {size} connections of {name} replica {index} after {:.1}s",
            held.len(),
            started.elapsed().as_secs_f64()
        ),
    );
    drop(held);
    true
}

/// One session that begins a transaction, takes a snapshot and sits idle, pinning the
/// xmin horizon so vacuum and prune cannot reclaim anything newer.
async fn idle_in_transaction(shared: Arc<Shared>, hold: Duration) {
    let Ok(pool) = connect_pool(&shared.config.database_url, "soak_chaos_idle", 1).await else {
        return;
    };
    let Ok(mut transaction) = pool.begin().await else {
        return;
    };
    if sqlx::query("SELECT txid_current()")
        .execute(&mut *transaction)
        .await
        .is_err()
    {
        return;
    }
    shared.note(
        "chaos",
        format!(
            "holding an idle-in-transaction session for {}s",
            hold.as_secs()
        ),
    );
    shared
        .stats(Persona::Chaos)
        .add("idle_in_transaction_holds", 1);
    shared.load_stop.sleep(hold).await;
    let _ = transaction.rollback().await;
    pool.close().await;
}

pub async fn run(shared: Arc<Shared>) -> Result<(), String> {
    let pool = connect_pool(
        &shared.config.database_url,
        "soak_chaos_control",
        shared.budget.reserve("chaos", 3, 2),
    )
    .await
    .map_err(|error| error.to_string())?;
    let mut rng = Rng::for_task(shared.config.seed, "chaos");
    let load = shared.config.load.as_secs_f64();
    let pace = (load / 900.0).clamp(0.15, 1.0);
    let second = |seconds: f64| Duration::from_secs_f64(seconds * pace);
    let aim_at_leader = shared.config.chaos_pool_leader;
    // Aimed at the leader, the step is what the run is for. It leaves time to see who leads
    // afterwards.
    let pool_interval = second(if aim_at_leader { 90.0 } else { 240.0 });
    let mut schedule: Vec<(&str, Duration, Instant)> = vec![
        ("kill", second(120.0), Instant::now() + second(60.0)),
        ("python", second(200.0), Instant::now() + second(110.0)),
        ("leader", second(150.0), Instant::now() + second(90.0)),
        ("terminate", second(75.0), Instant::now() + second(45.0)),
        ("pool", pool_interval, Instant::now() + second(150.0)),
        ("idle", second(300.0), Instant::now() + second(30.0)),
    ];
    shared.note("chaos", "armed: runtime kill, leader termination, connection termination, pool exhaustion, idle transaction");
    while !shared.load_stop.is_stopped() {
        let now = Instant::now();
        for (name, interval, due) in schedule.iter_mut() {
            if *due > now || shared.load_stop.is_stopped() {
                continue;
            }
            *due = Instant::now() + *interval;
            match *name {
                "kill" => kill_runtime(&shared, &mut rng).await,
                "python" => kill_python(&shared).await,
                "leader" => terminate_leader(&shared, &pool).await,
                "terminate" => terminate_runtime_connections(&shared, &pool, &mut rng).await,
                "pool" if aim_at_leader => {
                    if !exhaust_leader_pool(&shared, &pool, POOL_HOLD).await {
                        // Leadership moves every minute or so; look again soon.
                        *due = Instant::now() + Duration::from_secs(5);
                    }
                }
                "pool" => exhaust_random_pool(&shared, &mut rng, POOL_HOLD).await,
                "idle" => {
                    tokio::spawn(idle_in_transaction(
                        shared.clone(),
                        second(90.0).max(Duration::from_secs(30)),
                    ));
                }
                _ => {}
            }
        }
        shared.load_stop.sleep(Duration::from_millis(500)).await;
    }
    pool.close().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::runtime_of;
    use crate::persona_soak::db::connect_pool;
    use std::collections::HashSet;

    #[test]
    fn the_leader_is_starved_only_when_it_is_a_runtime_fleet() {
        assert_eq!(runtime_of("soak_mia_0"), Some(("mia", 0)));
        assert_eq!(runtime_of("soak_sam-stripe_1"), Some(("sam-stripe", 1)));
        assert_eq!(runtime_of("soak_small-pool-leader_0"), None);
        assert_eq!(runtime_of("soak_abandon-survivor_0"), None);
        assert_eq!(runtime_of("soak_mia_producer"), None);
    }

    #[tokio::test]
    async fn runtime_termination_spares_the_harness_sessions() {
        let url = std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://postgres:test@localhost:15432/awa_test".to_string());
        let mut sessions = Vec::new();
        for application in [
            "soak_shardops_owner",
            "soak_shardops_migrator",
            "soak_shardops_admin",
            "soak_resources",
            "soak_rings",
            "soak_python_probe_0",
            "soak_shardops-a_0",
        ] {
            let pool = connect_pool(&url, application, 1).await.expect("session");
            let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&pool)
                .await
                .expect("backend pid");
            sessions.push((application, pid, pool));
        }
        let probe = connect_pool(&url, "chaos_victim_probe", 1)
            .await
            .expect("probe");
        let victims: HashSet<i32> = sqlx::query_scalar(runtime_victims_sql!())
            .bind(i64::from(i32::MAX))
            .fetch_all(&probe)
            .await
            .expect("select victims")
            .into_iter()
            .collect();
        for (application, pid, _) in &sessions {
            assert_eq!(
                victims.contains(pid),
                *application == "soak_shardops-a_0",
                "{application}"
            );
        }
        probe.close().await;
        for (_, _, pool) in sessions {
            pool.close().await;
        }
    }
}
