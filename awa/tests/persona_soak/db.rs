//! Database lifecycle, connection budgeting and the per-client runtime host.

use super::config::{replace_database_name, Persona, SoakConfig};
use super::roles;
use awa::Client;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The size of a runtime's pool, and how long it waits for a connection: a minute unless
/// set, so that a disruption delays the harness and the runtimes rather than failing them.
#[derive(Debug, Clone, Copy)]
pub struct RuntimePool {
    pub size: u32,
    pub acquire_timeout: Option<Duration>,
}

impl From<u32> for RuntimePool {
    fn from(size: u32) -> Self {
        Self {
            size,
            acquire_timeout: None,
        }
    }
}

/// Opens a pool whose connections carry `application_name`, so the oracle and the
/// chaos persona can tell the runtimes apart in `pg_stat_activity`.
pub async fn connect_pool(
    url: &str,
    application_name: &str,
    max_connections: u32,
) -> Result<PgPool, sqlx::Error> {
    connect_pool_with_timeout(url, application_name, max_connections, None).await
}

/// As [`connect_pool`], with a server-side `statement_timeout` on every connection.
pub async fn connect_pool_with_timeout(
    url: &str,
    application_name: &str,
    max_connections: u32,
    statement_timeout: Option<Duration>,
) -> Result<PgPool, sqlx::Error> {
    connect_pool_with_timeouts(
        url,
        application_name,
        max_connections.into(),
        statement_timeout,
        None,
    )
    .await
}

/// A pool for the oracle and the samplers: every session has a `statement_timeout` and a
/// `lock_timeout`, so a measurement can neither hold a lock prune waits for beyond the
/// statement bound nor queue behind one.
pub async fn connect_sampler_pool(
    url: &str,
    application_name: &str,
    max_connections: u32,
    timeouts: SamplerTimeouts,
) -> Result<PgPool, sqlx::Error> {
    connect_pool_with_timeouts(
        url,
        application_name,
        max_connections.into(),
        Some(timeouts.statement),
        Some(timeouts.lock),
    )
    .await
}

#[derive(Debug, Clone, Copy)]
pub struct SamplerTimeouts {
    pub statement: Duration,
    pub lock: Duration,
}

async fn connect_pool_with_timeouts(
    url: &str,
    application_name: &str,
    pool: RuntimePool,
    statement_timeout: Option<Duration>,
    lock_timeout: Option<Duration>,
) -> Result<PgPool, sqlx::Error> {
    let mut options = PgConnectOptions::from_str(url)?.application_name(application_name);
    let mut settings = Vec::new();
    if let Some(timeout) = statement_timeout {
        settings.push(("statement_timeout", timeout.as_millis().to_string()));
    }
    if let Some(timeout) = lock_timeout {
        settings.push(("lock_timeout", timeout.as_millis().to_string()));
        // Sampler pools only. The planner overestimates reads across a ring's partitions far
        // enough to JIT-compile lookups that take milliseconds, and the compile time is spent
        // holding every partition's lock.
        settings.push(("jit", "off".to_string()));
    }
    if !settings.is_empty() {
        options = options.options(settings);
    }
    PgPoolOptions::new()
        .max_connections(pool.size)
        .acquire_timeout(pool.acquire_timeout.unwrap_or(Duration::from_secs(60)))
        .connect_with(options)
        .await
}

/// The connection of the schema's owner. With the shard-ops persona that is a role without
/// superuser rights, as in a production install, and the application roles get the
/// documented grants.
pub fn setup_url(config: &SoakConfig) -> String {
    if config.has(Persona::ShardOps) {
        roles::url_for_role(config, roles::OWNER)
    } else {
        config.database_url.clone()
    }
}

/// Drops and recreates the soak database, applies migrations and activates queue
/// storage, the production engine.
pub async fn recreate_database(config: &SoakConfig) -> Result<(), String> {
    let name = config.database_name();
    assert!(name.starts_with("awa_soak"), "database name guard");
    let admin = connect_pool(&config.admin_url(), "awa_soak_admin", 2)
        .await
        .map_err(|error| format!("connect to maintenance database: {error}"))?;
    sqlx::query(awa::audited_sql(format!(
        "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await
    .map_err(|error| format!("drop database: {error}"))?;
    let restricted_roles = config.has(Persona::ShardOps);
    if restricted_roles {
        roles::create_roles(&admin).await?;
        sqlx::query(awa::audited_sql(format!(
            "CREATE DATABASE {name} OWNER {}",
            roles::OWNER
        )))
        .execute(&admin)
        .await
        .map_err(|error| format!("create database: {error}"))?;
    } else {
        sqlx::query(awa::audited_sql(format!("CREATE DATABASE {name}")))
            .execute(&admin)
            .await
            .map_err(|error| format!("create database: {error}"))?;
    }
    admin.close().await;

    if let Some(binary) = &config.upgrade_from {
        super::upgrade::create_old_schema(config, binary).await?;
    }
    let pool = connect_pool(&setup_url(config), "awa_soak_setup", 2)
        .await
        .map_err(|error| format!("connect to soak database: {error}"))?;
    awa::model::migrations::run(&pool)
        .await
        .map_err(|error| format!("migrate: {error}"))?;
    awa_testing::setup::activate_queue_storage(&pool).await;
    for (enabled, statement) in [
        (
            config.ring_parking,
            "SELECT awa.configure_ring_parking('awa', $1)",
        ),
        (
            config.claim_routes,
            "SELECT awa.configure_claim_routes('awa', $1)",
        ),
    ] {
        sqlx::query(statement)
            .bind(enabled)
            .execute(&pool)
            .await
            .map_err(|error| format!("{statement}: {error}"))?;
    }
    pool.close().await;
    if restricted_roles {
        let superuser = connect_pool(&config.database_url, "awa_soak_setup_grants", 1)
            .await
            .map_err(|error| format!("connect to soak database: {error}"))?;
        let mixed_personas = config
            .personas
            .iter()
            .any(|persona| *persona != Persona::ShardOps);
        roles::grant_runtime(
            &superuser,
            &name,
            config.shardops_schema_create,
            mixed_personas,
        )
        .await?;
        superuser.close().await;
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
pub struct ServerInfo {
    pub version: String,
    pub max_connections: u32,
    pub superuser_reserved: u32,
    pub connections_at_start: i64,
    pub postmaster_start: String,
    pub engine: String,
    pub queue_storage_schema: Option<String>,
    pub awa_version: String,
}

pub async fn server_info(pool: &PgPool) -> Result<ServerInfo, sqlx::Error> {
    let version: String = sqlx::query_scalar("SHOW server_version")
        .fetch_one(pool)
        .await?;
    let max_connections: String = sqlx::query_scalar("SHOW max_connections")
        .fetch_one(pool)
        .await?;
    let reserved: String = sqlx::query_scalar("SHOW superuser_reserved_connections")
        .fetch_one(pool)
        .await?;
    let connections: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM pg_stat_activity WHERE datname IS NOT NULL",
    )
    .fetch_one(pool)
    .await?;
    let postmaster_start: String = sqlx::query_scalar("SELECT pg_postmaster_start_time()::text")
        .fetch_one(pool)
        .await?;
    let schema: Option<String> = sqlx::query_scalar("SELECT awa.active_queue_storage_schema()")
        .fetch_one(pool)
        .await?;
    Ok(ServerInfo {
        version,
        max_connections: max_connections.parse().unwrap_or(100),
        superuser_reserved: reserved.parse().unwrap_or(3),
        connections_at_start: connections,
        postmaster_start,
        engine: if schema.is_some() {
            "queue_storage"
        } else {
            "canonical"
        }
        .to_string(),
        queue_storage_schema: schema,
        awa_version: env!("CARGO_PKG_VERSION").to_string(),
    })
}

/// Hands out connections to the personas so that all of them together stay inside
/// the server's `max_connections`.
pub struct Budget {
    usable: u32,
    allocations: Mutex<BTreeMap<String, u32>>,
}

impl Budget {
    /// `headroom` connections are kept free for the oracle, operator probes and chaos
    /// sessions on top of the server's superuser reservation.
    pub fn new(info: &ServerInfo, headroom: u32) -> Self {
        let usable = info
            .max_connections
            .saturating_sub(info.superuser_reserved)
            .saturating_sub(headroom)
            .saturating_sub(info.connections_at_start.max(0) as u32);
        Self {
            usable,
            allocations: Mutex::new(BTreeMap::new()),
        }
    }

    /// Reserves up to `want` connections under `label`, never fewer than `min`,
    /// replacing any earlier reservation under the same label. Returns the amount
    /// granted; panics when even `min` does not fit, because the run would exhaust
    /// the server before it tested anything.
    pub fn reserve(&self, label: &str, want: u32, min: u32) -> u32 {
        let mut allocations = self.allocations.lock().expect("budget lock");
        let used: u32 = allocations
            .iter()
            .filter(|(held_by, _)| held_by.as_str() != label)
            .map(|(_, count)| count)
            .sum();
        let available = self.usable.saturating_sub(used);
        assert!(
            available >= min,
            "connection budget exhausted: {label} needs at least {min}, {available} of {} left; \
             raise max_connections or lower AWA_SOAK_SCALE / persona count. Allocations: {allocations:?}",
            self.usable
        );
        let granted = want.min(available).max(min);
        allocations.insert(label.to_string(), granted);
        granted
    }

    pub fn release(&self, label: &str) {
        self.allocations.lock().expect("budget lock").remove(label);
    }

    pub fn usable(&self) -> u32 {
        self.usable
    }

    pub fn table(&self) -> Vec<(String, u32)> {
        self.allocations
            .lock()
            .expect("budget lock")
            .iter()
            .map(|(label, count)| (label.clone(), *count))
            .collect()
    }
}

/// A function that builds one runtime's client over its own pool.
pub type ClientFactory = Arc<dyn Fn(PgPool) -> Client + Send + Sync>;

/// One awa runtime living on its own tokio runtime, so it can be stopped gracefully
/// or killed the way a crashed process dies: tasks vanish mid-job without any
/// shutdown handshake and the connections drop.
pub struct ClientHost {
    pub label: String,
    metrics_identity: Option<super::gate_metrics::HostIdentity>,
    /// Always `Some` until the host is stopped or dropped.
    runtime: Option<tokio::runtime::Runtime>,
    client: Arc<Client>,
    pool: PgPool,
}

impl ClientHost {
    pub async fn spawn(
        url: String,
        label: String,
        persona: Persona,
        pool: RuntimePool,
        worker_threads: usize,
        factory: ClientFactory,
    ) -> Result<Self, String> {
        let thread_label = label.clone();
        tokio::task::spawn_blocking(move || {
            let metrics_identity = super::gate_metrics::begin_host(
                persona,
                &thread_label,
                &format!("soak_{thread_label}"),
            )?;
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(worker_threads)
                .thread_name(super::gate_metrics::thread_name(
                    metrics_identity.as_ref(),
                    &format!("soak-{thread_label}"),
                ))
                .enable_all()
                .build()
                .map_err(|error| format!("build runtime: {error}"))?;
            let (pool, client) = runtime.block_on(async {
                let pool = connect_pool_with_timeouts(
                    &url,
                    &format!("soak_{thread_label}"),
                    pool,
                    None,
                    None,
                )
                .await
                .map_err(|error| format!("connect pool: {error}"))?;
                let client = super::gate_metrics::build_client(metrics_identity.as_ref(), || {
                    factory(pool.clone())
                });
                client
                    .start()
                    .await
                    .map_err(|error| format!("start client: {error}"))?;
                Ok::<_, String>((pool, client))
            })?;
            super::gate_metrics::lifecycle(metrics_identity.as_ref(), "host_started");
            Ok(Self {
                label: thread_label,
                metrics_identity,
                runtime: Some(runtime),
                client: Arc::new(client),
                pool,
            })
        })
        .await
        .map_err(|error| format!("spawn host task: {error}"))?
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// The host's own tokio runtime, to run work on its pool's connections.
    pub fn handle(&self) -> Option<tokio::runtime::Handle> {
        self.runtime
            .as_ref()
            .map(|runtime| runtime.handle().clone())
    }

    /// Graceful stop: stop claiming, drain in-flight jobs, then close the pool.
    pub async fn shutdown(mut self, timeout: Duration) {
        super::gate_metrics::lifecycle(self.metrics_identity.as_ref(), "shutdown_requested");
        let Some(runtime) = self.runtime.take() else {
            return;
        };
        let client = self.client.clone();
        let pool = self.pool.clone();
        let _ = runtime
            .handle()
            .spawn(async move {
                client.shutdown(timeout).await;
                pool.close().await;
            })
            .await;
        runtime.shutdown_background();
        super::gate_metrics::lifecycle(
            self.metrics_identity.as_ref(),
            "shutdown_returned_background_requested",
        );
    }

    /// Abrupt stop: no shutdown handshake, as when a process is killed.
    pub fn kill(self) {
        super::gate_metrics::lifecycle(self.metrics_identity.as_ref(), "kill_requested");
        drop(self);
    }
}

/// Dropping a host kills it. A tokio runtime dropped the ordinary way blocks
/// until its tasks finish, which panics inside another runtime.
impl Drop for ClientHost {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

pub fn url_for_database(config: &SoakConfig, name: &str) -> String {
    replace_database_name(&config.database_url, name)
}

#[cfg(test)]
mod tests {
    use super::{Budget, ClientHost, ServerInfo};
    use awa::{Client, QueueConfig};
    use sqlx::postgres::PgPoolOptions;
    use std::sync::Arc;

    fn budget(usable: u32) -> Budget {
        Budget::new(
            &ServerInfo {
                max_connections: usable,
                ..ServerInfo::default()
            },
            0,
        )
    }

    #[test]
    fn replacing_a_reservation_reuses_its_own_connections() {
        let budget = budget(20);
        budget.reserve("other", 10, 1);
        assert_eq!(budget.reserve("earmark", 10, 2), 10);
        assert_eq!(
            budget.reserve("earmark", 10, 10),
            10,
            "the earmark's own connections count as available to its replacement"
        );
        assert_eq!(
            budget.table(),
            vec![("earmark".to_string(), 10), ("other".to_string(), 10)]
        );
    }

    #[tokio::test]
    async fn dropping_a_live_host_inside_another_runtime_does_not_panic() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://postgres:test@localhost:1/awa_soak_unused")
            .expect("lazy pool");
        let client = Client::builder(pool.clone())
            .queue("awa_soak_host_drop", QueueConfig::default())
            .build()
            .expect("build an unstarted client");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("host runtime");
        let host = ClientHost {
            label: "host_drop".to_string(),
            metrics_identity: None,
            runtime: Some(runtime),
            client: Arc::new(client),
            pool,
        };
        drop(host);
    }
}
