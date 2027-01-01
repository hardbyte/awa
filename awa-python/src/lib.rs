mod args;
mod async_bridge;
mod callback_contract;
mod client;
mod dlq;
mod errors;
mod filter;
mod job;
mod memory;
mod partitioned_queue;
mod sync;
mod telemetry;
mod transaction;
mod worker;

use pyo3::prelude::*;

// Python exception types for Awa errors.
pyo3::create_exception!(_awa, AwaError, pyo3::exceptions::PyException);
pyo3::create_exception!(_awa, UniqueConflict, AwaError);
pyo3::create_exception!(_awa, SchemaNotMigrated, AwaError);
pyo3::create_exception!(_awa, StorageNotFinalized, AwaError);
pyo3::create_exception!(_awa, LiveRuntimesRequireExclusiveWindow, AwaError);
pyo3::create_exception!(_awa, RuntimeVersionFloorNotMet, AwaError);
pyo3::create_exception!(_awa, UnknownJobKind, AwaError);
pyo3::create_exception!(_awa, SerializationError, AwaError);
pyo3::create_exception!(_awa, ValidationError, AwaError);
pyo3::create_exception!(_awa, TerminalError, AwaError);
pyo3::create_exception!(_awa, StagingError, TerminalError);
pyo3::create_exception!(_awa, OutputError, TerminalError);
pyo3::create_exception!(_awa, DatabaseError, AwaError);
pyo3::create_exception!(_awa, CallbackNotFound, AwaError);
pyo3::create_exception!(_awa, StaleAttempt, AwaError);

/// Derive a kind string from a CamelCase class name.
#[pyfunction]
fn derive_kind(name: &str) -> String {
    args::derive_kind(name)
}

/// Run migrations against the given database URL.
#[pyfunction]
fn migrate<'py>(py: Python<'py>, database_url: String) -> PyResult<Bound<'py, PyAny>> {
    let result = pyo3_async_runtimes::tokio::get_runtime().block_on(async {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&database_url)
            .await
            .map_err(errors::map_connect_error)?;

        awa_model::migrations::run(&pool)
            .await
            .map_err(errors::map_awa_error)?;

        Ok::<(), PyErr>(())
    });
    crate::async_bridge::future_into_py(py, async move {
        result?;
        Ok(())
    })
}

/// Get the raw migration SQL as a list of (version, description, sql) tuples.
#[pyfunction]
fn migrations() -> Vec<(i32, String, String)> {
    awa_model::migrations::migration_sql()
        .into_iter()
        .map(|(v, d, s)| (v, d.to_string(), s))
        .collect()
}

/// Get migration SQL for a version range as a list of (version, description, sql) tuples.
///
/// `from_version` is exclusive (migrations *after* this version).
/// `to_version` is inclusive (migrations *up to and including* this version).
#[pyfunction]
#[pyo3(signature = (from_version, to_version))]
fn migrations_range(from_version: i32, to_version: i32) -> Vec<(i32, String, String)> {
    awa_model::migrations::migration_sql_range(from_version, to_version)
        .into_iter()
        .map(|(v, d, s)| (v, d.to_string(), s))
        .collect()
}

/// Return the latest migration version known to this build.
#[pyfunction]
fn current_migration_version() -> i32 {
    awa_model::migrations::CURRENT_VERSION
}

/// Advisory-lock key the migration runner takes to serialize concurrent runs.
///
/// Emitted SQL should take this same lock rather than a hard-coded copy, so the
/// two can never drift.
#[pyfunction]
fn migration_lock_key() -> i64 {
    awa_model::migrations::MIGRATION_LOCK_KEY
}

#[pymodule]
fn _awa(m: &Bound<'_, PyModule>) -> PyResult<()> {
    async_bridge::register_shutdown(m)?;
    // Classes
    m.add_class::<client::PyClient>()?;
    m.add_class::<job::PyJob>()?;
    m.add_class::<job::PyJobState>()?;
    m.add_class::<transaction::PyTransaction>()?;
    m.add_class::<transaction::PySyncTransaction>()?;
    m.add_class::<client::PyRetryAfter>()?;
    m.add_class::<client::PySnooze>()?;
    m.add_class::<client::PyCancel>()?;
    m.add_class::<client::PyWaitForCallback>()?;
    m.add_class::<client::PyQueueHealth>()?;
    m.add_class::<client::PyQueueStat>()?;
    m.add_class::<client::PyHealthCheck>()?;
    m.add_class::<job::PyCallbackToken>()?;
    m.add_class::<client::PyResolveResult>()?;
    m.add_class::<client::PyRetryFailedResult>()?;
    m.add_class::<dlq::PyDlqEntry>()?;
    m.add_class::<partitioned_queue::PyPartitionedQueue>()?;

    // Functions
    m.add_function(wrap_pyfunction!(derive_kind, m)?)?;
    m.add_function(wrap_pyfunction!(client::cron_next_fire_times, m)?)?;
    m.add_function(wrap_pyfunction!(client::cron_job_bind_values, m)?)?;
    m.add("CRON_UPSERT_SQL", awa_model::cron::UPSERT_CRON_JOB_SQL)?;
    m.add("CRON_DELETE_SQL", awa_model::cron::DELETE_CRON_JOB_SQL)?;
    m.add_function(wrap_pyfunction!(transaction::check_run_at, m)?)?;
    m.add_function(wrap_pyfunction!(migrate, m)?)?;
    m.add_function(wrap_pyfunction!(migrations, m)?)?;
    m.add_function(wrap_pyfunction!(migrations_range, m)?)?;
    m.add_function(wrap_pyfunction!(current_migration_version, m)?)?;
    m.add_function(wrap_pyfunction!(migration_lock_key, m)?)?;
    m.add_function(wrap_pyfunction!(telemetry::init_telemetry, m)?)?;
    m.add_function(wrap_pyfunction!(telemetry::shutdown_telemetry, m)?)?;
    m.add_function(wrap_pyfunction!(callback_contract::sign_callback, m)?)?;
    m.add_function(wrap_pyfunction!(callback_contract::verify_callback, m)?)?;
    m.add_function(wrap_pyfunction!(callback_contract::build_callback_url, m)?)?;
    m.add(
        "CALLBACK_SIGNATURE_HEADER",
        awa_model::callback_contract::SIGNATURE_HEADER,
    )?;
    m.add(
        "CALLBACK_DEFAULT_HEARTBEAT_TIMEOUT_SECS",
        awa_model::callback_contract::DEFAULT_HEARTBEAT_TIMEOUT_SECS,
    )?;
    m.add(
        "CALLBACK_DEFAULT_PATH_PREFIX",
        awa_model::callback_contract::DEFAULT_CALLBACK_PATH_PREFIX,
    )?;

    // Exceptions
    m.add("AwaError", m.py().get_type::<AwaError>())?;
    m.add("UniqueConflict", m.py().get_type::<UniqueConflict>())?;
    m.add("SchemaNotMigrated", m.py().get_type::<SchemaNotMigrated>())?;
    m.add(
        "StorageNotFinalized",
        m.py().get_type::<StorageNotFinalized>(),
    )?;
    m.add(
        "LiveRuntimesRequireExclusiveWindow",
        m.py().get_type::<LiveRuntimesRequireExclusiveWindow>(),
    )?;
    m.add(
        "RuntimeVersionFloorNotMet",
        m.py().get_type::<RuntimeVersionFloorNotMet>(),
    )?;
    m.add("UnknownJobKind", m.py().get_type::<UnknownJobKind>())?;
    m.add(
        "SerializationError",
        m.py().get_type::<SerializationError>(),
    )?;
    m.add("ValidationError", m.py().get_type::<ValidationError>())?;
    m.add("TerminalError", m.py().get_type::<TerminalError>())?;
    m.add("StagingError", m.py().get_type::<StagingError>())?;
    m.add("MAX_STAGED_FOLLOW_UPS", awa_worker::MAX_STAGED_FOLLOW_UPS)?;
    m.add("MAX_STAGED_BYTES", awa_worker::MAX_STAGED_BYTES)?;
    m.add("OutputError", m.py().get_type::<OutputError>())?;
    m.add("MAX_OUTPUT_BYTES", awa_worker::MAX_OUTPUT_BYTES)?;
    m.add_function(wrap_pyfunction!(job::validate_output, m)?)?;
    m.add_function(wrap_pyfunction!(job::decode_output_py, m)?)?;
    m.add("DatabaseError", m.py().get_type::<DatabaseError>())?;
    m.add("CallbackNotFound", m.py().get_type::<CallbackNotFound>())?;
    m.add("StaleAttempt", m.py().get_type::<StaleAttempt>())?;

    Ok(())
}
