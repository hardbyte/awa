//! Awa — Postgres-native background job queue for Rust and Python.
//!
//! This is the facade crate that re-exports the main types from awa-model,
//! awa-macros, and awa-worker for ergonomic usage.

// Re-export awa_model so the JobArgs derive macro can resolve its trait path
// through the facade crate (::awa::awa_model::JobArgs). Users only need to
// depend on `awa` — no separate `awa-model` dependency required.
#[doc(hidden)]
pub use awa_model;

// Re-export core model types (includes JobArgs derive macro via awa-model)
pub use awa_model::{
    self as model, adapter, admin, audited_sql, bridge, callback_contract, insert, insert_many,
    insert_many_copy, insert_many_copy_from_pool, insert_many_skip_unique_conflicts, insert_with,
    map_sqlx_error, migrations, partition_for_ordering_key, partition_hash64, prepare_job_insert,
    prepare_raw_job_insert, storage, tag_index, AttemptError, AttemptToken, AwaError,
    CallbackConfig, DefaultAction, DlqMetadata, DlqPage, DlqRow, ExternalCompletion, InsertOpts,
    InsertParams, JobArgs, JobCount, JobFilter, JobKindDescriptor, JobOutput, JobPage, JobRow,
    JobState, ListDlqFilter, OutputDescriptor, PartitionedQueue, PartitionedQueueError,
    PreparedJobInsert, QueueDescriptor, QueueStorage, QueueStorageConfig, ResolveOutcome,
    RetryFromDlqOpts, StorageCapability, StorageStatus, UniqueOpts,
};

pub use awa_model::flush_wakeups;

// Re-export worker runtime
pub use awa_worker::{
    self as worker, context::ProgressState, BuildError, CallbackGuard, CallbackToken, Client,
    ClientBuilder, CronMissedFirePolicy, EnqueueRequest, FollowUps, HealthCheck, JobContext,
    JobError, JobEvent, JobResult, OutputError, OutputSlot, PeriodicJob, PeriodicJobBuilder,
    QueueCapacity, QueueConfig, QueueHealth, RateLimit, RescueReason, RetentionPolicy, StageError,
    TypedOutputSlot, UntypedJobEvent, Worker, MAX_OUTPUT_BYTES, MAX_STAGED_BYTES,
    MAX_STAGED_FOLLOW_UPS,
};

#[cfg(feature = "http-worker")]
pub use awa_worker::{HttpWorker, HttpWorkerConfig, HttpWorkerMode};

pub use awa_model::{CronExpr, PeriodicReconciliation, Timezone};
