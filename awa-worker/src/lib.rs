pub use awa_model::PeriodicReconciliation;
mod cancel_listener;
pub mod client;
mod completion;
pub mod context;
pub mod dispatcher;
mod enqueue_specs;
pub mod events;
pub mod executor;
mod follow_ups;
mod health_server;
pub mod heartbeat;
#[cfg(feature = "http-worker")]
pub mod http_worker;
pub mod maintenance;
pub mod metrics;
mod notify_hub;
mod output;
mod ring_pin;
mod runtime;
mod runtime_control;
mod runtime_overrides;
mod snapshot_age;
mod storage;
mod sync;
#[cfg(test)]
mod test_support;

// Re-exports
pub use awa_model::{
    CallbackConfig, CronMissedFirePolicy, PartitionedQueue, PartitionedQueueError, PeriodicJob,
    PeriodicJobBuilder, RingRotationCadence,
};
pub use client::{
    BuildError, Client, ClientBuilder, HealthCheck, QueueCapacity, QueueHealth,
    TransitionWorkerRole,
};
pub use context::{CallbackGuard, CallbackToken, JobContext};
pub use dispatcher::{QueueConfig, RateLimit};
pub use enqueue_specs::EnqueueRequest;
pub use events::{JobEvent, RescueReason, UntypedJobEvent};
pub use executor::{JobError, JobResult, Worker};
#[doc(hidden)]
pub use follow_ups::insert_staged_follow_ups_in_tx;
pub use follow_ups::{FollowUps, StageError, MAX_STAGED_BYTES, MAX_STAGED_FOLLOW_UPS};
pub use maintenance::RetentionPolicy;
pub use metrics::AwaMetrics;
pub use output::{OutputError, OutputSlot, TypedOutputSlot, MAX_OUTPUT_BYTES};

#[cfg(feature = "http-worker")]
pub use http_worker::{HttpWorker, HttpWorkerConfig, HttpWorkerMode};
