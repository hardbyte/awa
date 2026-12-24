use crate::client::{PyCancel, PyRetryAfter, PySnooze, PyWaitForCallback, WorkerEntry};
use crate::job::{json_to_py, PyJob};
use awa_model::JobRow;
use awa_worker::{JobContext, JobError, JobResult, Worker};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use std::fmt;
use tracing::warn;

/// `awa._trace.call_with_context`, resolved once. Attaches the execution
/// span's context as the ambient OpenTelemetry context around the handler
/// (a no-op shim when opentelemetry is not installed Python-side).
static TRACE_TRAMPOLINE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn trace_trampoline(py: Python<'_>) -> PyResult<&Py<PyAny>> {
    TRACE_TRAMPOLINE.get_or_try_init(py, || {
        let module = py.import("awa._trace")?;
        Ok(module.getattr("call_with_context")?.unbind())
    })
}

#[derive(Debug)]
struct PythonHandlerError {
    message: String,
}

impl fmt::Display for PythonHandlerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PythonHandlerError {}

pub struct PythonWorker {
    kind: &'static str,
    handler: Py<PyAny>,
    args_type: Py<PyAny>,
    output_type: Option<Py<PyAny>>,
    task_locals: pyo3_async_runtimes::TaskLocals,
    handler_registry: Py<PyAny>,
}

/// Dropping the SDK's result receiver does not cancel its asyncio task. Keep
/// cancellation ownership alongside that receiver for every executor exit path.
struct HandlerCancellation(Option<Py<PyAny>>);

impl Drop for HandlerCancellation {
    fn drop(&mut self) {
        if let Some(handler_task) = self.0.take() {
            // Do not attach to a finalizing interpreter. A closed event loop or
            // a failed cancellation callback must never panic a Rust destructor.
            Python::try_attach(|py| {
                let _ = handler_task.call_method0(py, "cancel");
            });
        }
    }
}

impl PythonWorker {
    pub fn from_entry(entry: &WorkerEntry, handler_registry: &Py<PyAny>) -> Self {
        Python::attach(|py| Self {
            kind: Box::leak(entry.kind.clone().into_boxed_str()),
            handler: entry.handler.clone_ref(py),
            args_type: entry.args_type.clone_ref(py),
            output_type: entry.output_type.as_ref().map(|tp| tp.clone_ref(py)),
            task_locals: entry.task_locals.clone(),
            handler_registry: handler_registry.clone_ref(py),
        })
    }
}

#[async_trait::async_trait]
impl Worker for PythonWorker {
    fn kind(&self) -> &'static str {
        self.kind
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let handler = Python::attach(|py| self.handler.clone_ref(py));
        let args_type = Python::attach(|py| self.args_type.clone_ref(py));
        let task_locals = self.task_locals.clone();
        let py_job = Python::attach(|py| {
            let output_type = self.output_type.as_ref().map(|tp| tp.clone_ref(py));
            build_dispatch_job(py, ctx.job.clone(), &args_type, output_type, ctx)
        })
        .map_err(|err| classify_python_error(err, true))?;

        // Hand the handler the trace context to attach: the execution span's
        // own context when a Rust trace pipeline is installed (Python spans
        // then nest under `job.execute`), else the stored enqueue-site
        // context so the trace still connects (ADR-039).
        let traceparent = awa_model::trace::current_traceparent().or_else(|| {
            awa_model::trace::traceparent_from_metadata(&ctx.job.metadata).map(str::to_owned)
        });

        let (future, mut cancellation) = Python::attach(|py| {
            let owner_type = py.import("awa._handler_task")?.getattr("HandlerTask")?;
            let coro = match (&traceparent, trace_trampoline(py)) {
                (Some(tp), Ok(trampoline)) => {
                    trampoline.call1(py, (tp.as_str(), &handler, py_job))?
                }
                _ => handler.call1(py, (py_job,))?,
            };
            let owner = owner_type.call1((
                coro,
                task_locals.event_loop(py),
                self.handler_registry.bind(py),
            ))?;
            let cancellation = HandlerCancellation(Some(owner.clone().unbind()));
            let future = pyo3_async_runtimes::into_future_with_locals(&task_locals, owner)?;
            Ok::<_, PyErr>((future, cancellation))
        })
        .map_err(|err| classify_python_error(err, true))?;

        let result = future.await;
        cancellation.0 = None;
        let value = result.map_err(|err| classify_python_error(err, false))?;

        classify_handler_result(value).map_err(|err| classify_python_error(err, true))
    }
}

fn build_dispatch_job(
    py: Python<'_>,
    job_row: JobRow,
    args_type: &Py<PyAny>,
    output_type: Option<Py<PyAny>>,
    ctx: &JobContext,
) -> PyResult<Py<PyAny>> {
    let args_json = json_to_py(py, &job_row.args)?;
    let args_instance = if args_type.bind(py).hasattr("model_validate")? {
        args_type.call_method1(py, "model_validate", (args_json,))?
    } else if args_type.bind(py).hasattr("__dataclass_fields__")? {
        let kwargs = args_json
            .bind(py)
            .cast::<pyo3::types::PyDict>()
            .map_err(|_| {
                pyo3::exceptions::PyTypeError::new_err("expected args to deserialize into a dict")
            })?;
        args_type.call(py, (), Some(kwargs))?
    } else {
        args_json
    };

    let job = PyJob::for_dispatch(
        job_row,
        args_instance,
        ctx.cancellation_flag(),
        ctx.pool().clone(),
        ctx.queue_storage_store(),
        ctx.claim_slot(),
        ctx.progress_buffer(),
        ctx.follow_ups(),
        ctx.output_slot(),
        output_type,
        ctx.attempt_token(),
        ctx.attempt_guard_budget(),
    );
    Ok(Py::new(py, job)?.into_bound(py).into_any().unbind())
}

fn classify_handler_result(value: Py<PyAny>) -> PyResult<JobResult> {
    Python::attach(|py| {
        let result = value.bind(py);
        if result.is_none() {
            Ok(JobResult::Completed)
        } else if result.is_instance_of::<PyRetryAfter>() {
            let seconds: f64 = result.getattr("seconds")?.extract()?;
            Ok(JobResult::RetryAfter(std::time::Duration::from_secs_f64(
                seconds.max(0.0),
            )))
        } else if result.is_instance_of::<PySnooze>() {
            let seconds: f64 = result.getattr("seconds")?.extract()?;
            Ok(JobResult::Snooze(std::time::Duration::from_secs_f64(
                seconds.max(0.0),
            )))
        } else if result.is_instance_of::<PyCancel>() {
            let reason: String = result.getattr("reason")?.extract()?;
            Ok(JobResult::Cancel(reason))
        } else if result.is_instance_of::<PyWaitForCallback>() {
            let callback_id: String = result.getattr("callback_id")?.extract()?;
            let callback_id = uuid::Uuid::parse_str(&callback_id).map_err(|err| {
                pyo3::exceptions::PyValueError::new_err(format!(
                    "WaitForCallback received invalid callback_id: {err}"
                ))
            })?;
            Ok(JobResult::WaitForCallback(
                awa_worker::CallbackGuard::from_bridge_token(callback_id),
            ))
        } else {
            Ok(JobResult::Completed)
        }
    })
}

/// Maximum traceback lines stored in the DB `errors` JSONB array.
/// Full tracebacks go to structured logs for debugging.
const MAX_DB_TRACEBACK_LINES: usize = 10;

fn classify_python_error(err: PyErr, force_terminal: bool) -> JobError {
    Python::attach(|py| {
        let error_type = err
            .get_type(py)
            .qualname()
            .map(|name| name.to_string())
            .unwrap_or_else(|_| "UnknownPythonError".to_string());
        let error_message = err.value(py).to_string();
        let traceback = err
            .traceback(py)
            .and_then(|tb| tb.format().ok())
            .unwrap_or_default();

        let is_terminal = force_terminal
            || py
                .import("awa")
                .and_then(|module| module.getattr("TerminalError"))
                .map(|terminal| err.get_type(py).is_subclass(&terminal).unwrap_or(false))
                .unwrap_or(false);

        // Structured log with discrete fields for filtering/alerting.
        // The full traceback goes here (not truncated) so operators can
        // search by exception_type or grep for specific frames.
        warn!(
            python.exception_type = %error_type,
            python.message = %error_message,
            python.terminal = is_terminal,
            python.traceback = %traceback,
            "Python handler error"
        );

        // For the DB errors array, truncate the traceback to keep row size
        // reasonable. Full trace is in structured logs above.
        let truncated_tb = if traceback.is_empty() {
            String::new()
        } else {
            let lines: Vec<&str> = traceback.lines().collect();
            if lines.len() <= MAX_DB_TRACEBACK_LINES {
                traceback.clone()
            } else {
                let kept: Vec<&str> = lines[lines.len() - MAX_DB_TRACEBACK_LINES..].to_vec();
                format!(
                    "... ({} frames truncated, full trace in logs)\n{}",
                    lines.len() - MAX_DB_TRACEBACK_LINES,
                    kept.join("\n")
                )
            }
        };

        let db_message = if truncated_tb.is_empty() {
            format!("{error_type}: {error_message}")
        } else {
            format!("{error_type}: {error_message}\n{truncated_tb}")
        };

        if is_terminal {
            JobError::terminal(db_message)
        } else {
            JobError::retryable(PythonHandlerError {
                message: db_message,
            })
        }
    })
}
