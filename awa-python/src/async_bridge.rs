//! Join Python-facing native work before interpreter finalization.
//!
//! `future_into_py` schedules the asyncio result before its blocking callback
//! releases all Python objects. An awaited result is therefore not a native
//! join. CPython 3.12 can terminate that thread during GIL reacquisition and
//! unwind Rust destructors without a thread state (the captured wheel SIGSEGV).
//!
//! Track async bodies as well as completion callbacks: argument conversion and
//! result construction can acquire the GIL before completion. At atexit, fence
//! new work, cancel async tasks, and join all accepted work with the GIL released.
//! This does not own worker shutdown or the shared Tokio runtime. Applications
//! must still shut down workers and close pools.

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use pyo3_async_runtimes::generic::{self, ContextExt, Runtime};
use pyo3_async_runtimes::TaskLocals;
use std::collections::BTreeMap;
use std::future::Future;
use std::io::Write;
use std::pin::Pin;
use std::sync::{Condvar, Mutex, TryLockError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

#[derive(Default)]
struct State {
    closing: bool,
    callbacks: usize,
    next_task: u64,
    tasks: BTreeMap<u64, tokio::task::AbortHandle>,
}

static STATE: Mutex<State> = Mutex::new(State {
    closing: false,
    callbacks: 0,
    next_task: 0,
    tasks: BTreeMap::new(),
});
static IDLE: Condvar = Condvar::new();

struct Completion;

impl Completion {
    fn enter() -> Option<Self> {
        let mut state = STATE.lock().unwrap_or_else(|e| e.into_inner());
        if state.closing {
            return None;
        }
        state.callbacks += 1;
        Some(Self)
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        let mut state = STATE.lock().unwrap_or_else(|e| e.into_inner());
        // A child forked inside a callback has already forgotten it.
        state.callbacks = state.callbacks.saturating_sub(1);
        if state.callbacks == 0 {
            IDLE.notify_all();
        }
    }
}

struct BridgeRuntime;

struct TaskCompletion(u64);

impl Drop for TaskCompletion {
    fn drop(&mut self) {
        let mut state = STATE.lock().unwrap_or_else(|e| e.into_inner());
        state.tasks.remove(&self.0);
        IDLE.notify_all();
    }
}

// Fields drop in declaration order, including cancellation and panic paths.
// Release the future's Python handles before reporting that the task is joined.
struct TrackedFuture<F> {
    future: Pin<Box<F>>,
    _completion: TaskCompletion,
}

impl<F: Future> Future for TrackedFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().future.as_mut().poll(cx)
    }
}

tokio::task_local! {
    static LOCALS: TaskLocals;
}

impl Runtime for BridgeRuntime {
    type JoinError = tokio::task::JoinError;
    type JoinHandle = tokio::task::JoinHandle<()>;

    fn spawn<F>(future: F) -> Self::JoinHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut state = STATE.lock().unwrap_or_else(|e| e.into_inner());
        if state.closing {
            drop(state);
            drop(future);
            return pyo3_async_runtimes::tokio::get_runtime().spawn(async {});
        }
        let id = state.next_task;
        state.next_task += 1;
        // Hold the lock through registration so a fast task cannot remove its
        // entry before it is inserted, or escape the shutdown snapshot.
        let task = pyo3_async_runtimes::tokio::get_runtime().spawn(TrackedFuture {
            future: Box::pin(future),
            _completion: TaskCompletion(id),
        });
        state.tasks.insert(id, task.abort_handle());
        task
    }

    fn spawn_blocking<F>(callback: F) -> Self::JoinHandle
    where
        F: FnOnce() + Send + 'static,
    {
        let Some(completion) = Completion::enter() else {
            // A Rust future may finish after shutdown starts. Dropping its
            // owned Py handles detached is supported by PyO3; do not attach to
            // a finalizing interpreter just to report a result nobody can use.
            drop(callback);
            return Self::spawn(async {});
        };
        pyo3_async_runtimes::tokio::get_runtime().spawn_blocking(move || {
            let _completion = completion;
            callback();
        })
    }
}

impl ContextExt for BridgeRuntime {
    fn scope<F, R>(locals: TaskLocals, future: F) -> Pin<Box<dyn Future<Output = R> + Send>>
    where
        F: Future<Output = R> + Send + 'static,
    {
        Box::pin(LOCALS.scope(locals, future))
    }

    fn get_task_locals() -> Option<TaskLocals> {
        LOCALS.try_with(Clone::clone).ok()
    }
}

pub(crate) fn future_into_py<F, T>(py: Python<'_>, future: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'py> IntoPyObject<'py> + Send + 'static,
{
    if STATE.lock().unwrap_or_else(|e| e.into_inner()).closing {
        return Err(PyRuntimeError::new_err("Awa async bridge is shutting down"));
    }
    let locals = get_current_locals(py)?;
    generic::future_into_py_with_locals::<BridgeRuntime, _, _>(py, locals, future)
}

/// Run `future` in the background. Interpreter shutdown cancels and joins it.
pub(crate) fn spawn_tracked(future: impl Future<Output = ()> + Send + 'static) {
    drop(BridgeRuntime::spawn(future));
}

pub(crate) fn get_current_locals(py: Python<'_>) -> PyResult<TaskLocals> {
    match BridgeRuntime::get_task_locals() {
        Some(locals) => Ok(locals),
        None => pyo3_async_runtimes::tokio::get_current_locals(py),
    }
}

#[pyfunction]
pub(crate) fn _shutdown_async_bridge(py: Python<'_>) {
    py.detach(|| {
        let mut state = STATE.lock().unwrap_or_else(|e| e.into_inner());
        state.closing = true;
        let tasks: Vec<_> = state.tasks.values().cloned().collect();
        drop(state);
        for task in tasks {
            task.abort();
        }
        let mut state = STATE.lock().unwrap_or_else(|e| e.into_inner());
        let started = Instant::now();
        let mut warned = false;
        while state.callbacks != 0 || !state.tasks.is_empty() {
            if warned {
                state = IDLE.wait(state).unwrap_or_else(|e| e.into_inner());
                continue;
            }
            let remaining = Duration::from_secs(5).saturating_sub(started.elapsed());
            if remaining.is_zero() {
                let tasks = state.tasks.len();
                let callbacks = state.callbacks;
                drop(state);
                // Do not attach to Python for diagnostics, or let a closed
                // stderr panic. A deadline cannot safely permit finalization:
                // synchronous Python code may still be using the interpreter.
                let _ = writeln!(
                    std::io::stderr().lock(),
                    "Awa shutdown is still waiting for {tasks} native task(s) and {callbacks} completion callback(s) after 5 seconds. Python code may be blocked; interpreter finalization remains paused to prevent unsafe access."
                );
                warned = true;
                state = STATE.lock().unwrap_or_else(|e| e.into_inner());
            } else {
                state = IDLE
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
        }
    });
}

/// Forget the work of the parent process. A forked child has no threads to
/// finish it, so its exit would wait forever.
#[pyfunction]
fn _forget_parent_tasks() {
    // The thread that held a locked `STATE` is gone, so waiting for it would hang.
    let mut state = match STATE.try_lock() {
        Ok(state) => state,
        Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        Err(TryLockError::WouldBlock) => return,
    };
    state.tasks.clear();
    state.callbacks = 0;
}

pub(crate) fn register_shutdown(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let os = m.py().import("os")?;
    // Missing on Windows, which can't fork.
    if let Ok(register_at_fork) = os.getattr("register_at_fork") {
        let hook = PyDict::new(m.py());
        hook.set_item("after_in_child", wrap_pyfunction!(_forget_parent_tasks, m)?)?;
        register_at_fork.call((), Some(&hook))?;
    }
    let shutdown = wrap_pyfunction!(_shutdown_async_bridge, m)?;
    m.py()
        .import("atexit")?
        .call_method1("register", (&shutdown,))?;
    m.add_function(shutdown)?;
    Ok(())
}
