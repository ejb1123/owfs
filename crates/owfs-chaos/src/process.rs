//! A client "process" in-process: its own OS thread running a
//! current-thread tokio runtime, so it can be paused (as if SIGSTOPped or
//! its VM frozen: nothing on it runs, timers included, while the rest of
//! the world goes on) and crashed (its runtime and every task on it
//! dropped). The thread is named after the process, so failpoint rules can
//! target it (`Rule::node(name)`), and a sync failpoint with
//! `Action::Delay` pauses it at an exact spot.

use std::future::Future;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

type Job = Box<dyn FnOnce() -> std::pin::Pin<Box<dyn Future<Output = ()>>> + Send>;

pub struct Process {
    name: String,
    jobs: Option<mpsc::UnboundedSender<Job>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Process {
    /// `name` should end with a separator (e.g. "clientA.") so it is no
    /// prefix of another process's name.
    pub fn start(name: &str) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<Job>();
        let thread = std::thread::Builder::new()
            .name(name.to_string())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
                let local = tokio::task::LocalSet::new();
                local.block_on(&rt, async move {
                    while let Some(job) = rx.recv().await {
                        tokio::task::spawn_local(job());
                    }
                });
                // Crash: whatever is still running is dropped here.
                drop(local);
                rt.shutdown_background();
            })
            .expect("process thread");
        Self { name: name.to_string(), jobs: Some(tx), thread: Some(thread) }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Run `f` on this process and wait for its result (from any runtime).
    /// Errs if the process crashed before `f` finished.
    pub async fn run<F, Fut, T>(&self, f: F) -> Result<T, Crashed>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = T> + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let job: Job = Box::new(move || {
            Box::pin(async move {
                let _ = tx.send(f().await);
            })
        });
        self.jobs.as_ref().ok_or(Crashed)?.send(job).map_err(|_| Crashed)?;
        rx.await.map_err(|_| Crashed)
    }

    /// Start `f` on this process without waiting.
    pub fn spawn<F, Fut>(&self, f: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        if let Some(j) = &self.jobs {
            let _ = j.send(Box::new(move || Box::pin(f())));
        }
    }

    /// Freeze the process for `d` (from its next await point): no task,
    /// timer or I/O completion on it runs meanwhile. Returns at once.
    pub fn pause(&self, d: Duration) {
        self.spawn(move || async move { std::thread::sleep(d) });
    }

    /// Kill the process: every task on it is dropped mid-flight.
    pub fn crash(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        self.jobs.take();
        if let Some(t) = self.thread.take() {
            // Not joined when called on the process's own thread.
            if t.thread().id() != std::thread::current().id() {
                let _ = t.join();
            }
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Crashed;

impl std::fmt::Display for Crashed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "process crashed")
    }
}
impl std::error::Error for Crashed {}
