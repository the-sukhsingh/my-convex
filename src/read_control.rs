//! Request-scoped interruption. The watchdog never has a writer connection.
use std::{
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum StopReason {
    Cancelled = 1,
    Deadline = 2,
    Shutdown = 3,
}

struct Request {
    deadline: Instant,
    stopped: OnceLock<StopObservation>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StopObservation {
    pub reason: StopReason,
    pub observed_at: Instant,
}

#[derive(Clone)]
pub(crate) struct ReadControl(Arc<Request>);

impl ReadControl {
    pub fn new(timeout: Duration) -> Self {
        Self(Arc::new(Request {
            deadline: Instant::now() + timeout,
            stopped: OnceLock::new(),
        }))
    }

    pub fn stop(&self, reason: StopReason) {
        // The first observed cause wins, including cancellation racing a deadline.
        // Publish the cause and timestamp together. Later watchdog ticks and
        // future drops must not reset either half of the first observation.
        self.0.stopped.get_or_init(|| StopObservation {
            reason,
            observed_at: Instant::now(),
        });
    }

    pub fn reason(&self) -> Option<StopReason> {
        if Instant::now() >= self.0.deadline {
            self.stop(StopReason::Deadline);
        }
        self.observed_stop().map(|stop| stop.reason)
    }

    // Diagnostics must not create a deadline observation merely by sampling
    // or destroying a snapshot after its watchdog registration was removed.
    pub fn observed_stop(&self) -> Option<StopObservation> {
        self.0.stopped.get().copied()
    }
}

/// Dropping an admitted async evaluation (timeout, abort, or handler teardown)
/// cancels its native work without relying on that executor to poll again.
pub(crate) struct CancelOnDrop(pub ReadControl);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.stop(StopReason::Cancelled);
    }
}

struct ActiveRead {
    control: ReadControl,
    interrupt: Arc<duckdb::InterruptHandle>,
}
type Slot = Arc<Mutex<Option<ActiveRead>>>;

struct State {
    slots: Vec<Slot>,
    shutting_down: AtomicBool,
    finished: Mutex<bool>,
    wake: Condvar,
}

#[derive(Clone)]
pub(crate) struct ReadMonitor(Arc<State>);

pub(crate) struct Watchdog {
    pub monitor: ReadMonitor,
    thread: Option<JoinHandle<()>>,
}

impl Watchdog {
    pub fn start(workers: usize) -> std::io::Result<Self> {
        let state = Arc::new(State {
            slots: (0..workers).map(|_| Arc::new(Mutex::new(None))).collect(),
            shutting_down: AtomicBool::new(false),
            finished: Mutex::new(false),
            wake: Condvar::new(),
        });
        let monitor = ReadMonitor(state.clone());
        let thread = std::thread::Builder::new()
            .name("analytics-read-watchdog".into())
            .spawn(move || {
                let monitor = ReadMonitor(state.clone());
                loop {
                    // Repeat interrupts across native query startup resets. This
                    // thread is independent of the mutation owner and Tokio runtime.
                    monitor.tick();
                    let finished = state.finished.lock().unwrap();
                    if *finished {
                        break;
                    }
                    let (finished, _) = state
                        .wake
                        .wait_timeout(finished, Duration::from_millis(10))
                        .unwrap();
                    if *finished {
                        break;
                    }
                }
            })?;
        Ok(Self {
            monitor,
            thread: Some(thread),
        })
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        *self.monitor.0.finished.lock().unwrap() = true;
        self.monitor.0.wake.notify_all();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl ReadMonitor {
    pub fn is_stopping(&self) -> bool {
        self.0.shutting_down.load(Ordering::Acquire)
    }

    pub fn stop(&self) {
        self.0.shutting_down.store(true, Ordering::Release);
        self.tick();
        self.0.wake.notify_all();
    }

    fn tick(&self) {
        for slot in &self.0.slots {
            let active = slot.lock().unwrap();
            if let Some(active) = active.as_ref() {
                if self.is_stopping() {
                    active.control.stop(StopReason::Shutdown);
                }
                if active.control.reason().is_some() {
                    // Keep identity locked through interrupt. A delayed tick
                    // must never interrupt a replacement request on this worker.
                    active.interrupt.interrupt();
                }
            }
        }
    }

    pub fn register(
        &self,
        worker: usize,
        control: ReadControl,
        interrupt: Arc<duckdb::InterruptHandle>,
    ) -> Registration {
        let slot = self.0.slots[worker].clone();
        {
            let mut active = slot.lock().unwrap();
            assert!(active.is_none());
            *active = Some(ActiveRead {
                control: control.clone(),
                interrupt,
            });
        }
        if self.is_stopping() {
            control.stop(StopReason::Shutdown);
        }
        Registration { slot, control }
    }
}

pub(crate) struct Registration {
    slot: Slot,
    control: ReadControl,
}

impl Registration {
    pub fn control(&self) -> ReadControl {
        self.control.clone()
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut active = self.slot.lock().unwrap();
        if active
            .as_ref()
            .is_some_and(|a| Arc::ptr_eq(&a.control.0, &self.control.0))
        {
            active.take();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_and_deadline_keep_the_first_cause() {
        let cancelled = ReadControl::new(Duration::ZERO);
        cancelled.stop(StopReason::Cancelled);
        assert_eq!(cancelled.reason(), Some(StopReason::Cancelled));
        let expired = ReadControl::new(Duration::ZERO);
        assert_eq!(expired.reason(), Some(StopReason::Deadline));
        expired.stop(StopReason::Shutdown);
        assert_eq!(expired.reason(), Some(StopReason::Deadline));
        let dropped = ReadControl::new(Duration::from_secs(1));
        drop(CancelOnDrop(dropped.clone()));
        assert_eq!(dropped.reason(), Some(StopReason::Cancelled));
    }

    #[test]
    fn stop_timestamps_are_coherent_and_observation_does_not_expire_work() {
        let expired = ReadControl::new(Duration::ZERO);
        assert_eq!(expired.observed_stop(), None);
        assert_eq!(expired.reason(), Some(StopReason::Deadline));
        let first = expired.observed_stop().unwrap();
        expired.stop(StopReason::Cancelled);
        assert_eq!(expired.observed_stop(), Some(first));

        let control = ReadControl::new(Duration::from_secs(30));
        let ready = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            let threads: Vec<_> = (0..8)
                .map(|index| {
                    let control = &control;
                    let ready = &ready;
                    scope.spawn(move || {
                        ready.wait();
                        control.stop(if index % 2 == 0 {
                            StopReason::Cancelled
                        } else {
                            StopReason::Shutdown
                        });
                        control.observed_stop().unwrap()
                    })
                })
                .collect();
            for thread in threads {
                assert_eq!(thread.join().unwrap(), control.observed_stop().unwrap());
            }
        });
    }
}
