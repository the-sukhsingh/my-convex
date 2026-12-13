//! Bounded operator diagnostics. No identifiers, credentials, arguments, or SQL.
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering};

macro_rules! counters {
    ($($name:ident),+ $(,)?) => {
        #[derive(Default)]
        pub(crate) struct Counters { $(pub $name: AtomicU64),+ }
        impl Counters {
            pub fn snapshot(&self) -> Value { json!({$(stringify!($name): self.$name.load(Ordering::Relaxed)),+}) }
        }
    }
}
counters!(
    http_requests,
    http_rejected,
    http_timeouts,
    query_attempts,
    query_overloaded,
    setup_attempts,
    setup_overloaded,
    refresh_attempts,
    refresh_overloaded,
    socket_native_deadlines,
    socket_transport_deadlines,
    socket_database_errors,
    socket_limit_rejected,
    socket_sessions,
    socket_peer_closed,
    data_send_failures,
    heartbeat_expired,
    socket_pongs,
    refresh_deferred,
    refresh_admission_timeouts
);

pub(crate) fn increment(value: &AtomicU64) {
    value.fetch_add(1, Ordering::Relaxed);
}

#[derive(Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct Resources {
    cpu_ms: Option<f64>,
    rss_bytes: Option<u64>,
    private_bytes: Option<u64>,
}

pub(crate) fn resources() -> Value {
    serde_json::to_value(capture()).expect("finite resource samples")
}

#[cfg(windows)]
fn capture() -> Resources {
    use std::ffi::c_void;
    #[repr(C)]
    #[derive(Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }
    impl FileTime {
        fn ticks(&self) -> u64 {
            (u64::from(self.high) << 32) | u64::from(self.low)
        }
    }
    #[repr(C)]
    #[derive(Default)]
    struct Memory {
        cb: u32,
        faults: u32,
        peak_working: usize,
        working: usize,
        peak_paged: usize,
        paged: usize,
        peak_nonpaged: usize,
        nonpaged: usize,
        pagefile: usize,
        peak_pagefile: usize,
        private: usize,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn GetProcessTimes(
            process: *mut c_void,
            created: *mut FileTime,
            exited: *mut FileTime,
            kernel: *mut FileTime,
            user: *mut FileTime,
        ) -> i32;
        fn K32GetProcessMemoryInfo(process: *mut c_void, counters: *mut Memory, size: u32) -> i32;
    }
    let (mut created, mut exited, mut kernel, mut user) = (
        FileTime::default(),
        FileTime::default(),
        FileTime::default(),
        FileTime::default(),
    );
    let mut memory = Memory {
        cb: std::mem::size_of::<Memory>() as u32,
        ..Default::default()
    };
    // SAFETY: documented Win32 layouts, initialized writable storage, and the
    // current-process pseudo handle (which must not be closed).
    unsafe {
        let process = GetCurrentProcess();
        let cpu_ms = (GetProcessTimes(process, &mut created, &mut exited, &mut kernel, &mut user)
            != 0)
            .then(|| (kernel.ticks() as f64 + user.ticks() as f64) / 10_000.0);
        let valid_memory = K32GetProcessMemoryInfo(process, &mut memory, memory.cb) != 0;
        Resources {
            cpu_ms,
            rss_bytes: valid_memory.then_some(memory.working as u64),
            private_bytes: valid_memory.then_some(memory.private as u64),
        }
    }
}

#[cfg(unix)]
fn capture() -> Resources {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: libc supplies the platform ABI and the initialized output buffer
    // has the required size. Read it only after a successful syscall.
    let cpu_ms = unsafe {
        (libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) == 0).then(|| {
            let usage = usage.assume_init();
            (usage.ru_utime.tv_sec as f64 + usage.ru_stime.tv_sec as f64) * 1000.0
                + (usage.ru_utime.tv_usec as f64 + usage.ru_stime.tv_usec as f64) / 1000.0
        })
    };
    #[cfg(target_os = "linux")]
    let rss_bytes = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|text| {
            text.lines()
                .find_map(|line| {
                    line.strip_prefix("VmRSS:")
                        .and_then(|v| v.split_whitespace().next())
                        .and_then(|v| v.parse::<u64>().ok())
                })
                .and_then(|kb| kb.checked_mul(1024))
        });
    #[cfg(not(target_os = "linux"))]
    let rss_bytes = None;
    Resources {
        cpu_ms,
        rss_bytes,
        private_bytes: None,
    }
}

#[cfg(not(any(unix, windows)))]
fn capture() -> Resources {
    Resources::default()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resource_samples_are_process_scoped_and_counters_have_fixed_cardinality() {
        let counters = Counters::default();
        increment(&counters.refresh_overloaded);
        assert_eq!(counters.snapshot()["refresh_overloaded"], 1);
        let sample = resources();
        #[cfg(windows)]
        {
            assert!(sample["rssBytes"].as_u64().unwrap() > 0);
            assert!(sample["privateBytes"].as_u64().unwrap() > 0);
            assert!(sample["cpuMs"].as_f64().unwrap() >= 0.0);
        }
        assert_eq!(sample.as_object().unwrap().len(), 3);
        assert!(!counters.snapshot().to_string().contains("tenant"));
    }
}
