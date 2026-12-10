// SPDX-License-Identifier: Apache-2.0 OR MIT

//! Process startup for the native DAOS backend. Each spawned process initializes its own client.

use anyhow::{ensure, Context, Result};

/// Initialize the DAOS client before starting a runtime or native worker threads.
/// The report includes any fabric provider warnings from rust-daos.
///
/// # Safety
///
/// The DAOS client can modify the process environment. No other thread may
/// read or write the environment during this call.
pub unsafe fn init_daos() -> daos::Result<&'static daos::InitReport> {
    // SAFETY: the caller upholds the DAOS process-environment requirement.
    unsafe { daos::init(&daos::InitOptions::default()) }
}

/// Checked startup for hosts such as Python, which may already have native threads.
pub fn init_single_threaded() -> Result<()> {
    // The kernel reports the number of *native* threads, including threads invisible
    // to Python. Reading one Threads field avoids racing a directory enumeration.
    let status = std::fs::read_to_string("/proc/thread-self/status")
        .context("cannot verify single-threaded DAOS startup using /proc/thread-self/status")?;
    ensure!(
        status.lines().find_map(|line| line.strip_prefix("Threads:")).map(str::trim) == Some("1"),
        "DAOS initialization requires a single-threaded process; import s3dlio at the start of a freshly spawned worker before importing threaded libraries"
    );
    // SAFETY: this is the only application thread. Between this check and
    // init no application code is called and no other thread is started.
    // The Python import hook holds the GIL throughout. A POSIX signal handler
    // cannot use pthread_create or access the environment async-signal-safely.
    let report = unsafe { init_daos() }.context("initializing the DAOS client")?;
    for warning in &report.warnings {
        eprintln!("DAOS: {warning}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn daos_startup_refuses_a_live_native_thread() {
        std::thread::scope(|scope| {
            let (done, wait) = std::sync::mpsc::channel::<()>();
            scope.spawn(move || {
                let _ = wait.recv();
            });
            let error = super::init_single_threaded().unwrap_err();
            drop(done);
            assert!(error.to_string().contains("single-threaded"));
        });
    }
}
