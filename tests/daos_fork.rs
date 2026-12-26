// tests/daos_fork.rs
//
// SPDX-License-Identifier: Apache-2.0 OR MIT
//
// A fork child cannot use the DAOS connection of its parent (libdaos does not support it). Every
// `daos://` operation in the child must fail at once with an error that says how to start
// workers, `shutdown` must leave the parent's mount alone, and the parent must go on working.
// This is what a PyTorch DataLoader with fork workers runs into.
//
// Own test binary with one test function: see tests/fork_globals_297.rs.

#![cfg(all(unix, feature = "daos-mock"))]

use s3dlio::daos_store::DaosObjectStore;
use s3dlio::object_store::{ObjectStore, ReceiveProgress};
use std::future::Future;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

const URI: &str = "daos://pool/cont/object";

fn block_on<T>(work: impl Future<Output = T>) -> T {
    tokio::runtime::Runtime::new()
        .expect("runtime")
        .block_on(work)
}

/// Run `f` in a forked child: true when it returned true, within 20 s.
fn in_child(f: impl FnOnce() -> bool) -> bool {
    // SAFETY: the child runs the closure and `_exit`s; the parent has no other busy thread.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0, "fork");
    if pid == 0 {
        let ok = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or(false);
        // SAFETY: ends the child without running the parent's exit handlers.
        unsafe { libc::_exit(if ok { 0 } else { 1 }) };
    }
    let mut status = 0;
    let deadline = Instant::now() + Duration::from_secs(20);
    // SAFETY: waits for, and if it hangs kills, the child created above.
    while unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) } != pid {
        if Instant::now() > deadline {
            unsafe {
                libc::kill(pid, libc::SIGKILL);
                libc::waitpid(pid, &mut status, 0);
            }
            panic!("the child hung");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0
}

/// The error of a fork child, and not a missing object or an empty answer.
fn refused<T>(name: &str, result: anyhow::Result<T>) -> bool {
    let text = match result {
        Ok(_) => "it succeeded".to_string(),
        Err(e) => format!("{e:#}"),
    };
    let parent = format!("pid {}", std::os::unix::process::parent_id());
    let ok = ["parent process", parent.as_str(), "'spawn'", "'forkserver'"]
        .iter()
        .all(|part| text.contains(part));
    if !ok {
        // Not `eprintln!`: the harness captures that in the child's memory.
        let _ = writeln!(std::io::stderr(), "{name} in the child: {text}");
    }
    ok
}

#[test]
fn a_fork_child_gets_a_clear_error_and_the_parent_goes_on() {
    let backend = Arc::new(daos::mock::MemDfs::new());
    let options = daos::ConnectOptions::new("pool", "cont");
    let dfs = daos::Dfs::connect_mock_with(backend.clone(), &options).expect("mount");
    let store = DaosObjectStore::with_mount(dfs);
    block_on(store.put(URI, "data".into())).expect("put");

    let ok = in_child(|| {
        block_on(async {
            let mut dst = [0u8; 4];
            let progress = ReceiveProgress::new();
            [
                refused("get", store.get(URI).await),
                refused("get_into", store.get_into(URI, &mut dst, &progress).await),
                refused("head", store.head(URI).await),
                refused("exists", store.exists(URI).await),
                refused("put", store.put(URI, "x".into()).await),
                refused("delete", store.delete(URI).await),
                refused("list", store.list("daos://pool/cont/", true).await),
                refused("get_writer", store.get_writer(URI).await.map(drop)),
                store.shutdown(Duration::from_secs(1)).is_ok(),
            ]
            .iter()
            .all(|&ok| ok)
        })
    });
    assert!(ok, "see the child's messages above");

    assert_eq!(&block_on(store.get(URI)).expect("parent")[..], b"data");
    assert_eq!(backend.open_mounts(), 1);
    store.shutdown(Duration::from_secs(5)).expect("shutdown");
    assert_eq!(backend.open_mounts(), 0);
}
