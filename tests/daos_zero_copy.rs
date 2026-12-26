// tests/daos_zero_copy.rs
//
// SPDX-License-Identifier: Apache-2.0 OR MIT
//
// Rule #1 for `daos://`: no data path copies the payload. A counting global allocator watches
// every thread while one operation runs on the in-memory libdfs of the `daos` crate, which reads
// and writes the memory it is given, as libdfs does. An allocation of at least half the object
// is a copy of it, so:
//
// * `get_into` makes none;
// * `get` and `get_range` make exactly one, the memory of the `Bytes` they return;
// * `put` and both writer calls make exactly one, which is not theirs: every write makes a new
//   file, and the in-memory libdfs keeps its content (`FILE`). A plain write through the crate,
//   without the store, is measured first and makes the same one.
//
// The control copies on purpose, to show that the counter sees it.
//
// Own process: it installs a global allocator and measures process-wide. One test function, so
// that nothing else allocates in a window.

#![cfg(feature = "daos-mock")]

#[path = "common/counting_alloc.rs"]
mod counting_alloc;

use bytes::Bytes;
use s3dlio::daos_store::DaosObjectStore;
use s3dlio::object_store::{ObjectStore, ReceiveProgress};
use std::future::Future;
use std::sync::Arc;

fn no_thread_excluded() -> bool {
    false
}

#[global_allocator]
static ALLOC: counting_alloc::CountingAlloc =
    counting_alloc::CountingAlloc::new(no_thread_excluded);

const MIB: usize = 1024 * 1024;
/// Four chunks of `get_into` (16 MiB each).
const OBJECT: usize = 64 * MIB;
const BIG: usize = OBJECT / 2;
const URI: &str = "daos://pool/cont/dir/object";
/// Big allocations of the in-memory libdfs for the content of one new file.
const FILE: usize = 1;

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// Run one operation in a window, and check how many big allocations it made.
async fn measured<T>(name: &str, big: usize, op: impl Future<Output = anyhow::Result<T>>) -> T {
    ALLOC.arm(BIG);
    let result = op.await;
    let m = ALLOC.disarm();
    let out = result.unwrap_or_else(|e| panic!("{name}: {e:#}"));
    assert_eq!(m.big_allocs, big, "{name}: big allocations");
    let allowed = big * OBJECT + BIG;
    assert!(m.total < allowed, "{name}: {} bytes allocated", m.total);
    assert!(m.peak < allowed, "{name}: {} bytes at the peak", m.peak);
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_data_path_copies_the_payload() {
    let backend = Arc::new(daos::mock::MemDfs::new());
    let options = daos::ConnectOptions::new("pool", "cont");
    let dfs = daos::Dfs::connect_mock_with(backend, &options).expect("mount");
    let store = DaosObjectStore::with_mount(dfs.clone());
    let data = Bytes::from(pattern(OBJECT));

    measured("the mock itself", FILE, async {
        Ok(dfs.write("/plain", &data)?)
    })
    .await;
    dfs.remove_file("/plain").expect("remove");

    measured("put", FILE, store.put(URI, data.clone())).await;
    measured("put over an object", FILE, store.put(URI, data.clone())).await;
    measured(
        "put_multipart",
        FILE,
        store.put_multipart(URI, data.clone(), None),
    )
    .await;

    let mut dst = vec![0u8; OBJECT];
    let progress = ReceiveProgress::new();
    measured("get_into", 0, store.get_into(URI, &mut dst, &progress)).await;
    assert!(dst == data, "get_into: content");
    assert_eq!(progress.filled(), OBJECT as u64);

    let got = measured("get", 1, store.get(URI)).await;
    assert!(got == data, "get: content");
    // Cut to what was there, still without a second buffer.
    let part = measured("get_range", 1, store.get_range(URI, 5, Some(OBJECT as u64))).await;
    assert!(part == data[5..], "get_range: content");

    measured("write_chunk", FILE, async {
        let mut w = store.get_writer(URI).await?;
        w.write_chunk(&data).await?;
        w.finalize().await
    })
    .await;
    let owned = data.to_vec();
    measured("write_owned_bytes", FILE, async {
        let mut w = store.get_writer(URI).await?;
        w.write_owned_bytes(owned).await?;
        w.finalize().await
    })
    .await;
    assert!(
        store.get(URI).await.expect("get") == data,
        "writers: content"
    );

    measured("control", 1, async { Ok(data.to_vec()) }).await;
}
