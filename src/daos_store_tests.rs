// src/daos_store_tests.rs
//
// SPDX-License-Identifier: Apache-2.0 OR MIT
//
// Unit tests of the `daos://` store over the `daos` crate's in-memory libdfs (feature
// `daos-mock`): every `ObjectStore` method, the error kinds, fault injection, cancellation and
// the in-flight limit. No DAOS installation is needed. The zero-copy, fork and missing-library
// tests are their own binaries (`tests/daos_*.rs`), because they need a process of their own.

use super::*;
use crate::object_error::{object_error, ObjectErrorKind};
use crate::object_store::{CompressionConfig, WriterOptions};
use daos::mock::MemDfs;
use daos::Consistency;
use futures::StreamExt;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

const WAIT: Duration = Duration::from_secs(10);

const DER_INVAL: i32 = -1003;

/// The libdfs calls whose number the tests pin.
const COUNTED: [&str; 10] = [
    "dfs_open",
    "dfs_get_size",
    "dfs_read",
    "dfs_write",
    "dfs_release",
    "dfs_ostat",
    "dfs_stat",
    "dfs_lookup_rel",
    "dfs_remove",
    "dfs_iterate",
];

fn uri(path: &str) -> String {
    format!("daos://pool/cont/{path}")
}

/// A store over its own in-memory DAOS. The crate's directory-handle cache is off, so
/// `open_objects() == 0` means that nothing leaked.
struct Fixture {
    mem: Arc<MemDfs>,
    store: DaosObjectStore,
    state: Arc<State>,
    connects: Arc<AtomicUsize>,
}

fn options(pool: &str, container: &str) -> ConnectOptions {
    ConnectOptions::new(pool, container).dir_cache_capacity(0)
}

impl Fixture {
    fn new() -> Self {
        Self::with(Settings::default())
    }

    fn with(settings: Settings) -> Self {
        let mem = Arc::new(MemDfs::new());
        let connects = Arc::new(AtomicUsize::new(0));
        let (backend, count) = (mem.clone(), connects.clone());
        let state = Arc::new(State::new(
            settings,
            Box::new(move |pool, container| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(Dfs::connect_mock_with(
                    backend.clone(),
                    &options(pool, container),
                )?)
            }),
        ));
        Self {
            mem,
            store: DaosObjectStore::with_state(state.clone()),
            state,
            connects,
        }
    }

    /// The mount the store uses (the crate shares one live mount per container).
    fn dfs(&self) -> Dfs {
        Dfs::connect_mock_with(self.mem.clone(), &options("pool", "cont")).expect("mock mount")
    }

    fn seed(&self, path: &str, data: &[u8]) {
        self.dfs().write(path, data).expect("seed");
    }

    /// The container on a mount with DTX, as another program with `DFS_USE_DTX=1` has it.
    fn dtx(&self) -> Dfs {
        let options = options("pool", "cont").consistency(Consistency::Balanced);
        Dfs::connect_mock_with(self.mem.clone(), &options).expect("mock mount with DTX")
    }

    /// Rename a new file with `data` over an existing one at `path` with DTX. For some time after
    /// that DAOS does not see the name when it creates or, without DTX, removes an entry.
    fn replace_with_dtx(&self, path: &str, data: &[u8]) {
        self.seed(path, b"replaced");
        self.seed("/new", data);
        self.dtx().rename("/new", path).expect("rename over a file");
    }

    /// Run `fut` and report its result with the libdfs calls it made.
    async fn calls<T>(&self, fut: impl Future<Output = T>) -> (T, BTreeMap<&'static str, u64>) {
        let before = COUNTED.map(|op| self.mem.calls(op));
        let out = fut.await;
        let made = COUNTED
            .iter()
            .zip(before)
            .map(|(op, n)| (*op, self.mem.calls(op) - n))
            .filter(|(_, n)| *n > 0)
            .collect();
        (out, made)
    }

    fn idle(&self) -> bool {
        self.mem.open_objects() == 0
            && self.state.permits.available_permits() == self.state.settings.max_in_flight
    }

    /// No handle is open and every in-flight permit is back.
    async fn assert_idle(&self) {
        eventually("no open handle and every permit returned", || self.idle()).await;
    }
}

async fn eventually(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

fn kind(e: &anyhow::Error) -> ObjectErrorKind {
    let typed = object_error(e).unwrap_or_else(|| panic!("untyped error: {e:#}"));
    assert_eq!(typed.provider, "daos", "{e:#}");
    typed.kind
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 31 % 251) as u8).collect()
}

// ---- get --------------------------------------------------------------------------------

#[tokio::test]
async fn get_returns_the_object_with_one_open_size_read_and_release() {
    let f = Fixture::new();
    let data = pattern(10_000);
    f.seed("/a.bin", &data);
    let (got, calls) = f.calls(f.store.get(&uri("a.bin"))).await;
    assert_eq!(&got.expect("get")[..], &data[..]);
    assert_eq!(
        calls,
        BTreeMap::from([
            ("dfs_open", 1),
            ("dfs_get_size", 1),
            ("dfs_read", 1),
            ("dfs_release", 1)
        ])
    );
    f.assert_idle().await;
}

#[tokio::test]
async fn get_of_an_empty_object_is_empty() {
    let f = Fixture::new();
    f.seed("/empty", b"");
    assert!(f.store.get(&uri("empty")).await.expect("get").is_empty());
    f.assert_idle().await;
}

#[tokio::test]
async fn a_missing_object_is_not_found_for_every_read() {
    let f = Fixture::new();
    f.seed("/file", b"x");
    // Absent, below an absent directory, and below a regular file.
    for path in ["nope", "no/such/dir", "file/below"] {
        let u = uri(path);
        assert_eq!(
            kind(&f.store.get(&u).await.unwrap_err()),
            ObjectErrorKind::NotFound,
            "get {path}"
        );
        assert_eq!(
            kind(&f.store.get_range(&u, 0, Some(1)).await.unwrap_err()),
            ObjectErrorKind::NotFound,
            "get_range {path}"
        );
        let e = f
            .store
            .get_into(&u, &mut [0u8; 1], &ReceiveProgress::new())
            .await
            .unwrap_err();
        assert_eq!(kind(&e), ObjectErrorKind::NotFound, "get_into {path}");
        assert_eq!(
            kind(&f.store.stat(&u).await.unwrap_err()),
            ObjectErrorKind::NotFound,
            "stat {path}"
        );
        assert!(f.store.head(&u).await.expect("head").is_none(), "{path}");
        assert!(!f.store.exists(&u).await.expect("exists"), "{path}");
    }
    f.assert_idle().await;
}

#[tokio::test]
async fn reading_a_directory_as_an_object_says_so() {
    let f = Fixture::new();
    f.seed("/dir/x", b"1");
    let u = uri("dir");
    let errors = [
        f.store.get(&u).await.unwrap_err(),
        f.store.get_range(&u, 0, None).await.unwrap_err(),
        f.store
            .get_into(&u, &mut [0u8; 1], &ReceiveProgress::new())
            .await
            .unwrap_err(),
        f.store.stat(&u).await.unwrap_err(),
        f.store.head(&u).await.unwrap_err(),
    ];
    for e in errors {
        assert_eq!(kind(&e), ObjectErrorKind::Other, "{e:#}");
        assert!(format!("{e:#}").contains("not a regular file"), "{e:#}");
    }
    assert!(!f.store.exists(&u).await.expect("exists"));
    f.assert_idle().await;
}

/// A URI that can only name a directory is refused before anything reaches DAOS.
#[tokio::test]
async fn object_operations_refuse_a_directory_uri_without_connecting() {
    let f = Fixture::new();
    for u in ["daos://pool/cont", "daos://pool/cont/", &uri("dir/")] {
        let errors = [
            f.store.get(u).await.unwrap_err(),
            f.store.get_range(u, 0, None).await.unwrap_err(),
            f.store
                .get_into(u, &mut [0u8; 1], &ReceiveProgress::new())
                .await
                .unwrap_err(),
            f.store.stat(u).await.unwrap_err(),
            f.store.head(u).await.unwrap_err(),
            f.store.put(u, Bytes::new()).await.unwrap_err(),
            f.store
                .put_multipart(u, Bytes::new(), None)
                .await
                .unwrap_err(),
            f.store.delete(u).await.unwrap_err(),
            f.store.get_writer(u).await.map(|_| ()).unwrap_err(),
        ];
        for e in errors {
            assert_eq!(kind(&e), ObjectErrorKind::Other, "{u}: {e:#}");
            assert!(format!("{e:#}").contains("names a directory"), "{e:#}");
        }
        assert!(!f.store.exists(u).await.expect("exists"), "{u}");
    }
    assert_eq!(f.connects.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn malformed_uris_are_refused_without_connecting() {
    let f = Fixture::new();
    for u in [
        "daos://",
        "daos://pool",
        "daos://pool/cont/a//b",
        "daos://pool/cont/../x",
        "file:///tmp/x",
    ] {
        assert!(f.store.get(u).await.is_err(), "{u}");
        assert!(f.store.exists(u).await.is_err(), "{u}");
        assert!(f.store.list(u, true).await.is_err(), "{u}");
        assert!(f.store.delete_prefix(u).await.is_err(), "{u}");
        assert!(f.store.mkdir(u).await.is_err(), "{u}");
    }
    assert_eq!(f.connects.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn get_range_clamps_like_the_file_store() {
    let f = Fixture::new();
    f.seed("/r", b"0123456789");
    let u = uri("r");
    for (offset, length, want) in [
        (0, Some(3), "012"),
        (2, Some(4), "2345"),
        (8, Some(100), "89"),
        (10, Some(1), ""),
        (50, Some(1), ""),
        (3, Some(0), ""),
        (0, None, "0123456789"),
        (7, None, "789"),
        (10, None, ""),
        (50, None, ""),
        // Larger than the cap of a range that is read without asking for the size.
        (4, Some(UNSIZED_RANGE_MAX + 1), "456789"),
        (4, Some(u64::MAX), "456789"),
        (u64::MAX, Some(u64::MAX), ""),
    ] {
        let got = f
            .store
            .get_range(&u, offset, length)
            .await
            .unwrap_or_else(|e| panic!("({offset}, {length:?}): {e:#}"));
        assert_eq!(&got[..], want.as_bytes(), "({offset}, {length:?})");
    }
    f.assert_idle().await;
}

/// A bounded range costs no size query; an open-ended one needs exactly one.
#[tokio::test]
async fn a_bounded_range_read_does_not_query_the_size() {
    let f = Fixture::new();
    f.seed("/r", b"0123456789");
    let u = uri("r");
    let (got, calls) = f.calls(f.store.get_range(&u, 2, Some(3))).await;
    assert_eq!(&got.expect("range")[..], b"234");
    assert_eq!(
        calls,
        BTreeMap::from([("dfs_open", 1), ("dfs_read", 1), ("dfs_release", 1)])
    );
    let (got, calls) = f.calls(f.store.get_range(&u, 2, None)).await;
    assert_eq!(&got.expect("range")[..], b"23456789");
    assert_eq!(calls.get("dfs_get_size"), Some(&1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_that_shrinks_during_get_is_a_version_change() {
    let f = Fixture::new();
    f.seed("/s", &pattern(1000));
    let pause = f.mem.pause_next("dfs_read");
    let store = f.store.clone();
    let get = tokio::spawn(async move { store.get(&uri("s")).await });
    assert!(pause.wait_entered(WAIT));
    f.seed("/s", b"short");
    pause.release();
    let e = get.await.expect("task").unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::VersionChanged, "{e:#}");
    f.assert_idle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_that_is_replaced_during_get_is_a_version_change() {
    let f = Fixture::new();
    f.seed("/s", &pattern(1000));
    let pause = f.mem.pause_next("dfs_read");
    let store = f.store.clone();
    let get = tokio::spawn(async move { store.get(&uri("s")).await });
    assert!(pause.wait_entered(WAIT));
    f.dfs().remove_file("/s").expect("remove");
    f.seed("/s", &pattern(1000));
    pause.release();
    let e = get.await.expect("task").unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::VersionChanged, "{e:#}");
    f.assert_idle().await;
}

// ---- get_into ---------------------------------------------------------------------------

fn small_chunks() -> Settings {
    Settings {
        get_into_chunk: 1000,
        ..Settings::default()
    }
}

#[tokio::test]
async fn get_into_fills_the_buffer_in_chunks_and_counts_progress() {
    let f = Fixture::with(small_chunks());
    let data = pattern(2500);
    f.seed("/o", &data);
    let mut dst = vec![0u8; 2500];
    let progress = ReceiveProgress::new();
    let (r, calls) = f
        .calls(f.store.get_into(&uri("o"), &mut dst, &progress))
        .await;
    r.expect("get_into");
    assert_eq!(dst, data);
    assert_eq!(progress.filled(), 2500);
    assert!(progress.first_byte().is_some());
    assert_eq!(
        calls,
        BTreeMap::from([
            ("dfs_open", 1),
            ("dfs_ostat", 2),
            ("dfs_read", 3),
            ("dfs_release", 1)
        ])
    );
    f.assert_idle().await;
}

#[tokio::test]
async fn get_into_of_another_size_writes_nothing() {
    let f = Fixture::new();
    f.seed("/o", b"12345");
    for len in [0usize, 4, 6] {
        let mut dst = vec![0xAAu8; len];
        let progress = ReceiveProgress::new();
        let (r, calls) = f
            .calls(f.store.get_into(&uri("o"), &mut dst, &progress))
            .await;
        assert_eq!(
            kind(&r.unwrap_err()),
            ObjectErrorKind::LengthMismatch {
                expected: len as u64,
                actual: Some(5)
            }
        );
        assert!(dst.iter().all(|b| *b == 0xAA), "nothing may be written");
        assert_eq!(progress.filled(), 0);
        assert_eq!(calls.get("dfs_read"), None);
    }
    f.seed("/empty", b"");
    f.store
        .get_into(&uri("empty"), &mut [], &ReceiveProgress::new())
        .await
        .expect("an empty object into an empty buffer");
    f.assert_idle().await;
}

/// Start a `get_into` of `len` bytes, change the object while its SECOND chunk is about to be
/// read, and return the error.
async fn change_during_get_into(f: &Fixture, change: impl FnOnce(&Fixture)) -> anyhow::Error {
    let u = uri("o");
    f.store.exists(&u).await.expect("warm the mount");
    // The first chunk completes; pausing "the next read" from inside the run is not possible, so
    // the read that pauses is the first one and the change happens before any byte arrives.
    let pause = f.mem.pause_next("dfs_read");
    let store = f.store.clone();
    let read = tokio::spawn(async move {
        let mut dst = vec![0u8; 2500];
        store.get_into(&u, &mut dst, &ReceiveProgress::new()).await
    });
    assert!(pause.wait_entered(WAIT));
    change(f);
    pause.release();
    read.await.expect("task").unwrap_err()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_into_detects_a_same_size_rewrite() {
    let f = Fixture::with(small_chunks());
    f.seed("/o", &pattern(2500));
    // The mock stamps whole seconds.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let e = change_during_get_into(&f, |f| f.seed("/o", &[7u8; 2500])).await;
    assert_eq!(kind(&e), ObjectErrorKind::VersionChanged, "{e:#}");
    f.assert_idle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_into_detects_a_shrunken_and_a_grown_object() {
    for new_len in [1200usize, 4000] {
        let f = Fixture::with(small_chunks());
        f.seed("/o", &pattern(2500));
        let e = change_during_get_into(&f, |f| f.seed("/o", &pattern(new_len))).await;
        assert_eq!(
            kind(&e),
            ObjectErrorKind::LengthMismatch {
                expected: 2500,
                actual: Some(new_len as u64)
            },
            "{e:#}"
        );
        f.assert_idle().await;
    }
}

/// The open pinned the file, so "no such entry" is a change and never absence, which callers
/// take as "nothing to do".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_into_detects_a_replaced_and_a_deleted_object() {
    for replaced in [true, false] {
        let f = Fixture::with(small_chunks());
        f.seed("/o", &pattern(2500));
        let e = change_during_get_into(&f, |f| {
            f.dfs().remove_file("/o").expect("remove");
            if replaced {
                f.seed("/o", &pattern(2500));
            }
        })
        .await;
        assert_eq!(kind(&e), ObjectErrorKind::VersionChanged, "{e:#}");
        f.assert_idle().await;
    }

    // libdfs itself goes on reading a file that was replaced: only `dfs_ostat` tells.
    let f = Fixture::with(small_chunks());
    f.seed("/o", &pattern(2500));
    f.mem.fail_nth("dfs_ostat", 1, libc::ENOENT, 1);
    let mut dst = vec![0u8; 2500];
    let e = f
        .store
        .get_into(&uri("o"), &mut dst, &ReceiveProgress::new())
        .await
        .unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::VersionChanged, "{e:#}");
    f.assert_idle().await;
}

/// A dropped `get_into` stops at a chunk boundary: nothing touches the buffer afterwards.
#[tokio::test]
async fn a_dropped_get_into_leaves_no_writer_behind() {
    let f = Fixture::with(small_chunks());
    let data = pattern(3000);
    f.seed("/o", &data);
    let u = uri("o");
    f.store.exists(&u).await.expect("warm the mount");
    let mut dst = vec![0xAAu8; 3000];
    let progress = ReceiveProgress::new();
    {
        let mut read = f.store.get_into(&u, &mut dst, &progress);
        assert!(
            futures::poll!(&mut read).is_pending(),
            "yields after a chunk"
        );
    }
    assert_eq!(progress.filled(), 1000);
    assert_eq!(dst[..1000], data[..1000]);
    assert!(dst[1000..].iter().all(|b| *b == 0xAA));
    assert!(f.idle(), "the handle and the permit went with the future");
}

#[tokio::test]
async fn get_into_reports_a_failed_chunk_and_what_was_filled() {
    let f = Fixture::with(small_chunks());
    f.seed("/o", &pattern(3000));
    f.mem.fail_nth("dfs_read", 1, libc::EIO, 1);
    let mut dst = vec![0u8; 3000];
    let progress = ReceiveProgress::new();
    let e = f
        .store
        .get_into(&uri("o"), &mut dst, &progress)
        .await
        .unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::Server, "{e:#}");
    assert_eq!(progress.filled(), 1000);
    f.assert_idle().await;
    f.store
        .get_into(&uri("o"), &mut dst, &ReceiveProgress::new())
        .await
        .expect("the store still works");
}

/// The borrowed read runs inside the poll in every runtime context, and never panics.
#[test]
fn get_into_works_in_every_runtime_context() {
    let f = Fixture::with(small_chunks());
    let data = pattern(2500);
    f.seed("/o", &data);
    let read = |store: DaosObjectStore| async move {
        let mut dst = vec![0u8; 2500];
        store
            .get_into(&uri("o"), &mut dst, &ReceiveProgress::new())
            .await
            .map(|()| dst)
    };

    let current = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    assert_eq!(current.block_on(read(f.store.clone())).unwrap(), data);

    let local = tokio::task::LocalSet::new();
    assert_eq!(
        current
            .block_on(local.run_until(read(f.store.clone())))
            .unwrap(),
        data
    );

    let marked = crate::runtime_support::marked_multi_thread_builder()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let store = f.store.clone();
    assert_eq!(
        marked
            .block_on(async move { tokio::spawn(read(store)).await.unwrap() })
            .unwrap(),
        data
    );
    let local = tokio::task::LocalSet::new();
    assert_eq!(
        marked
            .block_on(local.run_until(read(f.store.clone())))
            .unwrap(),
        data
    );
}

// ---- stat, head, exists -----------------------------------------------------------------

#[tokio::test]
async fn stat_and_head_describe_the_object() {
    let f = Fixture::new();
    f.seed("/d/o", b"12345");
    let modified = f.dfs().metadata("/d/o").expect("metadata").modified();
    let secs = modified
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let etag = format!("daos-5-{secs}.000000000");
    let st = f.store.stat(&uri("d/o")).await.expect("stat");
    assert_eq!(st.size, 5);
    assert_eq!(st.e_tag.as_deref(), Some(etag.as_str()));
    assert_eq!(
        st.last_modified,
        crate::file_store::modified_time_rfc3339(modified)
    );
    assert_eq!(st.version_id, None);
    let head = f
        .store
        .head(&uri("d/o"))
        .await
        .expect("head")
        .expect("some");
    assert_eq!(
        head,
        HeadMetadata {
            size: 5,
            etag: Some(etag),
            version_id: None
        }
    );
    f.assert_idle().await;
}

#[tokio::test]
async fn exists_never_hides_a_failure() {
    let f = Fixture::new();
    f.seed("/o", b"1");
    assert!(f.store.exists(&uri("o")).await.expect("exists"));
    f.mem.fail_next("dfs_lookup_rel", libc::EIO);
    let e = f.store.exists(&uri("o")).await.unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::Server, "{e:#}");
    f.mem.fail_next("dfs_stat", libc::ETIMEDOUT);
    let e = f.store.head(&uri("o")).await.unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::Transport, "{e:#}");
}

// ---- put --------------------------------------------------------------------------------

#[tokio::test]
async fn put_creates_parents_and_replaces_the_object() {
    let f = Fixture::new();
    let u = uri("x/y/z.bin");
    f.store
        .put(&u, Bytes::from_static(b"a longer first version"))
        .await
        .expect("put");
    f.store
        .put_multipart(&u, Bytes::from_static(b"second"), Some(2))
        .await
        .expect("put_multipart");
    assert_eq!(f.dfs().read("/x/y/z.bin").unwrap(), b"second");
    f.store.put(&u, Bytes::new()).await.expect("empty put");
    assert_eq!(f.dfs().read("/x/y/z.bin").unwrap(), b"");
    f.assert_idle().await;
}

#[tokio::test]
async fn put_costs_one_look_open_write_and_release() {
    let f = Fixture::new();
    let (r, calls) = f
        .calls(f.store.put(&uri("p"), Bytes::from_static(b"data")))
        .await;
    r.expect("put");
    assert_eq!(
        calls,
        BTreeMap::from([
            ("dfs_lookup_rel", 1),
            ("dfs_open", 1),
            ("dfs_write", 1),
            ("dfs_release", 1)
        ])
    );
}

/// An overwrite makes a new file. Truncating the old one is what DAOS 2.6.4 gets wrong for
/// erasure-coded files while servers are missing: the old length comes back, filled with zeros.
#[tokio::test]
async fn an_overwrite_makes_a_new_file_and_never_truncates_the_old_one() {
    let f = Fixture::new();
    f.seed("/o", b"an older and longer object");
    let u = uri("o");
    for how in ["put", "put_multipart", "writer"] {
        let old = f.dfs().open("/o").expect("the old file");
        let new = Bytes::from(format!("by {how}"));
        let (r, calls) = f
            .calls(async {
                match how {
                    "put" => f.store.put(&u, new.clone()).await,
                    "put_multipart" => f.store.put_multipart(&u, new.clone(), None).await,
                    _ => {
                        let mut w = f.store.get_writer(&u).await?;
                        w.write_chunk(&new).await?;
                        w.finalize().await
                    }
                }
            })
            .await;
        r.unwrap_or_else(|e| panic!("{how}: {e:#}"));
        assert!(
            matches!(old.metadata(), Err(e) if e.is_not_found()),
            "{how}: the old file is still the object"
        );
        old.close().expect("close the old file");
        assert_eq!(f.dfs().read("/o").unwrap(), new, "{how}");
        assert_eq!(
            calls,
            BTreeMap::from([
                // The look of the create, the type, the removal (two looks), the look of the next create.
                ("dfs_lookup_rel", 5),
                ("dfs_ostat", 1),
                ("dfs_remove", 1),
                ("dfs_open", 1),
                ("dfs_write", 1),
                ("dfs_release", 7)
            ]),
            "{how}"
        );
    }
    f.assert_idle().await;
}

/// With fewer servers than its object class needs, DAOS cannot create a file (`EINVAL`). The old
/// object, which can still be read, must survive that. The create itself does not tell: for an
/// existing name the `daos` crate answers `EEXIST` before DAOS looks at the class.
#[tokio::test]
async fn an_overwrite_that_cannot_create_a_file_keeps_the_old_object() {
    let f = Fixture::new();
    f.seed("/o", b"old");
    f.seed("/dir/o", b"old");
    for path in ["o", "dir/o"] {
        for writer in [false, true] {
            f.mem.fail_nth("dfs_open", 0, libc::EINVAL, u32::MAX);
            f.mem
                .fail_nth("daos_obj_generate_oid2", 0, DER_INVAL, u32::MAX);
            let u = uri(path);
            let (r, calls) = f
                .calls(async {
                    if writer {
                        f.store.get_writer(&u).await.map(|_| ())
                    } else {
                        f.store.put(&u, Bytes::from_static(b"new")).await
                    }
                })
                .await;
            f.mem.clear_faults();
            assert_eq!(kind(&r.unwrap_err()), ObjectErrorKind::Other);
            assert_eq!(calls.get("dfs_remove"), None);
            assert_eq!(f.dfs().read(&format!("/{path}")).unwrap(), b"old");
        }
    }
    f.assert_idle().await;
}

/// DAOS cannot tell the size of a file that has lost a part of its data (`EINVAL`). Such an object
/// cannot be read, but it can be written anew and deleted.
#[tokio::test]
async fn an_object_that_has_lost_data_can_be_overwritten_and_deleted() {
    let f = Fixture::new();
    let new = Bytes::from_static(b"new");
    for path in ["o", "d/o"] {
        let u = uri(path);
        f.seed(&format!("/{path}"), b"old");
        f.mem.fail_nth("dfs_stat", 0, libc::EINVAL, u32::MAX);
        f.store.stat(&u).await.expect_err("no size");
        f.store.put(&u, new.clone()).await.expect("put");
        let writer = f.store.get_writer(&u).await.expect("writer");
        writer.finalize().await.expect("finalize");
        // Another client is faster once: the name is looked up again.
        f.mem.fail_nth("dfs_remove", 0, libc::EAGAIN, 1);
        f.store.delete(&u).await.expect("delete");
        f.store.delete_prefix(&uri("d")).await.expect("prefix");
        f.mem.clear_faults();
        assert!(!f.dfs().exists(&format!("/{path}")).unwrap());
    }
    f.assert_idle().await;
}

/// In a full pool DAOS refuses each request that needs space, also the one with which the crate
/// checks a name before it removes it. A delete is what makes room, so it works all the same.
#[tokio::test]
async fn a_full_pool_can_be_emptied() {
    let f = Fixture::new();
    let names = ["/o", "/d/a", "/d/sub/b"];
    for n in names {
        f.seed(n, b"old");
    }
    f.mem.fail_nth("dfs_osetattr", 0, libc::ENOSPC, u32::MAX);
    f.store.delete(&uri("o")).await.expect("delete");
    f.store.delete_prefix(&uri("d/")).await.expect("prefix");
    f.mem.clear_faults();
    for n in names {
        assert!(!f.dfs().exists(n).unwrap(), "{n}");
    }
    f.assert_idle().await;
}

/// Another writer can create the path after this one has removed it. The last one to create it
/// wins; a path that is never free is an error, not an endless loop.
#[tokio::test]
async fn an_overwrite_that_loses_a_race_starts_again() {
    let f = Fixture::new();
    f.seed("/o", b"old");
    let u = uri("o");
    f.mem.fail_nth("dfs_open", 0, libc::EEXIST, 3);
    f.store
        .put(&u, Bytes::from_static(b"new"))
        .await
        .expect("put after three lost races");
    assert_eq!(f.dfs().read("/o").unwrap(), b"new");

    f.mem.fail_nth("dfs_open", 0, libc::EEXIST, u32::MAX);
    let e = f
        .store
        .put(&u, Bytes::from_static(b"newer"))
        .await
        .unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::Throttled, "{e:#}");
    f.assert_idle().await;
}

/// A write that cannot have a parent directory is not "object not found": callers read that
/// kind as "absent, so nothing to do".
#[tokio::test]
async fn a_put_that_clashes_with_the_tree_is_an_error_that_is_not_not_found() {
    let f = Fixture::new();
    f.seed("/file", b"1");
    f.seed("/dir/x", b"1");
    for path in ["file/below", "dir"] {
        let e = f
            .store
            .put(&uri(path), Bytes::from_static(b"2"))
            .await
            .unwrap_err();
        assert_eq!(kind(&e), ObjectErrorKind::Other, "{path}: {e:#}");
        let e = f
            .store
            .get_writer(&uri(path))
            .await
            .map(|_| ())
            .unwrap_err();
        assert_eq!(kind(&e), ObjectErrorKind::Other, "{path}: {e:#}");
    }
    assert_eq!(f.dfs().read("/file").unwrap(), b"1");
    assert_eq!(f.dfs().read("/dir/x").unwrap(), b"1");
    f.assert_idle().await;
}

// ---- delete, directories ----------------------------------------------------------------

#[tokio::test]
async fn delete_removes_one_object_and_a_missing_one_is_success() {
    let f = Fixture::new();
    f.seed("/d/a", b"1");
    f.seed("/d/b", b"1");
    f.store.delete(&uri("d/a")).await.expect("delete");
    assert!(!f.dfs().exists("/d/a").unwrap());
    assert!(f.dfs().exists("/d/b").unwrap());
    for path in ["d/a", "no/such/thing", "d/b/below"] {
        f.store.delete(&uri(path)).await.expect("already gone");
    }
    let e = f.store.delete(&uri("d")).await.unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::Other, "{e:#}");
    assert!(
        f.dfs().exists("/d/b").unwrap(),
        "a directory is never deleted"
    );
    f.assert_idle().await;
}

/// Another program has renamed a file or directory over an existing one on a mount with DTX. For
/// some time after that DAOS 2.6 and 2.8 cannot remove the name without DTX. That is a failed
/// delete, not an object that was already gone, and nothing that is there gets lost.
#[tokio::test]
async fn a_delete_that_leaves_the_name_is_an_error() {
    let f = Fixture::new();
    for n in ["/d/a", "/t/sub/x"] {
        f.replace_with_dtx(n, b"content");
    }
    f.seed("/newdir/x", b"");
    f.dfs().create_dir("/dir").expect("create_dir");
    let dtx = f.dtx();
    dtx.rename_dir("/newdir", "/dir").expect("rename_dir");
    dtx.remove_file("/dir/x").expect("an empty directory");
    let a = uri("d/a");
    let results = [
        ("delete", "/d/a", f.store.delete(&a).await),
        (
            "delete_batch",
            "/d/a",
            f.store.delete_batch(&[uri("gone"), a.clone()]).await,
        ),
        (
            "delete_prefix",
            "/d/a",
            f.store.delete_prefix(&uri("d")).await,
        ),
        (
            "delete_prefix of a tree",
            "/t/sub/x",
            f.store.delete_prefix(&uri("t")).await,
        ),
        (
            "delete_prefix of the root",
            "/d",
            f.store.delete_prefix("daos://pool/cont").await,
        ),
        ("rmdir", "/dir", f.store.rmdir(&uri("dir"), false).await),
        (
            "recursive rmdir",
            "/t/sub/x",
            f.store.rmdir(&uri("t"), true).await,
        ),
        ("rename", "/d/a", f.store.rename(&a, &uri("copy")).await),
        (
            "delete_exact_object",
            "/d/a",
            crate::delete_contract::delete_exact_object(&f.store, &a).await,
        ),
        (
            "put",
            "/d/a",
            f.store.put(&a, Bytes::from_static(b"new")).await,
        ),
        ("get_writer", "/d/a", f.store.get_writer(&a).await.map(drop)),
    ];
    for (what, path, result) in results {
        let e = result.expect_err(what);
        assert_eq!(kind(&e), ObjectErrorKind::Other, "{what}: {e:#}");
        assert!(!crate::delete_contract::is_not_found(&e), "{what}: {e:#}");
        let e = format!("{e:#}");
        assert!(
            e.contains("DFS_USE_DTX=1") && e.contains(path),
            "{what}: {e}"
        );
    }
    f.store.delete(&uri("gone")).await.expect("already gone");
    for n in ["/d/a", "/t/sub/x"] {
        assert_eq!(f.dfs().read(n).unwrap(), b"content", "{n}");
    }

    // With DTX everything works.
    let store = DaosObjectStore::with_mount(dtx);
    let new = Bytes::from_static(b"new");
    store.put(&a, new.clone()).await.expect("put with DTX");
    assert_eq!(store.get(&a).await.expect("get"), new);
    store.delete(&a).await.expect("delete with DTX");
    store.delete_prefix(&uri("t")).await.expect("with DTX");
    store.rmdir(&uri("dir"), false).await.expect("with DTX");
    for n in ["/d/a", "/t", "/dir"] {
        assert!(!f.dfs().exists(n).unwrap(), "{n}");
    }
    drop(store);
    f.assert_idle().await;
}

/// An existing directory stays what it is, also when DAOS does not see its name.
#[tokio::test]
async fn a_directory_that_was_renamed_with_dtx_is_never_replaced() {
    let f = Fixture::new();
    f.dfs().create_dir("/dir").expect("create_dir");
    f.seed("/newdir/x", b"content");
    f.dtx().rename_dir("/newdir", "/dir").expect("rename_dir");
    f.store.mkdir(&uri("dir")).await.expect("an existing one");
    let e = f.store.put(&uri("dir"), Bytes::new()).await.unwrap_err();
    assert!(format!("{e:#}").contains("not a regular file"), "{e:#}");
    f.store.put(&uri("dir/y"), Bytes::new()).await.expect("put");
    assert_eq!(f.dfs().read("/dir/x").unwrap(), b"content");
    f.assert_idle().await;
}

/// `ENOENT` and, from `daos` 0.2.3 on, `EAGAIN` are also the answers when another client was
/// faster. It can have made the name again, or have removed only a part of the directory.
#[tokio::test]
async fn a_delete_that_loses_a_race_is_tried_again() {
    for errno in [libc::ENOENT, libc::EAGAIN] {
        let f = Fixture::new();
        for n in ["/a", "/d/b", "/e/c", "/o"] {
            f.seed(n, b"1");
        }
        let lose = || f.mem.fail_nth("dfs_remove", 0, errno, 15);
        lose();
        f.store.delete(&uri("a")).await.expect("delete");
        assert!(!f.dfs().exists("/a").unwrap());
        lose();
        f.store.delete_prefix(&uri("d")).await.expect("prefix");
        assert!(!f.dfs().exists("/d").unwrap());
        lose();
        f.store.rmdir(&uri("e"), true).await.expect("rmdir");
        assert!(!f.dfs().exists("/e").unwrap());
        lose();
        let new = Bytes::from_static(b"new");
        f.store.put(&uri("o"), new.clone()).await.expect("put");
        assert_eq!(f.dfs().read("/o").unwrap(), new);

        // Others that delete the same directory: the directory loses a round, then each of its
        // entries does. That is more than one name gets.
        for i in 0..200 {
            f.seed(&format!("/big/{i}"), b"1");
        }
        f.mem.fail_nth("dfs_remove", 0, errno, 2);
        for _ in 1..200 {
            f.mem.fail_nth("dfs_remove", 1, errno, 1);
        }
        f.store.delete_prefix(&uri("big")).await.expect("big");
        assert!(!f.dfs().exists("/big").unwrap());
        f.assert_idle().await;
    }
}

/// A name that others make again after each removal is an error that says so, and not the advice to
/// use DTX, which would not help.
#[tokio::test]
async fn a_delete_that_always_loses_the_race_is_throttled() {
    let f = Fixture::new();
    f.seed("/d/a", b"1");
    f.mem.fail_nth("dfs_remove", 0, libc::EAGAIN, u32::MAX);
    let a = uri("d/a");
    for (what, result) in [
        ("delete", f.store.delete(&a).await),
        ("delete_prefix", f.store.delete_prefix(&uri("d")).await),
        ("put", f.store.put(&a, Bytes::new()).await),
    ] {
        let e = result.expect_err(what);
        assert_eq!(kind(&e), ObjectErrorKind::Throttled, "{what}: {e:#}");
        let e = format!("{e:#}");
        assert!(e.contains("again") && !e.contains("DTX"), "{what}: {e}");
    }
    f.mem.clear_faults();
    assert_eq!(f.dfs().read("/d/a").unwrap(), b"1");
    f.assert_idle().await;
}

/// A wrong pool or container name must not look like "object already absent": the delete
/// contract, `exists` and the checkpoint reader all treat `NotFound` as absence.
#[tokio::test]
async fn a_missing_pool_or_container_is_an_error_and_never_absence() {
    let f = Fixture::new();
    for (u, names) in [
        ("daos://missing/cont/o", "pool 'missing'"),
        ("daos://pool/missing-c/o", "container 'missing-c'"),
        ("daos://pool/plain/o", "container 'plain'"),
    ] {
        let errors = [
            f.store.get(u).await.map(|_| ()).unwrap_err(),
            f.store.head(u).await.map(|_| ()).unwrap_err(),
            f.store.exists(u).await.map(|_| ()).unwrap_err(),
            f.store.delete(u).await.unwrap_err(),
            f.store.list(u, true).await.map(|_| ()).unwrap_err(),
            f.store.delete_prefix(u).await.unwrap_err(),
        ];
        for e in errors {
            assert_eq!(kind(&e), ObjectErrorKind::Other, "{u}: {e:#}");
            assert!(!crate::delete_contract::is_not_found(&e), "{u}: {e:#}");
            assert!(format!("{e:#}").contains(names), "{u}: {e:#}");
        }
        crate::delete_contract::delete_exact_object(&f.store, u)
            .await
            .expect_err("deleting in a container that does not exist is a failure");
    }
}

#[tokio::test]
async fn delete_batch_checks_every_uri_first_and_names_what_failed() {
    let f = Fixture::new();
    for n in ["/a", "/b", "/c"] {
        f.seed(n, b"1");
    }
    let bad = [uri("a"), uri("b//x"), uri("dir/")];
    let e = f.store.delete_batch(&bad).await.unwrap_err();
    let text = format!("{e:#}");
    assert!(text.contains("b//x") && text.contains("dir/"), "{text}");
    assert!(f.dfs().exists("/a").unwrap(), "nothing may be deleted");

    f.mem.fail_next("dfs_remove", libc::EIO);
    let batch = [uri("a"), uri("b"), uri("c"), uri("gone")];
    let e = f.store.delete_batch(&batch).await.unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::Server);
    let left: Vec<String> = ["a", "b", "c"]
        .into_iter()
        .filter(|n| f.dfs().exists(&format!("/{n}")).unwrap())
        .map(uri)
        .collect();
    assert_eq!(left.len(), 1, "the others are deleted");
    assert!(format!("{e:#}").contains(&left[0]), "{e:#}");
    f.store.delete_batch(&batch).await.expect("second attempt");
    f.store.delete_batch(&[]).await.expect("an empty batch");
    f.assert_idle().await;
}

#[tokio::test]
async fn delete_prefix_removes_the_directory_and_never_a_sibling() {
    let f = Fixture::new();
    for n in [
        "/foo/a",
        "/foo/sub/b",
        "/foobar",
        "/foo.bak",
        "/only-a-file",
    ] {
        f.seed(n, b"1");
    }
    f.store
        .delete_prefix(&uri("foo"))
        .await
        .expect("delete_prefix");
    assert!(!f.dfs().exists("/foo").unwrap(), "no empty directory stays");
    for n in ["/foobar", "/foo.bak"] {
        assert!(f.dfs().exists(n).unwrap(), "{n}");
    }
    // Nothing is under a name that is a file, or absent.
    for p in ["only-a-file", "only-a-file/", "absent/", "only-a-file/x/"] {
        f.store.delete_prefix(&uri(p)).await.expect(p);
    }
    assert!(f.dfs().exists("/only-a-file").unwrap());

    f.seed("/deep/er/x", b"1");
    f.store
        .delete_prefix("daos://pool/cont")
        .await
        .expect("the container root");
    assert_eq!(f.dfs().read_dir("/").unwrap().count(), 0);
    f.assert_idle().await;
}

#[tokio::test]
async fn mkdir_and_rmdir_work_on_real_directories() {
    let f = Fixture::new();
    f.store.mkdir(&uri("a/b/c/")).await.expect("mkdir");
    f.store.mkdir(&uri("a/b/c")).await.expect("existing");
    f.store.mkdir("daos://pool/cont/").await.expect("the root");
    assert!(f.dfs().metadata("/a/b/c").unwrap().is_dir());
    let e = f.store.rmdir(&uri("a"), false).await.unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::Other, "not empty: {e:#}");
    f.store.rmdir(&uri("a/b/c/"), false).await.expect("empty");
    f.seed("/a/b/x", b"1");
    f.store.rmdir(&uri("a"), true).await.expect("recursive");
    assert!(!f.dfs().exists("/a").unwrap());
    f.store.rmdir(&uri("a"), false).await.expect("missing");
    f.store.rmdir(&uri("a"), true).await.expect("missing");

    f.seed("/file", b"1");
    f.store.mkdir(&uri("file")).await.expect_err("a file");
    f.store.rmdir(&uri("file"), true).await.expect_err("a file");
    assert!(f.dfs().exists("/file").unwrap());
    for recursive in [false, true] {
        let e = f
            .store
            .rmdir("daos://pool/cont", recursive)
            .await
            .unwrap_err();
        assert_eq!(kind(&e), ObjectErrorKind::Other, "the root: {e:#}");
    }
    assert!(f.dfs().exists("/file").unwrap());
    f.assert_idle().await;
}

#[tokio::test]
async fn container_administration_is_unsupported() {
    let f = Fixture::new();
    for e in [
        f.store.create_container("pool/new").await.unwrap_err(),
        f.store.delete_container("pool/cont").await.unwrap_err(),
    ] {
        assert_eq!(kind(&e), ObjectErrorKind::Unsupported, "{e:#}");
    }
}

// ---- listing ----------------------------------------------------------------------------

#[tokio::test]
async fn list_follows_the_file_store() {
    let f = Fixture::new();
    for n in ["/top", "/d/a", "/d/b", "/d/s/c", "/d/s/t/e"] {
        f.seed(n, b"1");
    }
    f.dfs().create_dir("/d/empty").unwrap();
    let store = &f.store;
    let want = |v: &[&str]| v.iter().map(|p| uri(p)).collect::<Vec<_>>();
    for prefix in [uri("d"), uri("d/")] {
        assert_eq!(
            sorted(store.list(&prefix, false).await.unwrap()),
            want(&["d/a", "d/b", "d/empty/", "d/s/"]),
            "{prefix}"
        );
        assert_eq!(
            sorted(store.list(&prefix, true).await.unwrap()),
            want(&["d/a", "d/b", "d/s/c", "d/s/t/e"]),
            "{prefix}"
        );
    }
    for root in ["daos://pool/cont", "daos://pool/cont/"] {
        assert_eq!(
            sorted(store.list(root, false).await.unwrap()),
            want(&["d/", "top"])
        );
        assert_eq!(store.list(root, true).await.unwrap().len(), 5);
    }
    // A prefix that is a file lists that file; one that is absent lists nothing.
    assert_eq!(store.list(&uri("top"), true).await.unwrap(), want(&["top"]));
    for none in ["top/", "absent", "absent/", "top/x/"] {
        assert!(store.list(&uri(none), true).await.unwrap().is_empty());
    }
    f.assert_idle().await;
}

/// Every name of a directory larger than one 1024-name batch arrives exactly once.
#[tokio::test]
async fn list_crosses_the_batches_of_a_large_directory() {
    let f = Fixture::new();
    let dfs = f.dfs();
    dfs.create_dir("/many").unwrap();
    let mut want = Vec::new();
    for i in 0..5000 {
        dfs.write(&format!("/many/f{i:05}"), b"").unwrap();
        want.push(uri(&format!("many/f{i:05}")));
    }
    assert_eq!(
        sorted(f.store.list(&uri("many/"), true).await.unwrap()),
        want
    );
    f.assert_idle().await;
}

/// A consumer that reads each object while the listing runs must not deadlock with it, even
/// with a single permit: the listing holds none between its DAOS calls.
#[tokio::test]
async fn a_listing_and_its_consumer_share_one_permit() {
    let f = Fixture::with(Settings {
        max_in_flight: 1,
        ..Settings::default()
    });
    for i in 0..200 {
        f.seed(&format!("/d/{i}"), b"payload");
    }
    let prefix = uri("d/");
    let read_all = async {
        let mut n = 0;
        let mut keys = f.store.list_stream(&prefix, true);
        while let Some(key) = keys.next().await {
            assert_eq!(&f.store.get(&key?).await?[..], b"payload");
            n += 1;
        }
        anyhow::Ok(n)
    };
    let n = tokio::time::timeout(WAIT, read_all)
        .await
        .expect("deadlock");
    assert_eq!(n.expect("listing"), 200);
}

/// libdaos frees the memory of a listing of an erasure-coded directory only at its end, so a
/// dropped stream finishes the directory it is in.
#[tokio::test]
async fn a_dropped_listing_reads_its_directory_to_the_end() {
    let f = Fixture::new();
    let dfs = f.dfs();
    dfs.create_dir("/many").unwrap();
    for i in 0..5000 {
        dfs.write(&format!("/many/f{i:05}"), b"").unwrap();
    }
    let prefix = uri("many/");
    let (all, calls) = f.calls(f.store.list(&prefix, true)).await;
    assert_eq!(all.unwrap().len(), 5000);
    let batches = calls["dfs_iterate"];
    assert!(batches > 1);

    let before = f.mem.calls("dfs_iterate");
    let mut keys = f.store.list_stream(&prefix, true);
    keys.next().await.expect("one").expect("ok");
    drop(keys);
    eventually("the directory is read to its end", || {
        f.mem.calls("dfs_iterate") - before == batches
    })
    .await;
    f.assert_idle().await;
}

/// The size of a file is a query of its own, to every shard group of the file.
#[tokio::test]
async fn a_listing_and_exists_ask_for_types_and_not_for_sizes() {
    let f = Fixture::new();
    for i in 0..3 {
        f.seed(&format!("/d/{i}"), b"data");
    }
    // With the cache of directories, as it is by default.
    let options = ConnectOptions::new("pool", "cont");
    let mount = Dfs::connect_mock_with(f.mem.clone(), &options).expect("mock mount");
    let store = DaosObjectStore::with_mount(mount);
    let (keys, calls) = f.calls(store.list(&uri("d/"), true)).await;
    assert_eq!(keys.expect("list").len(), 3);
    // The type of the prefix, its directory and three entries.
    assert_eq!(calls.get("dfs_lookup_rel"), Some(&5), "{calls:?}");
    assert_eq!(calls.get("dfs_stat"), None, "{calls:?}");
    let (found, calls) = f.calls(f.store.exists(&uri("d/0"))).await;
    assert!(found.expect("exists"));
    assert_eq!(calls.get("dfs_stat"), None, "{calls:?}");
}

#[tokio::test]
async fn a_failed_listing_is_an_error_not_a_short_list() {
    let f = Fixture::new();
    for i in 0..3 {
        f.seed(&format!("/d/{i}"), b"");
    }
    for op in ["dfs_iterate", "dfs_lookup_rel"] {
        f.mem.fail_next(op, libc::EIO);
        let e = f.store.list(&uri("d/"), true).await.unwrap_err();
        assert_eq!(kind(&e), ObjectErrorKind::Server, "{op}: {e:#}");
        // The first lookup is that of the prefix, the next one that of an entry.
        f.mem.fail_nth(op, 1, libc::EIO, 1);
        let again = f.store.list(&uri("d/"), true).await;
        if op == "dfs_lookup_rel" {
            assert_eq!(kind(&again.unwrap_err()), ObjectErrorKind::Server);
        }
        f.mem.clear_faults();
    }
    f.assert_idle().await;
}

#[test]
fn a_name_that_is_not_utf8_is_an_error_that_names_the_directory() {
    use std::os::unix::ffi::OsStrExt;
    assert_eq!(utf8_name(OsStr::new("ok"), "daos://p/c/d/").unwrap(), "ok");
    let e = utf8_name(OsStr::from_bytes(b"a\xff"), "daos://p/c/d/")
        .unwrap_err()
        .into_error(Action::List, "daos://p/c/");
    assert_eq!(kind(&e), ObjectErrorKind::Other);
    assert!(format!("{e:#}").contains("daos://p/c/d/"), "{e:#}");
}

// ---- writer -----------------------------------------------------------------------------

#[tokio::test]
async fn the_writer_streams_chunks_in_order_and_reports_the_checksum() {
    let f = Fixture::new();
    f.seed(
        "/w/out",
        b"an older and much longer object that must be truncated",
    );
    let mut w = f.store.get_writer(&uri("w/out")).await.expect("writer");
    w.write_chunk(b"borrowed ").await.unwrap();
    w.write_owned_bytes(b"owned ".to_vec()).await.unwrap();
    w.write_chunk(b"").await.unwrap();
    w.write_chunk(b"end").await.unwrap();
    let want = b"borrowed owned end";
    assert_eq!(w.bytes_written(), want.len() as u64);
    assert_eq!(w.compressed_bytes(), want.len() as u64);
    assert_eq!(
        w.checksum(),
        Some(crate::checksum::crc32c_label(crate::checksum::crc32c_of(
            want
        )))
    );
    w.finalize().await.expect("finalize");
    assert_eq!(f.dfs().read("/w/out").unwrap(), want);
    f.assert_idle().await;
}

#[tokio::test]
async fn a_writer_creates_its_object_and_the_missing_parents() {
    let f = Fixture::new();
    let w = f
        .store
        .create_writer(&uri("new/dir/obj"), WriterOptions::new())
        .await
        .expect("writer");
    w.finalize().await.expect("finalize");
    assert_eq!(f.dfs().read("/new/dir/obj").unwrap(), b"");
}

/// A caller may drop the future of an owned write. The write still belongs to the writer: the
/// next call waits for it, so the order holds.
#[tokio::test]
async fn an_abandoned_owned_write_is_finished_before_the_next_one() {
    let f = Fixture::new();
    let mut w = f.store.get_writer(&uri("w")).await.expect("writer");
    let pause = f.mem.pause_next("dfs_write");
    {
        let mut first = w.write_owned_bytes(b"first ".to_vec());
        assert!(futures::poll!(&mut first).is_pending());
        assert!(pause.wait_entered(WAIT));
    }
    {
        let mut second = w.write_chunk(b"second");
        assert!(
            futures::poll!(&mut second).is_pending(),
            "must wait for the abandoned write"
        );
        pause.release();
        second.await.expect("second");
    }
    w.finalize().await.expect("finalize");
    assert_eq!(f.dfs().read("/w").unwrap(), b"first second");
    f.assert_idle().await;
}

/// After a failed write the object has a hole, so nothing later may report success.
#[tokio::test]
async fn a_failed_write_fails_every_later_call_and_finalize() {
    for owned in [false, true] {
        let f = Fixture::new();
        let mut w = f.store.get_writer(&uri("w")).await.expect("writer");
        w.write_chunk(b"good").await.unwrap();
        f.mem.fail_next("dfs_write", libc::ENOSPC);
        let e = if owned {
            w.write_owned_bytes(b"lost".to_vec()).await.unwrap_err()
        } else {
            w.write_chunk(b"lost").await.unwrap_err()
        };
        assert_eq!(kind(&e), ObjectErrorKind::Other, "{e:#}");
        assert!(format!("{e:#}").contains("no space"), "{e:#}");
        w.write_chunk(b"more").await.expect_err("after a failure");
        w.write_owned_bytes(b"more".to_vec())
            .await
            .expect_err("after a failure");
        w.finalize().await.expect_err("finalize after a failure");
        f.assert_idle().await;
    }
}

/// The failure of a write whose future was dropped is not lost.
#[test]
fn the_failure_of_an_abandoned_write_reaches_finalize() {
    // One blocking thread, kept busy until the write is abandoned: the write cannot end before.
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let f = Fixture::new();
        let mut w = f.store.get_writer(&uri("w")).await.expect("writer");
        let (release, busy) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || busy.recv());
        f.mem.fail_next("dfs_write", libc::EIO);
        {
            let mut lost = w.write_owned_bytes(b"lost".to_vec());
            assert!(futures::poll!(&mut lost).is_pending());
        }
        release.send(()).unwrap();
        blocker.await.unwrap().unwrap();
        let e = w.finalize().await.unwrap_err();
        assert_eq!(kind(&e), ObjectErrorKind::Server, "{e:#}");
        f.assert_idle().await;
    });
}

/// A failure that the caller has already seen still makes `finalize` fail.
#[tokio::test]
async fn finalize_fails_after_a_failed_write() {
    let f = Fixture::new();
    let mut w = f.store.get_writer(&uri("w")).await.expect("writer");
    f.mem.fail_next("dfs_write", libc::EIO);
    let e = w.write_owned_bytes(b"lost".to_vec()).await.unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::Server, "{e:#}");
    let e = w.finalize().await.unwrap_err();
    assert!(format!("{e:#}").contains("an earlier write"), "{e:#}");
    f.assert_idle().await;
}

#[tokio::test]
async fn cancel_removes_the_partial_object_and_reports_when_it_cannot() {
    let f = Fixture::new();
    let mut w = f.store.get_writer(&uri("w")).await.expect("writer");
    w.write_chunk(b"partial").await.unwrap();
    f.mem.fail_next("dfs_write", libc::ENOSPC);
    w.write_chunk(b"lost").await.unwrap_err();
    w.cancel().await.expect("cancel");
    assert!(!f.dfs().exists("/w").unwrap());

    let w = f.store.get_writer(&uri("w")).await.expect("writer");
    f.store.delete(&uri("w")).await.expect("removed by others");
    w.cancel().await.expect("already gone");

    let w = f.store.get_writer(&uri("w")).await.expect("writer");
    f.mem.fail_next("dfs_remove", libc::EIO);
    let e = w.cancel().await.unwrap_err();
    assert_eq!(kind(&e), ObjectErrorKind::Server, "{e:#}");
    f.assert_idle().await;
}

#[tokio::test]
async fn compression_is_refused_and_leaves_no_object() {
    let f = Fixture::new();
    let options = WriterOptions::new().with_compression(CompressionConfig::Zstd { level: 3 });
    f.store
        .create_writer(&uri("w"), options)
        .await
        .map(|_| ())
        .expect_err("not supported yet");
    assert!(!f.store.exists(&uri("w")).await.unwrap());
}

// ---- copy and rename through the trait defaults ------------------------------------------

#[tokio::test]
async fn copy_and_rename_use_get_put_and_delete() {
    let f = Fixture::new();
    f.seed("/src", b"content");
    f.store.copy(&uri("src"), &uri("d/copy")).await.unwrap();
    f.store.rename(&uri("src"), &uri("d/moved")).await.unwrap();
    assert_eq!(f.dfs().read("/d/copy").unwrap(), b"content");
    assert_eq!(f.dfs().read("/d/moved").unwrap(), b"content");
    assert!(!f.dfs().exists("/src").unwrap());
    assert!(!f.store.has_native_copy() && !f.store.has_native_rename());
}

// ---- in-flight limit and cancellation ----------------------------------------------------

/// A blocking libdfs call cannot be stopped. Dropping its future gives the permit back only when
/// the call has really ended, so stuck calls count against the limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_call_keeps_its_permit_until_it_ends() {
    let f = Fixture::with(Settings {
        max_in_flight: 1,
        ..Settings::default()
    });
    f.seed("/o", b"data");
    let u = uri("o");
    let pause = f.mem.pause_next("dfs_read");
    let store = f.store.clone();
    let stuck = tokio::spawn(async move { store.get(&uri("o")).await });
    assert!(pause.wait_entered(WAIT));
    stuck.abort();
    assert!(stuck.await.unwrap_err().is_cancelled());
    assert_eq!(f.state.permits.available_permits(), 0);
    // The next call waits, and can itself be cancelled while it does.
    tokio::time::timeout(Duration::from_millis(50), f.store.get(&u))
        .await
        .expect_err("no permit is free");
    pause.release();
    let got = tokio::time::timeout(WAIT, f.store.get(&u))
        .await
        .expect("a permit came back");
    assert_eq!(&got.expect("get")[..], b"data");
    f.assert_idle().await;
}

// ---- mounts ------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_first_calls_connect_once_per_container() {
    let f = Fixture::new();
    f.seed("/o", b"1");
    let tasks: Vec<_> = (0..32)
        .map(|_| {
            let store = f.store.clone();
            tokio::spawn(async move { store.get(&uri("o")).await })
        })
        .collect();
    for t in tasks {
        t.await.unwrap().expect("get");
    }
    assert_eq!(f.connects.load(Ordering::SeqCst), 1);
    f.store.exists("daos://pool/other/o").await.unwrap();
    assert_eq!(f.connects.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_failed_connect_is_tried_again_by_the_next_call() {
    let f = Fixture::new();
    // DER_TIMEDOUT, then DER_NO_PERM.
    for (der, want) in [
        (-1011, ObjectErrorKind::Transport),
        (-1001, ObjectErrorKind::Forbidden),
    ] {
        f.mem.fail_next("daos_pool_connect2", der);
        let e = f.store.exists(&uri("o")).await.unwrap_err();
        assert_eq!(kind(&e), want, "{e:#}");
    }
    assert!(!f.store.exists(&uri("o")).await.expect("connected now"));
}

/// A mount that something else in the process closed is replaced; the caller does not see it.
#[tokio::test]
async fn a_closed_mount_is_replaced() {
    let f = Fixture::new();
    f.seed("/o", b"data");
    f.store.get(&uri("o")).await.expect("first mount");
    f.dfs().close(Duration::from_secs(1)).expect("close");
    assert_eq!(
        &f.store.get(&uri("o")).await.expect("reconnected")[..],
        b"data"
    );
    assert_eq!(f.connects.load(Ordering::SeqCst), 2);
}

/// libdfs refuses the default mount of a container made with `--mode balanced` with `EPERM`. The
/// crate then asks for that mode.
#[tokio::test]
async fn a_container_in_balanced_mode_can_be_used() {
    let f = Fixture::new();
    f.mem.fail_next("dfs_mount", libc::EPERM);
    f.store
        .put(&uri("o"), Bytes::from_static(b"1"))
        .await
        .expect("mounted at the second try");
    assert_eq!((f.mem.calls("dfs_mount"), f.mem.open_mounts()), (2, 1));

    // Refused for another reason: still "forbidden", and the error names the container.
    let f = Fixture::new();
    f.mem.fail_nth("dfs_mount", 0, libc::EPERM, 2);
    let e = f.store.exists(&uri("o")).await.expect_err("refused twice");
    assert_eq!(kind(&e), ObjectErrorKind::Forbidden, "{e:#}");
    assert!(
        format!("{e:#}").contains("cannot mount container 'cont' of pool 'pool'"),
        "{e:#}"
    );
}

#[tokio::test]
async fn shutdown_unmounts_and_refuses_later_calls() {
    let f = Fixture::new();
    f.store
        .put(&uri("o"), Bytes::from_static(b"1"))
        .await
        .unwrap();
    f.store.exists("daos://pool/other/o").await.unwrap();
    assert_eq!(f.mem.open_mounts(), 2);
    f.store.shutdown(Duration::from_secs(1)).expect("shutdown");
    assert_eq!(f.mem.open_mounts(), 0);
    f.store.shutdown(Duration::from_secs(1)).expect("again");
    // A daemon thread goes on calling while the process exits. Inside libdaos it would crash when
    // the libraries are torn down.
    let connects = f.connects.load(Ordering::SeqCst);
    let e = f.store.get(&uri("o")).await.expect_err("refused");
    assert_eq!(kind(&e), ObjectErrorKind::Other, "{e:#}");
    assert!(format!("{e:#}").contains("shut down"), "{e:#}");
    f.store
        .exists("daos://pool/third/o")
        .await
        .expect_err("a container that was never mounted");
    assert_eq!(f.connects.load(Ordering::SeqCst), connects);
    assert_eq!(f.mem.open_mounts(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_closes_a_container_that_is_being_connected() {
    let f = Fixture::new();
    let pause = f.mem.pause_next("dfs_mount");
    let store = f.store.clone();
    let first = tokio::spawn(async move { store.exists(&uri("o")).await });
    assert!(pause.wait_entered(WAIT));
    let server = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        pause.release();
    });
    f.store.shutdown(WAIT).expect("shutdown");
    assert_eq!(f.mem.open_mounts(), 0, "right after the shutdown");
    server.join().unwrap();
    // Refused or answered, depending on which came first; it must not mount again.
    let answered = first.await.unwrap();
    assert_eq!(f.mem.open_mounts(), 0, "{answered:?}");
    assert_eq!(f.connects.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_reports_calls_that_still_run_and_does_not_break_them() {
    let f = Fixture::new();
    f.seed("/o", b"data");
    let pause = f.mem.pause_next("dfs_read");
    let store = f.store.clone();
    let slow = tokio::spawn(async move { store.get(&uri("o")).await });
    assert!(pause.wait_entered(WAIT));
    let e = f
        .store
        .shutdown(Duration::from_millis(50))
        .expect_err("a call still runs");
    assert!(format!("{e:#}").contains("daos://pool/cont"), "{e:#}");
    pause.release();
    assert_eq!(&slow.await.unwrap().expect("finishes")[..], b"data");
    f.assert_idle().await;
}

/// With its servers gone an unmount takes a minute or more; the end of a program must not.
#[tokio::test]
async fn shutdown_does_not_wait_for_a_server_that_does_not_answer() {
    let f = Fixture::new();
    f.store.exists(&uri("o")).await.expect("mount");
    let pause = f.mem.pause_next("dfs_umount");
    let server = std::thread::spawn(move || {
        assert!(pause.wait_entered(WAIT));
        std::thread::sleep(Duration::from_secs(3));
        pause.release();
    });
    let start = Instant::now();
    let e = f
        .store
        .shutdown(Duration::from_millis(50))
        .expect_err("the unmount still runs");
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(kind(&e), ObjectErrorKind::Transport, "{e:#}");
    server.join().unwrap();
    eventually("the unmount left behind ended", || f.mem.open_mounts() == 0).await;
}

// ---- error kinds -------------------------------------------------------------------------

#[tokio::test]
async fn every_errno_has_the_documented_kind() {
    use ObjectErrorKind::*;
    let f = Fixture::new();
    f.seed("/o", b"1");
    for (errno, want) in [
        (libc::ENOENT, NotFound),
        (libc::ENOTDIR, NotFound),
        (libc::EPERM, Forbidden),
        (libc::EACCES, Forbidden),
        (libc::EBUSY, Throttled),
        (libc::EAGAIN, Throttled),
        (libc::EINPROGRESS, Throttled),
        (libc::ERESTART, Throttled),
        (libc::ETIMEDOUT, Transport),
        (libc::EHOSTUNREACH, Transport),
        (libc::ECONNREFUSED, Transport),
        (libc::EIO, Server),
        (libc::ESTALE, Server),
        (libc::ECANCELED, Server),
        (libc::ENOTSUP, Unsupported),
        (libc::ENOSPC, Other),
        (libc::EDQUOT, Other),
        (libc::EROFS, Other),
        (libc::EINVAL, Other),
        (libc::EFBIG, Other),
    ] {
        f.mem.fail_next("dfs_open", errno);
        let e = f.store.get(&uri("o")).await.unwrap_err();
        assert_eq!(kind(&e), want, "errno {errno}: {e:#}");
        // The cause stays visible: what was tried, on which object, and the DAOS call.
        let text = format!("{e:#}");
        assert!(text.contains("daos://pool/cont/o"), "{text}");
        assert!(text.contains("dfs_open"), "{text}");
        assert!(
            e.chain().any(|c| c.downcast_ref::<daos::Error>().is_some()),
            "{text}"
        );
    }
    f.assert_idle().await;
}

/// The errors that carry no errno.
#[test]
fn errors_of_the_crate_itself_have_the_documented_kind() {
    use ObjectErrorKind::*;
    for (error, want) in [
        (daos::Error::Closed, Transport),
        // Something else in the process called `daos::shutdown`: a retry cannot help.
        (daos::Error::ShuttingDown, Other),
        (daos::Error::UnsupportedPlatform, Unsupported),
        (daos::Error::NotInitialized, Other),
        (daos::Error::InvalidArgument("x"), Other),
    ] {
        let e = Failure::from(error.clone()).into_error(Action::Read, "daos://p/c/o");
        assert_eq!(kind(&e), want, "{error:?}");
    }
}

// ---- settings and initialisation ----------------------------------------------------------

fn settings(vars: &[(&str, &str)]) -> anyhow::Result<Settings> {
    Settings::from_lookup(|name| {
        vars.iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.to_string())
    })
}

#[test]
fn settings_have_the_documented_defaults_and_names() {
    let d = settings(&[]).unwrap();
    assert_eq!(d, Settings::default());
    let cores = std::thread::available_parallelism().unwrap().get();
    assert_eq!(d.max_in_flight, default_in_flight(cores));
    assert_eq!(d.get_into_chunk, 16 << 20);
    assert_eq!(
        (d.auto_init, d.warn, d.require_mrc_off),
        (true, true, false)
    );
    assert_eq!((d.sys_name.as_deref(), d.dir_cache), (None, None));
    let s = settings(&[
        ("S3DLIO_DAOS_SYS_NAME", "sys2"),
        ("S3DLIO_DAOS_AUTO_INIT", "0"),
        ("S3DLIO_DAOS_MAX_IN_FLIGHT", " 8 "),
        ("S3DLIO_DAOS_GET_INTO_CHUNK_MB", "4"),
        ("S3DLIO_DAOS_DIR_CACHE", "0"),
        ("S3DLIO_DAOS_WARN", "0"),
        ("S3DLIO_DAOS_REQUIRE_MRC_OFF", "1"),
    ])
    .unwrap();
    assert_eq!(
        s,
        Settings {
            sys_name: Some("sys2".into()),
            auto_init: false,
            max_in_flight: 8,
            get_into_chunk: 4 << 20,
            dir_cache: Some(0),
            warn: false,
            require_mrc_off: true,
        }
    );
    assert_eq!(settings(&[("S3DLIO_DAOS_SYS_NAME", "")]).unwrap(), d);
}

/// Many more blocking libdfs calls than cores stall each other (docs/DAOS.md, "Performance").
#[test]
fn the_default_limit_is_two_calls_per_core_up_to_64() {
    for (cores, limit) in [(1, 2), (2, 4), (6, 12), (31, 62), (32, 64), (256, 64)] {
        assert_eq!(default_in_flight(cores), limit, "{cores} cores");
    }
}

#[test]
fn an_unusable_setting_is_an_error_that_names_it() {
    for (name, value) in [
        ("S3DLIO_DAOS_MAX_IN_FLIGHT", "0"),
        ("S3DLIO_DAOS_MAX_IN_FLIGHT", "many"),
        ("S3DLIO_DAOS_MAX_IN_FLIGHT", "99999999999999999"),
        ("S3DLIO_DAOS_GET_INTO_CHUNK_MB", "0"),
        ("S3DLIO_DAOS_GET_INTO_CHUNK_MB", "18446744073709551615"),
        ("S3DLIO_DAOS_DIR_CACHE", "-1"),
        ("S3DLIO_DAOS_AUTO_INIT", "maybe"),
        ("S3DLIO_DAOS_REQUIRE_MRC_OFF", "2"),
    ] {
        let e = settings(&[(name, value)]).expect_err(value);
        assert!(format!("{e:#}").contains(name), "{e:#}");
    }
}

#[test]
fn the_mr_cache_counts_as_off_only_when_it_is_known_to_be() {
    use MrCacheState::*;
    // (what CRT_MRC_ENABLE asked for before init, FI_MR_CACHE_MAX_COUNT after init)
    for (requested, fi, off) in [
        (RequestedDisabled, None, true),
        (RequestedDisabled, Some("1024"), true),
        (RequestedEnabled, Some("0"), false),
        (Unknown, Some("0"), true),
        (Unknown, None, false),
        (Unknown, Some("1024"), false),
    ] {
        assert_eq!(mr_cache_is_off(requested, fi), off, "{requested:?} {fi:?}");
    }
}

/// With automatic initialisation off, the first call says what to do instead of touching DAOS.
#[test]
fn without_auto_init_a_call_asks_for_daos_init() {
    let settings = Settings {
        auto_init: false,
        ..Settings::default()
    };
    let e = match connect_process_wide(&settings, "p", "c") {
        Err(e) => e.into_error(Action::Connect, "daos://p/c"),
        Ok(_) => panic!("DAOS is not initialised"),
    };
    assert_eq!(kind(&e), ObjectErrorKind::Other);
    assert!(format!("{e:#}").contains("daos_init()"), "{e:#}");
}
