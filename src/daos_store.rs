// src/daos_store.rs
//
// SPDX-License-Identifier: Apache-2.0 OR MIT

//! The `daos://` store: files of a DAOS POSIX container, through libdfs (feature `backend-daos`).
//!
//! `daos://pool/container/path` names the DFS file `/path`. Objects are ordinary DFS files, so
//! what this store writes is visible through dfuse and `daos fs`, and the reverse. The `daos`
//! crate loads `libdfs.so` at run time: a build needs no DAOS, and neither does a process that
//! never uses a `daos://` URI. User documentation: `docs/DAOS.md`.
//!
//! # Blocking calls
//!
//! Every libdfs call blocks. Two rules cover all of them:
//!
//! * A call on OWNED data runs on tokio's blocking pool ([`State::run`]). The job holds the
//!   in-flight permit itself, so a dropped future gives the permit back when the call has really
//!   ended: a blocking call cannot be interrupted, and stuck calls keep counting.
//! * A call on a BORROWED buffer (`get_into`, `write_chunk`) runs inside the poll of its future,
//!   through [`blocking_io`], in bounded pieces. It is never separated from the borrow.
//!
//! No operation waits for a permit while it holds one, and a listing holds none while its
//! consumer runs.
//!
//! # Zero copy
//!
//! libdfs moves the payload between the network and the caller's memory itself. `get` reads into
//! the one `Vec` that becomes the returned `Bytes`, `get_into` into the caller's buffer, `put`
//! and the writer write from the memory they are given. This module copies no payload byte
//! (`tests/daos_zero_copy.rs`).
//!
//! # Fork
//!
//! libdaos cannot be used in a fork child of a process that initialised it. The process-wide
//! state is in a [`ForkCell`], so a child takes no inherited lock, and the crate then refuses
//! the first operation; the error says how to start workers (`tests/daos_fork.rs`).

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};
use async_stream::try_stream;
use async_trait::async_trait;
use bytes::Bytes;
use daos::obj::ClassHints;
use daos::{
    ConnectOptions, Dfs, File, FileType, InitReport, Metadata, MrCacheState, ObjectClass,
    ObjectType, OpenOptions, ReadDir,
};
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::Stream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinHandle};

use crate::capabilities::parse_daos_uri_pure;
use crate::checksum::{crc32c_label, Crc32c};
use crate::delete_batch_plan::{aggregate_failures, group_uris_by_bucket, GroupFailure};
use crate::fork_guard::ForkCell;
use crate::object_error::{attach_object_error, ObjectError, ObjectErrorKind};
use crate::object_store::{HeadMetadata, ObjectMetadata, ObjectStore, ObjectWriter};
use crate::receive_progress::{ReceiveProgress, SpanMark};
use crate::runtime_support::blocking_io;

const PROVIDER: &str = "daos";

/// A bounded range up to this length is read without asking for the object's size first (a size
/// query asks every shard group of a widely striped file). A longer one is clamped to the size, so
/// that a caller's "everything from here" never allocates more than there is.
const UNSIZED_RANGE_MAX: u64 = 64 << 20;

/// Names taken from a directory by one job, the names whose type one job looks up, and how many
/// of those jobs run at once.
const LIST_BATCH: usize = 1024;
const LIST_LOOKUPS_PER_JOB: usize = 64;
const LIST_JOBS: usize = 16;

/// How often a write creates its object again when other writers of the same path are faster. Each
/// round lost is one that another writer has won, so only a broken server gets this far.
const CREATE_ATTEMPTS: usize = 100;

/// How often a removal is tried that fails although the name is still there. A round is lost when
/// another client removes the name and one makes it again in between, so only a name that DAOS does
/// not remove gets this far.
const REMOVE_ATTEMPTS: usize = 20;

// ============================================================================
// Settings
// ============================================================================

/// How many blocking libdfs calls run at once when the user sets no limit: two per usable core, up
/// to 64.
///
/// Every blocking call polls the one network context of the process, and mercury takes completions
/// off its queue in turns: a thread waits, spinning, for the one before it. When there are many
/// more calls than cores, the thread that all others wait for is often not running, and the
/// throughput falls to a small fraction for seconds (measurements: docs/DAOS.md, "Performance").
fn default_in_flight(cores: usize) -> usize {
    cores.saturating_mul(2).min(64)
}

/// The `S3DLIO_DAOS_*` environment variables (docs/Environment_Variables.md), read once, by the
/// first `daos://` operation.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Settings {
    sys_name: Option<String>,
    auto_init: bool,
    max_in_flight: usize,
    /// Bytes `get_into` reads per poll.
    get_into_chunk: usize,
    /// `None`: the crate's default.
    dir_cache: Option<usize>,
    /// Also print the warnings of the DAOS initialisation to stderr.
    warn: bool,
    require_mrc_off: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            sys_name: None,
            auto_init: true,
            // The CPU affinity and the cgroup quota of the process count.
            max_in_flight: default_in_flight(
                std::thread::available_parallelism().map_or(1, usize::from),
            ),
            get_into_chunk: 16 << 20,
            dir_cache: None,
            warn: true,
            require_mrc_off: false,
        }
    }
}

impl Settings {
    fn from_env() -> Result<Self> {
        // The `.env` policy first (#243): these are latched for the life of the process.
        crate::dotenv::apply();
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// An unusable value is an error, never a silent default.
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let get = |name: &str| {
            lookup(name)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let number = |name: &str, default: usize, min: usize, max: usize| match get(name) {
            None => Ok(default),
            Some(v) => v
                .parse()
                .ok()
                .filter(|n| (min..=max).contains(n))
                .with_context(|| format!("{name}={v:?}: expected an integer in {min}..={max}")),
        };
        let switch = |name: &str, default: bool| match get(name).as_deref() {
            None => Ok(default),
            Some("1" | "true" | "yes" | "on") => Ok(true),
            Some("0" | "false" | "no" | "off") => Ok(false),
            Some(v) => Err(anyhow::anyhow!("{name}={v:?}: expected 0 or 1")),
        };
        let d = Self::default();
        const DIR_CACHE: &str = "S3DLIO_DAOS_DIR_CACHE";
        Ok(Self {
            sys_name: get("S3DLIO_DAOS_SYS_NAME"),
            auto_init: switch("S3DLIO_DAOS_AUTO_INIT", d.auto_init)?,
            max_in_flight: number("S3DLIO_DAOS_MAX_IN_FLIGHT", d.max_in_flight, 1, 65_536)?,
            get_into_chunk: number("S3DLIO_DAOS_GET_INTO_CHUNK_MB", 16, 1, 1024)? << 20,
            dir_cache: match get(DIR_CACHE) {
                None => None,
                Some(_) => Some(number(DIR_CACHE, 0, 0, 1 << 20)?),
            },
            warn: switch("S3DLIO_DAOS_WARN", d.warn)?,
            require_mrc_off: switch("S3DLIO_DAOS_REQUIRE_MRC_OFF", d.require_mrc_off)?,
        })
    }
}

// ============================================================================
// Errors
// ============================================================================

/// What the store was doing, for the text of an error and for what "no such file" means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Connect,
    Read,
    Stat,
    Write,
    Delete,
    List,
    MakeDirectory,
    RemoveDirectory,
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Action::Connect => "connect to",
            Action::Read => "read",
            Action::Stat => "stat",
            Action::Write => "write",
            Action::Delete => "delete",
            Action::List => "list",
            Action::MakeDirectory => "create directory",
            Action::RemoveDirectory => "remove directory",
        })
    }
}

/// Why a job failed, before the operation and the URI are added ([`Failure::into_error`]).
#[derive(Debug)]
enum Failure {
    /// The pool or container could not be reached. Never "object not found": the delete contract,
    /// `head` and the checkpoint reader take that kind as proof of absence, and a misspelt
    /// container proves nothing (Azure's `ContainerNotFound` is treated the same way).
    Connect(daos::Error),
    /// A call on the object failed.
    Call(daos::Error),
    /// Found out by this store.
    Object(ObjectErrorKind, String),
}

impl From<daos::Error> for Failure {
    fn from(e: daos::Error) -> Self {
        Failure::Call(e)
    }
}

impl Failure {
    fn other(message: impl Into<String>) -> Self {
        Failure::Object(ObjectErrorKind::Other, message.into())
    }

    fn while_connecting(self) -> Self {
        match self {
            Failure::Call(e) => Failure::Connect(e),
            other => other,
        }
    }

    /// The typed error the caller gets, with the crate's error as its source.
    fn into_error(self, action: Action, uri: &str) -> anyhow::Error {
        let (e, kind, mut message) = match self {
            Failure::Object(kind, why) => {
                return typed(kind, format!("cannot {action} {uri}: {why}"));
            }
            Failure::Connect(e) => {
                let kind = match kind_of(&e) {
                    ObjectErrorKind::NotFound => ObjectErrorKind::Other,
                    kind => kind,
                };
                let message = format!("cannot {action} {uri}: {}", failed_connect_step(&e, uri));
                (e, kind, message)
            }
            Failure::Call(e) => {
                let kind = match (kind_of(&e), action) {
                    (ObjectErrorKind::NotFound, Action::Read | Action::Stat) => {
                        ObjectErrorKind::NotFound
                    }
                    // Of a write or a directory operation: a parent is missing or is a file.
                    (ObjectErrorKind::NotFound, _) => ObjectErrorKind::Other,
                    (kind, _) => kind,
                };
                let message = format!("cannot {action} {uri}");
                (e, kind, message)
            }
        };
        if let Some(hint) = hint(&e) {
            message = format!("{message}: {hint}");
        }
        attach_object_error(anyhow::Error::new(e), kind, PROVIDER, message)
    }
}

fn typed(kind: ObjectErrorKind, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(ObjectError::new(kind, PROVIDER, message))
}

fn kind_of(e: &daos::Error) -> ObjectErrorKind {
    match e {
        daos::Error::ShortRead { .. } => return ObjectErrorKind::VersionChanged,
        daos::Error::Unsupported { .. }
        | daos::Error::MissingSymbol { .. }
        | daos::Error::UnsupportedPlatform => return ObjectErrorKind::Unsupported,
        // The next call mounts again.
        daos::Error::Closed => return ObjectErrorKind::Transport,
        _ if e.is_no_handle() => return ObjectErrorKind::Transport,
        _ => {}
    }
    match e.raw_os_error() {
        Some(libc::ENOENT | libc::ENOTDIR) => ObjectErrorKind::NotFound,
        Some(libc::EPERM | libc::EACCES) => ObjectErrorKind::Forbidden,
        Some(libc::EBUSY | libc::EAGAIN | libc::EINPROGRESS) => ObjectErrorKind::Throttled,
        // A conflicting transaction (DER_TX_RESTART). Other systems do not have this errno.
        #[cfg(target_os = "linux")]
        Some(libc::ERESTART) => ObjectErrorKind::Throttled,
        Some(libc::ETIMEDOUT | libc::EHOSTUNREACH | libc::ECONNREFUSED) => {
            ObjectErrorKind::Transport
        }
        Some(libc::EIO | libc::ESTALE | libc::ECANCELED) => ObjectErrorKind::Server,
        Some(libc::ENOTSUP) => ObjectErrorKind::Unsupported,
        _ => ObjectErrorKind::Other,
    }
}

/// Which step of connecting failed, naming the pool or container it was about.
fn failed_connect_step(e: &daos::Error, uri: &str) -> String {
    let op = match e {
        daos::Error::Daos { op, .. } | daos::Error::Dfs { op, .. } => *op,
        _ => "",
    };
    let (pool, container) = match parse_daos_uri_pure(uri) {
        Ok((pool, container, _)) => (pool, container),
        Err(_) => ("?", "?"),
    };
    if op.starts_with("daos_pool") {
        format!("no connection to pool '{pool}'")
    } else if op.starts_with("daos_cont") {
        format!("cannot open container '{container}' of pool '{pool}'")
    } else if op == "dfs_mount" {
        format!("cannot mount container '{container}' of pool '{pool}' (is it a POSIX container?)")
    } else {
        "DAOS cannot be used".to_string()
    }
}

/// What the user can do about it, where the DAOS error alone does not say.
fn hint(e: &daos::Error) -> Option<String> {
    match e {
        daos::Error::LibraryNotFound { .. } => Some(
            "DAOS client library libdfs.so could not be loaded (install daos-client, or set \
             RUST_DAOS_LIBDFS)"
                .to_string(),
        ),
        daos::Error::Forked { created_pid, .. } => Some(format!(
            "DAOS was initialised in the parent process (pid {created_pid}); a forked child cannot \
             use daos://. Start workers with the 'spawn' or 'forkserver' multiprocessing context, \
             or fork before the first daos:// call"
        )),
        daos::Error::ShortRead { .. } => Some("the object shrank while it was read".to_string()),
        _ if e.der() == Some(daos::DerCode::AGENT_COMM) => {
            Some("is daos_agent running?".to_string())
        }
        _ if matches!(e.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT)) => {
            Some("no space in the pool or quota exceeded".to_string())
        }
        _ => None,
    }
}

// ============================================================================
// Initialisation
// ============================================================================

/// True when the provider's memory-registration cache is known to be off. `requested` is what the
/// launcher asked for with `CRT_MRC_ENABLE`, `fi_after` is `FI_MR_CACHE_MAX_COUNT` after
/// `daos_init`.
fn mr_cache_is_off(requested: MrCacheState, fi_after: Option<&str>) -> bool {
    match requested {
        MrCacheState::RequestedDisabled => true,
        MrCacheState::RequestedEnabled => false,
        // The default of the DAOS release: one that turns the cache off sets this variable to 0.
        _ => fi_after.map(str::trim) == Some("0"),
    }
}

/// Initialise DAOS once per process and report the crate's warnings once.
fn init(settings: &Settings) -> Result<&'static InitReport, Failure> {
    static REPORTED: AtomicBool = AtomicBool::new(false);
    // SAFETY: `daos::init` asks that no other thread reads or writes the process environment
    // while it runs, because daos_init sets variables with C `setenv`. s3dlio cannot guarantee
    // that for the first `daos://` call of a multi-threaded process: std's environment lock does
    // not cover C code. The window is this one call per process, pydaos has the same one, and
    // `daos_init` lets a program close it by initialising before it starts threads (documented in
    // docs/DAOS.md). Repeated and concurrent calls of `init` itself are fine: it is serialised
    // and idempotent.
    let report = unsafe { daos::init(&daos::InitOptions::new()) }?;
    if !REPORTED.swap(true, Ordering::AcqRel) {
        for warning in &report.warnings {
            tracing::warn!("daos: {warning}");
            if settings.warn {
                // The log may have no subscriber, and this one precedes crashes.
                eprintln!("s3dlio: daos: {warning}");
            }
        }
    }
    if settings.require_mrc_off
        && !mr_cache_is_off(
            report.mr_cache,
            report.fi_mr_cache_max_count_after.as_deref(),
        )
    {
        return Err(Failure::other(
            "S3DLIO_DAOS_REQUIRE_MRC_OFF=1 but the provider's MR cache is not off; set \
             CRT_MRC_ENABLE=0 in the launcher",
        ));
    }
    Ok(report)
}

/// Connect to a container of the DAOS system of this process.
fn connect_process_wide(settings: &Settings, pool: &str, container: &str) -> Result<Dfs, Failure> {
    if !settings.auto_init && daos::init_report().is_none() {
        return Err(Failure::other(
            "DAOS is not initialised and S3DLIO_DAOS_AUTO_INIT=0; call daos_init() first",
        ));
    }
    init(settings)?;
    let mut options = ConnectOptions::new(pool, container);
    if let Some(name) = &settings.sys_name {
        options = options.sys_name(name);
    }
    if let Some(n) = settings.dir_cache {
        options = options.dir_cache_capacity(n);
    }
    Ok(Dfs::connect_with(&options)?)
}

/// Initialise DAOS now instead of in the first `daos://` operation.
///
/// Call it at the start of `main`, before other threads exist: `daos_init` changes the process
/// environment. Later calls return at once.
///
/// # Errors
///
/// libdfs cannot be loaded, no `daos_agent` answers, an `S3DLIO_DAOS_*` variable is unusable, or
/// this process is a fork child of one that initialised DAOS.
pub fn daos_init() -> Result<()> {
    let state = process_state()?;
    match init(&state.settings) {
        Ok(_) => Ok(()),
        Err(e) => Err(e.while_connecting().into_error(Action::Connect, "daos://")),
    }
}

/// What the DAOS initialisation of this process found (library, MR cache settings, warnings), or
/// `None` before it. For run records of benchmarks.
pub fn daos_init_report() -> Option<&'static InitReport> {
    daos::init_report()
}

// ============================================================================
// Mounts and the in-flight limit
// ============================================================================

type Connect = Box<dyn Fn(&str, &str) -> Result<Dfs, Failure> + Send + Sync>;

/// What every `daos://` store of the process shares.
struct State {
    settings: Settings,
    /// One permit per libdfs operation that is running.
    permits: Arc<Semaphore>,
    connect: Connect,
    /// Mounts by `pool/container`.
    mounts: RwLock<HashMap<String, Dfs>>,
    /// Held while a container is being connected, so that racing first calls connect once.
    connecting: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Set by [`DaosObjectStore::shutdown`]: from then on no operation starts.
    ended: AtomicBool,
}

/// Rebuilt in a fork child, whose first operation then fails in the crate with a clear error
/// instead of waiting for a lock that a thread of the parent held. The error is that of
/// unusable settings.
static PROCESS: ForkCell<Result<Arc<State>, String>> = ForkCell::new();

fn process_state() -> Result<Arc<State>> {
    let state = PROCESS.get_or_init_silent(|| {
        let settings = Settings::from_env().map_err(|e| format!("{e:#}"))?;
        let own = settings.clone();
        Ok(Arc::new(State::new(
            settings,
            Box::new(move |pool, container| connect_process_wide(&own, pool, container)),
        )))
    });
    match state {
        Ok(state) => Ok(state.clone()),
        Err(e) => Err(typed(ObjectErrorKind::Other, e.clone())),
    }
}

/// The maps stay consistent across a panic (each change is one insert or retain).
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl State {
    fn new(settings: Settings, connect: Connect) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(settings.max_in_flight)),
            settings,
            connect,
            mounts: RwLock::default(),
            connecting: Mutex::default(),
            ended: AtomicBool::new(false),
        }
    }

    fn mounted(&self, root: &str) -> Option<Dfs> {
        // `mount` then says why there is none. A mount can outlive the shutdown, see there.
        if self.ended.load(Ordering::SeqCst) {
            return None;
        }
        let mounts = self.mounts.read().unwrap_or_else(PoisonError::into_inner);
        // Something else in the process can close a mount: mount again then.
        mounts.get(root).filter(|dfs| !dfs.is_closed()).cloned()
    }

    /// The mount of `root` (`pool/container`), connecting on first use. Blocking.
    fn mount(&self, root: &str) -> Result<Dfs, Failure> {
        if let Some(dfs) = self.mounted(root) {
            return Ok(dfs);
        }
        let gate = lock(&self.connecting)
            .entry(root.to_string())
            .or_default()
            .clone();
        let turn = lock(&gate);
        if let Some(dfs) = self.mounted(root) {
            return Ok(dfs);
        }
        // With the gate held: `unmount_all` takes every gate after this was set.
        if self.ended.load(Ordering::SeqCst) {
            return Err(Failure::other("DAOS was shut down in this process"));
        }
        let (pool, container) = root.split_once('/').unwrap_or((root, ""));
        let dfs = (self.connect)(pool, container).map_err(Failure::while_connecting)?;
        self.mounts
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(root.to_string(), dfs.clone());
        drop(turn);
        Ok(dfs)
    }

    async fn permit(&self) -> Result<OwnedSemaphorePermit> {
        // The semaphore is never closed.
        Ok(self.permits.clone().acquire_owned().await?)
    }

    /// Run `job` with the target's mount and path on the blocking pool, under one permit.
    async fn run<T, F>(self: &Arc<Self>, action: Action, target: &Arc<Target>, job: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Dfs, &str) -> Result<T, Failure> + Send + 'static,
    {
        let permit = self.permit().await?;
        let (state, at) = (self.clone(), target.clone());
        let handle = tokio::task::spawn_blocking(move || {
            let out = state.mount(&at.root).and_then(|dfs| job(&dfs, &at.path));
            // Here and not in the future: a dropped future does not stop this call.
            drop(permit);
            out
        });
        finished(handle)
            .await
            .map_err(|e| e.into_error(action, &target.uri))
    }

    /// The mount for a call inside the poll: connecting, which can take seconds, still goes to
    /// the blocking pool.
    async fn mount_for_inline(
        self: &Arc<Self>,
        action: Action,
        target: &Arc<Target>,
    ) -> Result<Dfs> {
        match self.mounted(&target.root) {
            Some(dfs) => Ok(dfs),
            None => self.run(action, target, |dfs, _| Ok(dfs.clone())).await,
        }
    }

    /// Refuse new operations. Returns whether anything was ever connected.
    fn end(&self) -> bool {
        self.ended.store(true, Ordering::SeqCst);
        !lock(&self.connecting).is_empty()
    }

    /// Blocking, and not bounded by `timeout` while a container is being connected. After [`end`].
    ///
    /// [`end`]: State::end
    fn unmount_all(&self, timeout: Duration) -> Result<()> {
        let start = Instant::now();
        // A connection being made holds its gate until its mount is in `mounts`.
        let gates: Vec<_> = lock(&self.connecting).values().cloned().collect();
        for gate in gates {
            drop(lock(&gate));
        }
        let open: Vec<(String, Dfs)> = self
            .mounts
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(root, dfs)| (root.clone(), dfs.clone()))
            .collect();
        let mut failures = Vec::new();
        for (root, dfs) in open {
            match dfs.close(timeout.saturating_sub(start.elapsed())) {
                Ok(()) => {}
                // The mounts belong to the parent process.
                Err(daos::Error::Forked { .. }) => return Ok(()),
                Err(e) => failures.push(format!("daos://{root}: {e}")),
            }
        }
        self.mounts
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, dfs| !dfs.is_closed());
        if failures.is_empty() {
            Ok(())
        } else {
            Err(typed(
                ObjectErrorKind::Other,
                format!("not unmounted: {}", failures.join("; ")),
            ))
        }
    }
}

/// The outcome of a blocking job, whose panic is an error of the operation.
async fn finished<T>(
    job: impl Future<Output = Result<Result<T, Failure>, JoinError>>,
) -> Result<T, Failure> {
    match job.await {
        Ok(out) => out,
        Err(e) => Err(Failure::other(format!("the blocking job died: {e}"))),
    }
}

// ============================================================================
// URIs and files
// ============================================================================

/// A parsed `daos://` URI.
#[derive(Debug)]
struct Target {
    uri: String,
    /// `pool/container`.
    root: String,
    /// Absolute DFS path, without a trailing `/` (`/` is the container root).
    path: String,
    /// The URI can only name a directory: the root, or it ends in `/`.
    directory: bool,
}

impl Target {
    fn parse(uri: &str) -> Result<Arc<Self>> {
        let (pool, container, path) = parse_daos_uri_pure(uri)
            .map_err(|e| attach_object_error(e, ObjectErrorKind::Other, PROVIDER, "bad URI"))?;
        Ok(Arc::new(Self {
            uri: uri.to_string(),
            root: format!("{pool}/{container}"),
            path: format!("/{}", path.strip_suffix('/').unwrap_or(path)),
            directory: path.is_empty() || path.ends_with('/'),
        }))
    }

    /// For an operation on one object.
    fn object(uri: &str) -> Result<Arc<Self>> {
        let target = Self::parse(uri)?;
        if target.directory {
            return Err(typed(
                ObjectErrorKind::Other,
                format!("{uri} names a directory, not an object"),
            ));
        }
        Ok(target)
    }

    /// URI of the directory `path` in this container, with its trailing `/`.
    fn directory_uri(&self, path: &str) -> String {
        format!("daos://{}{}/", self.root, path.trim_end_matches('/'))
    }
}

/// `path` below the directory `dir`.
fn join(dir: &str, name: &str) -> String {
    format!("{}/{name}", dir.trim_end_matches('/'))
}

fn utf8_name<'a>(name: &'a OsStr, directory_uri: &str) -> Result<&'a str, Failure> {
    name.to_str().ok_or_else(|| {
        Failure::other(format!(
            "{directory_uri} holds the name {name:?}, which is not UTF-8 and cannot be a URI"
        ))
    })
}

fn not_a_file() -> Failure {
    Failure::other("not a regular file")
}

fn is_absent(e: &daos::Error) -> bool {
    matches!(e.raw_os_error(), Some(libc::ENOENT | libc::ENOTDIR))
}

/// Success for a removal whose object was not there.
fn absent_is_done(result: Result<(), Failure>) -> Result<(), Failure> {
    match result {
        Err(Failure::Call(e)) if is_absent(&e) => Ok(()),
        result => result,
    }
}

/// Remove `path` with `remove`. A name that does not exist is success.
///
/// On a mount without DTX, DAOS 2.6 and 2.8 cannot remove a name for some time after another
/// program has renamed an entry over an existing one on a mount with DTX. libdfs then answers "no
/// such entry" and empties the file. The `daos` crate finds out before and refuses with
/// `Unsupported`, which it returns for nothing else here (`docs/DAOS.md`).
///
/// Another client can also have been faster and have made the name again. The answer is then "no
/// such entry", or "try again" when the crate has met new entries several times. So after each of
/// these answers the name is looked up, and the next round succeeds unless DAOS cannot remove it. In
/// a directory (when `remove` takes one with everything below it) clients that delete at the same
/// time are faster again and again, so its entries are removed one by one. That also finds the one
/// that DAOS does not remove.
fn remove_if_present(
    dfs: &Dfs,
    path: &str,
    remove: fn(&Dfs, &str) -> daos::Result<()>,
    recursive: bool,
) -> Result<(), Failure> {
    let mut refused = false;
    for _ in 0..REMOVE_ATTEMPTS {
        let result = remove(dfs, path);
        refused = matches!(result, Err(daos::Error::Unsupported { .. }));
        match result {
            Err(_) if refused => {}
            Err(e) if matches!(e.raw_os_error(), Some(libc::ENOENT | libc::EAGAIN)) => {}
            result => return Ok(result?),
        }
        match dfs.try_file_type(path)? {
            None => return Ok(()),
            Some(FileType::Dir) if recursive => absent_is_done(remove_entries(dfs, path))?,
            Some(_) => {}
        }
    }
    if !refused {
        return Err(Failure::Object(
            ObjectErrorKind::Throttled,
            format!("other clients made {path} again {REMOVE_ATTEMPTS} times"),
        ));
    }
    Err(Failure::other(format!(
        "DAOS cannot remove {path} on a mount without distributed transactions (DTX). This happens \
         for some time after a program with DTX has renamed it over an existing entry. Repeat the \
         call with DFS_USE_DTX=1 in the environment (docs/DAOS.md)"
    )))
}

/// Remove everything in the directory `dir`, and not `dir` itself.
fn remove_entries(dfs: &Dfs, dir: &str) -> Result<(), Failure> {
    for entry in dfs.read_dir(dir)? {
        let entry = entry?;
        let path = join(dir, utf8_name(entry.file_name(), dir)?);
        absent_is_done(remove_if_present(dfs, &path, Dfs::remove_all, true))?;
    }
    Ok(())
}

fn open_for_read(dfs: &Dfs, path: &str) -> Result<File, Failure> {
    dfs.open(path).map_err(|e| {
        // libdfs answers EINVAL for a directory; say what it is. Costs a call only on failure.
        let maybe_directory = matches!(e.raw_os_error(), Some(libc::EINVAL | libc::EISDIR));
        if maybe_directory && dfs.metadata(path).is_ok_and(|m| !m.is_file()) {
            not_a_file()
        } else {
            e.into()
        }
    })
}

/// A failed call on an open file. The open pinned the file, so "no such entry" means that the path
/// now names another file or none: a change, never absence
/// ([`ObjectErrorKind::for_pinned_read`]).
fn pinned(e: daos::Error) -> Failure {
    if is_absent(&e) {
        Failure::Object(
            ObjectErrorKind::VersionChanged,
            "it was replaced or deleted while it was read".to_string(),
        )
    } else {
        e.into()
    }
}

/// Fail when DAOS cannot create a file beside the file `path`, because too few servers are left for
/// the object class that a new file gets there.
///
/// DAOS finds that out when it makes the id of the new object, before it sends anything. This makes
/// an id for the same class and does not use it. The number in it is not checked: 1 is as good as any.
///
/// With creation hints (`file:max`) the new file can get another class than the directory reports.
/// The answer is the same: both are chosen by DAOS, which needs one server more than the container
/// may lose, with hints and without.
fn require_creatable(dfs: &Dfs, path: &str) -> Result<(), Failure> {
    let parent = match path.rsplit_once('/') {
        Some((dir, _)) if !dir.is_empty() => dir,
        _ => "/",
    };
    let class = dfs.layout(parent)?.file_default_class;
    dfs.container_handle()?.generate_oid(
        1,
        0,
        ObjectType::ArrayByte,
        class.unwrap_or(ObjectClass::UNKNOWN),
        ClassHints::default(),
    )?;
    Ok(())
}

/// Create the object `path` for writing, with its parent directories. An existing file is removed
/// and a new one made. It is never truncated: when servers are missing, DAOS 2.6.4 can give a
/// truncated erasure-coded file its old length back, filled with zeros (`docs/DAOS.md`).
///
/// The create comes first: a new object costs nothing more. An existing file is removed only when
/// DAOS can make another one, so that the old object is still there when it cannot.
fn create_object(dfs: &Dfs, path: &str) -> Result<File, Failure> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true).create_parents(true);
    let mut creatable = false;
    for _ in 0..CREATE_ATTEMPTS {
        match dfs.open_with(path, &options) {
            Err(e) if e.is_already_exists() => {}
            result => return Ok(result?),
        }
        // `remove_file` would also remove a symbolic link, which is not an object of this store.
        // Not `try_metadata`: DAOS has no size for a file that has lost a part of its data.
        match dfs.try_file_type(path)? {
            Some(FileType::File) => {
                if !creatable {
                    require_creatable(dfs, path)?;
                    creatable = true;
                }
                absent_is_done(remove_if_present(dfs, path, Dfs::remove_file, false))?;
            }
            Some(_) => return Err(not_a_file()),
            None => {}
        }
    }
    Err(Failure::Object(
        ObjectErrorKind::Throttled,
        format!("other writers created it again {CREATE_ATTEMPTS} times"),
    ))
}

fn buffer_of(len: u64) -> Result<Vec<u8>, Failure> {
    match usize::try_from(len) {
        Ok(len) => Ok(vec![0u8; len]),
        Err(_) => Err(Failure::other(format!("{len} bytes do not fit in memory"))),
    }
}

fn read_all(dfs: &Dfs, path: &str) -> Result<Bytes, Failure> {
    let file = open_for_read(dfs, path)?;
    let mut data = buffer_of(file.size().map_err(pinned)?)?;
    file.read_exact_at(&mut data, 0).map_err(pinned)?;
    file.close()?;
    Ok(Bytes::from(data))
}

/// The part of `offset..offset + length` that exists, as the file stores answer it: nothing, not
/// an error, for a range past the end.
fn read_range(dfs: &Dfs, path: &str, offset: u64, length: Option<u64>) -> Result<Bytes, Failure> {
    let file = open_for_read(dfs, path)?;
    let len = match length {
        Some(n) if n <= UNSIZED_RANGE_MAX && offset.checked_add(n).is_some() => n,
        _ => length
            .unwrap_or(u64::MAX)
            .min(file.size().map_err(pinned)?.saturating_sub(offset)),
    };
    let mut data = buffer_of(len)?;
    if len > 0 {
        let got = file.read_at(&mut data, offset).map_err(pinned)?;
        data.truncate(got);
    }
    file.close()?;
    Ok(Bytes::from(data))
}

/// Size and times of an open file: what `get_into` compares before and after a read.
fn version(m: &Metadata) -> (u64, SystemTime, SystemTime) {
    (m.len(), m.modified(), m.changed())
}

/// `daos-<size>-<mtime>` with nanoseconds. Not a content hash; it changes when the file is
/// rewritten.
fn etag(m: &Metadata) -> String {
    let t = m
        .modified()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    format!("daos-{}-{}.{:09}", m.len(), t.as_secs(), t.subsec_nanos())
}

// ============================================================================
// Listing
// ============================================================================

/// A directory being listed.
///
/// libdaos keeps memory attached to the position in an erasure-coded directory until the end is
/// reached. So a listing that is dropped in the middle still reads its directory to the end, in
/// the background.
struct OpenDirectory {
    /// `None` once the end was reached.
    names: Option<ReadDir>,
    permits: Arc<Semaphore>,
}

impl OpenDirectory {
    /// The next names; the end was reached when `names` is `None` afterwards.
    fn next_names(&mut self, directory_uri: &str) -> Result<Vec<String>, Failure> {
        let Some(names) = &mut self.names else {
            return Ok(Vec::new());
        };
        let mut batch = Vec::with_capacity(LIST_BATCH);
        for entry in names.take(LIST_BATCH) {
            batch.push(utf8_name(entry?.file_name(), directory_uri)?.to_string());
        }
        if batch.len() < LIST_BATCH {
            self.names = None;
        }
        Ok(batch)
    }
}

impl Drop for OpenDirectory {
    fn drop(&mut self) {
        let Some(names) = self.names.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            names.for_each(drop);
            return;
        };
        let permits = self.permits.clone();
        runtime.spawn(async move {
            if let Ok(permit) = permits.acquire_owned().await {
                let rest = tokio::task::spawn_blocking(move || {
                    names.for_each(drop);
                    drop(permit);
                });
                if let Err(e) = rest.await {
                    tracing::warn!("daos: finishing a dropped listing failed: {e}");
                }
            }
        });
    }
}

/// Which of `names` in `dir` are directories (`true`) and regular files (`false`). A name that
/// was deleted since it was read, a symbolic link and any special file are left out: none can
/// be read as an object.
fn look_up(dfs: &Dfs, dir: &str, names: Vec<String>) -> Result<Vec<(String, bool)>, Failure> {
    let mut found = Vec::with_capacity(names.len());
    for name in names {
        // Not `try_metadata`: the size of a file is a query of its own.
        match dfs.try_file_type(&join(dir, &name))? {
            Some(FileType::Dir) => found.push((name, true)),
            Some(FileType::File) => found.push((name, false)),
            _ => {}
        }
    }
    Ok(found)
}

// ============================================================================
// Store
// ============================================================================

/// The store behind `daos://` URIs. A light handle: every one of a process shares the mounts and
/// the in-flight limit.
#[derive(Clone, Default)]
pub struct DaosObjectStore {
    /// Tests: a state of their own instead of the process-wide one.
    own: Option<Arc<State>>,
}

impl DaosObjectStore {
    /// Loads no library and connects to nothing: the first operation does.
    pub fn new() -> Self {
        Self::default()
    }

    /// A store over one mount, for tests with the in-memory libdfs (`daos::mock`).
    #[cfg(feature = "daos-mock")]
    pub fn with_mount(dfs: Dfs) -> Self {
        let connect: Connect = Box::new(move |pool, container| {
            if (pool, container) == (dfs.pool(), dfs.container()) {
                Ok(dfs.clone())
            } else {
                Err(Failure::other("this store serves another container"))
            }
        });
        Self {
            own: Some(Arc::new(State::new(Settings::default(), connect))),
        }
    }

    #[cfg(all(test, feature = "daos-mock"))]
    fn with_state(state: Arc<State>) -> Self {
        Self { own: Some(state) }
    }

    fn state(&self) -> Result<Arc<State>> {
        match &self.own {
            Some(state) => Ok(state.clone()),
            None => process_state(),
        }
    }

    /// For the end of the program: refuse new `daos://` operations, wait for the running ones, then
    /// unmount every container and disconnect from its pool. Blocking. Returns after `timeout` at
    /// the latest; calls that still run then are not interrupted.
    ///
    /// There is no way back, because a thread that is inside libdaos when the process exits can
    /// crash it: the libraries are torn down under that thread. Does nothing in a process that has
    /// not used `daos://`, and in a fork child.
    ///
    /// # Errors
    ///
    /// Names the containers that stay mounted, because calls still ran or DAOS refused; or DAOS did
    /// not answer in time.
    pub fn shutdown(&self, timeout: Duration) -> Result<()> {
        let state = match (&self.own, PROCESS.get()) {
            (Some(state), _) | (None, Some(Ok(state))) => state.clone(),
            (None, _) => return Ok(()),
        };
        if !state.end() {
            return Ok(());
        }
        // On a thread that can be left behind: `timeout` bounds how long the crate waits for
        // running calls, but the unmount itself is a call to the servers, which takes a minute or
        // more when they are gone.
        let (done, outcome) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("daos-shutdown".into())
            .spawn(move || done.send(state.unmount_all(timeout)))?;
        // The extra moment is for unmount_all to say which calls used up the time.
        outcome
            .recv_timeout(timeout + Duration::from_millis(100))
            .unwrap_or_else(|_| {
                Err(typed(
                    ObjectErrorKind::Transport,
                    format!("DAOS did not finish unmounting within {timeout:?}"),
                ))
            })
    }

    async fn remove_one(state: &Arc<State>, target: &Arc<Target>) -> Result<()> {
        state
            .run(Action::Delete, target, |dfs, path| {
                absent_is_done(remove_if_present(dfs, path, Dfs::remove_file, false))
            })
            .await
    }
}

fn no_container_administration(name: &str) -> anyhow::Error {
    typed(
        ObjectErrorKind::Unsupported,
        format!("{name}: create and destroy DAOS containers with 'daos container ...'"),
    )
}

#[async_trait]
impl ObjectStore for DaosObjectStore {
    async fn get(&self, uri: &str) -> Result<Bytes> {
        let target = Target::object(uri)?;
        self.state()?.run(Action::Read, &target, read_all).await
    }

    async fn get_range(&self, uri: &str, offset: u64, length: Option<u64>) -> Result<Bytes> {
        let target = Target::object(uri)?;
        self.state()?
            .run(Action::Read, &target, move |dfs, path| {
                read_range(dfs, path, offset, length)
            })
            .await
    }

    /// `dst.len()` is the expected size. A different one is `LengthMismatch` before anything is
    /// written. An object that changes while it is read is an error, never mixed data: its size
    /// and times are compared again after the last byte.
    ///
    /// Reads inside the poll, a chunk at a time (`S3DLIO_DAOS_GET_INTO_CHUNK_MB`), with a yield
    /// in between: dropping the future stops it at a chunk boundary, with no writer left.
    async fn get_into(&self, uri: &str, dst: &mut [u8], progress: &ReceiveProgress) -> Result<()> {
        let target = Target::object(uri)?;
        let state = self.state()?;
        let dfs = state.mount_for_inline(Action::Read, &target).await?;
        let permit = state.permit().await?;
        let mut mark = SpanMark::new(progress);
        let failed = |e: Failure| e.into_error(Action::Read, uri);
        let expected = dst.len() as u64;
        let changed = |before: &Metadata, now: &Metadata| {
            if now.len() != expected {
                Err(Failure::Object(
                    ObjectErrorKind::LengthMismatch {
                        expected,
                        actual: Some(now.len()),
                    },
                    format!(
                        "it is {} bytes but the destination holds {expected}",
                        now.len()
                    ),
                ))
            } else if version(before) != version(now) {
                Err(Failure::Object(
                    ObjectErrorKind::VersionChanged,
                    "it was rewritten while it was read".to_string(),
                ))
            } else {
                Ok(())
            }
        };

        let (file, before) = blocking_io(|| {
            let file = open_for_read(&dfs, &target.path)?;
            let metadata = file.metadata().map_err(pinned)?;
            changed(&metadata, &metadata)?;
            Ok((file, metadata))
        })
        .map_err(failed)?;

        let mut offset = 0u64;
        for chunk in dst.chunks_mut(state.settings.get_into_chunk) {
            if offset > 0 {
                tokio::task::yield_now().await;
            }
            let got = blocking_io(|| {
                let got = file.read_at(chunk, offset).map_err(pinned)?;
                if got < chunk.len() {
                    changed(&before, &file.metadata().map_err(pinned)?)?;
                    return Err(Failure::Object(
                        ObjectErrorKind::VersionChanged,
                        "it was cut short while it was read".to_string(),
                    ));
                }
                Ok(got as u64)
            })
            .map_err(failed)?;
            mark.record_copy(offset, got)?;
            offset += got;
        }

        blocking_io(|| {
            changed(&before, &file.metadata().map_err(pinned)?)?;
            Ok(file.close()?)
        })
        .map_err(failed)?;
        drop(permit);
        Ok(())
    }

    async fn head(&self, uri: &str) -> Result<Option<HeadMetadata>> {
        let target = Target::object(uri)?;
        self.state()?
            .run(Action::Stat, &target, |dfs, path| {
                match dfs.try_metadata(path)? {
                    None => Ok(None),
                    Some(m) if m.is_file() => Ok(Some(HeadMetadata {
                        size: m.len(),
                        etag: Some(etag(&m)),
                        version_id: None,
                    })),
                    Some(_) => Err(not_a_file()),
                }
            })
            .await
    }

    async fn stat(&self, uri: &str) -> Result<ObjectMetadata> {
        let target = Target::object(uri)?;
        self.state()?
            .run(Action::Stat, &target, |dfs, path| {
                let m = dfs.metadata(path)?;
                if !m.is_file() {
                    return Err(not_a_file());
                }
                Ok(ObjectMetadata {
                    size: m.len(),
                    last_modified: crate::file_store::modified_time_rfc3339(m.modified()),
                    e_tag: Some(etag(&m)),
                    // libdfs keeps none of these.
                    content_type: None,
                    content_language: None,
                    content_encoding: None,
                    cache_control: None,
                    content_disposition: None,
                    expires: None,
                    storage_class: None,
                    server_side_encryption: None,
                    ssekms_key_id: None,
                    sse_customer_algorithm: None,
                    version_id: None,
                    replication_status: None,
                    metadata: HashMap::new(),
                })
            })
            .await
    }

    /// Unlike the trait's default, a failure is an error and not "does not exist".
    async fn exists(&self, uri: &str) -> Result<bool> {
        let target = Target::parse(uri)?;
        if target.directory {
            return Ok(false);
        }
        self.state()?
            .run(Action::Stat, &target, |dfs, path| {
                Ok(dfs.try_file_type(path)? == Some(FileType::File))
            })
            .await
    }

    /// Creates the parent directories. Not atomic: an existing object is removed and made anew, so
    /// a reader can find none or a part of it, and a failed or killed `put` can leave that.
    async fn put(&self, uri: &str, data: Bytes) -> Result<()> {
        let target = Target::object(uri)?;
        self.state()?
            .run(Action::Write, &target, move |dfs, path| {
                let file = create_object(dfs, path)?;
                file.write_all_at(&data, 0)?;
                Ok(file.close()?)
            })
            .await
    }

    /// The same as `put`: libdfs itself spreads one large write over the storage targets.
    async fn put_multipart(&self, uri: &str, data: Bytes, _part_size: Option<usize>) -> Result<()> {
        self.put(uri, data).await
    }

    async fn list(&self, uri_prefix: &str, recursive: bool) -> Result<Vec<String>> {
        self.list_stream(uri_prefix, recursive).try_collect().await
    }

    /// In no particular order. `uri_prefix` names a directory, with or without a trailing `/`; one
    /// that does not exist is an empty listing, and a file (without `/`) lists itself.
    /// `recursive` lists files only; otherwise subdirectories are listed too, with a trailing
    /// `/`. Entries created or deleted while the listing runs may or may not be in it.
    fn list_stream<'a>(
        &'a self,
        uri_prefix: &'a str,
        recursive: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<String>> + Send + 'a>> {
        Box::pin(try_stream! {
            let target = Target::parse(uri_prefix)?;
            let state = self.state()?;
            let top = state
                .run(Action::List, &target, |dfs, path| Ok(dfs.try_file_type(path)?))
                .await?;
            let mut directories = Vec::new();
            match top {
                Some(FileType::Dir) => directories.push(target.path.clone()),
                Some(FileType::File) if !target.directory => yield target.uri.clone(),
                _ => {}
            }
            while let Some(dir) = directories.pop() {
                let base = target.directory_uri(&dir);
                let (at, permits) = (dir.clone(), state.permits.clone());
                let mut open = state
                    .run(Action::List, &target, move |dfs, _| match dfs.read_dir(&at) {
                        Ok(names) => Ok(OpenDirectory { names: Some(names), permits }),
                        // Deleted since it was found.
                        Err(e) if is_absent(&e) => Ok(OpenDirectory { names: None, permits }),
                        Err(e) => Err(e.into()),
                    })
                    .await?;
                while open.names.is_some() {
                    let at = base.clone();
                    let (rest, names) = state
                        .run(Action::List, &target, move |_, _| {
                            let names = open.next_names(&at)?;
                            Ok((open, names))
                        })
                        .await?;
                    open = rest;
                    let lookups: Vec<_> = names
                        .chunks(LIST_LOOKUPS_PER_JOB)
                        .map(|names| {
                            let (dir, names) = (dir.clone(), names.to_vec());
                            state.run(Action::List, &target, move |dfs, _| {
                                look_up(dfs, &dir, names)
                            })
                        })
                        .collect();
                    // All of them end before the first entry is handed out: a lookup that waits
                    // for a permit makes no progress while the consumer runs, and the permit it
                    // was given would be missing for the consumer's own calls.
                    let found: Vec<Vec<(String, bool)>> = stream::iter(lookups)
                        .buffer_unordered(LIST_JOBS)
                        .try_collect()
                        .await?;
                    for (name, is_directory) in found.into_iter().flatten() {
                        if !is_directory {
                            yield format!("{base}{name}");
                        } else if recursive {
                            directories.push(join(&dir, &name));
                        } else {
                            yield format!("{base}{name}/");
                        }
                    }
                }
            }
        })
    }

    /// An object that does not exist is success; a directory is an error.
    async fn delete(&self, uri: &str) -> Result<()> {
        let target = Target::object(uri)?;
        Self::remove_one(&self.state()?, &target).await
    }

    async fn delete_batch(&self, uris: &[String]) -> Result<()> {
        // Every URI is checked before anything is deleted.
        let groups = group_uris_by_bucket(uris, |uri| {
            Target::object(uri).map(|t| (t.root.clone(), t.path.clone()))
        })?;
        let state = self.state()?;
        let mut failures = Vec::new();
        for group in groups {
            let deletes = group.uris.iter().map(|uri| {
                let state = &state;
                async move {
                    let result = match Target::object(uri) {
                        Ok(target) => Self::remove_one(state, &target).await,
                        Err(e) => Err(e),
                    };
                    result.err().map(|e| (uri.clone(), e))
                }
            });
            let deletes: Vec<_> = deletes.collect();
            let failed: Vec<(String, anyhow::Error)> = stream::iter(deletes)
                .buffer_unordered(state.settings.max_in_flight)
                .filter_map(std::future::ready)
                .collect()
                .await;
            let (uris, mut errors): (Vec<_>, Vec<_>) = failed.into_iter().unzip();
            if !errors.is_empty() {
                failures.push(GroupFailure {
                    target: format!("daos://{}", group.target),
                    uris,
                    error: errors.swap_remove(0),
                });
            }
        }
        aggregate_failures(uris.len(), failures)
    }

    /// Removes the directory the prefix names with everything below it, or what the container
    /// root holds. A file of that name is not under the prefix and stays, and so do siblings.
    async fn delete_prefix(&self, uri_prefix: &str) -> Result<()> {
        let target = Target::parse(uri_prefix)?;
        self.state()?
            .run(Action::Delete, &target, |dfs, path| {
                if path == "/" {
                    remove_entries(dfs, path)
                } else {
                    absent_is_done(remove_if_present(dfs, path, Dfs::remove_dir_all, true))
                }
            })
            .await
    }

    async fn create_container(&self, name: &str) -> Result<()> {
        Err(no_container_administration(name))
    }

    async fn delete_container(&self, name: &str) -> Result<()> {
        Err(no_container_administration(name))
    }

    /// Creates the object now, and its parent directories, in place of an existing one.
    async fn get_writer(&self, uri: &str) -> Result<Box<dyn ObjectWriter>> {
        let target = Target::object(uri)?;
        let state = self.state()?;
        let file = state.run(Action::Write, &target, create_object).await?;
        Ok(Box::new(DaosWriter {
            state,
            target,
            file: Arc::new(file),
            bytes_written: 0,
            hasher: Crc32c::new(),
            pending: None,
            failed: false,
        }))
    }

    /// With missing parents; an existing directory is success.
    async fn mkdir(&self, uri: &str) -> Result<()> {
        let target = Target::parse(uri)?;
        self.state()?
            .run(Action::MakeDirectory, &target, |dfs, path| {
                Ok(dfs.create_dir_all(path)?)
            })
            .await
    }

    async fn rmdir(&self, uri: &str, recursive: bool) -> Result<()> {
        let target = Target::parse(uri)?;
        self.state()?
            .run(Action::RemoveDirectory, &target, move |dfs, path| {
                if path == "/" {
                    return Err(Failure::other("the container root cannot be removed"));
                }
                let remove = if recursive {
                    Dfs::remove_dir_all
                } else {
                    Dfs::remove_dir
                };
                remove_if_present(dfs, path, remove, recursive)
            })
            .await
    }
}

// ============================================================================
// Writer
// ============================================================================

/// Streaming writer: every chunk is written to DAOS at its offset, from the memory it is in.
///
/// Dropping it without `finalize` leaves what was written; `cancel` removes the object.
struct DaosWriter {
    state: Arc<State>,
    target: Arc<Target>,
    file: Arc<File>,
    bytes_written: u64,
    hasher: Crc32c,
    /// The write of an owned chunk that was submitted and not yet seen to end. It is kept here and
    /// not in the `write_owned_bytes` future, which a caller may drop: every later call waits
    /// for it first, so writes stay in order and `finalize` never returns before the last one.
    pending: Option<JoinHandle<Result<(), Failure>>>,
    /// A write failed: the object has a hole, so nothing after it may succeed.
    failed: bool,
}

impl DaosWriter {
    fn checked(&mut self, result: Result<(), Failure>) -> Result<()> {
        self.failed |= result.is_err();
        result.map_err(|e| e.into_error(Action::Write, &self.target.uri))
    }

    /// Wait for the pending write. Dropping this future keeps the write tracked.
    async fn drain(&mut self) -> Result<()> {
        if let Some(handle) = self.pending.as_mut() {
            let result = finished(handle).await;
            self.pending = None;
            self.checked(result)?;
        }
        Ok(())
    }

    /// Called before every write and by `finalize`.
    async fn ready(&mut self) -> Result<()> {
        self.drain().await?;
        if self.failed {
            return Err(typed(
                ObjectErrorKind::Other,
                format!("an earlier write of {} failed", self.target.uri),
            ));
        }
        Ok(())
    }

    fn account(&mut self, chunk: &[u8]) {
        self.hasher.update(chunk);
        self.bytes_written += chunk.len() as u64;
    }

    async fn close(state: &State, target: &Target, file: Arc<File>) -> Result<()> {
        let permit = state.permit().await?;
        let closing = tokio::task::spawn_blocking(move || {
            // The last reference: a pending write has ended before.
            let closed = Arc::into_inner(file).map_or(Ok(()), File::close);
            drop(permit);
            Ok(closed?)
        });
        finished(closing)
            .await
            .map_err(|e| e.into_error(Action::Write, &target.uri))
    }
}

#[async_trait]
impl ObjectWriter for DaosWriter {
    /// Written straight from the borrowed slice, inside the poll: a slice cannot be moved to
    /// another thread without a copy.
    async fn write_chunk(&mut self, chunk: &[u8]) -> Result<()> {
        self.ready().await?;
        let permit = self.state.permit().await?;
        let result = blocking_io(|| self.file.write_all_at(chunk, self.bytes_written));
        drop(permit);
        self.checked(result.map_err(Failure::from))?;
        self.account(chunk);
        Ok(())
    }

    /// The `Vec` moves into the job that writes it.
    async fn write_owned_bytes(&mut self, data: Vec<u8>) -> Result<()> {
        self.ready().await?;
        let permit = self.state.permit().await?;
        let (file, offset) = (self.file.clone(), self.bytes_written);
        self.account(&data);
        self.pending = Some(tokio::task::spawn_blocking(move || {
            let result = file.write_all_at(&data, offset);
            drop(permit);
            Ok(result?)
        }));
        self.drain().await
    }

    /// A DFS write is stored when it returns, so there is nothing to flush.
    async fn finalize(mut self: Box<Self>) -> Result<()> {
        self.ready().await?;
        Self::close(&self.state.clone(), &self.target.clone(), self.file).await
    }

    fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    fn checksum(&self) -> Option<String> {
        Some(crc32c_label(self.hasher.finalize()))
    }

    async fn cancel(mut self: Box<Self>) -> Result<()> {
        // The object goes away whatever the writes and the close had to say.
        if let Err(e) = self.drain().await {
            tracing::debug!("daos: cancelled writer: {e:#}");
        }
        let (state, target) = (self.state.clone(), self.target.clone());
        if let Err(e) = Self::close(&state, &target, self.file).await {
            tracing::debug!("daos: cancelled writer: {e:#}");
        }
        DaosObjectStore::remove_one(&state, &target).await
    }
}

#[cfg(all(test, feature = "daos-mock"))]
#[path = "daos_store_tests.rs"]
mod tests;
