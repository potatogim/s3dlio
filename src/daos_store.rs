// SPDX-License-Identifier: Apache-2.0 OR MIT

//! Read-only access to DAOS POSIX containers through rust-daos's blocking DFS API.

use crate::daos_uri::DaosUri;
use crate::fork_guard::{ForkCell, ForkedObject, Guarded};
use crate::object_error::{attach_object_error, ObjectError, ObjectErrorKind};
use crate::object_store::{
    unsupported_operation, CompressionConfig, HeadMetadata, ObjectMetadata, ObjectProperties,
    ObjectStore, ObjectWriter,
};
use anyhow::{Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use daos::{ConnectOptions, Dfs, Metadata, ReadDir};
use futures::{Stream, TryStreamExt};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;

// Shared by all store instances in this process. Keep the permit with a running native call
// even if the future waiting on it is cancelled.
static IO_SLOTS: ForkCell<Semaphore> = ForkCell::new();
const MAX_BLOCKING_CALLS: usize = 32;
const LIST_PAGE_SIZE: usize = 64;

async fn blocking<T: Send + 'static>(
    job: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let permit = IO_SLOTS
        .get_or_init(|| Semaphore::new(MAX_BLOCKING_CALLS))
        .acquire()
        .await?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        job()
    })
    .await
    .context("DAOS blocking task failed")?
}

fn dfs_error(err: daos::Error) -> anyhow::Error {
    use std::io::ErrorKind;
    let kind = match &err {
        daos::Error::ShortRead { wanted, got, .. } => ObjectErrorKind::LengthMismatch {
            expected: *wanted as u64,
            actual: Some(*got as u64),
        },
        _ => match err.kind() {
            ErrorKind::NotFound | ErrorKind::NotADirectory => ObjectErrorKind::NotFound,
            ErrorKind::PermissionDenied => ObjectErrorKind::Forbidden,
            ErrorKind::Unsupported => ObjectErrorKind::Unsupported,
            ErrorKind::WouldBlock | ErrorKind::ResourceBusy => ObjectErrorKind::Throttled,
            ErrorKind::TimedOut
            | ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionReset
            | ErrorKind::HostUnreachable
            | ErrorKind::NetworkUnreachable => ObjectErrorKind::Transport,
            _ => ObjectErrorKind::Other,
        },
    };
    let message = match &err {
        daos::Error::NotInitialized => {
            "DAOS is not initialized; initialize it before starting worker threads"
        }
        daos::Error::Forked { .. } => {
            "DAOS was initialized in the parent; start this worker with spawn"
        }
        daos::Error::LibraryNotFound { .. } => "DAOS client library libdfs could not be loaded",
        daos::Error::MissingSymbol { .. } => "the DAOS client library lacks a required symbol",
        _ => "DFS operation failed",
    };
    attach_object_error(err.into(), kind, "daos", message)
}

fn fork_error(err: ForkedObject) -> anyhow::Error {
    attach_object_error(
        err.into(),
        ObjectErrorKind::Other,
        "daos",
        "this DAOS store belongs to the parent process; create the worker with spawn",
    )
}

fn file_metadata(md: Metadata) -> Result<Metadata> {
    if md.is_file() {
        Ok(md)
    } else {
        Err(ObjectError::new(ObjectErrorKind::Other, "daos", "path is not a regular file").into())
    }
}

/// Retain the most recently used mount for sequential reads. Cloned stores share this entry.
/// Requests for other pools/containers select their own mount, even within the same batch.
#[derive(Clone)]
pub struct DaosObjectStore {
    mount: Arc<Guarded<Mutex<Option<Dfs>>>>,
    #[cfg(test)]
    mock: Option<Arc<daos::mock::MemDfs>>,
}

impl Default for DaosObjectStore {
    fn default() -> Self {
        Self::new()
    }
}

impl DaosObjectStore {
    /// Construct without loading the DAOS client or contacting the cluster.
    pub fn new() -> Self {
        Self {
            mount: Arc::new(Guarded::new(Mutex::new(None))),
            #[cfg(test)]
            mock: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_mock(mock: Arc<daos::mock::MemDfs>) -> Self {
        Self {
            mock: Some(mock),
            ..Self::new()
        }
    }

    fn connect(&self, options: ConnectOptions) -> Result<Dfs> {
        let mut cached = self
            .mount
            .get()
            .map_err(fork_error)?
            .lock()
            .map_err(|_| anyhow::anyhow!("DAOS mount cache lock was poisoned"))?;
        if let Some(dfs) = cached.as_ref() {
            if dfs.pool() == options.pool && dfs.container() == options.container {
                return Ok(dfs.clone());
            }
        }
        #[cfg(test)]
        let mount = match &self.mock {
            Some(backend) => Dfs::connect_mock_with(backend.clone(), &options),
            None => Dfs::connect_with(&options),
        };
        #[cfg(not(test))]
        let mount = Dfs::connect_with(&options);
        // An absent pool or container is a connection error. head() only turns absence
        // into None once it has established a mount and queried the path.
        let dfs = mount.map_err(|err| {
            let missing = err.is_not_found();
            let source = dfs_error(err);
            if missing {
                attach_object_error(
                    source,
                    ObjectErrorKind::Other,
                    "daos",
                    "pool or container not found",
                )
            } else {
                source
            }
        })?;
        *cached = Some(dfs.clone());
        Ok(dfs)
    }

    async fn with_path<T: Send + 'static>(
        &self,
        uri: &str,
        require_file: bool,
        operation: impl FnOnce(Dfs, String) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.mount.get().map_err(fork_error)?;
        let uri = DaosUri::parse(uri)?;
        if require_file {
            uri.require_file().map_err(|e| {
                attach_object_error(
                    e,
                    ObjectErrorKind::Other,
                    "daos",
                    "URI names no regular file",
                )
            })?;
        }
        let options = ConnectOptions::new(uri.pool, uri.container).read_only(true);
        let path = uri.path.to_owned();
        let store = self.clone();
        blocking(move || operation(store.connect(options)?, path)).await
    }
}

// The native read fills the final allocation directly. Converting the Vec into Bytes transfers
// ownership of that allocation without copying any payload, including for a short range at EOF.
fn read_bytes(
    offset: u64,
    len: u64,
    mut read: impl FnMut(&mut [u8], u64) -> daos::Result<usize>,
) -> Result<Bytes> {
    let len = usize::try_from(len).context("DAOS range exceeds the address space")?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(len)
        .context("allocating DAOS read buffer")?;
    bytes.resize(len, 0);
    let mut filled = 0;
    while filled < len {
        // The caller clipped len to file_size - offset, so the position fits u64.
        let count = read(&mut bytes[filled..], offset + filled as u64).map_err(dfs_error)?;
        if count == 0 {
            return Err(ObjectError::new(
                ObjectErrorKind::LengthMismatch {
                    expected: len as u64,
                    actual: Some(filled as u64),
                },
                "daos",
                "file ended before the requested bytes were received",
            )
            .into());
        }
        filled += count;
    }
    Ok(Bytes::from(bytes))
}

struct Listing {
    dfs: Dfs,
    dirs: Vec<ReadDir>,
    recursive: bool,
    base: String,
}

impl Listing {
    // Bound both output and work in each blocking call. The consumer holds no semaphore
    // permit between pages, so a paused listing cannot starve readers or other listings.
    fn next_page(&mut self) -> Result<Vec<String>> {
        let mut uris = Vec::new();
        for _ in 0..LIST_PAGE_SIZE {
            let Some(dir) = self.dirs.last_mut() else {
                break;
            };
            let Some(entry) = dir.next() else {
                self.dirs.pop();
                continue;
            };
            let entry = entry.map_err(dfs_error)?;
            anyhow::ensure!(
                entry.file_name().to_str().is_some(),
                "DAOS entry name is not UTF-8"
            );
            let path = entry.path();
            let Some(md) = self.dfs.try_metadata(&path).map_err(dfs_error)? else {
                continue;
            };
            if md.is_file() {
                uris.push(format!("{}{path}", self.base));
            } else if md.is_dir() {
                if self.recursive {
                    self.dirs.push(self.dfs.read_dir(&path).map_err(dfs_error)?);
                } else {
                    uris.push(format!("{}{path}/", self.base));
                }
            }
        }
        Ok(uris)
    }
}

#[async_trait]
impl ObjectStore for DaosObjectStore {
    async fn get(&self, uri: &str) -> Result<Bytes> {
        self.get_range(uri, 0, None).await
    }

    async fn get_range(&self, uri: &str, offset: u64, length: Option<u64>) -> Result<Bytes> {
        self.with_path(uri, true, move |dfs, path| {
            let file = dfs.open(&path).map_err(dfs_error)?;
            let available = file.size().map_err(dfs_error)?.saturating_sub(offset);
            let len = length.unwrap_or(available).min(available);
            let bytes = read_bytes(offset, len, |dst, pos| file.read_at(dst, pos))?;
            file.close().map_err(dfs_error)?;
            Ok(bytes)
        })
        .await
    }

    async fn stat(&self, uri: &str) -> Result<ObjectMetadata> {
        self.with_path(uri, true, |dfs, path| {
            let md = file_metadata(dfs.metadata(&path).map_err(dfs_error)?)?;
            let modified: chrono::DateTime<chrono::Utc> = md.modified().into();
            Ok(ObjectMetadata {
                size: md.len(),
                last_modified: Some(modified.to_rfc3339()),
                e_tag: None,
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

    async fn head(&self, uri: &str) -> Result<Option<HeadMetadata>> {
        self.with_path(uri, true, |dfs, path| {
            dfs.try_metadata(&path)
                .map_err(dfs_error)?
                .map(|md| {
                    Ok(HeadMetadata {
                        size: file_metadata(md)?.len(),
                        etag: None,
                        version_id: None,
                    })
                })
                .transpose()
        })
        .await
    }

    async fn exists(&self, uri: &str) -> Result<bool> {
        Ok(self.head(uri).await?.is_some())
    }

    async fn list(&self, uri: &str, recursive: bool) -> Result<Vec<String>> {
        let mut uris: Vec<_> = self.list_stream(uri, recursive).try_collect().await?;
        uris.sort_unstable();
        Ok(uris)
    }

    fn list_stream<'a>(
        &'a self,
        uri: &'a str,
        recursive: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<String>> + Send + 'a>> {
        Box::pin(async_stream::try_stream! {
            let (mut listing, file) = self.with_path(uri, false, move |dfs, path| {
                let base = format!("daos://{}/{}", dfs.pool(), dfs.container());
                let mut dirs = Vec::new();
                let mut file = None;
                if let Some(md) = dfs.try_metadata(&path).map_err(dfs_error)? {
                    if md.is_dir() {
                        dirs.push(dfs.read_dir(&path).map_err(dfs_error)?);
                    } else if md.is_file() && !path.ends_with('/') {
                        file = Some(format!("{base}{path}"));
                    }
                }
                Ok((Listing { dfs, dirs, recursive, base }, file))
            }).await?;
            if let Some(uri) = file { yield uri; }
            while !listing.dirs.is_empty() {
                let (next, page) = blocking(move || {
                    let page = listing.next_page()?;
                    Ok((listing, page))
                }).await?;
                listing = next;
                for uri in page { yield uri; }
            }
        })
    }

    async fn put(&self, uri: &str, _: Bytes) -> Result<()> {
        Err(unsupported_operation(uri, "put"))
    }
    async fn put_multipart(&self, uri: &str, _: Bytes, _: Option<usize>) -> Result<()> {
        Err(unsupported_operation(uri, "put_multipart"))
    }
    async fn get_writer(&self, uri: &str) -> Result<Box<dyn ObjectWriter>> {
        Err(unsupported_operation(uri, "get_writer"))
    }
    async fn get_writer_with_compression(
        &self,
        uri: &str,
        _: CompressionConfig,
    ) -> Result<Box<dyn ObjectWriter>> {
        Err(unsupported_operation(uri, "get_writer_with_compression"))
    }
    async fn delete(&self, uri: &str) -> Result<()> {
        Err(unsupported_operation(uri, "delete"))
    }
    async fn delete_batch(&self, _: &[String]) -> Result<()> {
        Err(unsupported_operation("daos://", "delete_batch"))
    }
    async fn delete_prefix(&self, uri: &str) -> Result<()> {
        Err(unsupported_operation(uri, "delete_prefix"))
    }
    async fn create_container(&self, _: &str) -> Result<()> {
        Err(unsupported_operation("daos://", "create_container"))
    }
    async fn delete_container(&self, _: &str) -> Result<()> {
        Err(unsupported_operation("daos://", "delete_container"))
    }
    async fn copy(&self, _: &str, dst: &str) -> Result<()> {
        Err(unsupported_operation(dst, "copy"))
    }
    async fn rename(&self, src: &str, _: &str) -> Result<()> {
        Err(unsupported_operation(src, "rename"))
    }
    async fn mkdir(&self, uri: &str) -> Result<()> {
        Err(unsupported_operation(uri, "mkdir"))
    }
    async fn rmdir(&self, uri: &str, _: bool) -> Result<()> {
        Err(unsupported_operation(uri, "rmdir"))
    }
    async fn update_metadata(&self, uri: &str, _: &HashMap<String, String>) -> Result<()> {
        Err(unsupported_operation(uri, "update_metadata"))
    }
    async fn update_properties(&self, uri: &str, _: &ObjectProperties) -> Result<()> {
        Err(unsupported_operation(uri, "update_properties"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object_error::object_error;
    use daos::mock::MemDfs;
    use futures::StreamExt;

    fn fixture() -> (Arc<MemDfs>, Dfs, DaosObjectStore) {
        let mem = Arc::new(MemDfs::new());
        let dfs =
            Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("Pool", "Data")).unwrap();
        let store = DaosObjectStore::with_mock(mem.clone());
        (mem, dfs, store)
    }

    #[test]
    fn native_read_buffer_becomes_returned_bytes() {
        let mut read_ptr = std::ptr::null();
        let bytes = read_bytes(100, 4096, |dst, pos| {
            if pos == 100 {
                read_ptr = dst.as_ptr();
            }
            assert_eq!(pos, 100 + (4096 - dst.len()) as u64);
            let count = 511.min(dst.len());
            dst[..count].fill(42);
            Ok(count)
        })
        .unwrap();
        assert_eq!(read_ptr, bytes.as_ptr());
        assert_eq!(bytes[4095], 42);
    }

    #[test]
    fn premature_eof_reports_the_bytes_received() {
        let err = read_bytes(10, 20, |_, pos| Ok(if pos == 10 { 3 } else { 0 })).unwrap_err();
        assert_eq!(
            object_error(&err).unwrap().kind,
            ObjectErrorKind::LengthMismatch {
                expected: 20,
                actual: Some(3),
            }
        );
    }

    #[tokio::test]
    async fn reads_clamp_at_eof_and_preserve_metadata() {
        let (mem, dfs, store) = fixture();
        dfs.write("/train/shard", b"abcdef").unwrap();
        dfs.write("/empty", b"").unwrap();
        let uri = "daos://Pool/Data/train/shard";
        assert_eq!(store.get(uri).await.unwrap().as_ref(), b"abcdef");
        assert_eq!(
            store.get_range(uri, 1, Some(2)).await.unwrap().as_ref(),
            b"bc"
        );
        assert_eq!(
            store
                .get_range(uri, 3, Some(u64::MAX))
                .await
                .unwrap()
                .as_ref(),
            b"def"
        );
        assert_eq!(store.get_range(uri, 4, None).await.unwrap().as_ref(), b"ef");
        let before = mem.calls("dfs_read");
        assert!(store
            .get_range(uri, u64::MAX, None)
            .await
            .unwrap()
            .is_empty());
        assert!(store.get_range(uri, 0, Some(0)).await.unwrap().is_empty());
        assert!(store
            .get("daos://Pool/Data/empty")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(mem.calls("dfs_read"), before);
        assert!(store.get("daos://Pool/Data/").await.is_err());
        assert_eq!(store.stat(uri).await.unwrap().size, 6);
        assert_eq!(
            store.head(uri).await.unwrap().unwrap(),
            HeadMetadata {
                size: 6,
                etag: None,
                version_id: None
            }
        );
    }

    #[tokio::test]
    async fn one_store_reuses_read_only_mounts_and_switches_containers() {
        let (mem, _, store) = fixture();
        for (pool, container) in [("Pool", "Data"), ("Pool", "Other"), ("Other", "Data")] {
            let uri = format!("daos://{pool}/{container}/absent");
            assert!(store.head(&uri).await.unwrap().is_none());
            let opens = mem.calls("daos_cont_open");
            assert!(store.head(&uri).await.unwrap().is_none());
            assert_eq!(mem.calls("daos_cont_open"), opens);
            let cached = store.mount.get().unwrap().lock().unwrap();
            let mount = cached.as_ref().unwrap();
            assert!(mount.is_read_only());
            assert_eq!((mount.pool(), mount.container()), (pool, container));
        }
    }

    #[tokio::test]
    async fn head_preserves_connection_and_permission_errors() {
        let (mem, dfs, store) = fixture();
        dfs.write("/present", b"x").unwrap();
        assert!(store
            .head("daos://Pool/Data/absent")
            .await
            .unwrap()
            .is_none());
        let err = store.get("daos://Pool/Data/absent").await.unwrap_err();
        assert_eq!(object_error(&err).unwrap().kind, ObjectErrorKind::NotFound);
        assert!(err.downcast_ref::<daos::Error>().is_some());
        for uri in ["daos://Pool/missing/present", "daos://missing/Data/present"] {
            let err = store.head(uri).await.unwrap_err();
            assert_eq!(object_error(&err).unwrap().kind, ObjectErrorKind::Other);
            assert!(err.downcast_ref::<daos::Error>().unwrap().is_not_found());
        }
        mem.fail_next("dfs_stat", libc::EPERM);
        let err = store.exists("daos://Pool/Data/present").await.unwrap_err();
        assert_eq!(object_error(&err).unwrap().kind, ObjectErrorKind::Forbidden);
        assert_eq!(
            err.downcast_ref::<daos::Error>().unwrap().raw_os_error(),
            Some(libc::EPERM)
        );
    }

    #[tokio::test]
    async fn listing_returns_roundtrippable_sorted_file_and_directory_uris() {
        let (_, dfs, store) = fixture();
        for name in ["/train/샘플 #?%.bin", "/train/sub/file"] {
            dfs.write(name, b"x").unwrap();
        }
        let dir = "daos://Pool/Data/train/";
        let file = "daos://Pool/Data/train/샘플 #?%.bin";
        assert_eq!(
            store.list(dir, false).await.unwrap(),
            ["daos://Pool/Data/train/sub/", file]
        );
        assert_eq!(
            store.list(dir, true).await.unwrap(),
            ["daos://Pool/Data/train/sub/file", file]
        );
        assert_eq!(store.list(file, true).await.unwrap(), [file]);
        assert_eq!(store.get(file).await.unwrap().as_ref(), b"x");
        assert!(store
            .list("daos://Pool/Data/absent", true)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn dropping_listing_stops_metadata_requests() {
        let (mem, dfs, store) = fixture();
        for i in 0..LIST_PAGE_SIZE * 3 {
            dfs.write(&format!("/files/{i}"), b"x").unwrap();
        }
        let before = mem.calls("dfs_stat");
        let mut stream = store.list_stream("daos://Pool/Data/files", true);
        stream.next().await.unwrap().unwrap();
        drop(stream);
        let calls = mem.calls("dfs_stat") - before;
        assert!(
            (1..=(1 + LIST_PAGE_SIZE as u64)).contains(&calls),
            "stat calls: {calls}"
        );
    }

    #[tokio::test]
    async fn mutations_fail_before_mounting_or_reading() {
        let (mem, _, store) = fixture();
        let before = mem.calls("dfs_mount");
        let src = "daos://Pool/Data/src";
        let dst = "daos://Pool/Data/dst";
        for err in [
            store.put(dst, Bytes::from_static(b"x")).await.unwrap_err(),
            store.delete_batch(&[src.to_owned()]).await.unwrap_err(),
            store.copy(src, dst).await.unwrap_err(),
            store.rename(src, dst).await.unwrap_err(),
        ] {
            assert_eq!(
                object_error(&err).unwrap().kind,
                ObjectErrorKind::Unsupported
            );
            assert_eq!(object_error(&err).unwrap().provider, "daos");
        }
        assert_eq!(mem.calls("dfs_mount"), before);
    }
}
