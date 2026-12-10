// SPDX-License-Identifier: Apache-2.0 OR MIT

//! Access to existing DAOS POSIX containers through rust-daos's blocking DFS API.

use crate::daos_uri::{is_staging_name, DaosUri};
use crate::daos_writer::DaosWriter;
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

pub(crate) async fn io_permit() -> Result<tokio::sync::SemaphorePermit<'static>> {
    Ok(IO_SLOTS
        .get_or_init(|| Semaphore::new(MAX_BLOCKING_CALLS))
        .acquire()
        .await?)
}

async fn blocking<T: Send + 'static>(
    job: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let permit = io_permit().await?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        job()
    })
    .await
    .context("DAOS blocking task failed")?
}

pub(crate) fn dfs_error(err: daos::Error) -> anyhow::Error {
    use std::io::ErrorKind;
    let kind = match &err {
        daos::Error::ShortRead { wanted, got, .. } => ObjectErrorKind::LengthMismatch {
            expected: *wanted as u64,
            actual: Some(*got as u64),
        },
        _ => match err.kind() {
            ErrorKind::NotFound | ErrorKind::NotADirectory => ObjectErrorKind::NotFound,
            ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem => {
                ObjectErrorKind::Forbidden
            }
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

// An absent entry in an already-mounted container is a successful removal.
// Keep mount errors (including a missing container) outside this conversion.
fn removal_result(result: daos::Result<()>) -> Result<()> {
    match result {
        // For an exact file delete, a non-directory ancestor also means the
        // named file cannot exist (the same rule as Dfs::try_metadata).
        Err(err) if matches!(err.raw_os_error(), Some(libc::ENOENT | libc::ENOTDIR)) => Ok(()),
        Err(err) if err.raw_os_error() == Some(libc::EISDIR) => {
            let error =
                anyhow::Error::new(std::io::Error::from_raw_os_error(libc::EISDIR)).context(err);
            Err(attach_object_error(
                error,
                ObjectErrorKind::Other,
                "daos",
                "exact delete requires a file",
            ))
        }
        result => result.map_err(dfs_error),
    }
}

#[derive(Default)]
struct Mounts {
    read: Option<Dfs>,
    write: Option<Dfs>,
}

/// Retain one mount per access mode. A reader needs only read permissions, including after
/// another caller has used this store to write to a different container.
#[derive(Clone)]
pub struct DaosObjectStore {
    mount: Arc<Guarded<Mutex<Mounts>>>,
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
            mount: Arc::new(Guarded::new(Mutex::new(Mounts::default()))),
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
        let mut mounts = self
            .mount
            .get()
            .map_err(fork_error)?
            .lock()
            .map_err(|_| anyhow::anyhow!("DAOS mount cache lock was poisoned"))?;
        let cached = if options.read_only {
            &mut mounts.read
        } else {
            &mut mounts.write
        };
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
        self.with_access(uri, require_file, true, operation).await
    }

    async fn with_path_mut<T: Send + 'static>(
        &self,
        uri: &str,
        require_file: bool,
        operation: impl FnOnce(Dfs, String) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.with_access(uri, require_file, false, operation).await
    }

    async fn with_access<T: Send + 'static>(
        &self,
        uri: &str,
        require_file: bool,
        read_only: bool,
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
        // A directory may move while this store lives. Re-resolve its path for each
        // operation instead of reusing a handle to the directory at its old location.
        let options = ConnectOptions::new(uri.pool, uri.container)
            .read_only(read_only)
            .balanced(true)
            .dir_cache_capacity(0);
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

// Reads and writes share one scratch buffer regardless of the size of the source file.
fn copy_bytes(
    size: u64,
    mut read: impl FnMut(&mut [u8], u64) -> Result<usize>,
    mut write: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    let mut buffer = vec![0; size.min(1024 * 1024) as usize];
    let mut offset = 0;
    while offset < size {
        let len = (size - offset).min(buffer.len() as u64) as usize;
        let n = read(&mut buffer[..len], offset)?;
        if n == 0 {
            return Err(ObjectError::new(
                ObjectErrorKind::LengthMismatch {
                    expected: size,
                    actual: Some(offset),
                },
                "daos",
                "source file ended during copy",
            )
            .into());
        }
        write(&buffer[..n])?;
        offset += n as u64;
    }
    Ok(())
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
            let name = entry
                .file_name()
                .to_str()
                .context("DAOS entry name is not UTF-8")?;
            if is_staging_name(name) {
                continue;
            }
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

    async fn put(&self, uri: &str, data: Bytes) -> Result<()> {
        self.put_multipart(uri, data, None).await
    }
    async fn put_multipart(&self, uri: &str, data: Bytes, part_size: Option<usize>) -> Result<()> {
        let writer = self
            .with_path_mut(uri, true, move |dfs, path| {
                crate::daos_writer::stage(dfs, path, data, part_size)
            })
            .await?;
        // A dropped future during staging can only discard the unpublished writer.
        Box::new(writer).finalize().await
    }
    async fn get_writer(&self, uri: &str) -> Result<Box<dyn ObjectWriter>> {
        self.get_writer_with_compression(uri, CompressionConfig::None)
            .await
    }
    async fn get_writer_with_compression(
        &self,
        uri: &str,
        compression: CompressionConfig,
    ) -> Result<Box<dyn ObjectWriter>> {
        let writer = self
            .with_path_mut(uri, true, move |dfs, path| {
                DaosWriter::create(dfs, path, compression)
            })
            .await?;
        Ok(Box::new(writer))
    }
    async fn delete(&self, uri: &str) -> Result<()> {
        self.with_path_mut(uri, true, |dfs, path| {
            removal_result(dfs.remove_file(&path))
        })
        .await
    }

    async fn delete_batch(&self, uris: &[String]) -> Result<()> {
        use crate::delete_batch_plan::{aggregate_failures, group_uris_by_bucket, GroupFailure};

        let groups = group_uris_by_bucket(uris, |uri| {
            let parsed = DaosUri::parse(uri)?;
            parsed.require_file()?;
            Ok((
                format!("daos://{}/{}", parsed.pool, parsed.container),
                parsed.path.to_owned(),
            ))
        })?;
        let mut failures = Vec::new();
        for group in groups {
            let mut failed_group = None;
            for uri in group.uris {
                if let Err(error) = self.delete(&uri).await {
                    failed_group
                        .get_or_insert_with(|| GroupFailure {
                            target: group.target.clone(),
                            uris: Vec::new(),
                            error,
                        })
                        .uris
                        .push(uri);
                }
            }
            failures.extend(failed_group);
        }
        aggregate_failures(uris.len(), failures)
    }

    fn list_objects_with_prefix<'a>(
        &'a self,
        uri: &'a str,
    ) -> Pin<Box<dyn Stream<Item = Result<String>> + Send + 'a>> {
        Box::pin(async_stream::try_stream! {
            if !uri.ends_with('/') {
                Err(anyhow::anyhow!("recursive listing of '{uri}' requires a trailing '/'"))?;
            }
            let mut dirs = vec![uri.to_owned()];
            while let Some(dir) = dirs.pop() {
                // Deletion can start as soon as we yield a URI. Finish this directory's DFS
                // cursor first so removing earlier entries cannot invalidate its next page.
                // A DFS stat identifies a symlink itself, so list() never recurses through it.
                for child in self.list(&dir, false).await? {
                    if child.ends_with('/') {
                        dirs.push(child);
                    } else {
                        yield child;
                    }
                }
            }
        })
    }

    async fn delete_prefix(&self, uri: &str) -> Result<()> {
        let mut prefix = uri.to_owned();
        if !prefix.ends_with('/') {
            prefix.push('/');
        }
        let mut files = self.list_objects_with_prefix(&prefix);
        while let Some(file) = files.try_next().await? {
            self.delete(&file).await?;
        }
        Ok(())
    }
    async fn create_container(&self, _: &str) -> Result<()> {
        Err(unsupported_operation("daos://", "create_container"))
    }
    async fn delete_container(&self, _: &str) -> Result<()> {
        Err(unsupported_operation("daos://", "delete_container"))
    }
    fn has_native_copy(&self) -> bool {
        true
    }

    async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        DaosUri::parse(dst)?.require_file()?;
        let source = self
            .with_path(src, true, |dfs, path| dfs.open(&path).map_err(dfs_error))
            .await?;
        let writer = self
            .with_path_mut(dst, true, move |dfs, path| {
                let size = source.size().map_err(dfs_error)?;
                let mut writer = DaosWriter::create(dfs, path, CompressionConfig::None)?;
                copy_bytes(
                    size,
                    |buf, pos| source.read_at(buf, pos).map_err(dfs_error),
                    |buf| writer.write_slice(buf),
                )?;
                source.close().map_err(dfs_error)?;
                Ok(writer)
            })
            .await?;
        Box::new(writer).finalize().await
    }

    fn has_native_rename(&self) -> bool {
        true
    }

    async fn rename(&self, src: &str, dst: &str) -> Result<()> {
        let from = DaosUri::parse(src)?;
        let to = DaosUri::parse(dst)?;
        to.require_file()?;
        anyhow::ensure!(
            (from.pool, from.container) == (to.pool, to.container),
            "DAOS rename requires both URIs to name the same pool and container"
        );
        let dst_path = to.path.to_owned();
        self.with_path_mut(src, true, move |dfs, path| {
            dfs.rename(&path, &dst_path).map_err(dfs_error)
        })
        .await
    }
    async fn mkdir(&self, uri: &str) -> Result<()> {
        self.with_path_mut(uri, false, |dfs, path| {
            dfs.create_dir_all(&path).map_err(dfs_error)
        })
        .await
    }

    async fn rmdir(&self, uri: &str, recursive: bool) -> Result<()> {
        self.with_path_mut(uri, false, move |dfs, path| {
            anyhow::ensure!(path != "/", "cannot remove the DAOS container root");
            let result = if recursive {
                dfs.remove_dir_all(&path)
            } else {
                dfs.remove_dir(&path)
            };
            match result {
                Err(err) if err.raw_os_error() == Some(libc::ENOTDIR) => Err(attach_object_error(
                    err.into(),
                    ObjectErrorKind::Other,
                    "daos",
                    "rmdir target is not a directory",
                )),
                result => removal_result(result),
            }
        })
        .await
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
        let dfs = Dfs::connect_mock_with(
            mem.clone(),
            &ConnectOptions::new("Pool", "Data").balanced(true),
        )
        .unwrap();
        let store = DaosObjectStore::with_mock(mem.clone());
        (mem, dfs, store)
    }

    #[tokio::test]
    async fn delete_batch_validates_all_names_and_retains_per_container_failures() {
        let (mem, dfs, store) = fixture();
        let keep = "daos://Pool/Data/keep";
        dfs.write("/keep", b"a").unwrap();
        let invalid = [
            keep.to_owned(),
            "daos://Pool/Data/".into(),
            "file:///x".into(),
        ];
        let err = store.delete_batch(&invalid).await.unwrap_err().to_string();
        assert!(err.contains("daos://Pool/Data/") && err.contains("file:///x"));
        assert_eq!(mem.calls("dfs_remove"), 0);
        assert!(dfs.exists("/keep").unwrap());
        store.delete("daos://Pool/Data/keep/absent").await.unwrap();

        let missing = "daos://Pool/missing/file";
        let err = store
            .delete_batch(&[missing.into(), keep.into()])
            .await
            .unwrap_err();
        assert!(err.to_string().contains(missing));
        assert!(err.downcast_ref::<daos::Error>().unwrap().is_not_found());
        assert!(!crate::delete_contract::is_not_found(&err));
        assert!(!dfs.exists("/keep").unwrap());
        store.delete(keep).await.unwrap();
        mem.fail_next("dfs_remove", libc::EACCES);
        dfs.write("/keep", b"a").unwrap();
        let err = store.delete(keep).await.unwrap_err();
        assert_eq!(object_error(&err).unwrap().kind, ObjectErrorKind::Forbidden);
        assert!(dfs.exists("/keep").unwrap());
    }

    #[tokio::test]
    async fn directory_deletion_respects_type_root_and_recursive_flag() {
        let (_, dfs, store) = fixture();
        let dir = "daos://Pool/Data/a/b/";
        store.mkdir(dir).await.unwrap();
        store.mkdir(dir).await.unwrap();
        dfs.write("/a/b/data", b"x").unwrap();
        let err = store.delete("daos://Pool/Data/a/b").await.unwrap_err();
        assert_eq!(
            err.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::IsADirectory
        );
        assert!(store.rmdir(dir, false).await.is_err());
        assert!(store
            .rmdir("daos://Pool/Data/a/b/data", true)
            .await
            .is_err());
        assert!(store.rmdir("daos://Pool/Data/", true).await.is_err());
        assert!(dfs.exists("/a/b/data").unwrap());
        store.rmdir(dir, true).await.unwrap();
        store.rmdir(dir, false).await.unwrap();
        store.rmdir("daos://Pool/Data/a", false).await.unwrap();
        assert!(!dfs.exists("/a").unwrap());
    }

    #[tokio::test]
    async fn deleting_a_prefix_retains_siblings_and_covers_multiple_dfs_pages() {
        let (_, dfs, store) = fixture();
        for i in 0..1030 {
            dfs.write(&format!("/train/{i:04}"), b"").unwrap();
        }
        dfs.write("/train/nested/file", b"x").unwrap();
        dfs.write("/train.bak", b"x").unwrap();
        let in_progress = "/train/.s3dlio-stage-0123456789abcdef0123456789abcdef";
        dfs.write(in_progress, b"unfinished").unwrap();
        store.delete_prefix("daos://Pool/Data/train").await.unwrap();
        assert!(store
            .list("daos://Pool/Data/train/", true)
            .await
            .unwrap()
            .is_empty());
        assert!(dfs.exists("/train.bak").unwrap());
        store.delete_prefix("daos://Pool/Data/").await.unwrap();
        assert!(!dfs.exists("/train.bak").unwrap());
        assert!(dfs.exists(in_progress).unwrap());
        assert!(dfs.metadata("/").unwrap().is_dir());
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
            let mount = cached.read.as_ref().unwrap();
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

    #[test]
    fn copy_reuses_the_same_allocation_for_reads_and_writes() {
        use std::cell::Cell;
        let ptr = Cell::new(std::ptr::null());
        let mut written = 0;
        let size = 2 * 1024 * 1024 + 17;
        copy_bytes(
            size,
            |buf, pos| {
                if pos == 0 {
                    ptr.set(buf.as_ptr());
                }
                assert_eq!(ptr.get(), buf.as_ptr());
                Ok(buf.len().min(8191))
            },
            |buf| {
                assert_eq!(buf.as_ptr(), ptr.get());
                written += buf.len();
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(written as u64, size);
        let err = copy_bytes(1, |_, _| Ok(0), |_| unreachable!()).unwrap_err();
        assert_eq!(
            object_error(&err).unwrap().kind,
            ObjectErrorKind::LengthMismatch {
                expected: 1,
                actual: Some(0)
            }
        );
    }

    #[tokio::test]
    async fn staged_writes_are_private_and_mounts_retain_their_access_mode() {
        let (mem, dfs, store) = fixture();
        let uri = "daos://Pool/Data/checkpoint";
        dfs.write("/checkpoint", b"old").unwrap();
        assert_eq!(store.get(uri).await.unwrap(), "old");
        let mut writer = store.get_writer(uri).await.unwrap();
        writer.write_chunk(b"partial").await.unwrap();
        let opens = mem.calls("daos_cont_open");
        assert_eq!(store.get(uri).await.unwrap(), "old");
        assert_eq!(store.list("daos://Pool/Data/", true).await.unwrap(), [uri]);
        writer.cancel().await.unwrap();
        assert_eq!(store.get(uri).await.unwrap(), "old");
        assert_eq!(dfs.read_dir("/").unwrap().count(), 1);
        assert_eq!(opens, mem.calls("daos_cont_open"));
        let mounts = store.mount.get().unwrap().lock().unwrap();
        assert!(mounts.read.as_ref().unwrap().is_read_only());
        assert!(!mounts.write.as_ref().unwrap().is_read_only());
    }

    #[tokio::test]
    async fn put_copy_and_replace_use_the_open_mount_and_recover_after_move_failure() {
        let (mem, dfs, store) = fixture();
        let root = "daos://Pool/Data/";
        let src = format!("{root}dir/shard");
        let dst = format!("{root}another/copy");
        store
            .put(&src, Bytes::from_static(b"original"))
            .await
            .unwrap();
        store.copy(&src, &dst).await.unwrap();
        let opens = (
            mem.calls("daos_pool_connect2"),
            mem.calls("daos_cont_open"),
            mem.calls("dfs_mount"),
        );
        let moves = mem.calls("dfs_move");
        mem.fail_next("dfs_move", libc::EIO);
        assert!(store
            .put(&dst, Bytes::from_static(b"incomplete"))
            .await
            .is_err());
        assert_eq!(store.get(&dst).await.unwrap(), "original");
        assert_eq!(dfs.read_dir("/another").unwrap().count(), 1);
        store
            .put_multipart(&src, Bytes::from_static(b"replacement"), Some(3))
            .await
            .unwrap();
        store.rename(&src, &dst).await.unwrap();
        assert_eq!(store.get(&dst).await.unwrap(), "replacement");
        assert!(!store.exists(&src).await.unwrap());
        store.put(&dst, Bytes::new()).await.unwrap();
        assert!(store.get(&dst).await.unwrap().is_empty());
        assert_eq!(mem.calls("dfs_move") - moves, 4);
        assert_eq!(
            opens,
            (
                mem.calls("daos_pool_connect2"),
                mem.calls("daos_cont_open"),
                mem.calls("dfs_mount")
            )
        );
    }

    #[tokio::test]
    async fn rejects_container_admin_and_cross_container_rename_before_mounting() {
        let (mem, _, store) = fixture();
        let before = mem.calls("dfs_mount");
        let src = "daos://Pool/Data/src";
        for err in [
            store.create_container("Pool/Data").await.unwrap_err(),
            store.delete_container("Pool/Data").await.unwrap_err(),
        ] {
            assert_eq!(
                object_error(&err).unwrap().kind,
                ObjectErrorKind::Unsupported
            );
        }
        assert!(store.rename(src, "daos://Pool/Other/dst").await.is_err());
        assert!(store.rename(src, "daos://Other/Data/dst").await.is_err());
        assert!(store.get_writer("daos://Pool/Data/").await.is_err());
        assert_eq!(mem.calls("dfs_mount"), before);
    }
}
