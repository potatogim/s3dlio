// SPDX-License-Identifier: Apache-2.0 OR MIT

//! Stage writes in the destination directory. Only a successful close followed
//! by a DFS rename publishes the object. Each writer owns its own staging path.

use crate::checksum::{crc32c_label, Crc32c};
use crate::daos_store::{dfs_error, io_permit};
use crate::daos_uri::STAGING_PREFIX;
use crate::fork_guard::Guarded;
use crate::object_store::{CompressionConfig, ObjectWriter};
use crate::runtime_support::blocking_io;
use anyhow::{bail, ensure, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use daos::{Dfs, File, OpenOptions};
use std::io::{self, Write};

/// Positional writes go straight from the caller's slice (or zstd's output)
/// into libdfs. One writer owns both the file and the next byte offset.
struct FileSink {
    file: File,
    pos: u64,
    #[cfg(test)]
    first_input_ptr: Option<usize>,
}

impl Write for FileSink {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let end = self
            .pos
            .checked_add(data.len() as u64)
            .ok_or_else(|| io::Error::other("DAOS file size overflow"))?;
        #[cfg(test)]
        self.first_input_ptr.get_or_insert(data.as_ptr() as usize);
        self.file
            .write_all_at(data, self.pos)
            .map_err(|e| io::Error::new(e.kind(), e))?;
        self.pos = end;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        // No userspace buffer. write_all_at is synchronous.
        Ok(())
    }
}

fn stream_error(error: io::Error) -> anyhow::Error {
    // Keep the original DFS error when it passes through zstd's io::Write
    // adapter, so callers can still recover the typed object error.
    match error.downcast::<daos::Error>() {
        Ok(e) => dfs_error(e),
        Err(e) => e.into(),
    }
}

enum Stream {
    Plain(FileSink),
    Encoding(zstd::Encoder<'static, FileSink>),
    Sealed(FileSink),
}

impl Stream {
    fn stored_len(&self) -> u64 {
        match self {
            Self::Plain(sink) | Self::Sealed(sink) => sink.pos,
            Self::Encoding(encoder) => encoder.get_ref().pos,
        }
    }
}

struct StagingPath {
    dfs: Dfs,
    temp: String,
    dest: String,
    remove_on_drop: bool,
}

impl StagingPath {
    fn create(dfs: Dfs, dest: String) -> Result<(Self, File)> {
        let (parent, _) = dest
            .rsplit_once('/')
            .context("expected an absolute DFS path")?;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true).create_parents(true);
        if let Some(existing) = dfs.try_metadata(&dest).map_err(dfs_error)? {
            ensure!(
                existing.is_file(),
                "DAOS write target must be a regular file"
            );
            // A replacement is a new inode. In particular, do not make a private
            // checkpoint readable to others by staging it with the default 0644.
            options.mode(existing.mode() & 0o777);
        }
        // Even across processes opening the same destination, create_new gives
        // this writer exclusive ownership of exactly the staging name it gets.
        for _ in 0..16 {
            let temp = format!("{parent}/{STAGING_PREFIX}{:032x}", rand::random::<u128>());
            match dfs.open_with(&temp, &options) {
                Ok(file) => {
                    return Ok((
                        Self {
                            dfs,
                            temp,
                            dest,
                            remove_on_drop: true,
                        },
                        file,
                    ))
                }
                Err(e) if e.is_already_exists() => continue,
                Err(e) => return Err(dfs_error(e)),
            }
        }
        bail!("unable to allocate a unique DAOS staging file")
    }

    fn unlink(&mut self) -> Result<()> {
        if self.remove_on_drop {
            match self.dfs.remove_file(&self.temp) {
                Ok(()) => (),
                Err(e) if e.is_not_found() => (),
                Err(e) => return Err(dfs_error(e)),
            }
            self.remove_on_drop = false;
        }
        Ok(())
    }

    fn publish(&mut self) -> Result<()> {
        self.dfs.rename(&self.temp, &self.dest).map_err(dfs_error)?;
        self.remove_on_drop = false;
        Ok(())
    }
}

impl Drop for StagingPath {
    fn drop(&mut self) {
        // Drop also works without an async runtime. Guarded<Active> skips
        // this entire destructor in fork children, which must not unlink the
        // parent's live staging file.
        if let Err(e) = self.unlink() {
            tracing::warn!("could not remove DAOS staging file: {e:#}");
        }
    }
}

struct Active {
    // Drop the encoder and file handle before trying to unlink the path.
    stream: Option<Stream>,
    path: StagingPath,
    raw_len: u64,
    hash: Crc32c,
    failed: bool,
}

impl Active {
    fn discard(&mut self) -> Result<()> {
        drop(self.stream.take());
        self.path.unlink()
    }

    fn write_chunk(&mut self, chunk: &[u8]) -> Result<()> {
        ensure!(
            !self.failed,
            "DAOS writer failed; cancel it and start a new write"
        );
        // Any partial write (including zstd output) must poison this writer:
        // a later finalize cannot publish the prefix that happened to succeed.
        self.failed = true;
        let end = self
            .raw_len
            .checked_add(chunk.len() as u64)
            .context("DAOS input size overflow")?;
        match self.stream.as_mut() {
            Some(Stream::Plain(sink)) => sink.write_all(chunk).map_err(stream_error)?,
            Some(Stream::Encoding(encoder)) => encoder.write_all(chunk).map_err(stream_error)?,
            _ => bail!("DAOS writer is sealed"),
        }
        self.hash.update(chunk);
        self.raw_len = end;
        self.failed = false;
        Ok(())
    }

    fn seal(&mut self) -> Result<()> {
        ensure!(
            !self.failed,
            "DAOS writer failed; the destination was not published"
        );
        if matches!(self.stream, Some(Stream::Encoding(_))) {
            self.failed = true;
            if let Some(Stream::Encoding(encoder)) = self.stream.take() {
                self.stream = Some(Stream::Sealed(encoder.finish().map_err(stream_error)?));
            }
            self.failed = false;
        }
        Ok(())
    }

    fn publish(&mut self) -> Result<()> {
        self.seal()?;
        let sink = match self.stream.take() {
            Some(Stream::Plain(sink) | Stream::Sealed(sink)) => sink,
            _ => bail!("DAOS writer has no file ready to publish"),
        };
        sink.file.close().map_err(dfs_error)?;
        self.path.publish()
    }
}

pub(crate) struct DaosWriter {
    active: Guarded<Active>,
    compression: CompressionConfig,
}

impl DaosWriter {
    /// Called on a blocking thread with a writable mount and a validated absolute path.
    pub(crate) fn create(dfs: Dfs, path: String, compression: CompressionConfig) -> Result<Self> {
        let (path, file) = StagingPath::create(dfs, compression.stored_name(&path))?;
        let sink = FileSink {
            file,
            pos: 0,
            #[cfg(test)]
            first_input_ptr: None,
        };
        let stream = match compression {
            CompressionConfig::None => Stream::Plain(sink),
            CompressionConfig::Zstd { level } => Stream::Encoding(zstd::Encoder::new(sink, level)?),
        };
        Ok(Self {
            active: Guarded::new(Active {
                stream: Some(stream),
                path,
                raw_len: 0,
                hash: Crc32c::new(),
                failed: false,
            }),
            compression,
        })
    }

    fn update(&mut self, operation: impl FnOnce(&mut Active) -> Result<()>) -> Result<()> {
        let active = self.active.get_mut()?;
        if let Err(error) = operation(active) {
            if let Err(cleanup) = active.discard() {
                return Err(
                    error.context(format!("could not remove failed staging file: {cleanup:#}"))
                );
            }
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn write_slice(&mut self, chunk: &[u8]) -> Result<()> {
        self.update(|active| active.write_chunk(chunk))
    }
}

/// Prepare a PUT or multipart PUT without publishing in a detached blocking
/// task. The owning future receives the writer and explicitly finalizes it.
pub(crate) fn stage(
    dfs: Dfs,
    path: String,
    data: Bytes,
    part_size: Option<usize>,
) -> Result<DaosWriter> {
    let size = part_size.unwrap_or(data.len().max(1));
    ensure!(size > 0, "DAOS part size must be positive");
    let mut writer = DaosWriter::create(dfs, path, CompressionConfig::None)?;
    for part in data.chunks(size) {
        writer.write_slice(part)?;
    }
    Ok(writer)
}

#[async_trait]
impl ObjectWriter for DaosWriter {
    async fn write_chunk(&mut self, chunk: &[u8]) -> Result<()> {
        // Match the file writer's zero-copy borrowed-buffer contract: hand off
        // the runtime core when possible; inline on a current-thread runtime.
        // The default write_owned_bytes borrows the owned Vec on this same
        // path. No native operation keeps the buffer after the call returns.
        let _permit = io_permit().await?;
        blocking_io(|| self.write_slice(chunk))
    }

    async fn finalize(mut self: Box<Self>) -> Result<()> {
        let _permit = io_permit().await?;
        blocking_io(|| self.active.get_mut()?.publish())
    }

    async fn cancel(mut self: Box<Self>) -> Result<()> {
        let _permit = io_permit().await?;
        blocking_io(|| self.active.get_mut()?.discard())
    }

    fn finish_compression(&mut self) -> Result<()> {
        blocking_io(|| self.update(Active::seal))
    }

    fn bytes_written(&self) -> u64 {
        self.active.get().map_or(0, |a| a.raw_len)
    }

    fn compressed_bytes(&self) -> u64 {
        self.active
            .get()
            .ok()
            .and_then(|a| a.stream.as_ref())
            .map_or(0, Stream::stored_len)
    }

    fn checksum(&self) -> Option<String> {
        self.active
            .get()
            .ok()
            .map(|a| crc32c_label(a.hash.finalize()))
    }

    fn compression(&self) -> CompressionConfig {
        self.compression
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use daos::mock::MemDfs;
    use std::sync::Arc;

    fn fixture() -> (Arc<MemDfs>, Dfs) {
        let mock = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock_with(
            mock.clone(),
            &daos::ConnectOptions::new("pool", "cont").balanced(true),
        )
        .unwrap();
        (mock, dfs)
    }

    fn staging_path(writer: &DaosWriter) -> &str {
        &writer.active.get().unwrap().path.temp
    }

    #[test]
    fn private_file_permissions_apply_to_the_replacement() {
        let (_, dfs) = fixture();
        let mut options = OpenOptions::new();
        options.write(true).create_new(true).mode(0o600);
        dfs.open_with("/private", &options)
            .unwrap()
            .close()
            .unwrap();
        let writer =
            DaosWriter::create(dfs.clone(), "/private".into(), CompressionConfig::None).unwrap();
        assert_eq!(
            dfs.metadata(staging_path(&writer)).unwrap().mode() & 0o777,
            0o600
        );
    }

    #[tokio::test]
    async fn daos_owned_and_borrowed_writes_stage_without_payload_copies() {
        let (_, dfs) = fixture();
        let dest = "/training/shard";
        dfs.write(dest, b"previous").unwrap();
        let mut writer =
            DaosWriter::create(dfs.clone(), dest.into(), CompressionConfig::None).unwrap();
        let data = b"123456".to_vec();
        let first = data.as_ptr() as usize;
        writer.write_owned_bytes(data).await.unwrap();
        writer.write_chunk(b"789").await.unwrap();
        let active = writer.active.get().unwrap();
        let Some(Stream::Plain(sink)) = &active.stream else {
            panic!("expected plain stream")
        };
        assert_eq!(sink.first_input_ptr, Some(first));
        assert_eq!(writer.bytes_written(), 9);
        assert_eq!(writer.compressed_bytes(), 9);
        assert_eq!(writer.checksum().as_deref(), Some("crc32c:e3069283"));
        let staging = staging_path(&writer).to_owned();
        assert_eq!(dfs.read(&staging).unwrap(), b"123456789");
        assert_eq!(dfs.read(dest).unwrap(), b"previous");
        Box::new(writer).cancel().await.unwrap();
        assert!(!dfs.exists(&staging).unwrap());
        assert_eq!(dfs.read(dest).unwrap(), b"previous");
    }

    #[test]
    fn daos_overlapping_multipart_stages_are_isolated_and_cleaned_on_drop() {
        let (_, dfs) = fixture();
        let dest = "/new/sub/shard";
        let data = Bytes::from_static(b"streamed");
        let first = data.as_ptr() as usize;
        let a = stage(dfs.clone(), dest.into(), data, Some(3)).unwrap();
        let b = stage(dfs.clone(), dest.into(), Bytes::new(), None).unwrap();
        let temp_a = staging_path(&a).to_owned();
        let temp_b = staging_path(&b).to_owned();
        assert_ne!(temp_a, temp_b);
        let Some(Stream::Plain(ref sink)) = a.active.get().unwrap().stream else {
            panic!("expected plain stream");
        };
        assert_eq!(sink.first_input_ptr, Some(first));
        assert_eq!(dfs.read(&temp_a).unwrap(), b"streamed");
        assert_eq!(dfs.metadata(&temp_b).unwrap().len(), 0);
        assert!(!dfs.exists(dest).unwrap());
        drop(a);
        assert!(!dfs.exists(&temp_a).unwrap());
        assert!(dfs.exists(&temp_b).unwrap());
        drop(b);
        assert!(!dfs.exists(&temp_b).unwrap());
    }

    #[tokio::test]
    async fn daos_write_failure_cannot_publish_a_partial_replacement() {
        let (mock, dfs) = fixture();
        let dest = "/object";
        dfs.write(dest, b"original").unwrap();
        let mut writer =
            DaosWriter::create(dfs.clone(), dest.into(), CompressionConfig::None).unwrap();
        let staging = staging_path(&writer).to_owned();
        writer.write_chunk(b"one").await.unwrap();
        mock.fail_next("dfs_write", libc::EACCES);
        let error = writer.write_chunk(b"two").await.unwrap_err();
        assert_eq!(
            crate::object_error::object_error(&error).unwrap().kind,
            crate::object_error::ObjectErrorKind::Forbidden
        );
        assert!(!dfs.exists(&staging).unwrap());
        assert!(writer.write_chunk(b"three").await.is_err());
        assert!(Box::new(writer).finalize().await.is_err());
        assert_eq!(dfs.read(dest).unwrap(), b"original");
    }

    #[tokio::test]
    async fn daos_close_failure_preserves_old_file() {
        let (mock, dfs) = fixture();
        let dest = "/object";
        dfs.write(dest, b"original").unwrap();
        let writer = stage(dfs.clone(), dest.into(), Bytes::from_static(b"new"), None).unwrap();
        let temp = staging_path(&writer).to_owned();
        mock.fail_next("dfs_release", libc::EIO);
        assert!(Box::new(writer).finalize().await.is_err());
        assert_eq!(dfs.read(dest).unwrap(), b"original");
        assert!(!dfs.exists(&temp).unwrap());
    }

    #[tokio::test]
    async fn daos_compression_failure_discards_staging_file() {
        let (mock, dfs) = fixture();
        let mut writer = DaosWriter::create(
            dfs.clone(),
            "/data".into(),
            CompressionConfig::zstd_default(),
        )
        .unwrap();
        let temp = staging_path(&writer).to_owned();
        writer.write_chunk(b"first").await.unwrap();
        mock.fail_next("dfs_write", libc::EIO);
        assert!(writer.finish_compression().is_err());
        assert!(!dfs.exists(&temp).unwrap());
        assert!(Box::new(writer).finalize().await.is_err());
        assert!(!dfs.exists("/data.zst").unwrap());
    }

    #[tokio::test]
    async fn daos_zstd_seal_reports_final_frame_size_and_preserves_old_file() {
        let (_, dfs) = fixture();
        let dest = "/data.zst";
        dfs.write(dest, b"original").unwrap();
        let mut writer =
            DaosWriter::create(dfs.clone(), dest.into(), CompressionConfig::zstd_default())
                .unwrap();
        let temp = staging_path(&writer).to_owned();
        assert_eq!(writer.active.get().unwrap().path.dest, dest);
        for chunk in [b"first".as_slice(), b" second".as_slice()] {
            writer.write_chunk(chunk).await.unwrap();
        }
        writer.finish_compression().unwrap();
        writer.finish_compression().unwrap();
        let frame = dfs.read(&temp).unwrap();
        assert_eq!(writer.compressed_bytes(), frame.len() as u64);
        assert_eq!(writer.bytes_written(), 12);
        assert_eq!(zstd::decode_all(frame.as_slice()).unwrap(), b"first second");
        assert_eq!(dfs.read(dest).unwrap(), b"original");
        drop(writer);
        assert!(!dfs.exists(&temp).unwrap());
    }
}
