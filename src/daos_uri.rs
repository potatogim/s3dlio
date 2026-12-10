// SPDX-License-Identifier: Apache-2.0 OR MIT

//! Parse `daos://pool/container/path` without loading the DAOS client.

use anyhow::{bail, ensure, Context, Result};

pub(crate) const STAGING_PREFIX: &str = ".s3dlio-stage-";

pub(crate) fn is_staging_name(name: &str) -> bool {
    name.strip_prefix(STAGING_PREFIX).is_some_and(|id| {
        id.len() == 32
            && id
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    })
}

/// A DFS path inside one POSIX container. Labels preserve case and paths are
/// literal UTF-8, as in DFS itself (no percent decoding or query parameters).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DaosUri<'a> {
    pub pool: &'a str,
    pub container: &'a str,
    /// Absolute path within the container. Both spellings of its root yield `/`.
    pub path: &'a str,
}

impl<'a> DaosUri<'a> {
    pub fn parse(uri: &'a str) -> Result<Self> {
        let rest = uri
            .strip_prefix("daos://")
            .context("expected daos:// URI")?;
        let (pool, rest) = rest
            .split_once('/')
            .context("expected daos://pool/container")?;
        let (container, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        // DAOS identifiers are UUIDs or labels of at most 127 bytes
        // (DAOS_PROP_LABEL_MAX_LEN, daos_label_is_valid in daos_prop.h).
        for (name, value) in [("pool", pool), ("container", container)] {
            ensure!(!value.is_empty(), "DAOS URI has an empty {name}");
            ensure!(
                value.len() <= 127
                    && value.bytes().all(
                        |b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'.' | b'-' | b'_')
                    ),
                "invalid DAOS {name} label or UUID"
            );
        }
        let path = if path.is_empty() { "/" } else { path };
        if path.contains('\0')
            || path.contains("//")
            || path.split('/').any(|part| matches!(part, "." | ".."))
        {
            bail!("DAOS paths cannot contain NUL, empty, '.' or '..' components");
        }
        ensure!(
            !path.split('/').any(is_staging_name),
            "this DFS name is reserved for in-progress s3dlio writes"
        );
        Ok(Self {
            pool,
            container,
            path,
        })
    }

    /// Reject directory syntax on operations that require a file.
    pub fn require_file(&self) -> Result<()> {
        ensure!(
            !self.path.ends_with('/'),
            "DAOS URI must name a file in the container"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daos_uri_preserves_identifiers_and_literal_file_names() {
        let id = "21f51aed-d7b1-45f4-9053-94d5db85d255";
        let uri = format!("daos://{id}/Train:02/shards/샘플 %2F#?.bin");
        let parsed = DaosUri::parse(&uri).unwrap();
        assert_eq!(
            (parsed.pool, parsed.container, parsed.path),
            (id, "Train:02", "/shards/샘플 %2F#?.bin")
        );
        parsed.require_file().unwrap();
    }

    #[test]
    fn daos_uri_distinguishes_roots_and_files() {
        for uri in [
            "daos://Pool/Data",
            "daos://Pool/Data/",
            "daos://Pool/Data/shards/",
        ] {
            assert!(DaosUri::parse(uri).unwrap().require_file().is_err());
        }
        assert_eq!(DaosUri::parse("daos://Pool/Data").unwrap().path, "/");
    }

    #[test]
    fn only_internal_staging_components_are_reserved() {
        let stage = ".s3dlio-stage-0123456789abcdef0123456789abcdef";
        for path in [stage.to_owned(), format!("{stage}/child")] {
            assert!(DaosUri::parse(&format!("daos://p/c/{path}")).is_err());
        }
        for path in [".s3dlio-stage-history", ".hidden", &format!("{stage}.txt")] {
            assert!(DaosUri::parse(&format!("daos://p/c/{path}")).is_ok());
        }
    }

    #[test]
    fn daos_uri_rejects_missing_identifiers_and_ambiguous_paths() {
        for uri in [
            "file:///p/c/f",
            "daos://p",
            "daos:///c/f",
            "daos://p//f",
            "daos://p/c//f",
            "daos://p/c/../other",
            "daos://p/c/./f",
            "daos://u@p/c/file",
            "daos://p/c/a\0b",
        ] {
            assert!(DaosUri::parse(uri).is_err(), "{uri:?}");
        }
    }

    #[test]
    fn daos_capabilities_and_routing_do_not_require_client_libraries() {
        use crate::object_store::{infer_scheme, store_for_uri, Scheme};
        let uri = "daos://pool.blob.core.windows.net/Container/file";
        assert_eq!(infer_scheme(uri), Scheme::Daos);
        let caps = crate::capabilities::object_capabilities(uri).unwrap();
        assert_eq!(caps.provider, "daos");
        assert!(!caps.get_into);
        assert_eq!(caps.head, cfg!(feature = "backend-daos"));
        assert!(crate::capabilities::object_capabilities("daos://pool//file").is_err());
        match store_for_uri(uri) {
            Ok(_) => assert!(cfg!(feature = "backend-daos")),
            Err(e) => {
                assert!(!cfg!(feature = "backend-daos"));
                assert!(e.to_string().contains("backend-daos"));
            }
        }
    }
}
