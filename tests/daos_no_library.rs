// tests/daos_no_library.rs
//
// SPDX-License-Identifier: Apache-2.0 OR MIT
//
// `daos://` on a machine without libdfs: building a store works, every operation is an error that
// says what to install, and none of them mistakes the missing library for a missing object.
//
// Own process, with one test function: the DAOS library is loaded once per process, from the
// environment.

#![cfg(feature = "backend-daos")]

use s3dlio::daos_store::{daos_init, daos_init_report, DaosObjectStore};
use s3dlio::object_error::{object_error, ObjectErrorKind};
use s3dlio::object_store::{store_for_uri, ReceiveProgress};
use std::time::Duration;

fn check(name: &str, result: anyhow::Result<()>) {
    let Err(e) = result else {
        panic!("{name}: succeeded without DAOS");
    };
    let text = format!("{e:#}");
    let kind = object_error(&e).map(|o| o.kind);
    assert_eq!(kind, Some(ObjectErrorKind::Other), "{name}: {text}");
    for part in [
        "libdfs.so could not be loaded",
        "daos-client",
        "RUST_DAOS_LIBDFS",
    ] {
        assert!(text.contains(part), "{name}: no {part:?} in: {text}");
    }
}

#[test]
fn every_operation_says_that_the_library_is_missing() {
    // Before any other thread of this process exists.
    std::env::set_var("RUST_DAOS_LIBDFS", "/nonexistent/libdfs.so");
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    runtime.block_on(async {
        let uri = "daos://pool/cont/object";
        let store = store_for_uri(uri).expect("building a store loads nothing");

        check("get", store.get(uri).await.map(drop));
        let mut dst = [0u8; 4];
        let progress = ReceiveProgress::new();
        check("get_into", store.get_into(uri, &mut dst, &progress).await);
        check("head", store.head(uri).await.map(drop));
        check("exists", store.exists(uri).await.map(drop));
        check("put", store.put(uri, "x".into()).await);
        check("delete", store.delete(uri).await);
        check(
            "list",
            store.list("daos://pool/cont/", true).await.map(drop),
        );
        check("get_writer", store.get_writer(uri).await.map(drop));
    });
    check("daos_init", daos_init());
    assert!(daos_init_report().is_none());
    // Nothing is mounted.
    DaosObjectStore::new()
        .shutdown(Duration::from_secs(1))
        .expect("shutdown");
}
