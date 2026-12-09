"""Check a DAOS-enabled wheel against a small, read-only POSIX fixture.

Set S3DLIO_TEST_DAOS_DIR to daos://pool/container/fixture/ and
S3DLIO_TEST_DFUSE_DIR to the directory exposing the same files through dfuse.
Use regular UTF-8-named files, including at least one nonempty file. The test
only lists the directories and reads their contents.
"""

import asyncio
import multiprocessing
import os
import subprocess
import sys
from pathlib import Path


def _read_in_worker(uri, prefix):
    import s3dlio

    assert memoryview(s3dlio.get_range(uri, 0, len(prefix))) == prefix


def _check_reads(base, reference):
    import s3dlio

    files = {
        base + path.relative_to(reference).as_posix(): path
        for path in reference.rglob("*")
        if path.is_file()
    }
    assert files and any(path.stat().st_size for path in files.values()), (
        "fixture needs at least one nonempty file"
    )
    assert sorted(s3dlio.list(base, recursive=True)) == sorted(files)
    uri = next(uri for uri, path in files.items() if path.stat().st_size)
    expected = files[uri].read_bytes()
    assert s3dlio.object_capabilities(uri) == {
        "provider": "daos",
        "get_into": False,
        "head": True,
    }
    assert s3dlio.stat(uri)["size"] == len(expected)

    async def check_async_reads():
        assert (await s3dlio.head_async(uri)).size == len(expected)
        assert (await s3dlio.stat_many_async([uri]))[0]["size"] == len(expected)
        [(name, data)] = await s3dlio.get_many_async([uri], max_in_flight=1)
        assert name == uri and memoryview(data) == expected

    asyncio.run(check_async_reads())
    assert memoryview(s3dlio.get(uri)) == expected
    assert memoryview(s3dlio.get_range(uri, 1, 13)) == expected[1:14]
    assert memoryview(s3dlio.get_range(uri, len(expected))) == b""
    order = sorted(files, reverse=True) + [uri]
    pairs = s3dlio.get_many(order, max_in_flight=2)
    assert [name for name, _ in pairs] == order
    for name, payload in pairs:
        assert memoryview(payload) == files[name].read_bytes()

    dataset = s3dlio.create_dataset(base)
    assert sorted(dataset.uris()) == sorted(files)
    seen = []
    for item in s3dlio.PyBytesAsyncDataLoader(dataset, {"prefetch": 2}).items():
        assert memoryview(item) == files[item.uri].read_bytes()
        seen.append(item.uri)
    assert sorted(seen) == sorted(files)

    # A worker started after its parent has used DAOS initializes its own mount.
    worker = multiprocessing.get_context("spawn").Process(
        target=_read_in_worker, args=(uri, expected[:4])
    )
    worker.start()
    worker.join(30)
    if worker.is_alive():
        worker.terminate()
        worker.join()
        raise TimeoutError("DAOS worker failed to return")
    assert worker.exitcode == 0


def test_daos_read_against_dfuse():
    import pytest

    uri = os.environ.get("S3DLIO_TEST_DAOS_DIR")
    path = os.environ.get("S3DLIO_TEST_DFUSE_DIR")
    if not uri and not path:
        pytest.skip("requires a DAOS directory and its matching dfuse fixture")
    assert uri and path, "set both S3DLIO_TEST_DAOS_DIR and S3DLIO_TEST_DFUSE_DIR"
    # The new interpreter imports the extension before starting other threads.
    subprocess.run(
        [sys.executable, __file__, uri, path],
        env={**os.environ, "S3DLIO_DAOS_INIT": "1"},
        check=True,
        timeout=120,
    )


if __name__ == "__main__":
    _check_reads(sys.argv[1].rstrip("/") + "/", Path(sys.argv[2]))
