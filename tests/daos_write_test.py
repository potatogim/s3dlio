"""Opt-in write and checkpoint test against one existing DAOS POSIX directory.

Set S3DLIO_TEST_DAOS_WRITE_DIR and S3DLIO_TEST_DFUSE_WRITE_DIR to the same
directory through daos:// and dfuse. Mount dfuse with --disable-caching for
the immediate cross-client comparisons. The parent creates a private temporary
directory through dfuse and removes it, including any leftovers from a failure.
"""

import asyncio
import os
import stat
import subprocess
import sys
import tempfile
from pathlib import Path


def _exercise_directory(base, directory):
    import s3dlio

    os.umask(0o022)
    # Check that the independently configured URIs name the same directory
    # before any native mutation. All operations below stay in this directory.
    assert memoryview(s3dlio.get(f"{base}/probe")) == (directory / "probe").read_bytes()

    # Import pytest after initializing the DAOS client in this subprocess.
    import pytest

    uri = f"{base}/data/shard"
    path = directory / "data" / "shard"
    original = b"the previously committed contents"
    s3dlio.put_bytes(uri, original)
    assert path.read_bytes() == original
    path.chmod(0o600)
    writer = s3dlio.create_daos_writer(uri)
    writer.write_chunk(b"uncommitted")
    assert path.read_bytes() == original
    del writer
    assert path.read_bytes() == original
    assert sorted(entry.name for entry in path.parent.iterdir()) == ["shard"]

    cancelled = s3dlio.create_daos_writer(uri)
    cancelled.write_chunk(b"discard this upload")
    cancelled.cancel()
    cancelled.cancel()
    with pytest.raises(RuntimeError):
        cancelled.finalize()
    assert path.read_bytes() == original
    assert sorted(entry.name for entry in path.parent.iterdir()) == ["shard"]

    writer = s3dlio.create_daos_writer(uri)
    writer.write_chunk(b"new")
    writer.write_chunk(b" data")
    assert memoryview(s3dlio.get(uri)) == original
    assert writer.finalize() == (8, 8)
    assert path.read_bytes() == b"new data"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert sorted(entry.name for entry in path.parent.iterdir()) == ["shard"]
    assert memoryview(s3dlio.get_range(uri, 3, 8)) == b" data"
    assert s3dlio.list(f"{base}/data/", recursive=True) == [uri]

    # Exercise the caller-buffer async write as well as an empty replacement.
    async def replace():
        await s3dlio.put_bytes_async(uri, bytearray(b"updated"))
        assert memoryview(await s3dlio.get_async(uri)) == b"updated"
        await s3dlio.put_bytes_async(uri, b"")

    asyncio.run(replace())
    assert path.read_bytes() == b""
    s3dlio.delete(uri)
    assert not path.exists()

    s3dlio.mkdir(f"{base}/empty/")
    assert (directory / "empty").is_dir()
    with pytest.raises(IsADirectoryError):
        s3dlio.delete(f"{base}/empty")
    s3dlio.rmdir(f"{base}/empty/")
    assert not (directory / "empty").exists()
    keep = f"{base}/prefix-sibling"
    child = f"{base}/prefix/nested/leaf"
    s3dlio.put_bytes(keep, b"keep")
    s3dlio.put_bytes(child, b"remove")
    s3dlio.delete(f"{base}/prefix/", recursive=True)
    assert not (directory / "prefix" / "nested" / "leaf").exists()
    assert (directory / "prefix-sibling").read_bytes() == b"keep"

    store = s3dlio.PyCheckpointStore(f"{base}/checkpoints", compression_level=3)
    payload = b"checkpoint payload" * 128
    store.save(step=11, epoch=2, framework="daos-test", data=payload)
    assert memoryview(store.load_latest()) == payload
    # Restore the same committed files through the independent filesystem backend.
    assert (
        memoryview(s3dlio.load_checkpoint((directory / "checkpoints").as_uri()))
        == payload
    )


def test_daos_writes_against_dfuse():
    import pytest

    uri = os.environ.get("S3DLIO_TEST_DAOS_WRITE_DIR")
    mount = os.environ.get("S3DLIO_TEST_DFUSE_WRITE_DIR")
    if not uri and not mount:
        pytest.skip("requires a writable DAOS directory and its matching dfuse path")
    assert uri and uri.startswith("daos://") and mount, (
        "set both writable fixture paths"
    )
    with tempfile.TemporaryDirectory(prefix="s3dlio-test-", dir=mount) as temp:
        directory = Path(temp)
        (directory / "probe").write_bytes(os.urandom(16))
        base = f"{uri.rstrip('/')}/{directory.name}"
        subprocess.run(
            [sys.executable, __file__, base, str(directory)],
            env={**os.environ, "S3DLIO_DAOS_INIT": "1"},
            check=True,
            timeout=120,
        )


if __name__ == "__main__":
    _exercise_directory(sys.argv[1], Path(sys.argv[2]))
