"""``create_daos_writer`` and ``daos_init``, in builds with and without the ``backend-daos`` feature.

No DAOS is needed: ``RUST_DAOS_LIBDFS`` names a library that does not exist, so a build with the
backend stops where it would load libdfs, and one without it says how to get one.
"""

import os
import subprocess
import sys

import pytest
import s3dlio


def _python(code, **env):
    return subprocess.run(
        [sys.executable, "-c", code],
        env={**os.environ, "RUST_DAOS_LIBDFS": "/nonexistent/libdfs.so", **env},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def _error_of(call):
    done = _python(
        "import s3dlio\n"
        "try:\n"
        f"    {call}\n"
        "except RuntimeError as e:\n"
        "    print('RuntimeError', e)\n"
    )
    assert done.returncode == 0, done.stderr
    return done.stdout


@pytest.mark.parametrize(
    "call",
    [
        "s3dlio.create_daos_writer('daos://tank/train/x')",
        "s3dlio.create_daos_writer(uri='daos://tank/train/x', options=None)",
        "s3dlio.create_daos_writer('daos://tank/train/x', s3dlio.PyWriterOptions())",
        "s3dlio.daos_init()",
    ],
)
def test_without_daos_the_error_says_what_is_missing(call):
    text = _error_of(call)
    assert text.startswith("RuntimeError"), text
    assert "libdfs" in text or "backend-daos" in text, text


def test_the_writer_refuses_another_scheme(tmp_path):
    with pytest.raises(RuntimeError):
        s3dlio.create_daos_writer(f"file://{tmp_path}/x")
    assert not (tmp_path / "x").exists()


def test_an_exit_without_daos_is_silent():
    """The exit handler closes DAOS containers; it must not touch DAOS in other programs."""
    done = _python("import s3dlio", S3DLIO_DAOS_MAX_IN_FLIGHT="not a number")
    assert (done.returncode, done.stdout, done.stderr) == (0, "", "")
