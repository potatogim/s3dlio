#!/bin/bash
# Build wheels for the current platform and Python versions.
#
# Fails loudly (issue #188): any error stops the script with a non-zero exit
# status. It never reports success unless maturin ran and left a fresh
# wheel behind for every requested Python (cp312 and cp313 by default); wheels
# already in target/wheels/ from an earlier build are never listed as results.
set -euo pipefail

# ── Platform detection ─────────────────────────────────────────────────────
ARCH=$(uname -m)   # x86_64 | aarch64 | arm64
OS=$(uname -s)     # Linux | Darwin

echo "Building for ${OS}/${ARCH}"

# ── Backend build profile + optional features ─────────────────────────────
# Positional arg #1 selects which storage backends are compiled into the wheel:
#   default: AWS + Azure + file/direct -- the same backend set as the wheels published to PyPI
#   slim:    AWS + file/direct only (smallest/fastest to build; no Azure, no GCS)
#   full:    AWS + Azure + GCS + file/direct (GCS is source-build only: it uses git dependencies)
#
# Examples:
#   ./build_pyo3.sh
#   ./build_pyo3.sh full
#   ./build_pyo3.sh default
#
# Pass extra features via EXTRA_FEATURES env var, e.g.:
#   EXTRA_FEATURES="numa,hdf5" ./build_pyo3.sh full
#
# Requirements:
#   numa  → sudo apt-get install libhwloc-dev  (or brew install hwloc)
#   hdf5  → sudo apt-get install libhdf5-dev   (or brew install hdf5)
#
# Wheels for older Linux systems: a wheel only installs where glibc is at least as
# new as on the build machine. MANYLINUX links against an older glibc instead, with
# zig as the linker (pip install maturin[zig]) and gcc's libgcc_s, and checks the result:
#   MANYLINUX=2_28 PYTHON_VERSIONS="3.11 3.12" ./build_pyo3.sh    # RHEL 8 and newer
FEATURES="extension-module"

PROFILE_ARG="default"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      echo "Usage: $0 [default|slim|full] [--profile|-p default|slim|full]"
      echo ""
      echo "Profiles:"
      echo "  default  AWS + Azure + file/direct (what the PyPI wheels contain; GCS excluded)"
      echo "  slim     AWS + file/direct only (Azure/GCS excluded)"
      echo "  full     AWS + Azure + GCS + file/direct"
      echo ""
      echo "Examples:"
      echo "  $0"
      echo "  $0 full"
      echo "  $0 --profile full"
      echo "  $0 -p default"
      echo ""
      echo "Optional env vars:"
      echo "  EXTRA_FEATURES=\"numa,hdf5\""
      echo "  PYTHON_VERSIONS=\"3.12 3.13\"   Pythons to build for (this is the default)"
      echo "  MANYLINUX=2_28                oldest glibc to support (Linux, needs zig and gcc)"
      exit 0
      ;;
    -p|--profile)
      if [[ -z "${2:-}" ]]; then
        echo "ERROR: $1 requires a value (default|slim|full)"
        exit 1
      fi
      PROFILE_ARG="$2"
      shift 2
      ;;
    default|slim|full)
      PROFILE_ARG="$1"
      shift
      ;;
    *)
      echo "ERROR: Invalid argument '$1'"
      echo "       Use: default|slim|full or --profile|-p <profile>"
      echo "       Try: $0 --help"
      exit 1
      ;;
  esac
done

if [[ "$PROFILE_ARG" == "--help" || "$PROFILE_ARG" == "-h" ]]; then
    echo "Usage: $0 [default|slim|full]"
    echo ""
    echo "Profiles:"
    echo "  default  AWS + Azure + file/direct (what the PyPI wheels contain; GCS excluded)"
    echo "  slim     AWS + file/direct only (Azure/GCS excluded)"
    echo "  full     AWS + Azure + GCS + file/direct"
    echo ""
    echo "Optional env vars:"
    echo "  EXTRA_FEATURES=\"numa,hdf5\""
    echo "  PYTHON_VERSIONS=\"3.12 3.13\"   Pythons to build for (this is the default)"
    echo "  MANYLINUX=2_28                oldest glibc to support (Linux, needs zig and gcc)"
    exit 0
fi

case "$PROFILE_ARG" in
  default)
    # maturin uses pyproject.toml's [tool.maturin] features ONLY when no --features is
    # given on the command line; an explicit --features replaces them. So the Azure
    # backend must be named here, exactly as the PyPI workflow does.
    FEATURES="$FEATURES,backend-azure"
    echo "Backend profile: default (AWS + Azure + file/direct; GCS excluded)"
    ;;
  slim)
    echo "Backend profile: slim (AWS + file/direct; Azure/GCS excluded)"
    ;;
  full)
    FEATURES="$FEATURES,full-backends"
    echo "Backend profile: full (AWS + Azure + GCS + file/direct)"
    ;;
  *)
    echo "ERROR: Invalid profile '$PROFILE_ARG'"
    echo "       Use: default|slim|full"
    echo "       Try: $0 --help"
    exit 1
    ;;
esac

if [ -n "${EXTRA_FEATURES:-}" ]; then
    FEATURES="$FEATURES,$EXTRA_FEATURES"
    echo "Extra Rust features enabled: $EXTRA_FEATURES"
fi

# ── Python versions and glibc baseline ─────────────────────────────────────
read -r -a PY_VERSIONS <<< "${PYTHON_VERSIONS:-3.12 3.13}"
if [ "${#PY_VERSIONS[@]}" -eq 0 ]; then
  echo "ERROR: PYTHON_VERSIONS is blank; unset it for the default, or list versions such as \"3.11 3.12\"" >&2
  exit 1
fi
for V in "${PY_VERSIONS[@]}"; do
  if [[ ! "$V" =~ ^3\.[0-9]+$ ]]; then
    echo "ERROR: PYTHON_VERSIONS must list versions such as \"3.11 3.12\", got '$V'" >&2
    exit 1
  fi
done

COMPAT_ARGS=()
RUSTC_ARGS=()
if [ -n "${MANYLINUX:-}" ]; then
  if [ "$OS" != "Linux" ] || [[ ! "$MANYLINUX" =~ ^2_[0-9]+$ ]]; then
    echo "ERROR: MANYLINUX takes a glibc version such as 2_28 and works on Linux only, got '$MANYLINUX' on $OS" >&2
    exit 1
  fi
  COMPAT_ARGS=(--compatibility "manylinux_${MANYLINUX}" --zig)
  # Left alone, zig puts an unwinder of its own into the extension instead of linking libgcc_s. CPython
  # before 3.13.8 ends daemon threads at exit with pthread_exit, which unwinds with the system's libgcc_s
  # through our frames, and the two do not mix: the process dies with SIGSEGV. Naming the library by its
  # path links it and keeps zig's unwinder out; the check after the build makes sure of it.
  LIBGCC_S=$(cc -print-file-name=libgcc_s.so.1 2>/dev/null || true)
  if [[ "$LIBGCC_S" != /* ]]; then
    echo "ERROR: MANYLINUX needs the system's libgcc_s.so.1, and 'cc -print-file-name' does not find it (install gcc)" >&2
    exit 1
  fi
  RUSTC_ARGS=(-- -C "link-arg=$LIBGCC_S")
  echo "Oldest supported glibc: ${MANYLINUX/_/.} (linked with zig)"
fi

# ── Preflight: the tools the build needs must exist ────────────────────────
if ! command -v maturin >/dev/null 2>&1; then
  echo "ERROR: maturin not found on PATH; no wheels were built." >&2
  echo "       Install it (pip install maturin, or uv tool install maturin)," >&2
  echo "       or run: uv run --no-project --with maturin --with patchelf $0" >&2
  exit 1
fi

INTERPRETER_ARGS=()
for V in "${PY_VERSIONS[@]}"; do
  if ! command -v "python$V" >/dev/null 2>&1; then
    echo "ERROR: python$V not found on PATH; no wheels were built." >&2
    echo "       This run builds wheels for Python ${PY_VERSIONS[*]}; install them all," >&2
    echo "       or choose others with PYTHON_VERSIONS." >&2
    exit 1
  fi
  INTERPRETER_ARGS+=(-i "python$V")
done

# ── Build for the requested Pythons on the native architecture ─────────────
# maturin writes wheels under cargo's target directory, wherever it is configured
# (CARGO_TARGET_DIR, .cargo/config.toml build.target-dir). Ask cargo; fall back to
# CARGO_TARGET_DIR, then ./target, if cargo metadata is unavailable or unparsable.
TARGET_DIR=""
if command -v cargo >/dev/null 2>&1; then
  TARGET_DIR=$(cargo metadata --format-version 1 --no-deps 2>/dev/null \
    | grep -o '"target_directory":"[^"]*"' \
    | sed -e 's/^"target_directory":"//' -e 's/"$//' || true)
  # A path with JSON escapes is not trusted; use the fallback instead.
  case "$TARGET_DIR" in
    *\\*) TARGET_DIR="" ;;
  esac
fi
if [ -z "$TARGET_DIR" ]; then
  TARGET_DIR="${CARGO_TARGET_DIR:-target}"
fi
WHEEL_DIR="${TARGET_DIR}/wheels"
mkdir -p "$WHEEL_DIR"

# Marker file: only wheels newer than this were produced by THIS run. It is created
# inside the wheel directory so both sides of the `find -newer` comparison are on
# the same filesystem and clock; its name can never match a wheel glob (*.whl).
STAMP=$(mktemp "$WHEEL_DIR/.stamp.XXXXXX")
trap 'rm -f "$STAMP"' EXIT

# ${ARRAY[@]+...}: an empty array is an "unbound variable" for `set -u` in the bash 3.2 of macOS.
if ! maturin build --release --features "$FEATURES" \
  ${COMPAT_ARGS[@]+"${COMPAT_ARGS[@]}"} \
  "${INTERPRETER_ARGS[@]}" \
  ${RUSTC_ARGS[@]+"${RUSTC_ARGS[@]}"}; then
  echo "ERROR: maturin build failed; no wheels were built." >&2
  exit 1
fi

# ── Verify this run produced the expected wheels before claiming success ───
NEW_WHEELS=()
for V in "${PY_VERSIONS[@]}"; do
  TAG="cp${V/./}"
  FOUND=$(find "$WHEEL_DIR" -maxdepth 1 -name "*-${TAG}-*.whl" -newer "$STAMP" | sort)
  if [ -z "$FOUND" ]; then
    echo "ERROR: maturin exited 0 but produced no new ${TAG} wheel in ${WHEEL_DIR}/." >&2
    exit 1
  fi
  while IFS= read -r WHEEL; do
    if [ -n "${MANYLINUX:-}" ] && ! "python$V" -c '
import sys, zipfile
wheel = zipfile.ZipFile(sys.argv[1])
modules = [wheel.read(n) for n in wheel.namelist() if n.endswith(".so")]
sys.exit(not modules or not all(b"libgcc_s.so.1" in m for m in modules))' "$WHEEL"; then
      echo "ERROR: ${WHEEL} is not linked with libgcc_s.so.1: Python before 3.13.8 can crash at exit with it. Do not use it." >&2
      exit 1
    fi
    NEW_WHEELS+=("$WHEEL")
  done <<< "$FOUND"
done

echo ""
echo "✅ Wheels built for Python ${PY_VERSIONS[*]} (${OS}/${ARCH})"
echo "📦 Wheels location: ${WHEEL_DIR}/"
echo ""
ls -lh "${NEW_WHEELS[@]}"

# ── Cross-compilation to Linux ARM64 (from Linux x86_64) ──────────────────
# Uncomment to produce manylinux aarch64 wheels using maturin's cross-compile
# support. Requires Docker and the maturin zig or cross toolchain:
#
#   pip install maturin[zig]   # easiest cross-compile via zig linker
#
# maturin build --release --features "$FEATURES" \
#   -i python3.12 \
#   -i python3.13 \
#   --target aarch64-unknown-linux-gnu \
#   --zig                        # use zig as cross-linker (no Docker needed)
#
# ── macOS universal2 wheel (x86_64 + arm64 in one fat binary) ─────────────
# Run this on a macOS host (works on both Intel and Apple Silicon):
#
# maturin build --release --features "$FEATURES" \
#   -i python3.12 \
#   -i python3.13 \
#   --target universal2-apple-darwin
