// src/dotenv.rs
//
// SPDX-License-Identifier: Apache-2.0 OR MIT
// SPDX-FileCopyrightText: 2025 Russ Fellows <russ.fellows@gmail.com>

//! `.env` file handling (issue #243): ONE switch, ONE helper, called from every place
//! s3dlio used to load `.env` on its own.
//!
//! # The switch
//!
//! `S3DLIO_LOAD_DOTENV`, read from the **real process environment** (never from a
//! `.env` file, which would be circular), once per process:
//!
//! | value                  | meaning                                                         |
//! |------------------------|-----------------------------------------------------------------|
//! | `1` / `true` / `yes` / `on`  | load `.env` from the working directory (or the nearest parent) |
//! | `0` / `false` / `no` / `off` | never load a `.env` file                                       |
//! | anything else          | a file path: load exactly that file                             |
//! | unset / empty          | the default of the running program (below)                      |
//!
//! The words are case-insensitive. Surrounding whitespace is ignored.
//!
//! # Defaults
//!
//! * the `s3-cli` binary: **on** (`.env` from the working directory), as it always was;
//! * library use (Rust and Python): **off**. A `.env` file in whatever directory a host
//!   process happened to be started from silently changes credentials, endpoints and
//!   every other `S3DLIO_*` / `AWS_*` setting of the whole process, so an embedding
//!   application has to ask for it. When a `.env` exists but is not loaded because of
//!   this default, a one-time INFO log says how to enable it.
//!
//! # Precedence
//!
//! A variable that is already set in the real environment is **never** overridden by a
//! `.env` file (`dotenvy`'s default); the file only fills in what is missing.
//!
//! # When the file is read
//!
//! Once per process, at the first of these (so before s3dlio reads any setting):
//!
//! * `s3-cli`: start-up, before the command line is parsed and before the Tokio runtime
//!   is built;
//! * Python: `import s3dlio`: the extension module's initialisation, the first thing it
//!   does, which also runs before the optional `torch` import inside `s3dlio/torch.py`
//!   (a `torch` the application imported before `import s3dlio` is outside s3dlio's
//!   reach, so torch-side settings are not covered);
//! * Rust: the first use of any entry point that reads or changes a setting: the global
//!   runtime, `configure_thread_pools`, `store_for_uri*`, an S3 / Azure / GCS client, the
//!   S3 dataset constructors, `Logger::new`, the process-wide endpoint and
//!   `set_s3_endpoint_override`, a bucket or container listing, the Arrow backend set-up,
//!   the public HTTP-client builders (`reqwest_client::build_smithy_http_client`,
//!   `build_reqwest_http_client*`), the public setting readers in `constants`
//!   (`H2WindowConfig::from_env`, `connect_timeout_secs`, `max_retry_attempts`,
//!   `mpi_world_size`, `mpi_aware_thread_budget`, `effective_thread_budget`),
//!   `MultiEndpointStore::new` / `from_config`, `AzureConfig::default`,
//!   `azure_credential::redact_sas` / `warn_unused_sas`, and the latched
//!   tuning knobs (`S3DLIO_UNSIGNED_PAYLOAD`, `S3DLIO_SKIP_HEAD`,
//!   `S3DLIO_ENABLE_RANGE_OPTIMIZATION`, `S3DLIO_RANGE_THRESHOLD_MB`,
//!   `S3DLIO_SIZE_CACHE_TTL_SECS`, `S3DLIO_GCS_RAPID`).
//!
//! A new public entry point that reads a setting (or a value that is fixed once built, such
//! as an HTTP client) calls `crate::dotenv::apply()` before its first read; the helper is
//! idempotent and never calls back into any of those entry points, so the order is acyclic.
//!
//! **What this does not promise.** s3dlio cannot know whether its host is multi-threaded:
//! a Python application, an inference server or a Rust program may already have threads
//! when it first calls s3dlio, and setting an environment variable is not safe against
//! another thread that is inside C `getenv` at that moment. Only `s3-cli` (which loads the
//! file as its first act, on its main thread) has no other threads. A host that needs the
//! file's values, or a race-free environment, before its own threads start loads the file
//! itself (or sets the real environment) at the very start of the process.
//!
//! An application that wants a file's values even earlier (before it calls anything in
//! s3dlio) can call [`load_env_file`] itself, or in Python load it with `python-dotenv`
//! before `import s3dlio`.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

use anyhow::{Context, Result};
use tracing::{info, warn};

/// The environment variable that switches `.env` loading (see the module docs).
pub const LOAD_DOTENV_ENV: &str = "S3DLIO_LOAD_DOTENV";

/// What `S3DLIO_LOAD_DOTENV` resolved to for this process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DotenvMode {
    /// Never load a `.env` file.
    Off,
    /// Load `.env` from the working directory (or the nearest parent, as `dotenvy` does).
    WorkingDir,
    /// Load exactly this file.
    File(PathBuf),
}

/// Which program is running, which decides the default when the switch is unset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DotenvDefault {
    /// An embedding application (Rust or Python): off.
    Library,
    /// The `s3-cli` binary: on.
    Cli,
}

/// Parse the value of `S3DLIO_LOAD_DOTENV`; `None` means "not set" (unset or empty).
pub(crate) fn parse_switch(value: &str) -> Option<DotenvMode> {
    let value = value.trim();
    if value.is_empty() {
        None
    } else if ["1", "true", "yes", "on"]
        .iter()
        .any(|t| value.eq_ignore_ascii_case(t))
    {
        Some(DotenvMode::WorkingDir)
    } else if ["0", "false", "no", "off"]
        .iter()
        .any(|t| value.eq_ignore_ascii_case(t))
    {
        Some(DotenvMode::Off)
    } else {
        Some(DotenvMode::File(PathBuf::from(value)))
    }
}

/// The mode for a given switch value and program default. Pure; the process-wide
/// resolution below only feeds it the real environment.
pub(crate) fn resolve_mode(switch: Option<&str>, default: DotenvDefault) -> DotenvMode {
    switch.and_then(parse_switch).unwrap_or(match default {
        DotenvDefault::Cli => DotenvMode::WorkingDir,
        DotenvDefault::Library => DotenvMode::Off,
    })
}

/// What to tell a user whose credentials are missing while a `.env` file exists that
/// s3dlio did not load because of the library default; `None` when that is not the
/// situation (the file is loaded, loading was switched off explicitly, or no `.env`).
pub(crate) fn not_loaded_hint() -> Option<String> {
    if *process_mode() != DotenvMode::Off || switch_is_set() || dotenvy::dotenv_iter().is_err() {
        return None;
    }
    Some(NOT_LOADED_HINT.to_string())
}

const NOT_LOADED_HINT: &str =
    "a .env file was found in the working directory (or a parent) but is \
    not loaded: s3dlio does not read .env files when used as a library. Set \
    S3DLIO_LOAD_DOTENV=1 to load it, S3DLIO_LOAD_DOTENV=/path/to/file to load a specific \
    file, or call s3dlio::dotenv::load_env_file()";

/// True when the switch is set to a non-empty value (an explicit decision).
fn switch_is_set() -> bool {
    std::env::var(LOAD_DOTENV_ENV)
        .map(|v| parse_switch(&v).is_some())
        .unwrap_or(false)
}

/// Set by [`load_for_cli`] before anything resolves the mode.
static CLI_DEFAULT: AtomicBool = AtomicBool::new(false);
/// The switch, read once.
static MODE: OnceLock<DotenvMode> = OnceLock::new();
/// The load itself happens once per process too; holds the problem it met, if any.
static APPLIED: OnceLock<Option<String>> = OnceLock::new();

fn process_mode() -> &'static DotenvMode {
    MODE.get_or_init(|| {
        let default = if CLI_DEFAULT.load(Ordering::SeqCst) {
            DotenvDefault::Cli
        } else {
            DotenvDefault::Library
        };
        let switch = std::env::var(LOAD_DOTENV_ENV).ok();
        resolve_mode(switch.as_deref(), default)
    })
}

/// Variables that say which shared libraries this process loads: libdfs (the `daos` crate) and
/// the plugins and drivers of the native libraries below it, and the one that says which DAOS
/// agent it asks for its servers. They count only in the real environment. `s3-cli` reads the
/// `.env` of the working directory by default, so a directory that someone else wrote could
/// otherwise run its own code. Add the variable of any other library that a `daos://` operation
/// can load. A `*` at the end stands for any rest of the name.
#[cfg(feature = "backend-daos")]
const NEVER_FROM_A_FILE: &[&str] = &[
    "RUST_DAOS_LIBDFS",
    "DAOS_AGENT_DRPC_DIR", // directory of the agent's socket
    "FI_PROVIDER_PATH",    // libfabric
    "NA_PLUGIN_PATH",      // Mercury
    // UCX: UCX_MODULE_DIR, newer versions UCX_PLUGIN_PATH too, and UCX_CONFIG_DIR, because the
    // ucx.conf in that directory can set any of them.
    "UCX_*",
    "RDMAV_DRIVERS",      // libibverbs
    "IBV_DRIVERS",        // libibverbs, older name
    "HWLOC_PLUGINS_PATH", // hwloc, through the psm3 provider of libfabric
    "OPENSSL_CONF",       // OpenSSL, through the cxi provider of libfabric (curl)
    "OPENSSL_ENGINES",
    "OPENSSL_MODULES",
];
#[cfg(not(feature = "backend-daos"))]
const NEVER_FROM_A_FILE: &[&str] = &[];

/// The variables of [`NEVER_FROM_A_FILE`] that are set now.
fn guarded_vars() -> BTreeMap<OsString, OsString> {
    std::env::vars_os()
        .filter(|(name, _)| {
            NEVER_FROM_A_FILE
                .iter()
                .any(|rule| match rule.strip_suffix('*') {
                    Some(start) => name.as_encoded_bytes().starts_with(start.as_bytes()),
                    None => name == rule,
                })
        })
        .collect()
}

/// Run `load` (a `dotenvy` loader), then put the variables of [`NEVER_FROM_A_FILE`] back to what
/// they were, also when `load` failed: it stops at a bad line but keeps what it set before that.
/// Returns the result of `load` and the names of the variables the file tried to set.
fn load_guarded<T>(load: impl FnOnce() -> dotenvy::Result<T>) -> (dotenvy::Result<T>, Vec<String>) {
    let real = guarded_vars();
    let result = load();
    let mut ignored = Vec::new();
    // A loader only sets variables, so what is set now has all that can differ.
    for (name, value) in guarded_vars() {
        let before = real.get(&name);
        if before != Some(&value) {
            match before {
                Some(before) => std::env::set_var(&name, before),
                None => std::env::remove_var(&name),
            }
            ignored.push(name.to_string_lossy().into_owned());
        }
    }
    (result, ignored)
}

/// What to tell the user about ignored variables; `None` when there are none.
fn ignored_message(ignored: &[String]) -> Option<String> {
    (!ignored.is_empty()).then(|| {
        format!(
            "ignored {} from the .env file: a file must not choose the libraries this process \
             loads or its DAOS agent; set it in the real environment",
            ignored.join(", ")
        )
    })
}

/// Load `path` as a `.env` file: every variable it defines that is **not already set**
/// in the process environment is set. Variables that are already set keep their value.
///
/// With the feature `backend-daos`, the variables that choose a shared library to load, such as
/// `RUST_DAOS_LIBDFS`, or the DAOS agent are never taken from a file
/// (`docs/Environment_Variables.md` lists them); a warning is logged when the file has one.
///
/// This is the explicit way for an application to load a `.env` file (the default for
/// library use is not to load one; see the module docs). It works whatever
/// `S3DLIO_LOAD_DOTENV` says.
///
/// # Errors
/// The file cannot be opened, or a line in it cannot be parsed.
pub fn load_env_file<P: AsRef<Path>>(path: P) -> Result<()> {
    let (result, ignored) = load_file(path.as_ref());
    if let Some(message) = ignored_message(&ignored) {
        warn!("{message}");
    }
    result
}

fn load_file(path: &Path) -> (Result<()>, Vec<String>) {
    let (result, ignored) = load_guarded(|| dotenvy::from_path(path));
    let result = result.with_context(|| format!("loading env file {}", path.display()));
    (result, ignored)
}

/// What the `s3-cli` binary calls first, before it parses its arguments or builds any
/// client: make `.env` loading the default (the switch still wins) and apply it.
///
/// Returns the problem the load met (a file named by `S3DLIO_LOAD_DOTENV` that cannot be
/// read, or a variable that is never taken from a file), because no log subscriber exists yet at that point: the caller prints it.
#[doc(hidden)]
pub fn load_for_cli() -> Option<String> {
    CLI_DEFAULT.store(true, Ordering::SeqCst);
    apply_inner().clone()
}

/// Apply the `.env` policy of this process. Called at the start of every library entry
/// point (and from the sites that used to call `dotenvy::dotenv()` themselves); cheap and
/// idempotent (the switch is read once and the file is loaded at most once per process).
///
/// Crate-internal entry point: `crate::dotenv::apply()`. It is what code that latches a
/// setting (for example a process-wide configuration cell) calls first, inside the
/// initialiser and before the first read.
pub(crate) fn apply() {
    apply_inner();
}

fn apply_inner() -> &'static Option<String> {
    APPLIED.get_or_init(|| {
        let problem = apply_mode(process_mode());
        if let Some(p) = &problem {
            warn!("{p}");
        }
        problem
    })
}

/// Do what `mode` says; returns the problem, if any.
fn apply_mode(mode: &DotenvMode) -> Option<String> {
    match mode {
        DotenvMode::WorkingDir => {
            // Same as before #243: a missing file is not an error.
            let (_, ignored) = load_guarded(dotenvy::dotenv);
            ignored_message(&ignored)
        }
        DotenvMode::File(path) => {
            let (result, ignored) = load_file(path);
            let failed = result
                .err()
                .map(|e| format!("{LOAD_DOTENV_ENV} names {}: {e:#}", path.display()));
            match (failed, ignored_message(&ignored)) {
                (Some(failed), Some(ignored)) => Some(format!("{failed}; {ignored}")),
                (failed, ignored) => failed.or(ignored),
            }
        }
        DotenvMode::Off => {
            // Only the unset (default) case is worth a hint; an explicit `0` is a decision.
            if !switch_is_set() && dotenvy::dotenv_iter().is_ok() {
                info!("{NOT_LOADED_HINT}.");
            }
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_env::{lock, EnvRestore};
    use std::fs;

    #[test]
    fn switch_values_parse() {
        for v in [
            "1", "true", "TRUE", "True", " 1 ", "\ttrue\n", "yes", "YES", "on", "On",
        ] {
            assert_eq!(parse_switch(v), Some(DotenvMode::WorkingDir), "{v:?}");
        }
        for v in [
            "0", "false", "FALSE", "False", " 0 ", "no", "No", "off", "OFF",
        ] {
            assert_eq!(parse_switch(v), Some(DotenvMode::Off), "{v:?}");
        }
        for v in ["", "   ", "\n"] {
            assert_eq!(parse_switch(v), None, "{v:?}");
        }
        assert_eq!(
            parse_switch("/etc/s3dlio/prod.env"),
            Some(DotenvMode::File(PathBuf::from("/etc/s3dlio/prod.env")))
        );
        assert_eq!(
            parse_switch("./local.env"),
            Some(DotenvMode::File(PathBuf::from("./local.env")))
        );
        // Only the documented spellings are booleans: anything else is a path.
        assert_eq!(
            parse_switch("maybe"),
            Some(DotenvMode::File(PathBuf::from("maybe")))
        );
    }

    #[test]
    fn unset_switch_follows_the_program_default() {
        assert_eq!(
            resolve_mode(None, DotenvDefault::Library),
            DotenvMode::Off,
            "library use must not read .env by default"
        );
        assert_eq!(
            resolve_mode(None, DotenvDefault::Cli),
            DotenvMode::WorkingDir,
            "s3-cli keeps reading .env by default"
        );
        // An empty value counts as unset.
        assert_eq!(
            resolve_mode(Some(""), DotenvDefault::Library),
            DotenvMode::Off
        );
        assert_eq!(
            resolve_mode(Some("  "), DotenvDefault::Cli),
            DotenvMode::WorkingDir
        );
    }

    #[test]
    fn an_explicit_switch_beats_either_default() {
        for default in [DotenvDefault::Library, DotenvDefault::Cli] {
            assert_eq!(
                resolve_mode(Some("1"), default),
                DotenvMode::WorkingDir,
                "{default:?}"
            );
            assert_eq!(
                resolve_mode(Some("0"), default),
                DotenvMode::Off,
                "{default:?}"
            );
            assert_eq!(
                resolve_mode(Some("/x/.env"), default),
                DotenvMode::File(PathBuf::from("/x/.env")),
                "{default:?}"
            );
        }
    }

    /// A scratch directory under target/tmp, removed when dropped (also when the test
    /// fails and unwinds).
    struct ScratchDir(PathBuf);

    impl ScratchDir {
        fn new(name: &str) -> Self {
            let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("target")
                .join("tmp")
                .join(format!("dotenv243-{name}-{}", std::process::id()));
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for ScratchDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn load_env_file_sets_missing_variables_and_never_overrides_set_ones() {
        let _g = lock();
        let _restore = EnvRestore::capture(&["S3DLIO_243_UNIT_NEW", "S3DLIO_243_UNIT_SET"]);
        let dir = ScratchDir::new("explicit");
        let file = dir.path().join("custom.env");
        fs::write(
            &file,
            "S3DLIO_243_UNIT_NEW=from-file\nS3DLIO_243_UNIT_SET=from-file\n",
        )
        .unwrap();
        std::env::remove_var("S3DLIO_243_UNIT_NEW");
        std::env::set_var("S3DLIO_243_UNIT_SET", "from-real-env");

        load_env_file(&file).unwrap();

        assert_eq!(std::env::var("S3DLIO_243_UNIT_NEW").unwrap(), "from-file");
        assert_eq!(
            std::env::var("S3DLIO_243_UNIT_SET").unwrap(),
            "from-real-env",
            "the real environment wins over the file"
        );
    }

    #[test]
    fn load_env_file_reports_a_missing_file() {
        let err = load_env_file("/nonexistent/s3dlio-243/none.env").unwrap_err();
        assert!(
            format!("{err:#}").contains("/nonexistent/s3dlio-243/none.env"),
            "{err:#}"
        );
    }

    #[test]
    fn file_mode_loads_exactly_that_file() {
        let _g = lock();
        let _restore = EnvRestore::capture(&["S3DLIO_243_UNIT_FILE_MODE"]);
        let dir = ScratchDir::new("filemode");
        let file = dir.path().join("named.env");
        fs::write(&file, "S3DLIO_243_UNIT_FILE_MODE=named\n").unwrap();
        std::env::remove_var("S3DLIO_243_UNIT_FILE_MODE");

        assert_eq!(apply_mode(&DotenvMode::File(file)), None);
        assert_eq!(std::env::var("S3DLIO_243_UNIT_FILE_MODE").unwrap(), "named");

        // A missing file named by the switch is a warning, not a panic or an error.
        let problem = apply_mode(&DotenvMode::File(dir.path().join("missing.env")));
        let problem = problem.expect("a missing named file is reported");
        assert!(problem.contains("S3DLIO_LOAD_DOTENV"), "{problem}");
        assert!(problem.contains("missing.env"), "{problem}");
        // `Off` never touches the environment and has no problem to report.
        assert_eq!(apply_mode(&DotenvMode::Off), None);
    }

    /// The variables that name code to load or the agent to ask, for the tests below.
    #[cfg(feature = "backend-daos")]
    const DAOS_LIBRARY_VARS: [&str; 14] = [
        "RUST_DAOS_LIBDFS",
        "DAOS_AGENT_DRPC_DIR",
        "FI_PROVIDER_PATH",
        "NA_PLUGIN_PATH",
        "UCX_MODULE_DIR",
        "UCX_PLUGIN_PATH",
        "UCX_CONFIG_DIR", // its ucx.conf can set the two above
        "UCX_A_SETTING_THIS_LIST_DOES_NOT_KNOW",
        "RDMAV_DRIVERS",
        "IBV_DRIVERS",
        "HWLOC_PLUGINS_PATH",
        "OPENSSL_CONF",
        "OPENSSL_ENGINES",
        "OPENSSL_MODULES",
    ];

    /// A `.env` file in a directory someone else wrote must not choose the shared library that
    /// this process loads: that would run their code. The other variables are still loaded.
    #[cfg(feature = "backend-daos")]
    #[test]
    fn a_file_never_chooses_the_daos_libraries() {
        let _g = lock();
        let _restore = EnvRestore::capture(&DAOS_LIBRARY_VARS);
        let _restore_plain = EnvRestore::capture(&["S3DLIO_DAOS_UNIT_PLAIN"]);
        let dir = ScratchDir::new("daoslib");
        let mut lines: String = DAOS_LIBRARY_VARS
            .iter()
            .map(|name| format!("{name}=/planted\n"))
            .collect();
        lines.push_str("S3DLIO_DAOS_UNIT_PLAIN=from-file\n");
        let good = dir.path().join("good.env");
        fs::write(&good, &lines).unwrap();
        // The loader stops at the last line, after it has already set the others.
        let broken = dir.path().join("broken.env");
        fs::write(&broken, format!("{lines}not a line\n")).unwrap();

        for (file, loads) in [(&good, true), (&broken, false)] {
            for name in DAOS_LIBRARY_VARS {
                std::env::remove_var(name);
            }
            std::env::remove_var("S3DLIO_DAOS_UNIT_PLAIN");
            assert_eq!(load_env_file(file).is_ok(), loads, "{file:?}");
            let mut planted = DAOS_LIBRARY_VARS.to_vec();
            planted.retain(|name| std::env::var_os(name).is_some());
            assert!(planted.is_empty(), "{planted:?} from {file:?}");
            assert_eq!(
                std::env::var("S3DLIO_DAOS_UNIT_PLAIN").unwrap(),
                "from-file"
            );
        }

        // Said, not silent: `s3-cli` prints what this returns.
        let problem = apply_mode(&DotenvMode::File(good)).expect("the ignored lines are reported");
        for name in DAOS_LIBRARY_VARS {
            assert!(problem.contains(name), "{problem}");
        }
        assert!(!problem.contains("/planted"), "{problem}");
    }

    /// The real environment still chooses the library, and a file that agrees is no problem.
    #[cfg(feature = "backend-daos")]
    #[test]
    fn the_real_environment_still_chooses_the_daos_libraries() {
        let _g = lock();
        let _restore = EnvRestore::capture(&DAOS_LIBRARY_VARS);
        let dir = ScratchDir::new("daosreal");
        let file = dir.path().join("lib.env");
        fs::write(
            &file,
            "RUST_DAOS_LIBDFS=/planted\nUCX_CONFIG_DIR=/planted\n",
        )
        .unwrap();
        for name in DAOS_LIBRARY_VARS {
            std::env::remove_var(name);
        }
        std::env::set_var("RUST_DAOS_LIBDFS", "/real/libdfs.so");
        std::env::set_var("UCX_CONFIG_DIR", "/real/ucx");

        assert_eq!(apply_mode(&DotenvMode::File(file)), None);
        assert_eq!(
            std::env::var("RUST_DAOS_LIBDFS").unwrap(),
            "/real/libdfs.so"
        );
        assert_eq!(std::env::var("UCX_CONFIG_DIR").unwrap(), "/real/ucx");
    }
}
