# DAOS (`daos://`)

s3dlio can read and write files of a [DAOS](https://docs.daos.io/) POSIX container directly, through
`libdfs`, without an S3 gateway and without a dfuse mount.

```
daos://<pool>/<container>/<path>
```

`<pool>` and `<container>` are labels or UUIDs. Everything after the container is a literal path:
nothing is percent-decoded, and `?` and `#` are ordinary characters. `daos://tank/train/a/b.npz` is the
file `/a/b.npz`, the same file that dfuse and `daos fs` show.

**Status:** new. The tests in this repository run on an in-memory libdfs. The Python wheel has also passed a
functional test on two small DAOS systems, 2.6.4 with Python 3.11 and 3.12 (client on Rocky Linux 8.10) and 2.8.1 with
Python 3.11, 3.12 and 3.13 (Rocky Linux 10.2). It was also tried with Python 3.12 on up to five servers with replicated
and erasure-coded containers, see [below](#replicated-and-erasure-coded-containers). The speed was measured with an
earlier build, with version 0.1.1 of the `daos` crate, on one small system, see [Performance](#performance).

## Build and requirements

The backend is off by default and is not in the PyPI wheels:

```bash
cargo build --release --features backend-daos
EXTRA_FEATURES="backend-daos" ./build_pyo3.sh        # Python wheel
```

- **To build:** nothing. The [`daos`](https://crates.io/crates/daos) crate loads `libdfs.so` at run time.
  A `.env` file cannot choose the library: `RUST_DAOS_LIBDFS` counts only in the real environment, and so do some
  variables of the libraries below it, see [`.env` files](Environment_Variables.md#env-files-s3dlio_load_dotenv).
- **To run:** 64-bit Linux, the DAOS client package (`daos-client`, 2.6 or 2.8), and a running `daos_agent`.
  A program that never uses a `daos://` URI needs neither.
- The pool and a container of type POSIX must exist. s3dlio does not create or destroy containers:
  `daos container create --type POSIX <pool> <container>`.

## Before you start: `CRT_MRC_ENABLE=0`

Set `CRT_MRC_ENABLE=0` in the environment that starts the process (the job script, not the program itself).
With the memory-registration cache of the network provider on, which is the default of recent DAOS
clients, multi-threaded programs have crashed. s3dlio prints a warning to stderr when the cache appears to
be on. `S3DLIO_DAOS_REQUIRE_MRC_OFF=1` turns the warning into an error.

## Initialisation, threads and fork

The first `daos://` operation initialises DAOS and connects to the container; later ones share the
connection. Two things follow:

- **`daos_init` changes environment variables** with C `setenv`, which is unsafe while another thread reads
  them. A program can initialise DAOS before it starts threads: `s3dlio::daos_store::daos_init()` at the start of
  `main` in Rust, `s3dlio.daos_init()` in Python.
- **A forked child cannot use the DAOS connection of its parent.** It gets an error that says so, at once.
  Start workers with `spawn` or `forkserver` (PyTorch: `multiprocessing_context="spawn"`), or fork before
  the first `daos://` call.

`DaosObjectStore::new().shutdown(timeout)` waits for the calls that run, unmounts all containers and disconnects. It is
for the end of a program: later `daos://` operations fail. A Rust program should call it before `main` returns when
other threads may still use `daos://`, because a thread that is inside libdaos while the process exits can crash it.
`s3-cli` does it before it exits, for at most 5 seconds. Python does it when the interpreter has ended, after the
`atexit` functions, for at most 2 seconds. When calls still run after that, the `daos` crate waits for them, at most 5
seconds more. So a process takes a few seconds longer to end when a server does not answer. If a process ends without
`shutdown` (`os._exit`, a signal, or a server that does not answer), DAOS closes its handles a few seconds later, and
until then `daos container destroy` fails with `DER_BUSY`.

**Let worker processes end by themselves; do not kill them.** The servers go on for up to two minutes to deliver the
replies to a process that ended inside a call. A new process of the same node that gets the same port takes them for its
own: it can miss objects that exist, get errors such as `DER_CANCELED`, or crash. Nothing can wait in a process that is
killed (`SIGKILL`, `SIGTERM` without a handler) or calls `os._exit`.

**When a server does not answer, a call can outlast that wait**, because it cannot be interrupted: a daemon thread is
then still inside libdaos when the process ends. With version 0.2.0 of the `daos` crate this could crash the exit. With
the only server of a 2.6.4 system paused while such threads were reading, 4 of 132 Python processes ended with SIGSEGV
instead of their exit status. With version 0.2.1 none of 132 did, and each took about 7 seconds to end. With a server
that answers no run crashed: 60 runs each with Python 3.11 and 3.12 on 2.6.4, and 120 each with 3.11, 3.12 and 3.13 on
2.8.1. A program whose exit status matters should still stop and join its threads before it ends.

## Behaviour

| Operation | On `daos://` |
|---|---|
| `get`, `get_range` | One read into the memory that is returned. A range past the end returns what exists, as on `file://`. |
| `get_into` | Reads into the caller's buffer, 16 MiB at a time. An object of another size is an error before anything is written; one that is rewritten during the read is an error too. |
| `put`, writers | Create the parent directories and write from the memory they are given. An existing object is deleted and made anew. **Not atomic**, see below. |
| `head`, `stat` | Size and modification time. The ETag is `daos-<size>-<mtime>`: it changes when the file is rewritten, but it is not a content hash. |
| `list` | As on `file://`: the prefix names a directory; recursive lists files only, otherwise subdirectories are listed with a trailing `/`. No order. Symbolic links are left out. |
| `delete` | An object that does not exist is success. A directory is an error, and so is a name that DAOS does not remove, see below. |
| `delete_prefix`, `mkdir`, `rmdir` | Work on real directories. A recursive delete in Python or `s3-cli` removes the objects and leaves the empty directories, as on `file://`. |
| `copy`, `rename` | Read and write the data through the client. A rename is a copy and a delete. |
| `create_container`, `delete_container` | `Unsupported`. |

Python has every operation above under its usual name, and `create_daos_writer(uri, options)` for a streaming writer.
`MultipartUploadWriter` is for `s3://` only.

Not supported yet: datasets and data loaders of s3dlio by `daos://` URI, object metadata, writer compression, and `*` in
URIs, except the `/*` at the end of a recursive delete (`s3-cli delete -r 'daos://pool/cont/dir/*'`).

**A `put` is not atomic.** It deletes the old file, makes a new one and writes it, so for a moment a reader finds no
object, an empty or a partial one, and a killed writer can leave any of these. S3 never shows this. It also applies to
the `latest.json` of a checkpoint, which only `file://` replaces atomically: read checkpoints after the writer has
finished. More in detail:

- The old object is deleted only when DAOS can create a new file in its directory. When it cannot, for example with too few
  servers for the object class, the `put` is an error and leaves the old object as it was.
- The new file has the object class, chunk size and permissions of any new file in its directory. It keeps none that
  were set on the old file, and none of its extended attributes.
- When several writers write one path at the same time, the last one to create it wins, and the object is that
  writer's alone. The others report success, but their data has no name any more and keeps its space: three writers
  that kept overwriting one 3 MiB object filled a pool of a few GB within ten seconds. Overwriting from one writer at a
  time leaves nothing behind. `daos fs check <pool> <container> --flags=print` counts such files and `--flags=remove`
  deletes them; it needs the container to itself.
- Something that is not a regular file is never replaced: a `put` on a directory or a symbolic link is an error.
- Overwriting costs more requests to DAOS than a new object, whatever the size. In a test with 2.8.1 it took about four
  times as long as a new object for 4 KiB, and about twice as long for 1 MiB.

**Files that another program has renamed over existing ones can resist a delete.** This concerns containers in the default
(relaxed) mode, which s3dlio mounts without distributed transactions (DTX). When another program has replaced a file by
renaming a new one over it on a mount with DTX (for example with `DFS_USE_DTX=1`), DAOS 2.6 and 2.8 cannot remove the name
without DTX for some time.

- `delete`, `delete_prefix`, `rmdir`, a `put` over the object and the delete at the end of a `rename` report this as an
  error, and the object keeps its content, unless the pool is full: then it is emptied. A recursive delete ends there:
  what it deleted before stays deleted. Run the call again with `DFS_USE_DTX=1` in the environment that starts the
  process: it then works.
- Do not count on waiting. In tests the state was over after 45 seconds in which nothing used the pool, and it was still
  there after 90 seconds while other containers of the pool were in use.
- Other programs can lose data here. On such a mount libdfs itself answers a removal with "no such entry", keeps the
  name and empties the file, and it creates a new empty file or directory in place of the existing one. The `daos` crate,
  from 0.2.2 on, looks at the name first.
- s3dlio does not make such files: its `rename` is a copy and a delete.

**When another program moves or replaces a directory, a read can still return the old files.** s3dlio keeps directories
open to find paths faster, and its reads (`get`, `head`, `stat`, `exists`, `list`) use them. Writes and deletes look up
every directory of their path each time, so after such a change they can work on another file than the one that was read
before. Set `S3DLIO_DAOS_DIR_CACHE=0` when other programs do this to directories that s3dlio reads; reads take longer
then. Directories behind a symbolic link are not kept.

Symbolic links in the directories of a path are followed. Before version 0.2.3 of the `daos` crate, some of them led to
the wrong directory, and a path that went on below a link to a file could crash the process. So s3dlio needs 0.2.3 or
newer.

**Errors** carry the URI, the DAOS call that failed and its error code. A missing file is "not found". A
missing pool or container is not: it is reported as an error, so that `delete` never takes a misspelt
container for a missing object. The exception is `s3dlio.exists()` in Python, which returns `False` for every
failure, on all backends: use `stat()` to tell the two apart. s3dlio does not retry failed calls.

## Replicated and erasure-coded containers

The object class is a property of the container or directory, chosen when it is created. s3dlio uses whatever is set
and has no option for it: `daos container create --type POSIX --properties rd_fac:1 --file-oclass EC_2P1GX <pool> <container>`.

Tested with the Python wheel on DAOS 2.6.4 and 2.8.1, five servers with one engine each, all of them RAM only and on one
machine: the classes DAOS chooses for `rd_fac` 0, 1 and 2, `EC_2P1`, `EC_2P2`, `EC_4P1`, `RP_2`, `RP_3`, server
checksums, and another cell and chunk size. Sizes one byte around the cell, stripe and chunk bounds, ranges across them and
overwrites were right on every one.

When a server dies:

- **Calls wait, they do not fail.** Within the redundancy of the container, reads and writes that ran while a server was
  killed all succeeded, but they stood still for 60 to 120 s, on 2.6.4 and 2.8.1, until DAOS gave up on the server. After
  that, reading 35 objects in a new process sometimes still took 4 to 7 s on 2.6.4 and 11 to 31 s on 2.8.1, instead of
  about 1 s.
- **More failures than `rd_fac`**, before a rebuild, make DAOS refuse the container: every call fails with `DER_RF`, never
  with "not found" (seen on 2.6.4, not tried on 2.8.1).
- **An explicit class needs its servers for every write.** With fewer servers than the class needs (five for
  `EC_4P1`), DAOS refuses to create a file: `EINVAL`, or `DER_INVAL` for a `put` over an existing object, on 2.6.4 and
  2.8.1. The object that the `put` was to replace stays as it was, and reads go on.
- **DAOS 2.8.1 can end the whole process on a write** when fewer targets than servers are left: libdaos stops with a
  failed assertion in `reserve_grp_by_rf`, which s3dlio cannot catch. One dead server is enough if every engine has only
  one target. Reads worked, and with two targets per engine writes did too (three servers, one dead). 2.6.4 has no such check.

**DAOS 2.6.4 can return an overwritten object with its old length.** If an erasure-coded object is overwritten with a
shorter one while fewer servers are left than its class needs (three servers, `rd_fac:1`, one down), the new data is
followed by zeros up to an old length, and no call reports an error. On a system with one target per engine this also
happened to objects that were overwritten before the server died. `daos fs copy` and plain libdfs calls do the same, so
it is not specific to s3dlio. It was not seen on 2.8.1, with replicated classes, or when the object was deleted before it
was written again. This is why a `put` of s3dlio deletes the old object instead of emptying it: with that, the same tests
on 2.6.4 read every object back right. Other programs that write to the container can still run into it.

**DAOS 2.6.4 does not always report lost data.** After two servers had died one after the other, with a rebuild in
between, some `EC_4P1` objects came back shortened or with zeros in them, without an error, while DAOS called the container
healthy. `daos fs copy` returned the same.

## Consistency modes

Containers in the default (relaxed) mode and those created with `--mode balanced` can both be used; there is nothing to
set. The functional test passed on both, on DAOS 2.6.4 and 2.8.1. With one of five servers dead, a balanced container could
be read and written on 2.6.4 and read on 2.8.1 (for writes there, see above). The measurements below used relaxed
containers only.

The first mount of a balanced container in a process makes libdfs log one error, `Can't use non-balanced mount flag on a
POSIX container created with balanced mode`. s3dlio then mounts it in balanced mode, so the message can be ignored. DAOS
writes its log to standard output unless `D_LOG_FILE` names a file: set it when a program reads the output of `s3-cli`.

## Performance

Measured with the Python wheel on one small system, to compare ways to reach the same files. **It does not show what DAOS
can do:** DAOS 2.8.1 with four targets, each a file on a virtual disk, no replicas, TCP, and one client process with six
cores on the same virtual machine. Every number is the median of three runs of 0.5 to 1 s; dfuse ran without caching.

Reads, with 1 / 4 / 16 threads:

| | 4 KiB, files/s | 128 KiB, files/s | 1 MiB, MiB/s | 16 MiB, MiB/s |
|---|---|---|---|---|
| s3dlio, `daos://` | 640 / 1812 / 2022 | 456 / 1145 / 1611 | 230 / 580 / 821 | 855 / 1159 / 1382 |
| libdfs from Python (ctypes) | 666 / 1642 / 1808 | 476 / 1229 / 1707 | 243 / 550 / 759 | 828 / 1055 / 979 |
| Python `open()` on dfuse | 192 / 476 / 561 | 170 / 443 / 550 | 111 / 289 / 423 | 234 / 666 / 938 |
| s3dlio, `file://` on dfuse | 79 / 189 / 214 | 73 / 180 / 203 | 58 / 152 / 185 | 200 / 564 / 672 |

Writes of new files, with 1 / 4 / 16 threads:

| | 4 KiB, files/s | 128 KiB, files/s | 1 MiB, MiB/s |
|---|---|---|---|
| s3dlio, `daos://` | 138 / 375 / 697 | 89 / 274 / 570 | 54 / 172 / 324 |
| libdfs from Python (ctypes) | 155 / 380 / 1004 | 99 / 264 / 654 | 58 / 181 / 375 |
| Python `open()` on dfuse | 56 / 144 / 172 | 64 / 129 / 168 | 33 / 96 / 118 |
| s3dlio, `file://` on dfuse | 55 / 144 / 149 | 40 / 109 / 155 | 30 / 76 / 83 |

- `daos://` was 1.4 to 4 times as fast as `open()` on dfuse. With one and four threads it was within 15% of plain libdfs calls.
  With 16 threads its writes were up to 30% slower than those.
- **More calls at once than about two per core make DAOS slower, not faster.** A thread that waits in libdfs polls a network
  context that all threads of the process share, and spins when a thread before it has lost its core. With 64 threads
  and a limit of 64, reads of 4 KiB fell from about 2,000 to 230 files/s, and calls of libdfs without s3dlio fell the same
  way. The default of `S3DLIO_DAOS_MAX_IN_FLIGHT` avoids this: with 64 threads, reads and writes stayed as fast as with 16.
- **Several processes on the same cores need a lower limit**, because each has its own: four processes on six cores read
  128 KiB files at 527 files/s each with a limit of 2, and at 389 with 12. Set it to about twice the cores divided by the
  processes, or give every process its own cores: then the default is right.
- **A listing asks DAOS for the type of every entry, but not for its size.** 4,000 files in one directory took 0.5 s
  (median of five runs, measured later, with version 0.2.0 of the crate).
- **Overwrites and deletes are slower with version 0.2.3 of the crate than with 0.2.1.** They look up every directory of the
  path each time, and check a name before they remove it. On the same system, with one and four threads, overwriting
  objects of 4 KiB and 1 MiB took 16 to 25% longer (29 instead of 24 ms for 4 KiB and one thread), deleting them one by
  one 20 to 25%, and a recursive delete 27 to 48% (medians of five runs). Reads and new objects took about as long as
  before. The tables above were not measured again.
- **Waiting costs CPU time.** libdfs polls: one thread that reads keeps one core busy all the time.
- **A `get` is one call.** Large objects are faster in parallel ranges: 128 MiB took a `get` 748 MiB/s, and eight
  `get_range` calls of 16 MiB at once 1,235 MiB/s.
- Now and then all 16 MiB reads of a process stood still for 1 to 2 s, about once in one or two minutes of reading. Plain
  libdfs calls did it too. The cause is not known; there were no TCP timeouts.

## Sharing a container with an S3 gateway

A gateway that stores objects as DFS files (the VersityGW DAOS backend, for example) can serve the same
container, but it keeps ETags and checksums in extended attributes that this backend does not read or
write. **Write each path from one side only:**

- A file written through `daos://` has no stored ETag for the gateway to return.
- Temporary directories of the gateway show up in `daos://` listings.

## Zero copy

No path copies the payload. `libdfs` moves it between the network and the memory of the caller:
`get` allocates the returned buffer once, `get_into` and all writes allocate nothing of the size of the object.
`tests/daos_zero_copy.rs` counts the allocations.

## Settings

See [Environment Variables](Environment_Variables.md#daos-configuration). At most
`S3DLIO_DAOS_MAX_IN_FLIGHT` libdfs calls run at once in a process: two per core that the process may use, and no more
than 64, see [Performance](#performance). A blocking call cannot be interrupted: when a caller gives up on an operation,
its call still counts until it returns.

## Testing without DAOS

```bash
cargo test --features daos-mock --lib daos
cargo test --features daos-mock --test daos_zero_copy --test daos_fork --test daos_no_library
```

`daos-mock` is for tests only. Never enable it in a build that you ship.
