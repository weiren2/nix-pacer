# Architecture & Design

This document describes the problem `pacer` solves, the runtime architecture of its scheduler, telemetry probe, and Nix worker supervisor, and the consolidated SQLite Schema v1 persistence layer (`src/store/schema.sql`) powering profiling, failure logs, Perfetto traces, and fleet profile bundles.

For exact scaling formulas, mathematical derivations, and control-loop thresholds, see [Design Decisions & Algorithms](algorithms.md). For operator workflows and CLI flags, see [Usage & Configuration Guide](usage.md).

---

## 1. The Core Problem

Nix's built-in concurrency model relies on two static numbers: `max-jobs` and `cores`. That works well when downloading binary substitutes, but breaks down when compiling large closures locally:

- **Static concurrency cannot serve both extremes.** Setting `max-jobs = 1` leaves CPU cores idle whenever small or single-threaded packages could overlap. Raising `max-jobs` either crushes heavy C++/Rust builds down to a handful of cores or lets multiple memory-heavy compilers and LTO linkers collide and exhaust RAM.
- **Derivations vary wildly in scale and parallelism.** A single NixOS closure mixes sub-second wrapper scripts, single-threaded Python wheel unpackers, mid-scale tools that top out at 4–6 threads, and massive multi-core CUDA/LLVM builds. Giving every job the same core share wastes threads on serial packages while starving critical-path compiles.
- **Memory spikes are uneven and bursty.** A package may spend minutes using modest memory during compilation and then spike dramatically during LTO linking or parallel tests. Hard `MemoryMax` walls on `nix-daemon` either waste memory most of the time or trigger premature OOM kills.
- **Interactive and PGO workloads need whole-host awareness.** Profile-Guided Optimization builds (like Firefox) produce noisier profiles when competing against sibling compiles or background CPU load—while unrelated desktop I/O or separate storage pools should not falsely throttle builds.
- **Different build failures require different responses.** An OOM kill or parallel test race should retry solo with lower concurrency, a deterministic compiler/linker error should fail fast with zero retries, and `ENOSPC` must halt immediately.

`pacer` moves concurrency orchestration above individual `nix build` invocations: it parses the unbuilt derivation graph once, monitors live host and per-build telemetry, and launches each derivation as an isolated single-job worker with a dynamically planned core budget.

---

## 2. High-Level System Pipeline

```mermaid
flowchart LR
  EVAL["1. Evaluate & Plan (nix eval, dry-run, ATerm)"]
  DAG["2. Build DAG & Classify (BuildKind + PolicyMatcher + SQLite)"]
  CTRL["3. SchedulerEngine & RunState (Admission + Stateless Sizer)"]
  WORK["4. Isolated Workers (nix build --max-jobs 1 --cores N)"]
  REC["5. Classify, Log & Commit (Retries + Atomic SQLite Tx)"]
  ACT["6. Pin & Activate (GC Root + switch/copy)"]
  OBS["7. Inspect & Share (trace JSON + profile bundles v2)"]

  EVAL --> DAG --> CTRL --> WORK --> REC
  REC -- "retry or unblock dependents" --> CTRL
  REC -- "all outputs realized" --> ACT
  REC -. "SQLite samples, logs & telemetry" .-> OBS
```

1. **Evaluate & Plan**: Resolves the target derivation (with stale `eval-cache` recovery if GC deleted the `.drv`), immediately pins the bare `top_drv` (`.drv` file itself) as an indirect GC root in `<state_dir>/gcroots` (with a one-shot `--option eval-cache false` retry if GC raced between eval and pin), queries unbuilt derivations via `nix build --dry-run`, prefetches and GC-roots binary substitutes in bulk, and parses unbuilt `.drv` files directly with a native ATerm parser (`src/nix/aterm.rs`) to extract `builder`, `builder_args`, exact output edges, FOD status, PGO markers, `preferLocalBuild`, `allowSubstitutes`, `big-parallel`, and CUDA/ROCm inputs.
2. **Build DAG & Classify**: Builds the unbuilt dependency graph (`BuildDag`), classifies each node's `BuildKind`, lightweight fast-lane eligibility, scheduling mode (`Manual > Empirical > Heuristic > Default`), manual core bounds, `BuildTiming`, and dynamic `[heavy]` status via `PolicyMatcher` + `classify`, and runs a transient reverse-topological bitset pass computing bottom-up critical-path durations, exact transitive `downstream_compute_count`, and exact `downstream_compute_work_sec`.
3. **Single-Writer Control Loop (`SchedulerEngine` + `RunState`)**: Continuously samples host RAM/swap/PSI/ARC, host/slice CPU contention (`user.slice`/`system.slice` CPU PSI and `non_build_busy_cores`), and per-build cgroup v2 metrics (including a 2-second sliding CPU-rate window for `peak_active_cores`), drives the 4-band pressure controller and drain barrier, tracks sticky post-fixup safe-tail states, resolves live mid-run package timing from updated profiles, and dispatches planned batches through `AdmissionController::plan_next_launches` and `sizer::plan_ready_batch`.
4. **Isolated Workers**: Runs each derivation as an isolated `nix build --max-jobs 1 --cores <N>` child process in its own process group while streaming structured `internal-json` build logs and tracking per-build phases and cgroup peaks.
5. **Classify, Log & Commit**: Categorizes failures across five tiers, writes failure log tails under `~/.local/state/pacer/logs/`, evicts finished cgroups from probe caches, and atomically commits `drv_state`, `build_samples`, and recomputed `pkg_profiles` in a single SQLite transaction.
6. **Pin & Activate**: Holds durable indirect GC roots (`--out-link` under `$XDG_STATE_HOME/pacer/gcroots/`) across `top_drv` (`.drv` closure), prefetched substitutes, realized intermediate builds, and the final top-level closure through local or remote (`--target-host`) activation so concurrent `nix-collect-garbage` cannot reap unbuilt derivations or realized outputs mid-run.
7. **Inspect & Share**: Exposes recorded runs and profiles to read-only CLI inspection tools (`pacer trace`, `pacer profile report/inspect/suggest/export`, `pacer status`, `pacer doctor`).

---

## 3. Scheduling Model Overview

Rather than grouping packages into hardware-dependent classes ("small", "heavy-mem"), `pacer` keeps three concerns independent: **behavioral mode & static `BuildKind`** (`PolicyMatcher` / `heuristics`), **host-independent physical profiles** (`pkg_profiles` in SQLite and shareable `pacer-profile-bundle/v2`), and **live host capabilities** probed continuously at runtime. Memory heaviness (`is_mem_heavy`) is always evaluated dynamically against the current host's RAM; see [Design Decisions & Algorithms](algorithms.md#1-key-design-decisions) for the full rationale and formulas.

---

## 4. Scheduler Engine, `AdmissionController` & Stateless `Sizer`

`SchedulerEngine` (`src/scheduler/engine/`) is implemented as a single-writer async actor with zero shared mutexes around scheduling or persistence state. All mutable per-run state lives in a private `RunState` struct (`dag`, `metas`, `profiles`, `caps`, `snapshot`, `admission`, `drain`, `running_trackers`, `join_set`, `intermediate_gcroots`, `top_gcroot`, `telemetry_buffer`, and counters).

### Clean Separation: `AdmissionController` vs. `Sizer`

Dispatch is split cleanly into two cooperating modules with strict responsibility boundaries:

- **`AdmissionController::plan_next_launches` (`src/control/admission/`)**: Owns all stateful policy gates, pressure bands, drain barriers, pacing timers, and memory headroom conservation. Each dispatch pass runs in four stages:
  1. **`Exclusive` & idle-host top `force_solo` gates**: Enforces `DrainController`, `MemoryExhaustedHalt`, `UidPoolExhausted`, and `Red`/`Critical`, and evaluates `Exclusive` or idle-host top `force_solo` builds solo (precedes fast lanes because `Exclusive` blocks `Fetch`/`Lightweight` via `DrainTarget`).
  2. **Fast-lane (`Fetch` then `Lightweight`) admission**: Dispatches eligible `Fetch` and `Lightweight` fast-lane builds up to `fetch_cap` / `lightweight_cap` (`0c` compute footprint, `128 MiB` RAM each, exempt from `YellowPacing` and `ArcRampPacing`).
  3. **Eligible compute filtering & stateless batch planning**: Filters ready compute builds (excluding fast-lane, `force_solo`, and heavy peers when `Yellow` already has a heavy build running) and delegates core sizing to `sizer::plan_ready_batch`.
  4. **Ordered commit against virtual headroom**: Walks the winning batch in order against running virtual RAM/direct-RAM/core headroom and Yellow/ARC pacing gates without ever silently crushing a build below `min_parallel_cores`. If `plan_ready_batch` returns empty while zero compute builds are active, falls back to `evaluate_solo_progress` (disk-only solo swap spill + 120s anti-starvation guard).
- **`sizer::plan_ready_batch` (`src/control/sizer/`)**: 100% pure, stateless math with zero timers, drain state, or pressure state. Computes `pool_min_parallel_cores`, `resolve_core_bounds`, `min_parallel_cores` (including the cold-start choke-point floor), RAM-blocked vs. core-blocked decisions (holding cores with short-build backfill when under-floor, or active-host core-concentration `WaitForCores` with strictly duration-bounded backfill; skipping RAM-blocked giants while `ReservedGiant` drains RAM at `min_parallel_cores`), idle-host `k == 1` Solo scoring with margin guard, and joint-RAM batch width selection with idle-core tail accounting and marginal-gain core distribution.

### Main Control Loop & Safe Tail-Phase Release

The main `tokio::select!` loop multiplexes six event sources:

- **Signal cancellation**: graceful (`SIGTERM`) and forced (`SIGKILL`) tokens via `BuildCancel`.
- **Live worker events**: `WorkerEvent::Started` and `WorkerEvent::PhaseChanged` streamed from `LogStreamParser`. `ActiveBuild::update_phase` latches `in_safe_tail = true` upon entering a safe tail phase (`fixupPhase`, `distPhase`, `stripPhase`, `pythonOutputDistPhase`), triggering `try_dispatch` immediately as `active_core_footprint()` drops to at most `1` core and unmaterialized RAM forecasts release. `in_safe_tail` persists across custom post-fixup hooks (such as `postPatchMkspecs`) and resets automatically if an explicit compute or check phase (such as `installCheckPhase`) runs afterward.
- **Worker completions (`JoinSet`)**: drains any buffered worker events first so trailing phase transitions are never lost, calls `probe.evict_drv_cgroup(&drv_hash)`, reconciles telemetry (passing `node.build_kind.default_parallel_fraction()` into `aggregate_profile_with_fallback`), persists atomically, updates in-memory profiles (used immediately by `resolve_node_timing` on remaining ready builds), and dispatches newly unblocked dependents.
- **System poll (`500ms`)**: refreshes host RAM, swap, PSI, ZFS ARC, CPU busyness, `user.slice`/`system.slice` CPU PSI, and `non_build_busy_cores`; updates pressure hysteresis, critical preemption checks (excluding fast-lane builds), and `DrainController` barriers (evaluating `TopReadyJob.min_mem_bytes` at `min_parallel_cores`); captures 1-second `RunTelemetrySample` rows flushed to SQLite in batches of 10.
- **Cgroup poll (`200ms`, active only while workers are running)**: samples each active build's cgroup v2 stats, updates the 2.0-second sliding CPU-rate window (`VecDeque<(elapsed_sec, total_cpu_sec)>`) for `peak_active_cores`, tracks build-phase CPU deltas, and updates live `ram_commit_bytes` for admission conservation.
- **UI refresh (`100ms`)**: renders live snapshots to `AnsiUi` (inline footer preserving scrollback, immediately stripping finished rows on completion events), `PlainUi`, or `JsonUi`.

### Suspend-Safe Wall Clocks

Because Linux `CLOCK_MONOTONIC` pauses during system suspend while real wall time and `journalctl` advance, `RunState::now_unix` and `RunState::now_unix_ms` compute `SystemTime::now().max(virtual_time)`. This keeps persisted SQLite timestamps and `journalctl --since` OOM queries accurate across laptop/workstation sleep while preserving deterministic virtual time under Tokio paused-clock simulator tests.

---

## 5. Live Telemetry & Cgroup v2 Attribution

```mermaid
flowchart TD
  SYS["Host Probes (/proc/meminfo, /proc/swaps, zram, zswap, /proc/stat, ZFS arcstats)"]
  PSI_CG["Build & Slice Cgroups (nix-build.slice io.pressure & cpu.stat, user.slice & system.slice cpu.pressure)"]
  PSI_GL["Global PSI (/proc/pressure/memory, /proc/pressure/cpu, corroborated /proc/pressure/io)"]
  DRV_CG["Per-Build Cgroups (nix-build@32-hash-uid under nix-daemon.service)"]
  PROC["Solo Fallback (/proc nixbld UIDs + daemon cgroup PIDs)"]

  SYS --> SNAP["SystemSnapshot"]
  PSI_CG --> SNAP
  PSI_GL --> SNAP
  SNAP --> PRES["PressureController & AdmissionController"]

  DRV_CG -- "populated match + liveness cache" --> TRACK["RunningBuildTracker (2s peak_active_cores)"]
  PROC -- "only when cgroups unavailable & solo" --> TRACK
  TRACK --> PRES
  TRACK --> DB["SQLite Schema v1 (build_samples + pkg_profiles + run_telemetry)"]
```

### Per-Derivation Cgroup v2 Discovery & Stale-Cgroup Defense

With Nix >= 2.36 and `use-cgroups = true`, `nix-daemon` places each active build inside a `nix-build@<32-char-drv-hash>-<uid>` cgroup under `nix-daemon.service`. Interrupted runs or daemon restarts can occasionally leave behind empty leftover `nix-build@*` directories in sysfs that still pin stale file cache or old `memory.peak` watermarks. `LinuxProbe` (`src/probe/linux.rs`, `src/probe/cgroup.rs`, `src/probe/procfs.rs`) defends against stale-cgroup poisoning at four layers:

1. **Populated-cgroup preference**: `find_drv_cgroup_dir` scans via `read_dir` (never `inotify`, which `kernfs` does not support), checks `cgroup.events` (`populated 1`) or `pids.current > 0`, **ignores explicitly unpopulated directories**, and breaks ties by newest directory modification time.
2. **Cached liveness check & re-scan**: Before reusing a cached path for `drv_hash`, `is_cached_cgroup_live` verifies the directory is still populated; if emptied or torn down (`ENOENT`/`ENODEV`), it evicts the cache entry and re-scans so retries under a different `nixbld` UID immediately bind to the new cgroup.
3. **Completion eviction**: `SchedulerEngine::handle_build_completion` explicitly calls `probe.evict_drv_cgroup(&drv_hash)` on every build finish, retry, preemption, or panic.
4. **Zero-activity snapshot filtering**: `RunningBuildTracker::record_sample` drops zero-activity snapshots (`pids == 0`, `live_commit == 0`, `cpu == 0`, `oom_kill == 0`), and `to_summary` stores `None` rather than `0` when no positive peak memory was observed.

When per-derivation cgroups are unavailable and a build runs solo (with `running_trackers.len() == 1` across all builds, including fast-lane builds, so attribution is never contaminated), `LinuxProbe` falls back to `proc_solo` (scanning `/proc` for both static `nixbld*` UIDs and non-root PIDs in `nix-daemon`'s cgroup tree for `auto-allocate-uids`). Short builds finishing in `< 0.2s`—or `< 1.0s` without a cgroup sample before exit when cgroups are enabled—are classified cleanly as `TelemetryCompleteness::WallOnly`.

### Cgroup-Scoped Build I/O PSI

Global `/proc/pressure/io` aggregates every process and storage pool on the host—meaning an idle `io_uring` desktop application or a backup scrubbing a separate HDD pool can push global I/O PSI above 50–80% while builds on an NVMe store are completely idle.

`LinuxProbe` reads cgroup-scoped `io.pressure` directly from the Nix build hierarchy (`nix-build.slice/io.pressure`, falling back to `nix-daemon.service/io.pressure`) into `SystemSnapshot.build_io_psi`. `PressureController` prefers `build_io_psi` whenever present; when unavailable, global `/proc/pressure/io` is only allowed to escalate or block de-escalation if corroborated by memory PSI (`some_avg10 >= 2.0` or `full_avg10 >= 0.5`) or active disk swapout (`>= 1 MiB/s`). Both `run_telemetry.psi_io_full10` (exported in `pacer trace`) and `UiSnapshot.psi_io_full10` likewise record cgroup-scoped `build_io_psi` when available, falling back to global `/proc/pressure/io`.

### CPU Contention Telemetry & Daemon Priority Probes

Alongside memory and build-scoped I/O PSI, `LinuxProbe` collects lightweight cgroup v2 and systemd scheduling signals with zero extra polling subprocesses:

- **Interactive & system CPU PSI**: Reads `/sys/fs/cgroup/user.slice/cpu.pressure` (`user_psi_cpu`) directly to observe desktop/user stall latency unpolluted by build workers. Reads `/sys/fs/cgroup/system.slice/cpu.pressure` (`system_psi_cpu`) strictly when `dedicated_build_slice == true` (otherwise omitted, because `nix-daemon.service` shares `system.slice`).
- **Non-build busy cores (`non_build_busy_cores`)**: Maintains a 5-second rolling `CgroupCpuBusyWindow` over `<nix-build.slice|nix-daemon.service>/cpu.stat` (`usage_usec`) alongside the host `/proc/stat` `CpuBusyWindow` (seeded at startup), computing `max(0.0, host_cpu_busy_ratio * online_threads - build_busy_cores)` to isolate non-build OS/service CPU demand from build utilization.
- **Daemon scheduling priority**: Extends the single startup `systemctl show nix-daemon.service` call with `CPUWeight,Nice,CPUSchedulingPolicy,IOWeight` and reads `cpu.weight`/`io.weight` from the top-level dedicated slice under `/sys/fs/cgroup` (e.g. `nix.slice` when `nix-daemon.service` runs in `nix.slice/nix-build.slice`, since cgroup v2 weights arbitrate between immediate siblings of `user.slice`), falling back to the build slice, `nix-daemon.service`, and unit properties, alongside `/sys/fs/cgroup/user.slice/cpu.weight` so `pacer doctor` can verify whether builds are deprioritized relative to interactive workloads.

### Hardware Capability & Swap-Topology Probes

- **Effective CPU threads (`cpuset`) & online CPUs**: Walks `cpuset.cpus.effective` from `nix-daemon.service` and its systemd slice ancestors (expanding nested slice paths per `systemd.slice(5)`) up to `/sys/fs/cgroup`, falling back to caller cgroup and `available_parallelism()`. Setting `AllowedCPUs=` on `nix-build.slice` is respected automatically, while `online_threads` tracks unconstrained online CPUs from `/sys/devices/system/cpu/online` (falling back to `/proc/stat`).
- **Swap topology**: Inspects `/proc/swaps`, `/sys/block/zram*/mm_stat`, and `/sys/module/zswap/parameters/enabled` to classify `None`, `DiskOnly`, `ZramOnly`, or `Hybrid`.
- **Quiet-host CPU window**: Seeds a 5-second rolling `/proc/stat` `CpuBusyWindow` at probe startup so `quietGate` has a baseline immediately and guards against SMP `iowait` tick regressions via `saturating_sub`.

---

## 6. Nix Isolation, Multi-User Detection & Lifecycle Safety

### Startup Probes & Multi-User `nixbld` Detection

`cmd_execute` probes host and daemon capabilities once and passes them into `SchedulerEngine` via `preprobed_capabilities` so startup never spawns duplicate `nix config show` or `systemctl show` subprocesses:

- **Trust verification**: Queries `nix store info --json` (falling back to `nix store ping --json`). Build commands fail fast when untrusted; read-only commands (`plan`, `doctor`, `profile`, `status`, `trace`) do not require trust.
- **Daemon configuration**: Runs `nix config show --json` with `NIX_USER_CONF_FILES=""` and `NIX_CONFIG` removed to observe authoritative daemon settings (`use-cgroups`, `experimental-features`, `auto-allocate-uids`, `build-users-group`, `cores`, `max-jobs`, `builders`).
- **Multi-user `nixbld` fallback**: Nix defaults `build-users-group` to `"nixbld"` only when running as `root` and reports `""` to unprivileged clients when not explicitly set in `nix.conf`. When `nix-daemon` is active (daemon store URI or live daemon socket) and `auto-allocate-uids = false` while `nix config show` reports an empty `build-users-group`, `pacer` parses `/etc/nix/nix.conf` (respecting comments, backslash continuations, cycle-guarded `include`/`!include` directives, and explicit empty `build-users-group =`) and counts static build users from `/etc/group` and `/etc/passwd`.

### Worker Isolation & Structured Log Parsing

- **Surgical `NIX_CONFIG` sanitization**: Preserves user settings (`access-tokens`, `extra-substituters`, `experimental-features`) while stripping only scheduler-managed keys (`max-jobs`, `cores`, `builders`, `extra-builders`, `keep-going`, `log-format`, `use-cgroups`, `timeout`, `max-silent-time`, and `build-*` aliases), preserving multiline `\` continuations atomically.
- **Isolated workers**: Every worker runs `nix build --max-jobs 1 --cores <N> --option builders "" --log-format internal-json -v -L` in its own Unix process group.
- **Keyed `LogStreamParser` (`src/nix/log_stream.rs`)**: Binds to the `actBuild` (`105`) `activity_id` matching the target `.drv` so foreign activity frames cannot pollute phase timings or flags. Guards phase transitions and flag scans with a post-`stop` flag, ignores phase/flag scanning on Nix `msg` frames once bound to the target activity, captures ordered Unix-ms `PhaseSpan` timelines (passed via `BuildOutcome.phase_timeline` to `RunningBuildTracker`), detects CUDA (`nvcc`, `ptxas`, `Building CUDA object`, `Linking CUDA`), ROCm, LTO, PGO, `pytest-xdist`, and parallel `make` races, and retains a bounded 256 KiB FIFO log ring buffer.

### Locking, GC Roots & Activation Teardown

- **Single-instance run lock**: Non-blocking `flock` at `$XDG_STATE_HOME/pacer/run.lock` prevents overlapping runs from fighting over memory and CPU.
- **Durable indirect GC roots & stale-root sweeping**: All active-run indirect GC roots live under `<state_dir>/gcroots` (default `$XDG_STATE_HOME/pacer/gcroots/`, colocated with `state.db` and `run.lock`) rather than volatile `$XDG_RUNTIME_DIR`, so `systemd-logind` never wipes live roots when a non-lingering SSH session closes during a detached build. Immediately after `eval_toplevel`, `pin_drv_path` registers an indirect root on the bare `top_drv` path via `nix build --max-jobs 0 --option builders "" --option substitute false --out-link <link> <top_drv>` (a `DerivedPath::Opaque` no-op in Nix 2.15+/Lix that pins the `.drv` file itself without building outputs, verified via `read_link`), protecting the entire transitive `inputDrvs` and `inputSrcs` closure even when `keep-derivations = false` and `keep-outputs = false` (re-evaluating once with `--option eval-cache false` if GC raced between eval and pin). `prefetch_substitutes` pins every prefetched batch via `--out-link`, and each build worker pins realized outputs atomically via `--out-link`, keeping all roots alive until `resolve_out_path` and activation finish. Immediately after acquiring `RunLock`, `sweep_stale_gcroots` removes leftover `gcroot-<dead-pid>-*` symlinks from both `<state_dir>/gcroots` and legacy `$XDG_RUNTIME_DIR/pacer` without touching live PIDs or unrelated files.
- **Cancellable activation**: `src/nix/activate.rs` tracks `sudo` / `ssh -t` activation children in isolated process groups and emits a clear stderr notice if cancelling a setuid `sudo` process returns `EPERM`.

---

## 7. Failure Classification, Retries & Persistent Failure Logs

When a worker exits non-zero, `src/scheduler/classify.rs` evaluates a strict 5-tier cascade on the active/final phase tail (ignoring harmless earlier `configurePhase` probes):

| Tier | Failure Class | Signals | Action (`src/scheduler/retry.rs`) |
| --- | --- | --- | --- |
| **1a** | `DiskFull` | `No space left on device`, `ENOSPC`, `write error: No space` | Halts scheduling immediately (`aborted_disk_full`), records `Interrupted` (never poisoning `drv_state`), and skips `pkg_profiles` re-aggregation while keeping the `build_samples` row for `pacer trace`. |
| **1b** | `StorePathMissing` | Pre-build Nix error (`failed_phase` absent) matching `don't know how to build these paths:`, `failed to obtain derivation of`, `path '/nix/store/....drv' is not valid`, or `opening file '/nix/store/....drv': No such file or directory` | **0 retries.** Emits an actionable warning, halts scheduling (`partial_failed`), persists `Interrupted` so the next run re-instantiates cleanly without `--retry-failed`, and skips `pkg_profiles` re-aggregation while keeping the `build_samples` row for `pacer trace`. |
| **2** | `DeterministicCompile` | Non-check phase without direct OOM signal matching compiler/linker/patch/FOD signatures (`undefined reference to`, `ld.lld: error: undefined symbol:`, `error: linking with`, `error[E0...]`, `CMake Error`, `meson.build:...ERROR:`, `nvcc fatal`, `hash mismatch in fixed-output derivation`, `Hunk #N FAILED`, etc.) | **0 retries.** Marks `FailedPermanent`, prunes only transitive dependents, lets unrelated branches continue. |
| **3** | `OomOrResource` | Per-drv cgroup `memory.events` `oom_kill > 0`, `journalctl -k` `task_memcg` match, exit `137`, OOM log signatures (GCC/Clang/LLVM `Killed`, Rust `fatal runtime error: out of memory`, V8/Node heap OOM, JVM `OutOfMemoryError`, `std::bad_alloc`, `failed: signal: 9`), or shared-slice OOM delta fallback | Retries **solo** with halved cores (`max(1, prev_cores / 2)`) and escalating memory multiplier (`1.25x` → `1.50x` → `1.75x` → `2.00x`). |
| **4** | `TransientFlaky` | Check/profiling phase failure, test-runner failure (`FAILED tests/`, `ctest`, `test result: FAILED.`, `BrokenPipeError`, `xvfb-run`, `profileserver.py`), `EAGAIN`, FOD `curl` network error, or parallel `make` race (`jobserver`, `text file busy`, `cannot open output file ... No such file`) | Retries **solo** capped to `safe_retry_cap(T)` (dropping immediately to `1` core on parallel `make` races or the final attempt). `Fetch` retries at 1 core without draining compute siblings. |
| **5** | `Unknown` | Anything else | Allows at most 1 solo retry if the failure ran concurrently or above `safe_retry_cap(T)`—unless the normalized 64-bit FNV-1a tail hash matches an earlier attempt or prior run (`drv_state.last_tail_hash`), in which case it fails permanently immediately. |

Every failed attempt writes a sanitized log file under `<state_dir>/logs/run-<run_id>-<pkg>-<hash8>-a<attempt>.log` and records `log_path` in `build_samples`, `FailureReport`, UI events, end-of-run summaries, and Perfetto trace spans.

---

## 8. SQLite Persistence (Schema v1), Traces & Fleet Bundles

All local state is stored in `$XDG_STATE_HOME/pacer/state.db` in WAL mode (`synchronous = NORMAL`, `foreign_keys = ON`, `busy_timeout = 5000ms`).

### Single Consolidated Schema & Version Check

- A single canonical schema (`src/store/schema.sql`, `PRAGMA user_version = 1`) is embedded directly into `src/store/db.rs` via `include_str!("schema.sql")` (`CURRENT_SCHEMA_VERSION = 1`). This keeps the storage layer strictly acyclic (`store -> types`) with no migration runner or upward dependency on the profiler.
- On `Store::open`, a fresh empty database (`user_version == 0` with zero user tables in `sqlite_master`) is initialized automatically by applying `schema.sql` and stamping `PRAGMA user_version = 1` inside an `IMMEDIATE` transaction. A non-empty `user_version == 0` foreign SQLite file returns `StoreError::UninitializedSchema` without modifying it.
- Opening a database whose `user_version != 1` (either via `Store::open` or `Store::open_read_only`) fails cleanly with `StoreError::IncompatibleSchemaVersion { found, expected: 1 }`, advising the operator to back up or remove `state.db` (`mv state.db state.db.bak`) so `pacer` can initialize a fresh Schema v1 database. To carry learned package profiles across an early-dev schema reset, export them first with the previous binary (`pacer profile export -o backup.json`) and re-import afterward (`pacer profile import backup.json`), as `pacer-profile-bundle/v2` is independent of the SQLite schema.
- `Store::open_read_only` serves read-only CLI inspection commands (`plan`, `profile`, `status`, `trace`, `doctor`) directly without creating files or mutating the database, falling back to SQLite URI `?mode=ro&immutable=1` inside read-only directories when no active `-wal` file exists.
- Each build completion persists `drv_state`, `build_samples`, and recomputed `pkg_profiles` atomically via `Store::commit_build_completion`.

### Database Schema (v1)

| Table | Role | Key Columns |
| --- | --- | --- |
| `runs` | Audit log of invocations (`plan`, `build`, `switch`, `test`, `boot`). | `run_id`, `flake_ref`, `target_host`, `action`, `top_drv`, `started_at`, `finished_at`, `outcome` |
| `drv_state` | Fast-fail cache for permanently failed derivations and interrupted runs (Nix remains truth for realized outputs). | `drv_path`, `pkg_key`, `status`, `attempts`, `last_failure_class`, `last_tail_hash`, `last_error_excerpt`, `updated_at` |
| `build_samples` | Raw per-attempt telemetry, phases, peak active cores, memory/CPU/swap peaks, sub-second timestamps, phase timelines, and failure log paths. | `sample_id`, `run_id`, `drv_path`, `pkg_key`, `assigned_mode`, `assigned_cores`, `wall_sec`, `phase_durations_json`, `cpu_user_sec`, `cpu_sys_sec`, `build_phase_cpu_sec`, `peak_active_cores`, `peak_total_mem_bytes`, `peak_swap_bytes`, `peak_pids`, `telemetry_completeness`, `oom_killed`, `started_ms`, `finished_ms`, `phase_timeline_json`, `log_path`, `finished_at` |
| `pkg_profiles` | Host-independent aggregated timing, scaling, and memory profile per normalized `pkg_key`. | `pkg_key`, `sample_count`, `serial_sec`, `parallel_work_sec`, `peak_active_cores`, `max_useful_cores`, `peak_commit_bytes`, `p95_peak_swap_bytes`, `base_mem_bytes`, `mem_per_core_bytes`, `single_point_ref_cores`, `is_calibrated`, `max_tested_cores`, `oversubscription_max`, `is_oversubscriber`, `observed_mode`, `observed_pgo`, `accelerator`, `flaky_rate`, `consecutive_clean_passes`, `oom_rate`, `last_oom_cores`, `last_oom_host_mem_bytes`, `confidence`, `builds_since_mode_change`, `last_mode_change_at`, `updated_at` |
| `run_telemetry` | 1-second host/scheduler time-series per run, indexed by `(run_id, t_ms)`, `ON DELETE CASCADE` on `runs`. | `run_id`, `t_ms`, `pressure_band`, `active_jobs`, `cores_used`, `core_budget`, `mem_avail_bytes`, `effective_ram_bytes`, `admit_budget_bytes`, `arc_size_bytes`, `arc_reclaim_bytes`, `disk_swap_used`, `zram_used`, `psi_mem_some10`, `psi_mem_full10`, `psi_io_full10`, `cpu_busy_ratio`, `psi_cpu_some10`, `user_psi_cpu_some10`, `system_psi_cpu_some10`, `non_build_busy_cores` |

### Trace Exporter & Fleet Profile Bundles

- **Trace exporter (`src/profiler/trace.rs`)**: Pure `serde_json` generator emitting `pacer-trace/v1` Chrome Trace Event JSON. Assigns builds to the lowest free non-overlapping worker lane (`Worker 1..N`), monotonically clamps nested `PhaseSpan` slices inside `[start_ms, end_ms]` to uphold Perfetto's nested-slice invariant, omits absent or non-finite optional telemetry series cleanly, and synthesizes `[finished_at - wall_sec, finished_at]` build spans when sub-second timestamps are absent (see [Usage & Configuration Guide](usage.md#5-timeline-tracing-pacer-trace) for CLI flags and full counter track details).
- **Fleet profile bundles (`src/profiler/bundle.rs`)**: Exports and imports scrubbed `pacer-profile-bundle/v2` JSON combining `pkg_profiles` and up to `ROLLING_WINDOW` (`12`) non-preempted `build_samples` per package (stripping `sample_id`, `run_id`, and `log_path`), deduplicating imported samples by `(pkg_key, drv_path, finished_at, assigned_cores, exit_code)` and recomputing affected profiles atomically inside one `StoreTx` transaction (see [Usage & Configuration Guide](usage.md#6-working-with-learned-profiles-pacer-profile) for CLI options and merge strategies).

---

## 9. Repository Layout

| Path | Responsibility |
| --- | --- |
| `build.rs` | Three-tier `PACER_VERSION` / `PACER_GIT_REV` embedding (Nix/release env → worktree-safe Git metadata → tarball fallback). |
| `src/types/` | Shared domain models and ports split across `mod.rs`, `model.rs` (modes, timing, `BuildKind`, `CoreSpec`), `host.rs` (capabilities, snapshots, cgroup/PSI stats), `build.rs` (DAG metadata, active builds, SQLite records), and `ports.rs` (`SystemProbe`, `NixBackend`, `UiSink`). |
| `src/cli/` | Clap CLI split across `mod.rs`, `args.rs`, `plan.rs`, `execute.rs` (end-of-run summary & build orchestration), and `doctor.rs` (3-tier diagnostics including `daemon_priority` and Schema v1 verification). |
| `src/config/` | Policy loading, validation, and classification split across `mod.rs`, `policy.rs`, `matcher.rs` (rule precedence), and `heuristics.rs` (static `.drv` `BuildKind`, CUDA/ROCm/PGO/lightweight detection). |
| `src/dag/` | Unbuilt derivation dependency graph (`mod.rs`, `graph.rs`, `state.rs`), reverse-topological bitset pass for critical-path and transitive downstream compute work, fast-lane/compute partitioning, and transitive failure pruning. |
| `src/control/` | Closed-loop scheduling controls: `admission/{mod,dispatch}` (stateful gates, fast lanes, headroom conservation, preemption), `sizer/{mod,batch}` (stateless batch core allocation, core floors, solo concentration, active-host wait-for-cores), `pressure.rs` (4-band hysteresis), and `drain.rs` (`DrainController` & `quietGate`). |
| `src/probe/` | Live Linux telemetry split across `mod.rs` (rolling CPU windows & facade), `procfs.rs` (`/proc`, zram/zswap, ZFS ARC, cpulist), `cgroup.rs` (cgroup v2 readers, populated-cgroup matching, slice weights/PSI, OOM journal matching), `linux.rs`, and `stub.rs` (non-Linux stub). |
| `src/nix/` | Authoritative Nix integration split across `mod.rs`, `backend.rs`, `daemon_config.rs` (trust, daemon config, multi-user `nixbld` fallback), `aterm.rs` (native `.drv` parser), `activate.rs` (cancellable activation), `gcroot.rs` (indirect GC roots & stale sweeping), `cli.rs` (`NIX_CONFIG` sanitization & passthrough filtering), and `log_stream.rs` (`internal-json` parser). |
| `src/profiler/` | `pkg_key` normalization (`identity.rs`), empirical timing/scaling/memory aggregation (`aggregator.rs`), declarative Nix rule advisor (`advisor.rs`), Perfetto trace exporter (`trace.rs`), and `pacer-profile-bundle/v2` import/export (`bundle.rs`). |
| `src/scheduler/` | Single-writer `SchedulerEngine` split across `engine/{mod,tracker,dispatch,completion}` (event loop, 2-second `peak_active_cores` tracker, dispatch wiring, completion & atomic persistence), 5-tier failure classifier (`classify.rs`), and bounded retry planner (`retry.rs`). |
| `src/store/` | Consolidated SQLite WAL persistence (`schema.sql` embedded at Schema v1, `db.rs` connection/transactions/read-only `immutable=1` fallback/retention pruning, `rows.rs` typed row mappers). |
| `src/supervisor/` | Subprocess process-group lifecycle (`child.rs`), signal handling (`signal.rs`), and `flock` run lock (`lock.rs`). |
| `src/ui/` | Scrollback-friendly `AnsiUi` (`ansi.rs`), `PlainUi` (`plain.rs`), and `JsonUi` (`json.rs`) event stream. |
| `nix/` | Nix package (`package.nix`), `programs.pacer` NixOS module (`module.nix`), and flake checks (`checks.nix`). |
| `tests/` | Virtual-time multi-host scheduler simulations under `tests/sim_scheduler/` (`main`, `harness`, `lifecycle`, `multi_host`, `allocation`, `refinements`), end-to-end subprocess Nix harness (`subprocess_harness.rs`), and fake Nix CLI fixture (`fixtures/fake-nix.sh`). |
| `.github/workflows/` | GitHub Actions CI (`ci.yml`: Rust Linux/macOS + Nix flake checks) and tagged multi-arch Linux releases (`release.yml`). |
| `docs/` | Usage guide, architecture overview, and algorithms/design decisions specification. |
