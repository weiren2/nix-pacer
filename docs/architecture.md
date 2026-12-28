# Architecture & Design

This document describes the problem `pacer` solves, the runtime architecture of its scheduler, telemetry probe, and Nix worker supervisor, and the SQLite Schema v2 persistence layer powering profiling, failure logs, Perfetto traces, and fleet profile bundles.

For exact scaling formulas, mathematical derivations, and control-loop thresholds, see [Design Decisions & Algorithms](algorithms.md). For operator workflows and CLI flags, see [Usage & Configuration Guide](usage.md).

---

## 1. The Core Problem

Nix's built-in concurrency model relies on two static numbers: `max-jobs` and `cores`. That works well when downloading binary substitutes, but breaks down when compiling large closures locally:

- **Static concurrency cannot serve both extremes.** Setting `max-jobs = 1` leaves CPU cores idle whenever small or single-threaded packages could overlap. Raising `max-jobs` lets multiple memory-heavy compilers or LTO linkers run simultaneously and exhaust RAM.
- **Memory spikes are uneven and bursty.** A package may spend minutes using modest memory during compilation and then spike dramatically during LTO linking or parallel tests. Hard `MemoryMax` walls on `nix-daemon` either waste memory most of the time or trigger premature OOM kills.
- **Interactive and PGO workloads need whole-host awareness.** Profile-Guided Optimization builds (like Firefox) produce noisier profiles when competing against sibling compiles or background CPU load—while unrelated desktop I/O or separate storage pools should not falsely throttle builds.
- **Different build failures require different responses.** An OOM kill or parallel test race should retry solo with lower concurrency, a deterministic compiler/linker error should fail fast with zero retries, and `ENOSPC` must halt immediately.

`pacer` moves concurrency orchestration above individual `nix build` invocations: it parses the unbuilt derivation graph once, monitors live host and per-build telemetry, and launches each derivation as an isolated single-job worker with a dynamically sized core budget.

---

## 2. High-Level System Pipeline

```mermaid
flowchart LR
  EVAL["1. Evaluate & Plan (nix eval, dry-run, ATerm)"]
  DAG["2. Build DAG & Classify (PolicyMatcher + SQLite Profiles)"]
  CTRL["3. SchedulerEngine & RunState (Probe, Pressure, Admission)"]
  WORK["4. Isolated Workers (nix build --max-jobs 1 --cores N)"]
  REC["5. Classify, Log & Commit (Retries + Atomic SQLite Tx)"]
  ACT["6. Pin & Activate (GC Root + switch/copy)"]
  OBS["7. Inspect & Share (trace JSON + profile bundles)"]

  EVAL --> DAG --> CTRL --> WORK --> REC
  REC -- "retry or unblock dependents" --> CTRL
  REC -- "all outputs realized" --> ACT
  REC -. "Schema v2 samples, logs & telemetry" .-> OBS
```

1. **Evaluate & Plan**: Resolves the target derivation (with stale `eval-cache` recovery if GC deleted the `.drv`), queries unbuilt derivations via `nix build --dry-run`, prefetches binary substitutes in bulk, and parses unbuilt `.drv` files directly with a native ATerm parser (`src/nix/aterm.rs`) to extract exact output edges, FOD status, PGO markers, `preferLocalBuild`, `big-parallel`, and CUDA/ROCm inputs.
2. **Build DAG & Classify**: Builds the unbuilt dependency graph (`BuildDag`), computes bottom-up critical-path durations, seeds cached permanent failures (unless `--retry-failed`), and resolves each node's scheduling mode, cold prior, core bounds, and dynamic `[heavy]` status via `PolicyMatcher` (`Manual > Empirical > Heuristic > Default`).
3. **Single-Writer Control Loop (`SchedulerEngine` + `RunState`)**: Continuously samples host RAM/swap/PSI/ARC and per-build cgroup v2 metrics, drives the 4-band pressure controller and drain barrier, and dispatches ready derivations with water-filling or solo core allocations.
4. **Isolated Workers**: Runs each derivation as an isolated `nix build --max-jobs 1 --cores <N>` child process in its own process group while streaming structured `internal-json` build logs and tracking per-build phases and cgroup peaks.
5. **Classify, Log & Commit**: Categorizes failures across five tiers, writes failure log tails under `~/.local/state/pacer/logs/`, evicts finished cgroups from probe caches, and atomically commits `drv_state`, `build_samples`, and recomputed `pkg_profiles` in a single SQLite transaction.
6. **Pin & Activate**: Holds indirect GC roots (`--out-link`) across intermediate builds and the final top-level closure through local or remote (`--target-host`) activation so concurrent `nix-collect-garbage` cannot reap realized outputs.
7. **Inspect & Share**: Exposes recorded runs and profiles to read-only CLI tools (`pacer trace`, `pacer profile report/inspect/suggest/export`, `pacer status`, `pacer doctor`).

---

## 3. The Three-Axis Scheduling Model

Rather than assigning packages to rigid hardware-tinted classes ("small", "heavy-mem", "giant") that break across machines of different RAM and CPU sizes, `pacer` separates three orthogonal axes:

| Axis | What It Captures | Where It Lives |
| --- | --- | --- |
| **1. Behavioral Mode** | *How* a build behaves (`fetch`, `serial`, `parallel`, `flaky`, `exclusive`) and whether it needs `quietHost`. | Manual rules, learned `observed_mode`, or `.drv` heuristics |
| **2. Physical Profile** | *What* the package physically consumed (peak working-set commit, memory-per-core slope, effective parallelism, wall time, flaky/OOM history). | SQLite (`pkg_profiles`) and shareable `pacer-profile-bundle/v1` |
| **3. Live Host Capabilities** | *What* this machine provides right now (`cpuset` build threads, total RAM, swap/zram/zswap topology, ZFS ARC, PSI, `nix-daemon` UID pool). | Probed once at startup and refreshed continuously |

Memory heaviness (`is_mem_heavy`) is always evaluated dynamically against the current host's RAM rather than frozen into a package label.

---

## 4. Scheduler Engine & `RunState`

`SchedulerEngine` (`src/scheduler/engine.rs`) is implemented as a single-writer async actor with zero shared mutexes around scheduling or persistence state. All mutable per-run state lives in a private `RunState` struct (`dag`, `metas`, `profiles`, `caps`, `snapshot`, `admission`, `drain`, `running_trackers`, `join_set`, `intermediate_gcroots`, `top_gcroot`, `telemetry_buffer`, and counters).

The main `tokio::select!` loop multiplexes six event sources:

- **Signal cancellation**: graceful (`SIGTERM`) and forced (`SIGKILL`) tokens via `BuildCancel`.
- **Live worker events**: `WorkerEvent::Started` and `WorkerEvent::PhaseChanged` streamed from `LogStreamParser`.
- **Worker completions (`JoinSet`)**: drains any buffered worker events first so trailing phase transitions are never lost, calls `probe.evict_drv_cgroup(&drv_hash)`, reconciles telemetry, persists atomically, and dispatches newly unblocked dependents.
- **System poll (`500ms`)**: refreshes host RAM, swap, PSI, ZFS ARC, and CPU busyness; updates pressure hysteresis, critical preemption checks, and `DrainController` barriers; captures 1-second `RunTelemetrySample` rows flushed to SQLite in batches of 10.
- **Cgroup poll (`200ms`, active only while workers are running)**: samples each active build's cgroup v2 stats, tracks build-phase CPU deltas, updates live `ram_commit_bytes` for admission conservation, and detects safe tail phases (`fixupPhase`, `distPhase`, `stripPhase`, `pythonOutputDistPhase`) for unmaterialized reserve release.
- **UI refresh (`100ms`)**: renders live snapshots to `AnsiUi` (inline footer preserving scrollback, immediately stripping finished rows on completion events), `PlainUi`, or `JsonUi`.

### Suspend-Safe Wall Clocks

Because Linux `CLOCK_MONOTONIC` pauses during system suspend while real wall time and `journalctl` advance, `RunState::now_unix` and `RunState::now_unix_ms` compute `SystemTime::now().max(virtual_time)`. This keeps persisted SQLite timestamps and `journalctl --since` OOM queries accurate across laptop/workstation sleep while preserving deterministic virtual time under Tokio paused-clock simulator tests.

---

## 5. Live Telemetry & Cgroup v2 Attribution

```mermaid
flowchart TD
  SYS["Host Probes (/proc/meminfo, /proc/swaps, zram, zswap, /proc/stat, ZFS arcstats)"]
  PSI_CG["Build I/O PSI (nix-build.slice/io.pressure -> nix-daemon.service/io.pressure)"]
  PSI_GL["Global PSI (/proc/pressure/memory, /proc/pressure/cpu, corroborated /proc/pressure/io)"]
  DRV_CG["Per-Build Cgroups (nix-build@32-hash-uid under nix-daemon.service)"]
  PROC["Solo Fallback (/proc nixbld UIDs + daemon cgroup PIDs)"]

  SYS --> SNAP["SystemSnapshot"]
  PSI_CG --> SNAP
  PSI_GL --> SNAP
  SNAP --> PRES["PressureController & AdmissionController"]

  DRV_CG -- "populated match + liveness cache" --> TRACK["RunningBuildTracker"]
  PROC -- "only when cgroups unavailable & solo" --> TRACK
  TRACK --> PRES
  TRACK --> DB["SQLite Schema v2 (build_samples + pkg_profiles)"]
```

### Per-Derivation Cgroup v2 Discovery & Stale-Cgroup Defense

With Nix >= 2.36 and `use-cgroups = true`, `nix-daemon` places each active build inside a `nix-build@<32-char-drv-hash>-<uid>` cgroup under `nix-daemon.service`. Interrupted runs or daemon restarts can occasionally leave behind empty leftover `nix-build@*` directories in sysfs that still pin stale file cache or old `memory.peak` watermarks. `LinuxProbe` (`src/probe/linux.rs`, `src/probe/mod.rs`) defends against stale-cgroup poisoning at four layers:

1. **Populated-cgroup preference**: `find_drv_cgroup_dir` scans via `read_dir` (never `inotify`, which `kernfs` does not support), checks `cgroup.events` (`populated 1`) or `pids.current > 0`, **ignores explicitly unpopulated directories**, and breaks ties by newest directory modification time.
2. **Cached liveness check & re-scan**: Before reusing a cached path for `drv_hash`, `is_cached_cgroup_live` verifies the directory is still populated; if emptied or torn down (`ENOENT`/`ENODEV`), it evicts the cache entry and re-scans so retries under a different `nixbld` UID immediately bind to the new cgroup.
3. **Completion eviction**: `SchedulerEngine::handle_build_completion` explicitly calls `probe.evict_drv_cgroup(&drv_hash)` on every build finish, retry, preemption, or panic.
4. **Zero-activity snapshot filtering**: `RunningBuildTracker::record_sample` drops zero-activity snapshots (`pids == 0`, `live_commit == 0`, `cpu == 0`, `oom_kill == 0`), and `to_summary` stores `None` rather than `0` when no positive peak memory was observed.

When per-derivation cgroups are unavailable and a build runs solo, `LinuxProbe` falls back to `proc_solo` (scanning `/proc` for both static `nixbld*` UIDs and non-root PIDs in `nix-daemon`'s cgroup tree for `auto-allocate-uids`). Short builds finishing in `< 0.2s`—or `< 1.0s` without a cgroup sample before exit when cgroups are enabled—are classified cleanly as `TelemetryCompleteness::WallOnly`.

### Cgroup-Scoped Build I/O PSI

Global `/proc/pressure/io` aggregates every process and storage pool on the host—meaning an idle `io_uring` desktop application or a backup scrubbing a separate HDD pool can push global I/O PSI above 50–80% while builds on an NVMe store are completely idle.

`LinuxProbe` reads cgroup-scoped `io.pressure` directly from the Nix build hierarchy (`nix-build.slice/io.pressure`, falling back to `nix-daemon.service/io.pressure`) into `SystemSnapshot.build_io_psi`. `PressureController` prefers `build_io_psi` whenever present; when unavailable, global `/proc/pressure/io` is only allowed to escalate or block de-escalation if corroborated by memory PSI (`some_avg10 >= 2.0` or `full_avg10 >= 0.5`) or active disk swapout (`>= 1 MiB/s`). Both `run_telemetry.psi_io_full10` (exported in `pacer trace`) and `UiSnapshot.psi_io_full10` likewise record cgroup-scoped `build_io_psi` when available, falling back to global `/proc/pressure/io`.

### Hardware Capability & Swap-Topology Probes

- **Effective CPU threads (`cpuset`)**: Walks `cpuset.cpus.effective` from `nix-daemon.service` and its systemd slice ancestors (expanding nested slice paths per `systemd.slice(5)`) up to `/sys/fs/cgroup`, falling back to caller cgroup and `available_parallelism()`. Setting `AllowedCPUs=` on `nix-build.slice` is therefore respected automatically.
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

- **Surgical `NIX_CONFIG` sanitization**: Preserves user settings (`access-tokens`, `extra-substituters`, `experimental-features`) while stripping only scheduler-managed keys (`max-jobs`, `cores`, `builders`, `extra-builders`, `keep-going`, `log-format`, `use-cgroups`, `timeout`, `max-silent-time` and legacy aliases), preserving multiline `\` continuations atomically.
- **Isolated workers**: Every worker runs `nix build --max-jobs 1 --cores <N> --option builders "" --log-format internal-json -v -L` in its own Unix process group.
- **Keyed `LogStreamParser` (`src/nix/log_stream.rs`)**: Binds to the `actBuild` (`105`) `activity_id` matching the target `.drv` so foreign activity frames cannot pollute phase timings or flags. Guards phase transitions and flag scans with a post-`stop` flag, ignores phase/flag scanning on Nix `msg` frames once bound to the target activity, captures ordered Unix-ms `PhaseSpan` timelines (passed via `BuildOutcome.phase_timeline` to `RunningBuildTracker`), detects CUDA (`nvcc`, `ptxas`, `Building CUDA object`, `Linking CUDA`), ROCm, LTO, PGO, `pytest-xdist`, and parallel `make` races, and retains a bounded 256 KiB FIFO log ring buffer.

### Locking, GC Roots & Activation Teardown

- **Single-instance run lock**: Non-blocking `flock` at `$XDG_STATE_HOME/pacer/run.lock` prevents overlapping runs from fighting over memory and CPU.
- **Atomic GC roots & stale-root sweeping**: Each build passes `--out-link <runtime_dir>/gcroot-<pid>-<seq>` (under `$XDG_RUNTIME_DIR/pacer` or fallback `$XDG_STATE_HOME/pacer/gcroots`), keeping intermediate and top-level outputs pinned with zero post-build TOCTOU window until activation succeeds. Immediately after acquiring `RunLock`, `sweep_stale_gcroots` removes leftover `gcroot-<dead-pid>-*` symlinks from crashed runs while never touching live PIDs or unrelated files.
- **Cancellable activation**: `src/nix/activate.rs` tracks `sudo` / `ssh -t` activation children in isolated process groups and emits a clear stderr notice if cancelling a setuid `sudo` process returns `EPERM`.

---

## 7. Failure Classification, Retries & Persistent Failure Logs

When a worker exits non-zero, `src/scheduler/classify.rs` evaluates a strict 5-tier cascade on the active/final phase tail (ignoring harmless earlier `configurePhase` probes):

| Tier | Failure Class | Signals | Action (`src/scheduler/retry.rs`) |
| --- | --- | --- | --- |
| **1** | `DiskFull` | `No space left on device`, `ENOSPC`, `write error: No space` | Halts scheduling immediately (`aborted_disk_full`), records `Interrupted` so the run resumes once space is freed. |
| **2** | `DeterministicCompile` | Non-check phase without direct OOM signal matching compiler/linker/patch/FOD signatures (`undefined reference to`, `ld.lld: error: undefined symbol:`, `error: linking with`, `error[E0...]`, `CMake Error`, `meson.build:...ERROR:`, `nvcc fatal`, `hash mismatch in fixed-output derivation`, `Hunk #N FAILED`, etc.) | **0 retries.** Marks `FailedPermanent`, prunes only transitive dependents, lets unrelated branches continue. |
| **3** | `OomOrResource` | Per-drv cgroup `memory.events` `oom_kill > 0`, `journalctl -k` `task_memcg` match, exit `137`, OOM log signatures (GCC/Clang/LLVM `Killed`, Rust `fatal runtime error: out of memory`, V8/Node heap OOM, JVM `OutOfMemoryError`, `std::bad_alloc`, `failed: signal: 9`), or shared-slice OOM delta fallback | Retries **solo** with halved cores (`max(1, prev_cores / 2)`) and escalating memory multiplier (`1.25x` → `1.50x` → `1.75x` → `2.00x`). |
| **4** | `TransientFlaky` | Check/profiling phase failure, test-runner failure (`FAILED tests/`, `ctest`, `test result: FAILED.`, `BrokenPipeError`, `xvfb-run`, `profileserver.py`), `EAGAIN`, FOD `curl` network error, or parallel `make` race (`jobserver`, `text file busy`, `cannot open output file ... No such file`) | Retries **solo** capped to `safe_retry_cap(T)` (dropping immediately to `1` core on parallel `make` races or the final attempt). `Fetch` retries at 1 core without draining compute siblings. |
| **5** | `Unknown` | Anything else | Allows at most 1 solo retry if the failure ran concurrently or above `safe_retry_cap(T)`—unless the normalized 64-bit FNV-1a tail hash matches an earlier attempt or prior run (`drv_state.last_tail_hash`), in which case it fails permanently immediately. |

Every failed attempt writes a sanitized log file under `<state_dir>/logs/run-<run_id>-<pkg>-<hash8>-a<attempt>.log` and records `log_path` in `build_samples`, `FailureReport`, UI events, end-of-run summaries, and Perfetto trace spans.

---

## 8. SQLite Persistence (Schema v2), Traces & Fleet Bundles

All local state is stored in `$XDG_STATE_HOME/pacer/state.db` in WAL mode (`synchronous = NORMAL`, `foreign_keys = ON`, `busy_timeout = 5000ms`).

### Embedded Migrations & Read-Only Safety

- SQL migrations (`migrations/0001_init.sql`, `migrations/0002_trace_and_logs.sql`) are embedded directly in the binary via `include_str!` (`src/store/migrations.rs`, `CURRENT_SCHEMA_VERSION = 2`).
- Opening for write upgrades `PRAGMA user_version` atomically in place and refuses to open databases from a newer incompatible version.
- `Store::open_read_only` supports both Schema v1 and Schema v2 databases without mutating schema versions, and automatically falls back to SQLite URI `?mode=ro&immutable=1` when inspecting a database inside a read-only directory (provided no active `-wal` file exists).
- Each build completion persists `drv_state`, `build_samples`, and recomputed `pkg_profiles` atomically via `Store::commit_build_completion`.

### Database Schema (v2)

| Table | Role | Key Columns |
| --- | --- | --- |
| `runs` | Audit log of invocations (`plan`, `build`, `switch`, `test`, `boot`). | `run_id`, `flake_ref`, `target_host`, `action`, `top_drv`, `started_at`, `finished_at`, `outcome` |
| `drv_state` | Fast-fail cache for permanently failed derivations and interrupted runs (Nix remains truth for realized outputs). | `drv_path`, `pkg_key`, `status`, `attempts`, `last_failure_class`, `last_tail_hash`, `last_error_excerpt`, `updated_at` |
| `build_samples` | Raw per-attempt telemetry, phases, memory/CPU/swap peaks, and failure log paths. | Schema v1 telemetry columns + **v2 columns**: `started_ms`, `finished_ms`, `phase_timeline_json`, `log_path` |
| `pkg_profiles` | Host-independent aggregated physical profile per normalized `pkg_key`. | `sample_count`, `ewma_wall_sec`, `peak_commit_bytes`, `base_mem_bytes`, `mem_per_core_bytes`, `single_point_ref_cores`, `is_calibrated`, `build_parallelism_p50`, `core_efficiency`, `max_tested_cores`, `is_oversubscriber`, `observed_mode`, `observed_pgo`, `accelerator`, `flaky_rate`, `consecutive_clean_passes`, `oom_rate`, `last_oom_cores`, `last_oom_host_mem_bytes`, `confidence`, `builds_since_mode_change` |
| `run_telemetry` *(v2)* | 1-second host/scheduler time-series per run, indexed by `(run_id, t_ms)`, `ON DELETE CASCADE` on `runs`. | `run_id`, `t_ms`, `pressure_band`, `active_jobs`, `cores_used`, `core_budget`, `mem_avail_bytes`, `effective_ram_bytes`, `admit_budget_bytes`, `arc_size_bytes`, `arc_reclaim_bytes`, `disk_swap_used`, `zram_used`, `psi_mem_some10`, `psi_mem_full10`, `psi_io_full10`, `cpu_busy_ratio` |

### Trace Exporter & Fleet Profile Bundles

- **Trace exporter (`src/profiler/trace.rs`)**: Pure `serde_json` generator emitting `pacer-trace/v1` Chrome Trace Event JSON. Assigns builds to the lowest free non-overlapping worker lane (`Worker 1..N`), monotonically clamps nested `PhaseSpan` slices inside `[start_ms, end_ms]` to uphold Perfetto's nested-slice invariant, emits all 7 counter tracks (omitting ZFS ARC on non-ZFS hosts), and attaches global/thread instant markers for pressure shifts, retries, OOMs, preemptions, and failures.
- **Fleet profile bundles (`src/profiler/bundle.rs`)**: Exports scrubbed `pacer-profile-bundle/v1` JSON combining `pkg_profiles` and up to `ROLLING_WINDOW` (`12`) non-preempted `build_samples` per package (`sample_id = null`, `run_id = null`, and `log_path` omitted from serialized JSON), excluding `nixos-system-*` entries by default when no `--pkg` globs are given (opt-in via `--pkg "nixos-system-*"`) so local hostnames are never leaked. Imports validate schema version and `arch`/`os` (unless `--allow-cross-arch`), deduplicate samples by `(pkg_key, drv_path, finished_at, assigned_cores, exit_code)`, and recompute affected profiles atomically inside a single `StoreTx` transaction.

---

## 9. Repository Layout

| Path | Responsibility |
| --- | --- |
| `build.rs` | Three-tier `PACER_VERSION` / `PACER_GIT_REV` embedding (Nix/release env → worktree-safe Git metadata → tarball fallback). |
| `src/cli/` | Clap CLI (`plan`, `build`, `switch`, `test`, `boot`, `profile`, `trace`, `status`, `doctor`), end-of-run summary, and 3-tier diagnostics. |
| `src/config/` | Policy schema, `CoreSpec` resolution, host validation, and `PolicyMatcher` rule/heuristic engine. |
| `src/dag/` | Unbuilt derivation dependency graph, critical-path DP, state machine, and transitive failure pruning. |
| `src/control/` | 4-band pressure controller, bilateral water-filling core sizer, closed-loop admission & ARC/tail-phase conservation, and `DrainController`. |
| `src/probe/` | Live Linux telemetry (cgroup v2, populated-cgroup matching, build-scoped I/O PSI, swap/zram/zswap, `/proc/stat`, ZFS ARC, `cpuset`) and non-Linux stub. |
| `src/nix/` | Authoritative Nix CLI backend, multi-user `nixbld` detection, `NIX_CONFIG` sanitization, `.drv` ATerm parser, `internal-json` `LogStreamParser`, GC roots + stale sweeping, and cancellable activation. |
| `src/profiler/` | `pkg_key` identity normalization, empirical profile aggregator, declarative Nix rule advisor, Perfetto trace exporter, and fleet profile bundle import/export. |
| `src/scheduler/` | Single-writer `SchedulerEngine` + `RunState`, 5-tier failure classifier, persistent failure logs, and bounded retry planner. |
| `src/store/` | SQLite WAL persistence, atomic transactions, read-only v1/v2 + `immutable=1` fallback, startup retention pruning, and embedded migrations. |
| `src/supervisor/` | Subprocess process-group lifecycle, signal handling, and `flock` run lock. |
| `src/ui/` | Scrollback-friendly `AnsiUi`, `PlainUi`, and `JsonUi` event stream. |
| `migrations/` | Embedded SQLite migrations (`0001_init.sql`, `0002_trace_and_logs.sql`). |
| `nix/` | Nix package (`package.nix`), `programs.pacer` NixOS module (`module.nix`), and flake checks (`checks.nix`). |
| `tests/` | Virtual-time multi-host scheduler simulations (`sim_scheduler.rs`) and end-to-end subprocess Nix harness (`subprocess_harness.rs`). |
| `.github/workflows/` | GitHub Actions CI (`ci.yml`: Rust Linux/macOS + Nix flake checks) and tagged multi-arch Linux releases (`release.yml`). |
| `docs/` | Usage guide, architecture overview, and algorithms/design decisions specification. |
