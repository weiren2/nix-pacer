# Architecture & Design

This document presents `nix-pacer`'s architectural thesis, end-to-end execution pipeline, single-writer control loop, cgroup v2 & CPU contention telemetry layer, Nix isolation model, consolidated SQLite Schema v1 persistence & state-directory layout, build-time asset generation, and repository layout.

For exact scaling formulas, mathematical derivations, and control-loop thresholds, see [Design Decisions & Algorithms](algorithms.md). For operator workflows, configuration, and CLI flags, see [Usage & Configuration Guide](usage.md).

---

## 1. The Core Problem & Architectural Thesis

Nix's built-in concurrency model relies on two static numbers: `max-jobs` and `cores`. That works well when downloading binary substitutes, but breaks down when compiling large closures locally:

- **Static concurrency cannot serve both extremes.** Setting `max-jobs = 1` leaves CPU cores idle whenever small or single-threaded packages could overlap. Raising `max-jobs` either crushes heavy C++/Rust builds down to a handful of cores or lets multiple memory-heavy compilers and LTO linkers collide and exhaust RAM.
- **Derivations vary wildly in scale and parallelism.** A single NixOS closure mixes sub-second wrapper scripts, single-threaded Python wheel unpackers, mid-scale tools that top out at 4–6 threads, and massive multi-core CUDA/LLVM builds. Giving every job the same core share wastes threads on serial packages while starving critical-path compiles.
- **Memory spikes are uneven and bursty.** A package may spend minutes using modest memory during compilation and then spike dramatically during LTO linking or parallel tests. Hard `MemoryMax` walls on `nix-daemon` either waste memory most of the time or trigger premature OOM kills.
- **Interactive and PGO workloads need whole-host awareness.** Profile-Guided Optimization builds (like Firefox) produce noisier profiles when competing against sibling compiles or background CPU load—while unrelated desktop I/O or separate storage pools should not falsely throttle builds, and sustained non-build CPU contention must smoothly yield build cores without starving critical compiles.
- **Different build failures require different responses.** An OOM kill or parallel test race should retry solo with lower concurrency, a deterministic compiler/linker error should fail fast with zero retries, and `ENOSPC` or a vanished store derivation must halt immediately without poisoning retry state.

### Architectural Thesis

`nix-pacer` moves concurrency orchestration above individual `nix build` invocations: it parses the unbuilt derivation graph once, monitors live host and per-build telemetry, and launches each derivation as an isolated single-job worker (`nix build --max-jobs 1 --cores <N>`) with a dynamically planned core budget.

| Failure Mode | `nix-pacer` Architectural Mechanism |
| --- | --- |
| Static `max-jobs`/`cores` trade-off | Single-writer `SchedulerEngine` pairing stateful `AdmissionController` gates with pure stateless `sizer::plan_ready_batch` ([§4](#4-scheduler-engine-admissioncontroller--stateless-sizer)) |
| Extreme heterogeneity across derivations | Three-axis model separating behavioral modes & static `.drv` `BuildKind`, host-independent `pkg_profiles`, and live host probes ([§3](#3-three-axis-separation-of-concerns)) |
| Bursty memory peaks & uncapped ZFS ARC | Per-derivation cgroup v2 attribution, unmaterialized forecast conservation, discounted ARC accounting, sticky tail-phase release, and slack-aware victim preemption ([§4](#4-scheduler-engine-admissioncontroller--stateless-sizer), [§5](#5-live-telemetry--cgroup-v2-attribution)) |
| Interactive CPU contention, PGO noise & desktop I/O | `CpuContentionController` + `programs.nix-pacer.daemonPriority`, `DrainController` + fast `quietGate`, cgroup-scoped `nix-build.slice/io.pressure`, and slice-level CPU PSI probes ([§5](#5-live-telemetry--cgroup-v2-attribution)) |
| Diverse failure classes & mid-run GC races | 5-tier failure cascade with saved failure logs (`nix-pacer logs`), durable `<state_dir>/gcroots/` indirect roots, and atomic Schema v1 persistence ([§6](#6-nix-isolation-multi-user-detection--lifecycle-safety), [§7](#7-failure-classification-retries--persistent-failure-logs), [§8](#8-sqlite-persistence-schema-v1-state-layout--fleet-bundles)) |

---

## 2. High-Level System Pipeline

```mermaid
flowchart LR
  EVAL["1. Evaluate & Plan (nix eval, dry-run, ATerm, ETA & cache-miss)"]
  DAG["2. Build DAG & Classify (BuildKind + PolicyMatcher + SQLite)"]
  CTRL["3. SchedulerEngine & RunState (Admission + Contention + Stateless Sizer)"]
  WORK["4. Isolated Workers (nix build --max-jobs 1 --cores N)"]
  REC["5. Classify, Log & Commit (Retries + Mid-Run Refresh + Atomic SQLite Tx)"]
  ACT["6. Pin & Activate (GC Root + switch/copy)"]
  OBS["7. Watch, Inspect & Replay (live.json, logs, trace, run diff, replay, bundles)"]

  EVAL --> DAG --> CTRL --> WORK --> REC
  REC -- "retry, refresh policy, or unblock dependents" --> CTRL
  REC -- "all outputs realized" --> ACT
  CTRL -. "atomic live.json & DAG sidecar" .-> OBS
  REC -. "SQLite samples, logs & telemetry" .-> OBS
```

| Stage | Primary Modules | Core Responsibility & Key Invariant |
| --- | --- | --- |
| **1. Evaluate & Plan** | `src/nix/{backend,aterm,gcroot}.rs`, `src/cli/plan.rs`, `src/profiler/{cache_miss,replay}.rs` | Resolves `top_drv` (recovering from stale `eval-cache`), pins the `.drv` closure before planning, prefetches binary substitutes, parses unbuilt `.drv` files via native ATerm parsing, and (in `plan`) simulates closure ETA and attributes cache-miss root causes (`--check-cache`). |
| **2. Build DAG & Classify** | `src/dag/`, `src/config/{matcher,heuristics}.rs`, `src/profiler/bundle.rs` | Optionally seeds unseen declarative `seedProfiles` (`seeded.json`), constructs `BuildDag`, resolves `BuildKind`, fast-lane eligibility, mode (`Manual > Empirical > Heuristic > Default`), timing, and host-relative `[heavy]` status; runs a transient reverse-topological bitset pass for exact critical path and downstream compute work. |
| **3. Control Loop** | `src/scheduler/{dispatch_common,engine}/`, `src/control/`, `src/probe/`, `src/supervisor/live.rs` | Single-writer `SchedulerEngine` writes `runs/run-<id>-dag.json`, samples host/cgroup telemetry, updates 4-band pressure hysteresis, `CpuContentionController`, active slacks, and drain barriers (sharing pure candidate/drain/core-footprint primitives via `dispatch_common.rs`), tracks sticky safe-tail releases, publishes atomic `live.json` + UI snapshots (`DeferReason`, `active_cores`, slice/host CPU PSI, phase-progress ETAs) on completions/dispatches, phase transitions, and 100ms ticks, and plans launches via `AdmissionController` + stateless `sizer`. |
| **4. Isolated Workers** | `src/nix/{backend,cli,log_stream}.rs`, `src/supervisor/` | Runs each build as `nix build --max-jobs 1 --cores <N>` in its own process group with sanitized `NIX_CONFIG`, streaming keyed `internal-json` phase events and bounded 256 KiB log tails. |
| **5. Classify, Log & Commit** | `src/scheduler/{classify,retry,engine/completion}.rs`, `src/profiler/aggregator.rs`, `src/store/` | Classifies non-zero exits across 5 tiers, writes failure logs under `<state_dir>/logs/`, evicts cgroup caches, atomically commits `drv_state`, `build_samples`, and recomputed `pkg_profiles` in one SQLite transaction, incrementally refreshes the completed `pkg_key`'s `PhaseProgressProfile`, and runs `refresh_pkg_policy` across remaining unstarted nodes. |
| **6. Pin & Activate** | `src/nix/{gcroot,activate}.rs`, `src/cli/execute.rs` | Keeps durable indirect GC roots alive across substitutes, realized intermediates, and the final closure through local or `--target-host` activation so concurrent GC cannot reap outputs mid-run ([§6](#6-nix-isolation-multi-user-detection--lifecycle-safety)). |
| **7. Watch, Inspect & Replay** | `src/profiler/{trace,advisor,bundle,run_diff,replay}.rs`, `src/cli/{watch,logs,run_cmd,replay,profile_ops}.rs` | Serves read-only live monitoring (`watch`), failure-log inspection (`logs`), run comparison (`run diff`), offline simulation (`replay`), Perfetto export (`trace`), profile management (`report`/`inspect`/`suggest`/`export`/`rebuild`/`seed`), `status`, and `doctor` cleanly without unintended DB mutation. |

---

## 3. Three-Axis Separation of Concerns

Rather than grouping packages into hardware-dependent classes (`small`, `heavy-mem`, `heavy-cuda`), `nix-pacer` decouples three independent axes. Keeping hardware capabilities out of package rules and persisted profiles ensures the same NixOS module config and exported profile bundle transfer cleanly between a laptop and a high-memory workstation without rewriting rules.

| Axis | Primary Source | Host-Portable? | Why Keep It Separate? |
| --- | --- | --- | --- |
| **Behavioral Mode & Static `BuildKind`** | `PolicyMatcher` (`manual > empirical > heuristic > default`) and `.drv` `heuristics.rs` | Yes | Captures *how* a derivation runs (`fetch`, `serial`, `parallel`, `flaky`, `exclusive`, plus cold-start `BuildKind` priors like `lightweight`, `big-parallel`, `cuda`, `rocm`) independent of host RAM or CPU count. |
| **Physical Profile (`pkg_profiles`)** | SQLite `pkg_profiles` and scrubbed `nix-pacer-profile-bundle/v1` JSON | Yes (per arch/OS) | Captures *intrinsic resource curves* keyed by version-independent `pkg_key`: serial/parallel timing, 2-second `peak_active_cores`, `max_useful_cores`, phase-duration averages, upper-envelope peak commit & memory-per-core slope, and reliability rates. |
| **Live Host Capabilities** | `LinuxProbe` + `daemon_config.rs` probed at startup and runtime | No (host-local) | Captures *current machine capacity*: effective `cpuset` threads $T$, unconstrained online CPUs $`T_{\text{online}}`$, total RAM $M$, swap/zram topology, ZFS ARC, PSI, build UID cap, and daemon scheduling weights. |

Memory heaviness (`[heavy]`) is never stored as a static package class; it is computed live at the intersection of the **Physical Profile** and **Live Host RAM** during planning and mid-run refresh. See [Design Decisions & Algorithms](algorithms.md#1-key-design-decisions) for the exact formulas.

---

## 4. Scheduler Engine, `AdmissionController` & Stateless `Sizer`

### Why Single-Writer Actor + Stateless Sizer?

- **Why a Single-Writer Async Actor (`SchedulerEngine` + `RunState`)?** Concurrency schedulers that share `Arc<Mutex<...>>` state across probe tasks, worker tasks, and SQLite writers suffer from lock-ordering bugs, torn telemetry snapshots, and non-deterministic timing. Keeping all mutable state in one private `RunState` owned by the `tokio::select!` event loop (`dag`, `metas`, `profiles`, `phase_profiles`, `caps`, `snapshot`, `admission`, `drain`, `running_trackers`, `join_set`, `intermediate_gcroots`, `top_gcroot`, `telemetry_buffer`, `live_guard`, `last_defer_reason`, and counters) makes every telemetry-to-dispatch-to-persistence step atomic and lets simulator tests drive the entire engine deterministically under Tokio paused virtual time.
- **Why Split Stateful `AdmissionController` from Pure Stateless `sizer`?** Safety mechanisms (pressure hysteresis, CPU contention hysteresis, drain barriers, pacing timers, memory conservation, solo-starvation clocks) are inherently stateful, whereas choosing batch width and core allocations is a combinatorial optimization problem. Isolating all stateful policy gates in `src/control/admission/` and `src/control/contention.rs` while keeping `src/control/sizer/` 100% pure and stateless prevents wait-timer deadlocks, keeps batch math independently unit-testable, and guarantees no hidden state leaks between dispatch ticks.

### Four-Stage Dispatch Funnel

```mermaid
flowchart TD
  START["plan_next_launches (SystemSnapshot + ActiveBuilds + Live Pool Ready Queues)"]
  S1["1. Safety, Exclusive & Idle-Host force_solo Gates (Drain, Red/Critical, UIDs, quietGate)"]
  S2["2. Fast Lanes (Fetch then Lightweight: 0c footprint, 128 MiB RAM, unpaced)"]
  S3["3. Compute Filter & Stateless sizer::plan_ready_batch (Floors, WaitForCores, Batch Width)"]
  S4["4. Ordered Commit vs. Virtual Headroom (RAM, Direct RAM, Cores, Yellow/ARC Pacing)"]
  SOLO["Solo Progress Fallback (only when active_compute == 0 & plan empty: disk swap + 120s guard)"]

  START --> S1 --> S2 --> S3 --> S4
  S3 -. "Empty & active_compute == 0" .-> SOLO --> S4
```

- **`AdmissionController::plan_next_launches` (`src/control/admission/`)**:
  1. **`Exclusive` & idle-host top `force_solo` gates**: Enforces `DrainController`, `MemoryExhaustedHalt`, `UidPoolExhausted`, and `Red`/`Critical`, and evaluates `Exclusive` or idle-host top `force_solo` builds solo (precedes fast lanes because `Exclusive` and `force_solo` drain barriers pause fast-lane launches).
  2. **Fast-lane (`Fetch` then `Lightweight`) admission**: Dispatches eligible `Fetch` and `Lightweight` builds up to `fetch_cap` / `lightweight_cap` (`0c` compute footprint, `128 MiB` RAM each, exempt from `YellowPacing` and `ArcRampPacing`).
  3. **Eligible compute filtering & stateless batch planning**: Pulls ready compute candidates ranked against the **live core budget** (`dag.ready_compute_candidates_for(pool_cores)`, factoring in active `Yellow` pressure and `CpuContentionController` trims), excludes fast-lane, `force_solo`, and heavy peers when `Yellow` already has a heavy build running, and delegates core sizing to `sizer::plan_ready_batch`.
  4. **Ordered commit against virtual headroom**: Walks the winning batch in order against running virtual RAM, direct-RAM, core headroom, and Yellow/ARC pacing gates without ever silently crushing a build below `min_parallel_cores`. If `plan_ready_batch` returns empty while zero compute builds are active, falls back to `evaluate_solo_progress` (disk-only solo swap spill + 120s anti-starvation guard). Whenever no compute job launches, `AdmissionController` returns the governing `DeferReason` surfaced in `UiSnapshot` and `live.json`.
- **`src/scheduler/dispatch_common.rs`**: Extracts pure, shared dispatch primitives (`collect_ready_dispatch_candidates`, `update_drain_barrier_for`, `compute_effective_cores`, `build_active_build_record`, `resolve_host_mem_total`, `node_to_sizer_candidate`, `node_to_launch_candidate`) so live scheduling (`scheduler/engine/{mod,dispatch}.rs`), dry-run closure planning (`cli/plan.rs`), and offline DAG replay (`profiler/replay.rs`) share identical lightweight-demotion, drain-barrier, core-footprint, and `ActiveBuild` construction rules without duplication.
- **`sizer::plan_ready_batch` (`src/control/sizer/`)**: 100% pure math with zero timers, drain state, or pressure state. Computes `pool_min_parallel_cores`, `resolve_core_bounds`, `min_parallel_cores` (including the cold-start choke-point floor), under-floor hold (`cores_avail < top.min_footprint`) with small-build backfill, active-host core-concentration `WaitForCores` with strictly duration-bounded backfill, RAM-blocked giant skipping, idle-host `k == 1` Solo scoring with margin guard, and joint-RAM batch width selection with idle-core tail accounting and marginal-gain core distribution.

### Main Control Loop, Mid-Run Refreshes & Graceful Aborts

The main `tokio::select!` loop multiplexes six event sources:

- **Signal cancellation**: Graceful (`SIGTERM`) and forced (`SIGKILL`) tokens via `BuildCancel`.
- **Live worker events**: `WorkerEvent::Started` and `WorkerEvent::PhaseChanged` streamed from `LogStreamParser`. `ActiveBuild::update_phase` records `phase_started_elapsed_sec` for phase-progress ETA estimation and latches `in_safe_tail = true` upon entering a safe tail phase (`fixupPhase`, `distPhase`, `stripPhase`, `pythonOutputDistPhase`), triggering `try_dispatch` immediately as `active_core_footprint()` drops to at most `1` core and unmaterialized RAM forecasts release. `in_safe_tail` persists across benign custom post-fixup hooks (such as `postPatchMkspecs`) and resets automatically if an explicit compute or check phase (such as `installCheckPhase`) runs afterward. Every phase transition immediately calls `emit_ui_and_live_snapshot` so `<state_dir>/live.json` and `UiSink` reflect the updated phase, footprint, and ETA without waiting for the next 100ms tick.
- **Worker completions (`JoinSet`)**: Drains any buffered worker events first so trailing phase transitions are never lost, calls `probe.evict_drv_cgroup(&drv_hash)`, reconciles telemetry (passing `node.build_kind.default_parallel_fraction()` into `aggregate_profile_with_fallback`), commits `drv_state`, `build_samples`, and recomputed `pkg_profiles` atomically, incrementally refreshes **only the completed `pkg_key`'s** `PhaseProgressProfile` in `state.phase_profiles` (`build_pkg_phase_progress_profile`), updates `reprobe_keys` and in-memory profiles, and calls `dag.refresh_pkg_policy(...)` (falling back to `dag.refresh_pkg_timing(...)`) across **all unstarted (`Pending`, `Ready`, `RetryWait`) nodes** matching `pkg_key`—updating `is_mem_heavy` (allowing both promotion and demotion), `is_lightweight`, non-manual `mode`/`build_kind`, and `timing`, then recomputing `compute_critical_paths()` mid-run before dispatching unblocked dependents and immediately publishing an atomic `live.json` + `UiSink` snapshot (`emit_ui_and_live_snapshot`).
- **Graceful environmental-abort cancellation**: When a completion returns an `AbortReason` (`DiskFull` or `StorePathMissing`), `SchedulerEngine` records the abort reason (`DiskFull` stays sticky so secondary missing-path errors during shutdown never mask an out-of-space root cause), sets `shutting_down = true`, stops dispatching, and cancels `engine_cancel.graceful`—terminating in-flight sibling workers cleanly and persisting them as `Interrupted` (never `FailedPermanent`) so the next run resumes without `--retry-failed`.
- **System poll (`500ms`)**: Refreshes host RAM, swap, PSI, ZFS ARC, CPU busyness, `user.slice`/`system.slice` CPU PSI, and `non_build_busy_cores`; updates `PressureController` and `CpuContentionController` hysteresis; updates `dag.update_active_slacks()` and evaluates slack-aware `Critical` preemption (`select_preemption_victim`, excluding fast-lane builds); updates `DrainController` barriers via `update_drain_barrier_for` (evaluating `TopReadyJob.min_mem_bytes` at `min_parallel_cores`); and captures 1-second `RunTelemetrySample` rows flushed to SQLite in batches of 10.
- **Cgroup poll (`200ms`, active only while workers are running)**: Samples each active build's cgroup v2 stats, updates the 2.0-second sliding CPU-rate window (`VecDeque<(elapsed_sec, total_cpu_sec)>`) for `peak_active_cores`, tracks build-phase CPU deltas, and updates live `ram_commit_bytes` for admission conservation.
- **UI & live sidecar refresh (`100ms` + transition-driven)**: Renders atomic `UiSnapshot` updates (including `active_cores` footprints, `base_core_budget`, `cpu_contention_trim`, `user_psi_cpu_some10`, `system_psi_cpu_some10`, `psi_cpu_some10`, `defer_reason`, and per-build phase-progress `remaining_sec`) to `AnsiUi` (inline footer preserving scrollback, updating only the active phase string in place on `BuildPhase` while keeping build membership and core totals atomic across `on_snapshot` updates), `PlainUi`, or `JsonUi`, and atomically writes `<state_dir>/live.json` via `LiveStateGuard` on run start, completion/dispatch transitions, phase transitions, and 100ms ticks.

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
  SNAP --> PRES["PressureController, CpuContentionController & AdmissionController"]

  DRV_CG -- "populated match + liveness cache" --> TRACK["RunningBuildTracker (2s peak_active_cores)"]
  PROC -- "only when cgroups unavailable & solo" --> TRACK
  TRACK --> PRES
  TRACK --> DB["SQLite Schema v1 (build_samples + pkg_profiles + run_telemetry)"]
```

### Per-Derivation Cgroup v2 Discovery & Stale-Cgroup Defense

**Problem solved:** Interrupted runs or daemon restarts can leave empty `nix-build@<32-char-drv-hash>-<uid>` directories in sysfs that still hold stale file cache or prior `memory.peak` watermarks, and retries of the same derivation often bind to a different `nixbld` UID. Matching directories naively would poison memory profiles with stale watermarks or miss retried workers entirely.

With Nix >= 2.36 and `use-cgroups = true`, `LinuxProbe` (`src/probe/linux.rs`, `src/probe/cgroup.rs`, `src/probe/procfs.rs`) defends against stale-cgroup poisoning at four layers:

1. **Populated-cgroup preference**: `find_drv_cgroup_dir` scans via `read_dir` (never `inotify`, which `kernfs` does not support), checks `cgroup.events` (`populated 1`) or `pids.current > 0`, **ignores explicitly unpopulated directories**, and breaks ties by newest directory modification time.
2. **Cached liveness check & re-scan**: Before reusing a cached path for `drv_hash`, `is_cached_cgroup_live` verifies the directory is still populated; if emptied or torn down (`ENOENT`/`ENODEV`), it evicts the cache entry and re-scans so retries under a different `nixbld` UID immediately bind to the new cgroup.
3. **Completion eviction**: `SchedulerEngine::handle_build_completion` explicitly calls `probe.evict_drv_cgroup(&drv_hash)` on every build finish, retry, preemption, or panic.
4. **Zero-activity snapshot filtering**: `RunningBuildTracker::record_sample` drops zero-activity snapshots (`pids == 0`, `live_commit == 0`, `cpu == 0`, `oom_kill == 0`), and `to_summary` stores `None` rather than `0` when no positive peak memory was observed.

When per-derivation cgroups are unavailable and a build runs solo (`running_trackers.len() == 1` across all builds, including fast-lane builds, so attribution is never contaminated), `LinuxProbe` falls back to `proc_solo` (scanning `/proc` for both static `nixbld*` UIDs and non-root PIDs in `nix-daemon`'s cgroup tree for `auto-allocate-uids`). Short builds finishing in `< 0.2s`—or `< 1.0s` without a cgroup sample before exit when cgroups are enabled—are classified cleanly as `TelemetryCompleteness::WallOnly`.

### Cgroup-Scoped Build I/O PSI

**Problem solved:** Global `/proc/pressure/io` aggregates every process and storage pool on the host—an idle `io_uring` desktop application or a backup scrubbing a separate HDD pool can push global I/O PSI above 50–80% while NVMe Nix builds are completely idle, falsely throttling the scheduler.

`LinuxProbe` reads cgroup-scoped `io.pressure` directly from the Nix build hierarchy (`nix-build.slice/io.pressure`, falling back to `nix-daemon.service/io.pressure`) into `SystemSnapshot.build_io_psi`. `PressureController` prefers `build_io_psi` whenever present; when unavailable, global `/proc/pressure/io` is only allowed to escalate or block de-escalation if corroborated by memory PSI (`some_avg10 >= 2.0` or `full_avg10 >= 0.5`) or active disk swapout (`>= 1 MiB/s`). Both `run_telemetry.psi_io_full10` (exported in `nix-pacer trace`) and `UiSnapshot.psi_io_full10` likewise record cgroup-scoped `build_io_psi` when available, falling back to global `/proc/pressure/io`.

### CPU Contention Telemetry & Daemon Priority Probes

Alongside memory and build-scoped I/O PSI, `LinuxProbe` collects lightweight cgroup v2 and systemd scheduling signals with zero extra polling subprocesses:

- **Interactive & system CPU PSI**: Reads `/sys/fs/cgroup/user.slice/cpu.pressure` (`user_psi_cpu`) directly to observe desktop/user stall latency unpolluted by build workers. Reads `/sys/fs/cgroup/system.slice/cpu.pressure` (`system_psi_cpu`) strictly when `dedicated_build_slice == true` (otherwise omitted, because `nix-daemon.service` shares `system.slice`).
- **Non-build busy cores (`non_build_busy_cores`)**: Maintains a 5-second rolling `CgroupCpuBusyWindow` over `<nix-build.slice|nix-daemon.service>/cpu.stat` (`usage_usec`) alongside the host `/proc/stat` `CpuBusyWindow` (seeded at startup), computing `max(0.0, host_cpu_busy_ratio * online_threads - build_busy_cores)` to isolate non-build OS/service CPU demand from build utilization. `CpuContentionController` consumes this signal alongside `user_psi_cpu` / `system_psi_cpu` to drive closed-loop CPU contention trims ([Algorithms §8](algorithms.md#8-closed-loop-cpu-contention-pacing)).
- **Daemon scheduling priority**: Extends the single startup `systemctl show nix-daemon.service` call with `CPUWeight,Nice,CPUSchedulingPolicy,IOWeight` and reads `cpu.weight`/`io.weight` from the top-level dedicated slice under `/sys/fs/cgroup` (e.g. `nix.slice` when `nix-daemon.service` runs in `nix.slice/nix-build.slice`, since cgroup v2 weights arbitrate between immediate siblings of `user.slice`), falling back to the build slice, `nix-daemon.service`, and unit properties, alongside `/sys/fs/cgroup/user.slice/cpu.weight` so `nix-pacer doctor` can verify whether builds are deprioritized relative to interactive workloads (for example via `programs.nix-pacer.daemonPriority.enable = true`).

### Hardware Capability & Swap-Topology Probes

- **Effective CPU threads (`cpuset`) & online CPUs**: Walks `cpuset.cpus.effective` from `nix-daemon.service` and its systemd slice ancestors (expanding nested slice paths per `systemd.slice(5)`) up to `/sys/fs/cgroup`, falling back to caller cgroup and `available_parallelism()`. Setting `AllowedCPUs=` on `nix-build.slice` is respected automatically, while `online_threads` tracks unconstrained online CPUs from `/sys/devices/system/cpu/online` (falling back to `/proc/stat`).
- **Swap topology**: Inspects `/proc/swaps`, `/sys/block/zram*/mm_stat`, and `/sys/module/zswap/parameters/enabled` to classify `None`, `DiskOnly`, `ZramOnly`, or `Hybrid`.
- **Quiet-host CPU window**: Seeds a 5-second rolling `/proc/stat` `CpuBusyWindow` at probe startup so `quietGate` has a baseline immediately and guards against SMP `iowait` tick regressions via `saturating_sub`.

---

## 6. Nix Isolation, Multi-User Detection & Lifecycle Safety

### Startup Probes & Multi-User `nixbld` Detection

**Problem solved:** Unprivileged Nix clients receive an empty default `build-users-group` from `nix config show` even when a multi-user `nix-daemon` is enforcing a fixed `nixbld` UID pool; without inspecting daemon configuration and system group tables, a scheduler can dispatch more concurrent workers than available build UIDs.

`cmd_execute` probes host and daemon capabilities once and passes them into `SchedulerEngine` via `preprobed_capabilities` so startup never spawns duplicate `nix config show` or `systemctl show` subprocesses:

- **Trust verification**: Queries `nix store info --json` (falling back to `nix store ping --json`). Build commands fail fast when untrusted; read-only commands (`plan`, `watch`, `logs`, `run diff`, `replay`, `doctor`, `profile report|inspect|suggest|export`, `status`, `trace`) do not require trust.
- **Daemon configuration**: Runs `nix config show --json` with `NIX_USER_CONF_FILES=""` and `NIX_CONFIG` removed to observe authoritative daemon settings (`use-cgroups`, `experimental-features`, `auto-allocate-uids`, `build-users-group`, `cores`, `max-jobs`, `builders`).
- **Multi-user `nixbld` fallback**: When `nix-daemon` is active (daemon store URI or live daemon socket) and `auto-allocate-uids = false` while `nix config show` reports an empty `build-users-group`, `nix-pacer` parses `/etc/nix/nix.conf` (respecting comments, backslash continuations, cycle-guarded `include`/`!include` directives, and explicit empty `build-users-group =`) and counts static build users from `/etc/group` and `/etc/passwd`.

### Worker Isolation & Structured Log Parsing

- **Surgical `NIX_CONFIG` sanitization**: Preserves user settings (`access-tokens`, `extra-substituters`, `experimental-features`) while stripping only scheduler-managed keys (`max-jobs`, `cores`, `builders`, `extra-builders`, `keep-going`, `log-format`, `use-cgroups`, `timeout`, `max-silent-time`, and `build-*` aliases), preserving multiline `\` continuations atomically.
- **Isolated workers**: Every worker runs `nix build --max-jobs 1 --cores <N> --option builders "" --log-format internal-json -v -L` in its own Unix process group.
- **Keyed `LogStreamParser` (`src/nix/log_stream.rs`)**: Binds to the `actBuild` (`105`) `activity_id` matching the target `.drv` so foreign activity frames cannot pollute phase timings or flags. Guards phase transitions and flag scans with a post-`stop` flag, ignores phase/flag scanning on Nix `msg` frames once bound to the target activity, captures ordered Unix-ms `PhaseSpan` timelines (passed via `BuildOutcome.phase_timeline` to `RunningBuildTracker`), detects CUDA (`nvcc`, `ptxas`, `Building CUDA object`, `Linking CUDA`), ROCm, LTO, PGO, `pytest-xdist`, and parallel `make` races, and retains a bounded 256 KiB FIFO log ring buffer.

### Locking, Durable Indirect GC Roots & Activation Teardown

**Problem solved:** Concurrent `nix-collect-garbage` timers can delete unbuilt `.drv` files or freshly realized intermediate outputs mid-run, and storing GC root symlinks in `$XDG_RUNTIME_DIR` exposes detached builds to `systemd-logind` cleanup whenever a non-lingering SSH session disconnects.

- **Single-instance run lock**: Non-blocking `flock` at `$XDG_STATE_HOME/nix-pacer/run.lock` prevents overlapping runs from fighting over memory and CPU, and stores `{ pid, flake_ref, started_at }` metadata read non-destructively by `nix-pacer status` and `nix-pacer watch`.
- **Durable indirect GC roots & stale-root sweeping**: All active-run indirect GC roots live under `<state_dir>/gcroots` (default `$XDG_STATE_HOME/nix-pacer/gcroots/`, colocated with `state.db` and `run.lock`). Immediately after `eval_toplevel`, `pin_drv_path` registers an indirect root on the bare `top_drv` path via `nix build --max-jobs 0 --option builders "" --option substitute false --out-link <link> <top_drv>` (a `DerivedPath::Opaque` no-op in Nix 2.15+/Lix that pins the `.drv` file itself without building outputs, verified via `read_link`), protecting the entire transitive `inputDrvs` and `inputSrcs` closure even when `keep-derivations = false` and `keep-outputs = false` (re-evaluating once with `--option eval-cache false` if GC raced between eval and pin). `prefetch_substitutes` pins every prefetched batch via `--out-link`, and each build worker pins realized outputs atomically via `--out-link`, keeping all roots alive until `resolve_out_path` and activation finish. Immediately after acquiring `RunLock`, `sweep_stale_gcroots_with_legacy` removes leftover `gcroot-<dead-pid>-*` symlinks from `<state_dir>/gcroots` alongside both legacy `$XDG_RUNTIME_DIR/nix-pacer` and pre-rename `$XDG_RUNTIME_DIR/pacer` directories without touching live PIDs or unrelated files.
- **Cancellable activation**: `src/nix/activate.rs` tracks `sudo` / `ssh -t` activation children in isolated process groups and emits a clear stderr notice if cancelling a setuid `sudo` process returns `EPERM`.

---

## 7. Failure Classification, Retries & Persistent Failure Logs

**Problem solved:** A uniform retry policy either wastes hours retrying deterministic C++/linker/hash failures or aborts an entire multi-hour rebuild on one recoverable OOM kill or flaky test race—while environmental failures (`ENOSPC` or a vanished `.drv`) must halt cleanly without marking healthy derivations permanently broken.

When a worker exits non-zero, `src/scheduler/classify.rs` evaluates a strict 5-tier cascade on the active/final phase tail (ignoring harmless earlier `configurePhase` probes):

| Tier | Failure Class | Signals | Action (`src/scheduler/retry.rs`) |
| --- | --- | --- | --- |
| **1a** | `DiskFull` | `No space left on device`, `ENOSPC`, `write error: No space` | **0 retries.** Halts scheduling immediately (`aborted_disk_full`, sticky over secondary shutdown errors), cancels in-flight siblings as `Interrupted`, persists `Interrupted` (never poisoning `drv_state`), and skips `pkg_profiles` re-aggregation while keeping the `build_samples` row for `nix-pacer trace`. |
| **1b** | `StorePathMissing` | Pre-build Nix error (`failed_phase` absent) matching `don't know how to build these paths:`, `failed to obtain derivation of`, `path '/nix/store/....drv' is not valid`, or `opening file '/nix/store/....drv': No such file or directory` | **0 retries.** Emits an actionable warning, halts scheduling (`aborted_store_path_missing`), cancels in-flight siblings as `Interrupted`, persists `Interrupted` so the next run re-instantiates cleanly without `--retry-failed`, and skips `pkg_profiles` re-aggregation while keeping the `build_samples` row for `nix-pacer trace`. |
| **2** | `DeterministicCompile` | Non-check phase without direct OOM signal matching compiler/linker/patch/FOD signatures (`undefined reference to`, `ld.lld: error: undefined symbol:`, `error: linking with`, `error[E0...]`, `CMake Error`, `meson.build:...ERROR:`, `nvcc fatal`, `hash mismatch in fixed-output derivation`, `Hunk #N FAILED`, etc.) | **0 retries.** Marks `FailedPermanent`, prunes only transitive dependents, lets unrelated branches continue. |
| **3** | `OomOrResource` | Per-drv cgroup `memory.events` `oom_kill > 0`, `journalctl -k` `task_memcg` match, exit `137`, OOM log signatures (GCC/Clang/LLVM `Killed`, Rust `fatal runtime error: out of memory`, V8/Node heap OOM, JVM `OutOfMemoryError`, `std::bad_alloc`, `failed: signal: 9`), or shared-slice OOM delta fallback | Retries **solo** with halved cores (`max(1, prev_cores / 2)`) and escalating memory multiplier (`1.25x` → `1.50x` → `1.75x` → `2.00x`). |
| **4** | `TransientFlaky` | Check/profiling phase failure, test-runner failure (`FAILED tests/`, `ctest`, `test result: FAILED.`, `BrokenPipeError`, `xvfb-run`, `profileserver.py`), `EAGAIN`, FOD `curl` network error, or parallel `make` race (`jobserver`, `text file busy`, `cannot open output file ... No such file`) | Retries **solo** capped to `safe_retry_cap(T)` (dropping immediately to `1` core on parallel `make` races or the final attempt). `Fetch` retries at 1 core without draining compute siblings. |
| **5** | `Unknown` | Anything else | Allows at most 1 solo retry if the failure ran concurrently or above `safe_retry_cap(T)`—unless the normalized 64-bit FNV-1a tail hash matches an earlier attempt or prior run (`drv_state.last_tail_hash`), in which case it fails permanently immediately. |

Every failed attempt writes a sanitized log file under `<state_dir>/logs/run-<run_id>-<pkg>-<hash8>-a<attempt>.log` and records `log_path` in `build_samples`, `FailureReport`, UI events, end-of-run summaries, Perfetto trace spans, and `nix-pacer logs` queries.

---

## 8. SQLite Persistence (Schema v1), State Layout & Fleet Bundles

All local state is stored under **`$XDG_STATE_HOME/nix-pacer/`** (default `~/.local/state/nix-pacer/`, or `<dir-of-state-db>/` when `--state-db` is passed). SQLite Schema v1 (`src/store/schema.sql`, `PRAGMA user_version = 1`) remains unchanged across v0.3.x and v0.4.x; new sidecars live cleanly alongside `state.db` in WAL mode (`synchronous = NORMAL`, `foreign_keys = ON`, `busy_timeout = 5000ms`).

### State Directory Layout (`$XDG_STATE_HOME/nix-pacer/`)

| Path | Writer / Owner | Retention / Lifecycle & Consumers |
| --- | --- | --- |
| `state.db` (`-wal`, `-shm`) | `src/store/db.rs` | Canonical Schema v1 SQLite database (`runs`, `drv_state`, `build_samples`, `pkg_profiles`, `run_telemetry`). Read-only queries fall back to `?mode=ro&immutable=1` when no active `-wal` exists. |
| `run.lock` | `src/supervisor/lock.rs` | `flock` exclusive advisory lock holding `{ pid, flake_ref, started_at }` JSON; never unlinked on drop to avoid inode races. Inspected by `status` and `watch`. |
| `live.json` | `src/supervisor/live.rs` (`LiveStateGuard`) | Atomically written (`write_json_atomic` temp + rename) `LiveStateFile` (`{ pid, run_id, flake_ref, started_unix, snapshot }`) updated on run start, worker completion/dispatch transitions, phase transitions, and 100ms UI ticks, unlinked on `Drop`. Read by `nix-pacer watch`. |
| `runs/run-<id>-dag.json` | `SchedulerEngine` | Atomically written `RunDagSidecar` (`{ run_id, flake_ref, top_drv, dry_run, metas }`) persisted at run start; pruned alongside `run_telemetry` (`> 30d` or beyond newest `20` runs). Consumed by `nix-pacer replay` (exact fidelity) and `nix-pacer run diff` (`cached`/`pruned`). |
| `seeded.json` | `src/profiler/bundle.rs` | Atomically written `SeededState` (`{ seeded: [{ path, content_hash, seeded_at }] }`) caching SHA-256 digests of bundles applied via `seedProfiles` or `nix-pacer profile seed`. |
| `logs/run-<id>-<pkg>-<hash8>-a<attempt>.log` | `src/scheduler/engine/tracker.rs` | Bounded 256 KiB failure log tails + metadata header; pruned `> 30d` or beyond newest `100` files. Inspected by `nix-pacer logs`. |
| `gcroots/gcroot-<pid>-<seq>` | `src/nix/gcroot.rs` | Durable indirect GC roots across `.drv` closures, substitutes, intermediates, and activation; dead-PID links swept on startup after `RunLock` acquisition across `<state_dir>/gcroots`, legacy `$XDG_RUNTIME_DIR/nix-pacer`, and pre-rename `$XDG_RUNTIME_DIR/pacer`. |

### Design Rationale: Single Consolidated Schema v1 & Five-Table Split

- **Acyclic embedded schema (`store -> types`)**: A single canonical `src/store/schema.sql` (`PRAGMA user_version = 1`) is embedded directly into `src/store/db.rs` via `include_str!("schema.sql")` (`CURRENT_SCHEMA_VERSION = 1`). Keeping DDL consolidated removes migration-runner complexity and guarantees `store` never depends upward on `profiler`.
- **Safe initialization & version enforcement**: On `Store::open`, a fresh empty database (`user_version == 0` with zero user tables in `sqlite_master`) initializes automatically inside an `IMMEDIATE` transaction; a non-empty foreign file returns `StoreError::UninitializedSchema` untouched. Opening any database with `user_version != 1` (read-write or read-only) fails cleanly with `StoreError::IncompatibleSchemaVersion { found, expected: 1 }` and an actionable backup hint (`mv state.db state.db.bak`); learned profiles can always be carried across resets via schema-independent `nix-pacer-profile-bundle/v1` (`nix-pacer profile export` / `import`). `Store::open_read_only` serves `plan`, `watch`, `logs`, `run diff`, `replay`, `profile report|inspect|suggest|export`, `status`, `trace`, and `doctor` without mutating state, falling back to `?mode=ro&immutable=1` in read-only directories when no active `-wal` file exists.
- **`drv_state` as a fast-fail cache only**: Nix `--dry-run` remains the authoritative truth for whether a derivation is realized in `/nix/store`. `drv_state` only caches permanent failures (for cross-run fast-fail and tail-hash deduplication) and interruption markers.
- **Asymmetric FK retention (`ON DELETE SET NULL` vs. `ON DELETE CASCADE`)**: `build_samples.run_id` uses `ON DELETE SET NULL` so pruning or removing old run metadata never destroys per-package profiling history, whereas `run_telemetry.run_id` uses `ON DELETE CASCADE` because 1 Hz host time-series belong strictly to their run.
- **Atomically materialized `pkg_profiles`**: `pkg_profiles` is a materialized empirical summary recomputed inside the same SQLite transaction (`Store::commit_build_completion`, `import_profile_bundle`, or `rebuild_pkg_profiles`) over the latest `ROLLING_WINDOW` (`12`) profile-eligible samples (non-preempted and excluding environmental aborts `disk_full` and `store_path_missing`).

### Entity-Relationship Overview

```mermaid
erDiagram
  runs |o--o{ build_samples : "records - ON DELETE SET NULL"
  runs ||--o{ run_telemetry : "samples 1Hz - ON DELETE CASCADE"
  pkg_profiles |o--o{ build_samples : "aggregates rolling W=12 by pkg_key"
  pkg_profiles |o--o{ drv_state : "fast-fail cache by pkg_key"

  runs {
    INTEGER run_id PK
    TEXT flake_ref
    TEXT action
    TEXT outcome
  }
  drv_state {
    TEXT drv_path PK
    TEXT pkg_key
    TEXT status
    TEXT last_failure_class
  }
  build_samples {
    INTEGER sample_id PK
    INTEGER run_id FK
    TEXT pkg_key
    INTEGER assigned_cores
    REAL peak_active_cores
    INTEGER peak_total_mem_bytes
    INTEGER started_ms
    INTEGER finished_ms
  }
  pkg_profiles {
    TEXT pkg_key PK
    INTEGER sample_count
    REAL serial_sec
    REAL parallel_work_sec
    INTEGER max_useful_cores
    INTEGER peak_commit_bytes
    INTEGER mem_per_core_bytes
  }
  run_telemetry {
    INTEGER run_id FK
    INTEGER timestamp_ms
    TEXT pressure_band
    INTEGER admit_budget_bytes
    REAL non_build_busy_cores
  }
```

### Schema v1 Table & Column Reference (`src/store/schema.sql`)

| Table | Cols | Primary Key & Foreign Keys | Indexes & Startup Retention |
| --- | ---: | --- | --- |
| `runs` | 8 | PK `run_id` | Marks stale `'running'` rows `'crashed'` on startup. |
| `drv_state` | 8 | PK `drv_path` | `idx_drv_state_status(status, updated_at DESC, drv_path)` |
| `build_samples` | 42 | PK `sample_id`; FK `run_id -> runs(run_id) ON DELETE SET NULL` | `idx_samples_pkg_time(pkg_key, finished_at DESC, sample_id DESC)`, `idx_samples_run(run_id, finished_at ASC, sample_id ASC)`. Prunes `> 180d` while keeping `>= 24` per `pkg_key`. |
| `pkg_profiles` | 26 | PK `pkg_key` | Recomputed atomically on build completion, profile import, and `profile rebuild`. |
| `run_telemetry` | 21 | FK `run_id -> runs(run_id) ON DELETE CASCADE` | `idx_run_telemetry_run_time(run_id, timestamp_ms)`. Prunes runs `> 30d` or beyond newest `20` runs (alongside `runs/run-<id>-dag.json`). |

#### Semantic Column Groups

- **`runs` (8 columns)** — One row per mutating invocation (`nix-pacer plan` is strictly read-only and never inserts a row):
  `run_id`, `flake_ref`, `target_host`, `action` (`CHECK IN ('build','switch','test','boot')`), `top_drv`, `started_at`, `finished_at`, `outcome` (`DEFAULT 'running'`, `CHECK IN ('running','succeeded','partial_failed','interrupted','aborted_disk_full','aborted_store_path_missing','crashed')`).
- **`drv_state` (8 columns)** — Fast-fail & interruption cache:
  `drv_path`, `pkg_key`, `status` (`CHECK IN ('realized','failed_permanent','interrupted')`), `attempts` (`>= 0`), `last_failure_class` (`NULL` or `'disk_full'|'store_path_missing'|'deterministic_compile'|'oom_or_resource'|'transient_flaky'|'unknown'`), `last_tail_hash`, `last_error_excerpt`, `updated_at`.
- **`build_samples` (42 columns)** — Raw per-attempt telemetry, phases, outcomes, and host context:
  - *Identity & Dispatch (10)*: `sample_id`, `run_id`, `drv_path`, `pkg_key`, `pname`, `version`, `assigned_mode` (`'fetch'|'serial'|'parallel'|'flaky'|'exclusive'`), `mode_source` (`'manual'|'empirical'|'heuristic'|'default'`), `assigned_cores` (`>= 1`), `concurrent_jobs_max`.
  - *Timing, Phases & Flags (7)*: `wall_sec`, `phase_durations_json`, `phase_timeline_json`, `detected_flags_json`, `started_ms` (`NOT NULL`), `finished_ms` (`NOT NULL`), `finished_at`.
  - *CPU, Memory, I/O & Attribution (12)*: `cpu_user_sec`, `cpu_sys_sec`, `build_phase_cpu_sec`, `peak_active_cores`, `peak_total_mem_bytes` (canonical working set `max_t(anon_commit + swap.current)`), `cgroup_memory_peak_bytes` (raw kernel `memory.peak` watermark), `peak_swap_bytes`, `peak_pids`, `io_read_bytes`, `io_write_bytes`, `attribution_source` (`'cgroup_v2'|'proc_solo'|'log_only'`), `telemetry_completeness` (`'full'|'wall_only'|'log_only'`).
  - *Outcome, OOM & Retries (10)*: `oom_killed` (`0/1`), `oom_attribution_source` (`'none'|'cgroup_memory_events'|'kernel_task_memcg'|'log_signature'`), `preempted` (`0/1`), `exit_code`, `succeeded` (`0/1`), `failure_class` (same 6-value CHECK domain as `drv_state`, or `NULL`), `failed_phase`, `log_path`, `retry_count` (`>= 0`), `flaky_pass` (`0/1`).
  - *Host Context at Start (3)*: `pressure_band_at_start` (`'green'|'yellow'|'red'|'critical'`), `host_mem_total_bytes`, `host_threads`.
- **`pkg_profiles` (26 columns)** — Host-independent aggregated timing, scaling, memory, and reliability profile per `pkg_key`:
  - *Identity, Timing & Scaling (8)*: `pkg_key`, `sample_count` (`>= 0`), `serial_sec`, `parallel_work_sec`, `peak_active_cores`, `max_useful_cores`, `max_tested_cores`, `updated_at`.
  - *Memory Model & Oversubscription (8)*: `peak_commit_bytes` (P90/P95 of `peak_total_mem_bytes`), `p95_peak_swap_bytes`, `base_mem_bytes`, `mem_per_core_bytes`, `single_point_ref_cores`, `is_calibrated` (`0/1`), `oversubscription_max`, `is_oversubscriber` (`0/1`).
  - *Mode, Flags & Reliability (10)*: `observed_mode` (5-mode CHECK or `NULL`), `observed_pgo` (`0/1`), `accelerator` (`'none'|'cuda'|'rocm'`), `flaky_rate`, `consecutive_clean_passes`, `oom_rate`, `last_oom_cores`, `last_oom_host_mem_bytes`, `confidence`, `builds_since_mode_change`.
- **`run_telemetry` (21 columns)** — 1-second host pressure, memory, and CPU contention time-series:
  - *Run & Scheduler State (6)*: `run_id`, `timestamp_ms`, `pressure_band` (4-band CHECK), `active_jobs`, `cores_used`, `core_budget`.
  - *Memory, ARC & Swap (7)*: `mem_avail_bytes`, `effective_ram_bytes`, `admit_budget_bytes`, `arc_size_bytes`, `arc_reclaim_bytes`, `disk_swap_used_bytes`, `zram_used_bytes`.
  - *PSI & CPU Contention (8)*: `psi_mem_some10`, `psi_mem_full10`, `psi_io_full10`, `cpu_busy_ratio`, `psi_cpu_some10`, `user_psi_cpu_some10`, `system_psi_cpu_some10`, `non_build_busy_cores`.

### Offline Analyzers, Trace Exporter & Fleet Bundles

- **Trace exporter (`src/profiler/trace.rs`)**: Pure `serde_json` generator emitting `nix-pacer-trace/v1` Chrome Trace Event JSON. Uses Schema v1's non-null sub-second `started_ms`/`finished_ms` build bounds directly, assigns builds to the lowest free non-overlapping worker lane (`Worker 1..N`), includes `attribution_source` plus `io_read_bytes`/`io_write_bytes` (when recorded) in build-span `args`, monotonically clamps nested `PhaseSpan` slices inside `[start_ms, end_ms]` to uphold Perfetto's nested-slice invariant, and omits absent or non-finite optional telemetry series cleanly (see [Usage & Configuration Guide](usage.md#5-timeline-tracing-nix-pacer-trace)).
- **Run diff & offline simulator replay (`src/profiler/run_diff.rs`, `src/profiler/replay.rs`)**: `run_diff.rs` summarizes recorded `runs`, `build_samples`, `run_telemetry`, and `runs/run-<id>-dag.json` sidecars into `RunDiffReport` comparisons; `replay.rs` reconstructs a `ReplayScenario` (`ExactSidecar` → `StoreDrvParsed` → `FlatSamples`) and executes `simulate_dag` (also powering `nix-pacer plan`'s closure ETA).
- **Cache-miss root-cause attribution (`src/profiler/cache_miss.rs`)**: Propagates leaf reachability bitsets in Kahn topological order across `DryRunPlan.to_build` without double-counting diamond rebuilds, classifies unbuilt leaf causes, and optionally probes configured substituters via read-only `nix path-info` under `--check-cache`.
- **Fleet profile bundles, rebuild & declarative seeding (`src/profiler/bundle.rs`)**: Exports and imports scrubbed `nix-pacer-profile-bundle/v1` JSON (`ROLLING_WINDOW` = `12`), recomputes `pkg_profiles` from stored `build_samples` via `rebuild_pkg_profiles`, and idempotently applies `seedProfiles` bundles via `apply_policy_seed_profiles` / `preview_policy_seed_profiles` backed by `<state_dir>/seeded.json` (see [Usage & Configuration Guide](usage.md#6-working-with-learned-profiles-nix-pacer-profile)).

---

## 9. Repository Layout & Build-Time Packaging

### Build-Time Completions & Man Pages (`build.rs`)

`build.rs` performs two build-time responsibilities while keeping Cargo `build-dependencies` minimal (`clap`, `clap_complete`, `clap_mangen`):

1. **Version embedding**: Three-tier `NIX_PACER_VERSION` / `NIX_PACER_GIT_REV` resolution (Nix/release env → worktree-safe Git metadata → tarball fallback).
2. **Completions & man pages**: Includes `src/cli/def.rs` directly via `#[path = "src/cli/def.rs"]` (so Clap CLI definitions remain `std`-only and compile without pulling runtime dependencies into `build.rs`), generates Bash (`nix-pacer.bash`), Zsh (`_nix-pacer`), and Fish (`nix-pacer.fish`) completions via `clap_complete` plus `nix-pacer(1)` and recursive subcommand man pages via `clap_mangen` into `$OUT_DIR/{completions,man}`, and mirrors them into `$NIX_PACER_GEN_DIR` when set. `nix/package.nix` installs them via `installShellCompletion` + `installManPage`, and `.github/workflows/release.yml` bundles `completions/` and `man/` into every Linux release archive.

### Repository Layout

| Path | Responsibility |
| --- | --- |
| `build.rs` | Three-tier `NIX_PACER_VERSION` / `NIX_PACER_GIT_REV` embedding plus `clap_complete` shell completions and `clap_mangen` man-page generation into `$OUT_DIR` and `$NIX_PACER_GEN_DIR`. |
| `src/types/` | Shared domain models and ports split across `mod.rs`, `model.rs` (modes, timing, `BuildKind`, `CoreSpec`), `host.rs` (capabilities, snapshots, cgroup/PSI stats), `build.rs` (DAG metadata, active builds, `PhaseProgressProfile`, `DeferReason`, shared `RunDagSidecar` used by `scheduler::engine` and `profiler::replay`, SQLite records), and `ports.rs` (`SystemProbe`, `NixBackend`, `UiSink`, `UiSnapshot`). |
| `src/cli/` | Clap CLI split across `def.rs` (pure `std`-only CLI definitions shared with `build.rs`), `mod.rs`, `args.rs` (CLI-to-domain adapters and `PolicyOverrides`), `plan.rs` (closure ETA, cache-miss attribution, `--check-cache`, shared `dispatch_common` bounds), `execute.rs` (end-of-run summary & build orchestration), `logs.rs` (`nix-pacer logs`), `watch.rs` (`nix-pacer watch`), `run_cmd.rs` (`nix-pacer run diff`), `replay.rs` (`nix-pacer replay`), `profile_ops.rs` (`profile rebuild` & `profile seed`), and `doctor.rs` (3-tier diagnostics including `daemon_priority` and Schema v1 verification). |
| `src/config/` | Policy loading, validation, and classification split across `mod.rs`, `policy.rs` (`PolicyConfig`, `seedProfiles`, `BudgetsConfig`), `matcher.rs` (rule precedence), and `heuristics.rs` (static `.drv` `BuildKind`, CUDA/ROCm/PGO/lightweight detection). |
| `src/dag/` | Unbuilt derivation dependency graph (`mod.rs`, `graph.rs`, `state.rs`), reverse-topological bitset pass for critical-path and transitive downstream compute work, live-pool candidate ranking, mid-run `refresh_pkg_policy` / `refresh_pkg_timing`, `update_active_slacks`, fast-lane/compute partitioning, and transitive failure pruning. |
| `src/control/` | Closed-loop scheduling controls: `admission/{mod,dispatch}` (stateful gates, fast lanes, headroom conservation, slack-aware preemption), `contention.rs` (`CpuContentionController` spare-core + PSI hysteresis), `sizer/{mod,batch}` (stateless batch core allocation, core floors, solo concentration, active-host wait-for-cores), `pressure.rs` (4-band hysteresis), and `drain.rs` (`DrainController` & `quietGate`). |
| `src/probe/` | Live Linux telemetry split across `mod.rs` (rolling CPU windows & facade), `procfs.rs` (`/proc`, zram/zswap, ZFS ARC, cpulist), `cgroup.rs` (cgroup v2 readers, populated-cgroup matching, slice weights/PSI, OOM journal matching), `linux.rs`, and `stub.rs` (non-Linux stub). |
| `src/nix/` | Authoritative Nix integration split across `mod.rs`, `backend.rs`, `daemon_config.rs` (trust, daemon config, multi-user `nixbld` fallback), `aterm.rs` (native `.drv` parser), `activate.rs` (cancellable activation), `gcroot.rs` (indirect GC roots & legacy-aware stale sweeping), `cli.rs` (`NIX_CONFIG` sanitization & passthrough filtering), and `log_stream.rs` (`internal-json` parser). |
| `src/profiler/` | `pkg_key` normalization (`identity.rs`), empirical timing/scaling/memory aggregation (`aggregator.rs`), declarative Nix rule advisor (`advisor.rs`), Perfetto trace exporter (`trace.rs`), `nix-pacer-profile-bundle/v1` import/export/rebuild/seed (`bundle.rs`), cache-miss root-cause attribution (`cache_miss.rs`), offline simulator replay (`replay.rs`, sharing `dispatch_common` dispatch/sizing primitives), and run-to-run diff (`run_diff.rs`). |
| `src/scheduler/` | Pure shared dispatch/sizing/footprint primitives (`dispatch_common.rs`, shared across `engine/{mod,dispatch}.rs`, `cli/plan.rs`, and `profiler/replay.rs`), single-writer `SchedulerEngine` split across `engine/{mod,tracker,dispatch,completion}` (event loop, 2-second `peak_active_cores` tracker, dispatch wiring, completion, mid-run policy refresh, atomic persistence, per-`pkg_key` incremental `PhaseProgressProfile` refresh, atomic `live.json` + UI snapshot emission), 5-tier failure classifier (`classify.rs`), and bounded retry planner (`retry.rs`). |
| `src/store/` | Consolidated SQLite WAL persistence (`schema.sql` embedded at Schema v1, `db.rs` connection/transactions/read-only `immutable=1` fallback/sidecar & log retention pruning, `rows.rs` typed row mappers). |
| `src/supervisor/` | Subprocess process-group lifecycle (`child.rs`), signal handling (`signal.rs`), `flock` run lock (`lock.rs`), and atomic `live.json` sidecar publisher (`live.rs`: `LiveStateGuard`, `LiveStateFile`, `write_json_atomic`). |
| `src/ui/` | Scrollback-friendly `AnsiUi` (`ansi.rs`), `PlainUi` (`plain.rs`), `JsonUi` (`json.rs`) event stream, and shared formatting helpers (`mod.rs`: active core footprints, slice/host CPU PSI contention status, `DeferReason`, remaining ETA, plan badges). |
| `nix/` | Nix package (`package.nix` installing binary, completions, and man pages), `programs.nix-pacer` NixOS module (`module.nix` including `daemonPriority` and `seedProfiles`), and flake checks (`checks.nix`). |
| `tests/` | Virtual-time scheduler simulations under `tests/sim_scheduler/` (`main`, `harness`, `lifecycle`, `multi_host`, `allocation`, `refinements`, `m2_scheduler`, `integration`), end-to-end subprocess Nix harness under `tests/subprocess_harness/` (`main`, `support`, `nix_backend`, `nix_config`, `supervisor`, `engine_cli`, `v040_cli`), and fake Nix CLI fixture (`fixtures/fake-nix.sh`). |
| `.github/workflows/` | GitHub Actions CI (`ci.yml`: Rust Linux + Nix flake checks + fixture `shellcheck`) and tagged multi-arch Linux releases (`release.yml` bundling `completions/` and `man/`). |
| `docs/` | Usage guide, architecture overview, and algorithms/design decisions specification. |
