# Architecture & Design

This document explains the problem `pacer` solves, the conceptual model behind its scheduler and memory controller, and how its subsystems fit together. For exact scaling formulas, algorithmic proofs, and design trade-offs, see [Design Decisions & Algorithms](algorithms.md).

---

## 1. The Core Problem

Nix's built-in concurrency model relies on two static numbers: `max-jobs` and `cores`. That works well when downloading binary substitutes, but breaks down on hosts that compile large closures locally:

- **Static concurrency cannot serve both extremes.** Setting `max-jobs = 1` wastes cores whenever several small or single-threaded packages could overlap. Raising `max-jobs` lets multiple memory-heavy compilers or linkers run simultaneously and exhaust RAM.
- **Memory spikes are uneven and bursty.** A package may spend minutes using modest memory during compilation and then spike dramatically during LTO linking or parallel test suites. Static RAM caps on `nix-daemon` either waste memory most of the time or trigger premature OOM kills.
- **Interactive and PGO workloads need awareness of the whole host.** A Profile-Guided Optimization build (like Firefox) produces poorer profiles if sibling compiles or heavy background workloads are competing for CPU cache and memory bandwidth.
- **Not all build failures mean the same thing.** A transient OOM kill or parallel test race should be retried with lower concurrency, whereas a deterministic compiler error should fail fast without wasting time or retrying endlessly.

`pacer` solves this by moving concurrency orchestration above individual `nix build` invocations: it builds the unbuilt dependency graph once, continuously monitors live host health, and launches each derivation as an isolated single-job worker with a dynamically chosen core count.

---

## 2. High-Level Pipeline

```mermaid
flowchart LR
  EVAL["1. Evaluate & Plan (nix eval, dry-run, ATerm)"]
  DAG["2. Build DAG & Classify (Rules + SQLite Profiles)"]
  CTRL["3. Live Control Loop (Probe, Pressure, Admission)"]
  WORK["4. Isolated Workers (nix build --max-jobs 1 --cores N)"]
  REC["5. Classify & Learn (Retries + SQLite Aggregation)"]
  ACT["6. Pin & Activate (GC Root + switch/copy)"]

  EVAL --> DAG --> CTRL --> WORK --> REC
  REC -- "retry or unblock dependents" --> CTRL
  REC -- "all outputs realized" --> ACT
```

1. **Evaluate & Plan**: Resolves the target derivation, asks Nix which derivations are unbuilt, prefetches binary substitutes in bulk, and reads unbuilt `.drv` files directly via an ATerm parser to extract dependencies, outputs, and build hints (FOD, PGO, CUDA/ROCm).
2. **Build DAG & Classify**: Constructs the unbuilt dependency graph, computes critical-path durations, and assigns each node a behavioral scheduling mode using manual rules first, then learned profiles, then heuristics.
3. **Live Control Loop**: Samples live CPU, memory, swap, PSI, and optional ZFS ARC telemetry, evaluates memory pressure, and dispatches ready derivations with dynamically sized core budgets.
4. **Isolated Workers**: Spawns each derivation as an isolated `nix build` child process while streaming its structured `internal-json` build log and sampling per-build Linux cgroup v2 stats.
5. **Classify & Learn**: Categorizes failures (retryable vs. permanent), records physical telemetry samples in SQLite, and updates each package's aggregated profile.
6. **Pin & Activate**: Holds an indirect GC root on the realized top-level system path through local or remote (`--target-host`) activation so concurrent garbage collection cannot sweep it away.

---

## 3. The Three-Axis Scheduling Model

Earlier designs that assign packages to rigid hardware-tinted classes (such as "medium" or "giant") break when moving between machines with different RAM and CPU counts. Instead, `pacer` separates three independent concerns:

| Axis | What It Captures | Where It Lives |
| --- | --- | --- |
| **1. Behavioral Mode** | *How* a build behaves (`fetch`, `serial`, `parallel`, `flaky`, `exclusive`) and whether it needs a quiet host. | Manual rules, learned profiles, or heuristics |
| **2. Physical Profile** | *What* the package physically consumed (peak memory commit, memory-per-core slope, effective parallelism, wall time, flaky/OOM history). | SQLite (`pkg_profiles`) |
| **3. Live Host Capabilities** | *What* this machine provides right now (effective CPU threads from `cpuset`, total RAM, swap/zram topology, ZFS ARC, PSI, daemon UID pool). | Probed at startup and continuously during the run |

Because physical profiles store host-independent measurements rather than hardcoded memory labels, a package that is considered memory-heavy on a small machine may run comfortably in parallel on a high-RAM workstation—without editing any configuration.

---

## 4. Adaptive Concurrency & Core Sizing

`pacer` avoids both greedy oversubscription and idle cores through three cooperating mechanisms:

- **Queue-Aware Elastic Sharing (Water-Filling)**: When multiple builds are ready, `pacer` looks across the ready queue (including both parallel and 1-core serial jobs) and allocates available cores proportionally to each node's critical-path weight. Serial jobs reserve 1 core immediately so they are never starved behind a long parallel build, while parallel jobs expand to fill the remaining budget up to their safe memory and parallelism ceilings.
- **Full Solo & Exclusive Saturation**: When only a single blocking derivation is ready—or when an `exclusive` build has drained its siblings—`pacer` switches from the concurrent budget to the full solo budget (100% of effective build threads by default). Heavy single-package bottlenecks get full hardware speed without hurting multi-job safety.
- **Unbiased Parallelism Caps**: `pacer` only caps a package's core count based on historical parallelism if past builds actually had room to scale (high enough tested core count) and still underutilized those cores. A package previously run with few cores is never misclassified as low-parallelism.
- **Fast Quiet Gate**: Exclusive builds with `quietHost = true` (the default for PGO builds) drain sibling Nix builds and then wait for host CPU activity to settle. Instead of relying on 1-minute `loadavg`—which decays slowly for minutes after a burst—`pacer` checks a short rolling `/proc/stat` busy window alongside Linux CPU PSI, unblocking in seconds once the host is actually idle.

---

## 5. Memory, Swap, & Pressure Control

Rather than carving RAM into fixed partitions (such as capping ZFS ARC or imposing hard `MemoryMax` limits on `nix-daemon`), `pacer` uses closed-loop admission control:

- **Dynamic Headroom & Unmaterialized Commit**: Before admitting a new build, `pacer` estimates effective available RAM (current available memory plus reclaimable ZFS ARC when ZFS is present, minus an OS reserve scaled to total RAM) and subtracts the *unmaterialized* predicted peak memory of builds that have started recently and not yet reached their peak.
- **Swap-Topology Awareness**: At startup, `pacer` inspects `/proc/swaps`, `zram` sysfs accounting, and `zswap` state to distinguish four topologies: disk swap, zram-only, hybrid, and swapless.
  - Compressed `zram` pages live inside RAM, so `pacer` accounts for their actual RAM cost and never double-counts `zram` as extra swap headroom.
  - Disk swap ratio alerts only fire when disk swap actually exists; swapless hosts tighten RAM headroom margins automatically to compensate for having no swap cushion.
- **Four Pressure Bands with Hysteresis**: Live headroom, swap usage, and Linux memory/IO PSI drive a state machine (`Green`, `Yellow`, `Red`, `Critical`) with hysteresis margins and cooldowns so concurrency ramps down smoothly under stress without oscillating:
  - `Green`: Normal elastic parallel dispatch.
  - `Yellow`: Reduces the concurrent core budget and tightens admission.
  - `Red`: Freezes new launches and lets running builds drain.
  - `Critical`: Preempts the youngest non-exclusive build only when multiple compute jobs are running, re-queuing it cleanly for later.

---

## 6. Nix Isolation & Precedence

Nix resolves settings from `/etc/nix/nix.conf`, `~/.config/nix/nix.conf`, `NIX_CONFIG`, and CLI flags. To ensure `pacer` always controls per-worker concurrency reliably without breaking user settings:

- **Authoritative Startup Probes**: `pacer` checks store trust via `nix store info --json` (falling back to `nix store ping --json`) and reads daemon settings via `nix config show --json` with user config and `NIX_CONFIG` isolated out. Build commands fail fast if the user is untrusted; read-only commands (`plan`, `doctor`, `profile`, `status`) work without elevated trust.
- **Surgical `NIX_CONFIG` Sanitization**: Child `nix` processes inherit user settings such as `access-tokens`, `extra-substituters`, and `experimental-features`, while `pacer` strips only concurrency and output-control keys it manages (preserving multiline `\` continuations).
- **Worker Isolation**: Every build worker runs with `--max-jobs 1 --cores <N> --option builders "" --option extra-builders ""` and structured `internal-json` logging so `pacer` controls local scheduling deterministically and parses phase transitions accurately.
- **Single-Instance Locking & Clean Teardown**: A non-blocking `flock` run lock prevents overlapping `pacer` runs from fighting over the same host resources, and child processes run in dedicated process groups so graceful and forced cancellation leave no orphaned builders behind.

---

## 7. Failure Classification & Bounded Retries

When a worker exits non-zero, `pacer` combines Linux cgroup OOM events, kernel OOM logs, active build-phase tracking, and log signatures into five categories:

| Failure Class | Action |
| --- | --- |
| **Disk Full** | Halts the entire run immediately to prevent cascading corruption. |
| **OOM / Resource Exhaustion** | Retries with halved core count, a higher predicted memory multiplier, and solo isolation on retry so siblings cannot co-launch on top of it. |
| **Transient / Flaky** | Retries with concurrency capped to a safe host-scaled retry limit (stepping down to 1 core solo on parallel make races or final attempts). |
| **Deterministic Compile / Eval Error** | Fails fast with zero retries, prunes only transitive dependents, and caches the permanent failure so unrelated branches keep building. |
| **Unknown** | Bounded retry with reduced concurrency, failing permanently if the exact normalized error repeats. |

---

## 8. State, Profiling, & Schema Migrations (`migrations/`)

`pacer` stores all local state in a single SQLite database (`$XDG_STATE_HOME/pacer/state.db`, defaulting to `~/.local/state/pacer/state.db`) opened in WAL mode for safe concurrent reads (`pacer status`, `pacer profile`) while a build is active.

### What the `migrations/` Directory Does

The `migrations/` directory holds ordered SQL schema definitions (currently `migrations/0001_init.sql`). Rather than shipping loose `.sql` files that must be found at runtime:

- `src/store/migrations.rs` embeds each migration file directly into the compiled `pacer` binary at build time using Rust's `include_str!`.
- On startup, `pacer` checks SQLite's built-in `PRAGMA user_version` header and applies any newer migrations inside atomic transactions, refusing to open a database created by a newer incompatible version.
- Future schema changes simply add a new `0002_*.sql` file so existing build history upgrades cleanly in place without losing learned profiles.

### Database Tables

| Table | Role |
| --- | --- |
| `runs` | Audit log of `pacer` invocations (`plan`, `build`, `switch`, `test`, `boot`), targets, timestamps, and outcomes. |
| `drv_state` | Fast-fail cache for permanently failed derivations and interrupted build metadata (Nix itself remains the source of truth for what is realized). |
| `build_samples` | Raw per-build telemetry: phase durations, peak memory commit, swap, CPU time, cgroup/OOM attribution, pressure band, and host provenance. |
| `pkg_profiles` | Aggregated physical profile per normalized package key (`pkg_key`), including upper-envelope peak memory, memory-per-core regression once multiple core counts have been observed, parallelism, flaky/OOM rates, and cooldown counters. |

Package keys normalize version numbers, kernel flavor builds (such as NixOS and CachyOS kernel variants), and GPU accelerator suffixes (`+cuda`, `+rocm`) so learned profiles carry forward cleanly across routine package updates without conflating CPU and GPU builds.

---

## 9. Repository Layout

| Path | Responsibility |
| --- | --- |
| `src/cli/` | CLI parsing, `plan`/`build`/`switch`/`test`/`boot`/`profile`/`status`, and 3-tier `doctor`. |
| `src/config/` | Policy schema, `CoreSpec` resolution, host validation, and rule/heuristic matching. |
| `src/dag/` | Unbuilt derivation dependency graph, critical-path scoring, and state transitions. |
| `src/control/` | Pressure state machine, elastic water-filling core sizer, admission controller, and exclusive/quiet drain. |
| `src/probe/` | Live Linux telemetry (cgroup v2, `/proc/meminfo`, `/proc/swaps`, `zram`, `zswap`, `/proc/stat`, PSI, ZFS ARC) and non-Linux stub. |
| `src/nix/` | Authoritative Nix CLI backend, `NIX_CONFIG` sanitization, `.drv` ATerm parser, `internal-json` log parser, GC roots, and activation. |
| `src/profiler/` | Package key normalization, empirical profile aggregation, and declarative Nix rule advisor. |
| `src/scheduler/` | Main async scheduling engine, 5-tier failure classifier, and retry planner. |
| `src/store/` | SQLite persistence, read-only queries, and embedded schema migration runner. |
| `src/supervisor/` | Subprocess process-group lifecycle, signal handling, and `flock` run lock. |
| `src/ui/` | Inline ANSI scrollback-friendly renderer, plain-text renderer, and JSON event stream. |
| `migrations/` | Embedded SQLite schema migrations (`0001_init.sql`). |
| `nix/` | Nix package definition, `programs.pacer` NixOS module, and flake checks (`module`, `policy-e2e`, `fmt`). |
| `tests/` | Virtual-time multi-host scheduler simulations and subprocess Nix harness. |
| `docs/` | Operator usage guide, architecture overview, and algorithms/design decisions reference. |
