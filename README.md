# nix-pacer (`pacer`)

An adaptive, profiling local build orchestrator for NixOS.

Building NixOS configurations locally from source—with custom compiler flags, local overlays, CUDA/ROCm toolchains, or uncached upstream updates—puts Nix's static `max-jobs` and `cores` settings in a bind. Conservative values leave hardware idle on lone bottlenecks and serial stages, while aggressive values fragment compile waves into starved core slivers, collide heavy LTO linkers into kernel OOM kills, or freeze interactive desktops.

## Core Method

`pacer` moves concurrency orchestration above individual `nix build` invocations by combining three closed-loop mechanisms:

- **Closed-loop host & per-build sensing**: Discovers effective CPU threads (`cpuset`), RAM, swap topology (`disk`, `zram`, `hybrid`, `zswap`, or swapless), Linux PSI, ZFS ARC, daemon scheduling priority, and build-user UID pools at runtime, then continuously tracks per-derivation cgroup v2 memory, CPU, peak active cores, I/O, and build-scoped I/O PSI.
- **Empirical scaling & memory learning**: Models each version-independent `pkg_key`'s serial vs. parallel work, 2-second peak active cores, useful core ceiling, and calibrated upper-envelope memory-per-core curve across routine updates, sharing learned profiles safely across a fleet.
- **DAG-aware batch core sizing & admission control**: Ranks unbuilt derivations by critical path and exact downstream blocked work, fast-lanes zero-core downloads and sub-second wrappers, selects makespan-minimizing batch widths within host core floors, and guards RAM, ZFS ARC, and pressure with hysteresis and tail-phase resource release.

## Key Capabilities

- **Zero-tuning hardware adaptation**: Scales core pools, job caps, memory reserves, and `[heavy]` thresholds automatically from 4-thread VMs to 128-thread workstations—no per-host concurrency tuning required.
- **Smart scheduling & fast lanes**: Protects parallel compiles and cold-start choke points with core floors, saturates 100% of threads on solo or drained PGO builds, holds briefly for imminent core concentration, and releases cores and unmaterialized RAM once builds enter post-compile packaging phases.
- **Cgroup v2 telemetry & ZFS ARC awareness**: Tracks per-derivation working set, peak active cores, swap, PIDs, and I/O; isolates build I/O pressure from unrelated desktop storage activity; records host/slice CPU contention; and paces warm-ARC launches without static ARC caps.
- **5-tier failure classification & durable GC roots**: Fails fast on deterministic compile/link/hash errors, halts cleanly on `ENOSPC` (`aborted_disk_full`) or vanished `/nix/store` derivations (`aborted_store_path_missing`) without poisoning retry state, retries OOM kills or flaky tests solo with reduced cores, saves failure logs under `~/.local/state/pacer/logs/`, and pins active-run GC roots durably across SSH sessions.
- **Perfetto / Chrome Trace export & fleet profiles**: Exports `pacer-trace/v1` timelines with worker lanes, nested phases, `attribution_source`, I/O bytes, and 1 Hz system counters; suggests portable NixOS rules (`pacer profile suggest`); and exports/imports scrubbed `pacer-profile-bundle/v2` fleet bundles.

## Installation

### 1. NixOS Module (Recommended)

Add `nix-pacer` to your flake inputs and enable `programs.pacer` on any NixOS host where you build locally:

```nix
{
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
    nix-pacer = {
      # Track the stable `main` branch, or pin a release tag / dev branch:
      #   "github:weiren2/nix-pacer/v0.3.0"
      #   "github:weiren2/nix-pacer/dev"
      url = "github:weiren2/nix-pacer";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { nixpkgs, nix-pacer, ... }: {
    nixosConfigurations.workstation = nixpkgs.lib.nixosSystem {
      system = "x86_64-linux";
      modules = [
        nix-pacer.nixosModules.default
        {
          programs.pacer.enable = true;
        }
      ];
    };
  };
}
```

Activate once with `sudo nixos-rebuild switch --flake .#workstation` to install `pacer` and generate `/etc/pacer/policy.json`.

### 2. Run Directly via Flake

Try `pacer` without installing it system-wide:

```sh
nix run github:weiren2/nix-pacer -- --version
nix run github:weiren2/nix-pacer -- doctor
nix run github:weiren2/nix-pacer -- plan .#workstation
```

### 3. Prebuilt Linux Releases

Tagged releases on [GitHub Releases](https://github.com/weiren2/nix-pacer/releases) publish prebuilt `x86_64-linux` and `aarch64-linux` archives (`pacer-v<version>-<target>.tar.gz`) along with `SHA256SUMS.txt`. NixOS users should install via the flake above; standalone release tarballs dynamically link glibc >= 2.39 and `libsqlite3`.

### Verify Installed Version

`pacer --version` embeds the SemVer version, short Git revision, and build source (also exposed under `"version"` in `pacer doctor --json` and `pacer status --json`):

```text
pacer 0.3.0 (a1b2c3d, nix)           # Pure Nix flake build
pacer 0.3.0 (a1b2c3d, release)       # Prebuilt GitHub Release binary
pacer 0.3.0-dev (a1b2c3d dev, cargo) # Local Cargo build from a Git checkout
```

## Quick Start

Always run `pacer` as your normal trusted user rather than under `sudo` so profiles and failure logs stay in `$XDG_STATE_HOME/pacer/` (`~/.local/state/pacer/`). Activation commands (`switch`, `test`, `boot`) invoke `sudo` only for the final system activation step.

```sh
# 1. Verify Nix trust, cgroup v2 telemetry, PSI, build users, and resolved budgets
pacer doctor

# 2. Preview the unbuilt DAG, build kinds, modes, core caps, and critical-path order
pacer plan .#workstation

# 3. Build with live pacing and switch to the new system configuration
pacer switch .#workstation

# 4. Export the latest run's Perfetto / Chrome Trace timeline
pacer trace --latest -o run-trace.json

# 5. Inspect learned package memory, timing, and core scaling profiles
pacer profile report --sort mem --top 25
```

## How It Works

`pacer` launches each unbuilt derivation as an isolated `nix build --max-jobs 1 --cores <N>` worker (overriding static `max-jobs` and `cores` in `/etc/nix/nix.conf`), resolving budgets in strict order:

**Hardware auto-discovery** → **`programs.pacer.*` (`/etc/pacer/policy.json`)** → **CLI flags** (`--cores`, `--solo-cores`, `-j`).

- **Single-writer control loop**: Parses unbuilt `.drv` files once, prioritizes prerequisites by critical path and downstream compute work, and separates stateful safety gates (`AdmissionController`) from pure stateless batch sizing (`sizer::plan_ready_batch`) ([Architecture §4](docs/architecture.md#4-scheduler-engine-admissioncontroller--stateless-sizer)).
- **Fast lanes & tail-phase release**: Runs downloads (`fetch`) and sub-second wrappers (`[lightweight]`) on a zero-core fast lane, and releases excess cores and unmaterialized RAM forecasts once compiles enter post-install packaging/stripping phases ([Algorithms §3](docs/algorithms.md#3-build-timing-model-critical-path-priority--batch-core-allocation), [§4](docs/algorithms.md#4-memory-conservation-zfs-arc-tail-phase-release--admission-control)).
- **Independent memory heaviness vs. solo execution**: `[heavy]` is computed dynamically against the *current host's RAM* (never hardcoded into rules), while solo execution (`exclusive` PGO, isolated retries, memory-driven giants, and lone/concentrated bottlenecks) is governed independently so heavy builds can still overlap under `green` when RAM permits ([Algorithms §1](docs/algorithms.md#1-key-design-decisions), [§3](docs/algorithms.md#3-build-timing-model-critical-path-priority--batch-core-allocation), [§4](docs/algorithms.md#4-memory-conservation-zfs-arc-tail-phase-release--admission-control)).
- **Continuous learning**: With `use-cgroups = true`, learns timing, 2-second peak active cores, useful core ceilings, and calibrated per-core memory curves from every build and refreshes unstarted DAG stages mid-run; hosts without cgroups still get full static `.drv` classification, fast-lane dispatch, batch sizing, and wall-time learning ([Algorithms §7](docs/algorithms.md#7-static-classification-buildkind-empirical-timing--memory-regression)).

### Pressure States (`solo`, `green`, `yellow`, `red`, `critical`)

| State | Meaning |
| --- | --- |
| **`solo`** | **100% of build threads** — awarded when a build runs alone (an `exclusive` job such as PGO, a lone blocking derivation, or idle-host solo concentration), bounded by its useful core ceiling and RAM. |
| **`green`** | **Normal concurrent pool** — healthy RAM, swap, and PSI; keeps a bounded ~6.25% (1–4 thread) concurrent reserve (e.g., `30/32` threads on a 32-thread host) for kernel/daemon overhead, mild overshoot, and desktop/service headroom while running parallel batches. |
| **`yellow`** | **Throttled concurrent pool** ($\approx 50\%$ of host threads, capped by `green`) — RAM headroom is tightening or swap/PSI is rising; paces new compute launches and prevents co-scheduling two memory-heavy builds while keeping fast-lane fetches and lightweight wrappers unpaced. |
| **`red`** | **Launch freeze** — stops starting new builds while active builds finish and release memory. |
| **`critical`** | **Load shedding** — under sustained severe pressure (`15s`) with multiple compute builds active, cancels and re-queues the youngest non-exclusive compute victim to avert a kernel OOM kill. |

### Persistence, Logs & Fleet Bootstrap

All local state lives under **`$XDG_STATE_HOME/pacer/`** (default `~/.local/state/pacer/`):

- **`state.db`** (SQLite WAL, Schema v1): stores runs, fast-fail markers, per-build samples, 1 Hz telemetry, and `pkg_profiles` keyed by version-independent `pkg_key`. Incompatible older dev schemas fail cleanly with a backup hint; carry profiles across resets via `pacer profile export` / `import` ([Architecture §8](docs/architecture.md#8-sqlite-persistence-schema-v1-traces--fleet-bundles)).
- **`logs/`**: saves structured failure log tails (`run-<id>-<pkg>-<hash8>-a<attempt>.log`), auto-pruned on startup (`> 30d` or beyond newest `100` files) ([Usage §4](docs/usage.md#4-end-of-run-summaries--saved-failure-logs)).
- **`gcroots/`**: holds durable indirect GC roots across `.drv` closures, prefetched substitutes, realized intermediates, and activation, with automatic dead-PID sweeping on startup ([Usage §4](docs/usage.md#active-run-gc-roots--retention)).
- **Fleet bootstrap**: export host-scrubbed `pacer-profile-bundle/v2` JSON (`nixos-system-*` excluded by default) and import it on new machines so Run 1 starts warm ([Usage §6](docs/usage.md#6-working-with-learned-profiles-pacer-profile)).

## Command Overview

| Command | Purpose |
| --- | --- |
| `pacer plan .#<host>` | Preview unbuilt derivations, build kinds, modes, `[lightweight]`/`[heavy]` badges, core caps, wall/critical-path estimates, and budgets (`--cores`, `--solo-cores`, `-j`, `--no-auto-profile`) |
| `pacer build .#<host>` | Build locally with adaptive pacing, live profiling, saved failure logs, and end-of-run summary |
| `pacer switch .#<host>` | Build and activate immediately (`test` and `boot` are also supported) |
| `pacer switch .#<host> --target-host user@host` | Build locally with pacing, then GC-root, `nix copy`, and activate on a remote host |
| `pacer trace [run_id \| --latest] [-o file.json]` | Export a Perfetto / Chrome Trace JSON timeline for a recorded run |
| `pacer profile report` | Rank learned profiles (`--sort mem\|time\|oversub\|flaky\|efficiency`, `--top`, `--json`) |
| `pacer profile inspect <pkg_key> [--history]` | Inspect memory fit, serial/parallel timing, peak active cores, phase averages, flags, and recent samples |
| `pacer profile suggest [--format nix\|diff\|json]` | Generate portable declarative `programs.pacer.rules` and flag stale manual rules |
| `pacer profile export` / `import` | Export or import scrubbed `pacer-profile-bundle/v2` fleet profile bundles |
| `pacer profile reset` | Clear profiles by `<pkg_key>`, `--stale-days <N>`, or `--all` |
| `pacer status [--json]` | Show active run lock, recent runs, permanent failure count, and profiled packages |
| `pacer doctor [--strict] [--json]` | Verify Nix, trust, cgroup v2 delegation, PSI, daemon CPU/I/O priority, build users, swap/ZFS, policy, and DB |

## Documentation

- [**Usage & Configuration Guide**](docs/usage.md) — NixOS module and policy reference, full CLI flag guide, failure logs, GC roots, Perfetto `pacer trace` workflow, profile reporting, fleet bundles, and `pacer doctor` tiers.
- [**Architecture & Design**](docs/architecture.md) — Architectural thesis, pipeline, three-axis separation, single-writer `SchedulerEngine` / `AdmissionController` / stateless `sizer`, cgroup v2 telemetry, Nix lifecycle safety, SQLite Schema v1 (`src/store/schema.sql`), and repository layout.
- [**Design Decisions & Algorithms**](docs/algorithms.md) — Scheduling problem formulation, design rationale, and exact mathematical specification of auto-budgets, timing/priority/batch allocation, memory conservation, ZFS ARC, pressure hysteresis, `quietGate`, and Theil-Sen profiling.

## Development

```sh
nix develop
cargo fmt -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
nix flake check -L
```

## Roadmap (v0.4.0)

1. **M1 — Interactive Responsiveness & Disk Safety**:
   - **Closed-loop CPU contention pacing**: Feed persisted `non_build_busy_cores` and `user_psi_cpu_some10` signals into hysteresis-damped concurrent core-pool trimming so builds yield smoothly during interactive desktop or service load spikes and recover once idle.
   - **Pre-admission disk & build-dir space guard**: Aggregate per-package write footprint from recorded `build_samples.io_write_bytes` and check live `statvfs` free space on `/nix/store` and Nix's build temp directory before admitting large builds to prevent late `ENOSPC` mid-link.
   - **Opt-in NixOS workstation isolation preset (`programs.pacer.isolation.enable`)**: Additive, default-off NixOS module option encapsulating the recommended `systemd.slices.nix`, `nix-build.slice`, `daemonCPUSchedPolicy`, and `daemonIOSchedClass` workstation configuration.
2. **M2 — Smarter Scheduling & Live Visibility**:
   - **Live-pool dynamic priority & slack-aware preemption**: Score ready compute priority against the live active core pool (not static `green_budget`), refresh `is_mem_heavy` and empirical mode transitions mid-run alongside timing, and incorporate critical-path slack into `Critical` victim selection so high-slack leaves shed before zero-slack bottlenecks.
   - **Phase-progress ETAs**: Use persisted `phase_durations_json` per `pkg_key` to refine `ActiveBuild::estimate_remaining_sec()` by active phase for sharper `WaitForCores` and duration-bounded backfill decisions without Schema v2 churn.
   - **Live defer-reason / contention visibility & log/watch UX**: Surface active `DeferReason` and CPU contention trims in the live terminal footer, plus `pacer logs` (direct failure-log lookup by run or package) and `pacer watch` (read-only attach to an active run).
3. **M3 — Offline Analysis, Planning & Fleet Workflows**:
   - **Offline analysis (`pacer run diff` & `pacer replay`)**: Diff makespan, core utilization, peak RAM/swap/PSI, and per-package regressions across recorded runs; replay recorded DAGs and telemetry offline against candidate budgets or policies without rebuilding.
   - **Closure ETA & cache-miss summary in `pacer plan`**: Estimate whole-closure build wall time and highlight why top heavy derivations missed binary caches.
   - **Profile rebuild & declarative fleet seeding**: Add `pacer profile rebuild` (re-aggregating `pkg_profiles` from retained `build_samples` after algorithm updates) and declarative seed-bundle bootstrap (`programs.pacer.seedProfiles` or flake/path sync).
4. **M4 — Packaging Polish**:
   - Build-time `bash`, `zsh`, and `fish` shell completions and man pages (`clap_complete` / `clap_mangen`) wired into `nix/package.nix` and GitHub Release tarballs.

## License

`nix-pacer` is licensed under the [MIT License](LICENSE).
