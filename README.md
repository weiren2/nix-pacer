# nix-pacer

An adaptive, profiling local build orchestrator for NixOS.

Building NixOS configurations locally from source—with custom compiler flags, local overlays, CUDA/ROCm toolchains, or uncached upstream updates—puts Nix's static `max-jobs` and `cores` settings in a bind. Conservative values leave hardware idle on lone bottlenecks and serial stages, while aggressive values fragment compile waves into starved core slivers, collide heavy LTO linkers into kernel OOM kills, or freeze interactive desktops.

## Core Method

`nix-pacer` moves concurrency orchestration above individual `nix build` invocations by combining three closed-loop mechanisms:

- **Closed-loop host & per-build sensing**: Discovers effective build threads (`cpuset`), online CPUs, RAM, swap topology (`disk`, `zram`, `hybrid`, `zswap`, or swapless), Linux PSI, ZFS ARC, daemon scheduling priority, non-build CPU load (`non_build_busy_cores`), `user.slice`/`system.slice` CPU PSI, and build-user UID pools at runtime, then continuously tracks per-derivation cgroup v2 memory, CPU, peak active cores, I/O, and build-scoped I/O PSI.
- **Empirical scaling & memory learning**: Models each version-independent `pkg_key`'s serial vs. parallel work, 2-second peak active cores, useful core ceiling, phase-progress durations, and calibrated upper-envelope memory-per-core curve across routine updates, sharing learned profiles safely across a fleet via bundles or declarative `seedProfiles`.
- **DAG-aware batch core sizing & admission control**: Ranks unbuilt derivations by critical path and exact downstream blocked work against the live core pool, fast-lanes zero-core downloads and sub-second wrappers, selects makespan-minimizing batch widths within host core floors, paces corroborated CPU contention orthogonally to memory/I/O pressure, and guards RAM, ZFS ARC, and pressure with hysteresis, slack-aware preemption, and tail-phase resource release.

## Key Capabilities

- **Zero-tuning hardware adaptation & NixOS priority preset**: Scales core pools, job caps, memory reserves, and `[heavy]` thresholds automatically from 4-thread VMs to 128-thread workstations—no per-host concurrency tuning required. Optional `programs.nix-pacer.daemonPriority.enable = true` configures `nix.slice` / `nix-build.slice` weights and batch/idle daemon CPU/I/O scheduling cleanly without altering build sandboxing, RAM caps, or CPU pinning.
- **Closed-loop CPU contention pacing & smart scheduling**: Subtracts spare non-build threads and corroborates with slice/host CPU PSI before trimming build cores (2.5s engage / 15s step-down recovery, floored at `min_par`); protects parallel compiles and cold-start choke points, saturates 100% of threads on solo or drained PGO builds, holds briefly for imminent core concentration, and releases cores and unmaterialized RAM on post-compile packaging phases.
- **Live diagnostics, `watch`, and closure planning**: Live ANSI/plain/JSON status exposes active `DeferReason`s, per-build core footprints (`eff`/`tail`/`fast`), CPU contention trims with `user PSI` plus isolated `sys PSI` (or host `cpu PSI` fallback), and phase-progress per-build ETAs (`~<dur> left`); `nix-pacer watch` attaches read-only to running builds; and `nix-pacer plan` predicts full closure ETA alongside root-cause cache-miss attribution (`--check-cache`).
- **Cgroup v2 telemetry, ZFS ARC & slack-aware preemption**: Tracks per-derivation working set, peak active cores, swap, PIDs, and I/O; isolates build I/O pressure from unrelated desktop storage activity; paces warm-ARC launches without static ARC caps; and sheds high-slack side branches before critical-path bottlenecks under sustained `CRITICAL` pressure.
- **5-tier failure classification, `logs`, & durable GC roots**: Fails fast on deterministic compile/link/hash errors, halts cleanly on `ENOSPC` (`aborted_disk_full`) or vanished `/nix/store` derivations (`aborted_store_path_missing`) without poisoning retry state, retries OOM kills or flaky tests solo with reduced cores, saves failure logs inspectable via `nix-pacer logs`, and pins active-run GC roots durably across SSH sessions.
- **Offline `replay`, `run diff`, Perfetto traces, & fleet bootstrap**: Compares builds with `nix-pacer run diff`; simulates alternative core/RAM/policy budgets offline with `nix-pacer replay`; exports `nix-pacer-trace/v1` Perfetto timelines; suggests portable NixOS rules (`nix-pacer profile suggest`); rebuilds/seeds profiles (`profile rebuild`, `profile seed`, `seedProfiles`); and ships Bash/Zsh/Fish completions and `nix-pacer(1)` man pages.

## Installation

### 1. NixOS Module (Recommended)

Add `nix-pacer` to your flake inputs and enable `programs.nix-pacer` on any NixOS host where you build locally:

```nix
{
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
    nix-pacer = {
      # Track the stable `main` branch, or pin a release tag / dev branch:
      #   "github:weiren2/nix-pacer/v0.4.0"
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
          programs.nix-pacer = {
            enable = true;
            # Optional: deprioritize nix-daemon CPU/I/O weights via nix.slice / nix-build.slice
            daemonPriority.enable = true;
          };
        }
      ];
    };
  };
}
```

Activate once with `sudo nixos-rebuild switch --flake .#workstation` to install `nix-pacer` (along with Bash/Zsh/Fish shell completions and `nix-pacer(1)` man pages) and generate `/etc/nix-pacer/policy.json`.

### 2. Run Directly via Flake

Try `nix-pacer` without installing it system-wide:

```sh
nix run github:weiren2/nix-pacer -- --version
nix run github:weiren2/nix-pacer -- doctor
nix run github:weiren2/nix-pacer -- plan .#workstation
```

### 3. Prebuilt Linux Releases

Tagged releases on [GitHub Releases](https://github.com/weiren2/nix-pacer/releases) publish prebuilt `x86_64-linux` and `aarch64-linux` archives (`nix-pacer-v<version>-<target>.tar.gz`) along with `SHA256SUMS.txt`. Each release tarball includes the `nix-pacer` binary, `LICENSE`, `README.md`, `completions/` (`nix-pacer.bash`, `_nix-pacer`, `nix-pacer.fish`), and `man/` (`nix-pacer.1` and subcommand man pages). NixOS users should install via the flake above; standalone release tarballs dynamically link glibc >= 2.39 and `libsqlite3`.

### Verify Installed Version

`nix-pacer --version` embeds the SemVer version, short Git revision, and build source (also exposed under `"version"` in `nix-pacer doctor --json` and `nix-pacer status --json`):

```text
nix-pacer 0.4.0 (a1b2c3d, nix)           # Pure Nix flake build
nix-pacer 0.4.0 (a1b2c3d, release)       # Prebuilt GitHub Release binary
nix-pacer 0.4.0-dev (a1b2c3d dev, cargo) # Local Cargo build from a Git checkout
```

## Quick Start

Always run `nix-pacer` as your normal trusted user rather than under `sudo` so profiles and failure logs stay in `$XDG_STATE_HOME/nix-pacer/` (`~/.local/state/nix-pacer/`). Activation commands (`switch`, `test`, `boot`) invoke `sudo` strictly for the final system activation step.

```sh
# 1. Verify Nix trust, cgroup v2 telemetry, PSI, daemon priority, build users, and budgets
nix-pacer doctor

# 2. Preview the unbuilt DAG, closure ETA, cache-miss attribution, modes, and core caps
nix-pacer plan .#workstation --check-cache

# 3. Build with live pacing and switch to the new system configuration
nix-pacer switch .#workstation

# 4. In another terminal, watch the active build read-only (or inspect saved failure logs)
nix-pacer watch --wait
nix-pacer logs --tail 80

# 5. Compare runs, replay budgets offline, or export a Perfetto / Chrome Trace timeline
nix-pacer run diff 41 --latest
nix-pacer replay --latest --cores 50% --mem-gib 32
nix-pacer trace --latest -o run-trace.json

# 6. Inspect, seed, or rank learned package memory, timing, and core scaling profiles
nix-pacer profile report --sort mem --top 25
nix-pacer profile seed --dry-run
```

## How It Works

`nix-pacer` launches each unbuilt derivation as an isolated `nix build --max-jobs 1 --cores <N>` worker (overriding static `max-jobs` and `cores` in `/etc/nix/nix.conf`), resolving budgets in strict order:

**Hardware auto-discovery** → **`programs.nix-pacer.*` (`/etc/nix-pacer/policy.json`)** → **CLI flags** (`--cores`, `--solo-cores`, `-j`).

- **Single-writer control loop**: Parses unbuilt `.drv` files once, prioritizes prerequisites by critical path and downstream compute work against the live pool budget, and separates stateful safety gates (`AdmissionController`) from pure stateless batch sizing (`sizer::plan_ready_batch`) ([Architecture §4](docs/architecture.md#4-scheduler-engine-admissioncontroller--stateless-sizer)).
- **Fast lanes & tail-phase release**: Runs downloads (`fetch`) and sub-second wrappers (`[lightweight]`) on a zero-core fast lane, and releases excess cores and unmaterialized RAM forecasts once compiles enter post-install packaging/stripping phases ([Algorithms §3](docs/algorithms.md#3-build-timing-model-critical-path-priority--batch-core-allocation), [§4](docs/algorithms.md#4-memory-conservation-zfs-arc-tail-phase-release--admission-control)).
- **Independent memory heaviness vs. solo execution**: `[heavy]` is computed dynamically against the *current host's RAM* (never hardcoded into rules), while solo execution (`exclusive` PGO, isolated retries, memory-driven giants, and lone/concentrated bottlenecks) is governed independently so heavy builds can still overlap under `green` when RAM permits ([Algorithms §1](docs/algorithms.md#1-key-design-decisions), [§3](docs/algorithms.md#3-build-timing-model-critical-path-priority--batch-core-allocation), [§4](docs/algorithms.md#4-memory-conservation-zfs-arc-tail-phase-release--admission-control)).
- **Continuous learning & mid-run adaptation**: With `use-cgroups = true`, learns timing, 2-second peak active cores, useful core ceilings, phase-progress durations, and calibrated per-core memory curves from every build and refreshes unstarted DAG stages mid-run (`refresh_pkg_policy`); hosts without cgroups still get full static `.drv` classification, fast-lane dispatch, batch sizing, and wall-time learning ([Algorithms §7](docs/algorithms.md#7-static-classification-buildkind-empirical-timing--memory-regression)).

### Pressure States (`solo`, `green`, `yellow`, `red`, `critical`)

| State | Meaning |
| --- | --- |
| **`solo`** | **100% of build threads** — awarded when a build runs alone (an `exclusive` job such as PGO, a lone blocking derivation, or idle-host solo concentration), bounded by its useful core ceiling and RAM. |
| **`green`** | **Normal concurrent pool** — healthy RAM, swap, and PSI; keeps a bounded ~6.25% (1–4 thread) concurrent reserve (e.g., `30/32` threads on a 32-thread host) for kernel/daemon overhead, mild overshoot, and desktop/service headroom while running parallel batches. |
| **`yellow`** | **Throttled concurrent pool** ($\approx 50\%$ of host threads, capped by `green`) — RAM headroom is tightening or swap/PSI is rising; paces new compute launches and prevents co-scheduling two memory-heavy builds while keeping fast-lane fetches and lightweight wrappers unpaced. |
| **`red`** | **Launch freeze** — stops starting new builds while active builds finish and release memory. |
| **`critical`** | **Load shedding** — under sustained severe pressure (`15s`) with multiple compute builds active, cancels and re-queues the lowest-makespan-cost (slack-aware) non-exclusive compute victim to avert a kernel OOM kill. |

Orthogonally to memory/I/O pressure bands, **`CpuContentionController`** ([Algorithms §8](docs/algorithms.md#8-closed-loop-cpu-contention-pacing)) monitors `non_build_busy_cores` (minus spare non-build threads) corroborated by slice/host CPU PSI and direct `user.slice` CPU PSI, trimming the active core budget after `2.5s` of contention (floored at `min_par`) and stepping back smoothly every `15s` once calm.

### Persistence, Logs & Fleet Bootstrap

All local state lives under **`$XDG_STATE_HOME/nix-pacer/`** (default `~/.local/state/nix-pacer/`):

- **`state.db`** (SQLite WAL, Schema v1): stores runs, fast-fail markers, per-build samples, 1 Hz telemetry, and `pkg_profiles` keyed by version-independent `pkg_key`. Incompatible older dev schemas fail cleanly with a backup hint; carry profiles across resets via `nix-pacer profile export` / `import` ([Architecture §8](docs/architecture.md#8-sqlite-persistence-schema-v1-state-layout--fleet-bundles)).
- **`live.json`**: atomically updated `LiveStateFile` snapshot published during active runs for `nix-pacer watch` and unlinked cleanly on exit ([Usage §3](docs/usage.md#live-monitoring-nix-pacer-watch)).
- **`runs/run-<id>-dag.json`**: per-run DAG and derivation metadata sidecars enabling exact-fidelity `nix-pacer replay` and `cached`/`pruned` metrics in `nix-pacer run diff`, auto-pruned alongside `run_telemetry` (`> 30d` or beyond newest `20` runs).
- **`logs/`**: saves structured failure log tails (`run-<id>-<pkg>-<hash8>-a<attempt>.log`), inspected with `nix-pacer logs` and auto-pruned on startup (`> 30d` or beyond newest `100` files) ([Usage §4](docs/usage.md#4-end-of-run-summaries--saved-failure-logs)).
- **`gcroots/`**: holds durable indirect GC roots across `.drv` closures, prefetched substitutes, realized intermediates, and activation, with automatic dead-PID sweeping on startup ([Usage §4](docs/usage.md#active-run-gc-roots--retention)).
- **`seeded.json`**: tracks SHA-256 content hashes of profile bundles already seeded via `programs.nix-pacer.seedProfiles` or `nix-pacer profile seed` for idempotent bootstrap.
- **Fleet bootstrap**: export host-scrubbed `nix-pacer-profile-bundle/v1` JSON (`nixos-system-*` excluded by default) and import it via `nix-pacer profile import`, `nix-pacer profile seed`, or declarative `programs.nix-pacer.seedProfiles` so Run 1 starts warm ([Usage §6](docs/usage.md#6-working-with-learned-profiles-nix-pacer-profile)).

## Command Overview

| Command | Purpose |
| --- | --- |
| `nix-pacer plan .#<host> [--check-cache]` | Preview unbuilt derivations, closure ETA, cache-miss root-cause attribution (plus optional `--check-cache` substituter probing), build kinds, modes, badges, core caps, and budgets |
| `nix-pacer build .#<host>` | Build locally with adaptive pacing, live contention/defer/ETA visibility, saved failure logs, and end-of-run summary |
| `nix-pacer switch .#<host>` | Build and activate immediately (`test` and `boot` are also supported) |
| `nix-pacer switch .#<host> --target-host user@host` | Build locally with pacing, then GC-root, `nix copy`, and activate on a remote host |
| `nix-pacer watch [--wait] [--interval-ms <MS>] [--ui <MODE>]` | Attach read-only to an active build run via `live.json` (`--wait` blocks until a run starts) |
| `nix-pacer logs [TARGET] [--run <ID> \| --latest \| --all] [--tail <N>]` | Inspect saved failure logs filtered by package, derivation, or run ID |
| `nix-pacer run diff <RUN_A> [RUN_B \| --latest] [--top <N>] [--json]` | Compare makespan, concurrency, peak RAM/swap, PSI, and top package regressions/improvements between two runs |
| `nix-pacer replay [RUN_ID \| --latest] [--cores <SPEC>] [--mem-gib <GIB>]` | Replay a recorded run offline through the discrete-event simulator under alternative core, job, RAM, or policy budgets |
| `nix-pacer trace [run_id \| --latest] [-o file.json]` | Export a Perfetto / Chrome Trace JSON timeline for a recorded run |
| `nix-pacer profile report` | Rank learned profiles (`--sort mem\|time\|oversub\|flaky\|efficiency`, `--top`, `--json`) |
| `nix-pacer profile inspect <pkg_key> [--history]` | Inspect memory fit, serial/parallel timing, peak active cores, phase averages, flags, and recent samples |
| `nix-pacer profile suggest [--format nix\|diff\|json]` | Generate portable declarative `programs.nix-pacer.rules` and flag stale manual rules |
| `nix-pacer profile export` / `import` | Export or import scrubbed `nix-pacer-profile-bundle/v1` fleet profile bundles |
| `nix-pacer profile rebuild [<pkg_key>]` | Recompute `pkg_profiles` atomically from recorded `build_samples` in SQLite |
| `nix-pacer profile seed [PATHS...] [--dry-run]` | Idempotently seed profiles from explicit bundle paths or `programs.nix-pacer.seedProfiles` |
| `nix-pacer profile reset` | Clear profiles by `<pkg_key>`, `--stale-days <N>`, or `--all` |
| `nix-pacer status [--json]` | Show active run lock, recent runs, permanent failure count, and profiled packages |
| `nix-pacer doctor [--strict] [--json]` | Verify Nix, trust, cgroup v2 delegation, PSI, daemon CPU/I/O priority, build users, swap/ZFS, policy, and DB |

## Documentation

- [**Usage & Configuration Guide**](docs/usage.md) — NixOS module (`daemonPriority`, `seedProfiles`, `rules`) and policy reference, closure ETA & cache-miss planning, `watch` / `logs` / `run diff` / `replay` / `trace`, profile reporting & seeding, `doctor` tiers, and shell completions / `nix-pacer(1)` man pages.
- [**Architecture & Design**](docs/architecture.md) — Architectural thesis, pipeline, three-axis separation, single-writer `SchedulerEngine` / `AdmissionController` / stateless `sizer`, cgroup v2 & CPU contention telemetry, Nix lifecycle safety, SQLite Schema v1 & state directory layout (`live.json`, `runs/`, `seeded.json`), `build.rs` assets, and repository layout.
- [**Design Decisions & Algorithms**](docs/algorithms.md) — Scheduling problem formulation, design rationale, and exact mathematical specification of auto-budgets, live-pool critical-path priority, phase-progress ETAs, batch core allocation, memory conservation, ZFS ARC, pressure hysteresis, slack-aware preemption, `quietGate`, Theil-Sen profiling, mid-run policy refresh, and closed-loop CPU contention pacing.

## Development

```sh
nix develop
cargo fmt -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
nix flake check -L
```

## License

`nix-pacer` is licensed under the [MIT License](LICENSE).
