# nix-pacer (`pacer`)

An adaptive, profiling local build orchestrator for NixOS.

Building NixOS configurations locally from source—for example with custom compiler flags, local overlays, CUDA/ROCm toolchains, or uncached upstream updates—puts static Nix concurrency settings in a bind. Conservative `max-jobs` and `cores` values leave hardware idle on standalone bottlenecks, while aggressive settings trigger kernel OOM kills, swap thrashing, and desktop freezes whenever heavy compiles or LTO links collide.

`pacer` replaces static guesses with a closed-loop scheduler that monitors your machine in real time, learns how each package scales and consumes memory, and sizes concurrency dynamically per derivation.

## Key Capabilities

- **Zero-tuning hardware adaptation**: Discovers effective CPU threads, RAM, swap topology (`disk`, `zram`, `hybrid`, `zswap`, or swapless), Linux PSI, daemon scheduling priority, build-user pools, and optional ZFS ARC at runtime—no per-host concurrency tuning required.
- **Prerequisite-first batch core allocation**: Ranks ready builds by critical-path depth and downstream blocked work, then chooses batch widths and per-build core counts to minimize total build time while protecting heavy compiles and cold-start choke points with host-scaled core floors.
- **Fast lane, solo saturation & tail-phase release**: Runs downloads and sub-second wrapper or config derivations on a zero-core fast lane so tiny steps never fragment compile waves, saturates 100% of threads on solo or drained PGO builds, and releases cores and unmaterialized RAM once builds enter post-compile packaging phases.
- **Cgroup v2 telemetry & ZFS ARC awareness**: Tracks per-derivation memory, CPU, peak active cores, swap, PIDs, and OOMs; isolates build I/O pressure from unrelated desktop storage activity; records host/slice CPU contention; and paces warm-ARC launches without static ARC caps.
- **Smart retries & saved failure logs**: Classifies failures across five tiers—failing fast on deterministic compile/link/hash errors, halting safely on `ENOSPC` or vanished `/nix/store` derivations without poisoning retry state, and retrying OOM kills or flaky tests solo with reduced cores—while saving failure log tails under `~/.local/state/pacer/logs/` with a concise run summary.
- **Perfetto / Chrome Trace export**: Records 1-second host telemetry and ordered Nix phase timelines so `pacer trace` exports Perfetto-compatible timelines with worker lanes, nested phases, peak active cores, memory/ARC/swap/PSI/CPU-contention counters, and failure/OOM markers.
- **Empirical timing, scaling & memory profiling**: Learns each package's serial overhead, parallel scaling ceiling, and per-core memory curve across routine version bumps; suggests portable NixOS rules (`pacer profile suggest`); and exports/imports scrubbed fleet profile bundles (`pacer profile export` / `import`).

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

### Runtime Core Allocation & Config Precedence

`pacer` launches each unbuilt derivation as an isolated `nix build --max-jobs 1 --cores <N>` worker (overriding static `max-jobs` and `cores` in `/etc/nix/nix.conf`), resolving budgets in strict order:

**Hardware auto-discovery** → **`programs.pacer.*` (`/etc/pacer/policy.json`)** → **CLI flags** (`--cores`, `--solo-cores`, `-j`).

- **Fast lane for downloads and lightweight derivations**: Fixed-output downloads (`fetch`) and sub-second scripts, configs, and wrappers (`[lightweight]`) run on a zero-core fast lane up to their concurrency caps, keeping tiny packaging steps moving immediately without fragmenting core budgets for concurrent compiles.
- **Prerequisite-first batch core sizing**: Ranks ready compute derivations by critical-path chain depth and total downstream blocked work, models each package's serial vs. parallel scaling and useful core ceiling, and chooses batch widths and per-build core counts that minimize estimated remaining build time while protecting parallel compiles and cold-start choke points with host-scaled core floors.
- **Smart core waiting & tail-phase release**: Holds cores briefly on an active host when concentrating cores saves substantial wall time (backfilling short jobs that fit the wait), and releases cores and unmaterialized RAM reserves once a build finishes compiling and enters post-compile packaging or stripping phases.
- **Solo saturation & concentration**: Expands up to the full `solo` thread budget (bounded by the package's useful core ceiling and live RAM) when only one compute derivation is ready, when an `exclusive` build drains siblings, or when running the leading build solo on an idle host finishes meaningfully faster than splitting cores with minor siblings.
- **Continuous learning**: With `use-cgroups = true`, learns per-package serial/parallel timing, peak active cores, useful core ceilings, and calibrated memory-per-core curves from every build (applying newly learned profiles immediately to later derivations in the same run); hosts without cgroups still get full static `.drv` classification, fast-lane dispatch, batch core sizing, and wall-time learning.

### Pressure States (`solo`, `green`, `yellow`, `red`, `critical`)

| State | Meaning |
| --- | --- |
| **`solo`** | **100% of build threads** — awarded when a build runs alone (an `exclusive` job such as PGO, a lone blocking derivation, or idle-host solo concentration), bounded by its useful core ceiling and RAM. |
| **`green`** | **Normal concurrent pool** — healthy RAM, swap, and PSI; keeps a bounded ~6.25% (1–4 thread) concurrent reserve (e.g., `30/32` threads on a 32-thread host) for kernel/daemon overhead, mild overshoot, and desktop/service headroom while running parallel batches. |
| **`yellow`** | **Throttled concurrent pool** ($\approx 50\%$ of host threads, capped by `green`) — RAM headroom is tightening or swap/PSI is rising; paces new compute launches and prevents co-scheduling two memory-heavy builds while keeping fast-lane fetches and lightweight wrappers unpaced. |
| **`red`** | **Launch freeze** — stops starting new builds while active builds finish and release memory. |
| **`critical`** | **Load shedding** — under sustained severe pressure (`15s`) with multiple compute builds active, cancels and re-queues the youngest non-exclusive compute victim to avert a kernel OOM kill. |

### Memory Heaviness vs. Solo Execution

Memory heaviness and solo scheduling are evaluated independently:

- **Heavy (`[heavy]`)** is computed dynamically against the **current host's RAM**: predicted peak RAM $\ge \max(\min(2\text{ GiB}, 0.25\,M), 0.125\,M)$ or historical OOM rate $\ge 15\%$. Two heavy builds can still overlap under `green` if both fit in live RAM, and automatically serialize under `yellow`.
- A build runs **solo** (zero sibling builds) in four situations:
  1. **`exclusive` mode**: auto-detected for PGO builds (drains siblings and waits for a quiet CPU via `quietGate`) or pinned via a manual rule (`quietHost = false` drains siblings without waiting for host background activity).
  2. **Retry isolation**: after an OOM kill, parallel `make` race, or flaky test failure, the retry runs solo with reduced cores and cannot be preempted.
  3. **Memory-driven solo**: a build too large to fit alongside active builds reserves the machine after siblings drain (draining enough RAM for its minimum parallel core count), using full available RAM plus free off-RAM disk swap headroom if available.
  4. **Natural solo bottleneck & solo concentration**: when only one compute derivation is ready in the DAG, or when concentrating all solo cores onto the leading compute build on an idle host finishes meaningfully faster than splitting cores alongside minor siblings.

### Persistence, Logs & Fleet Bootstrap

All local state lives in **`$XDG_STATE_HOME/pacer/`** (default `~/.local/state/pacer/`):

- **`state.db`** (SQLite WAL, Schema v1 from embedded `src/store/schema.sql`): stores run history, fast-fail permanent failure markers, per-build cgroup/phase/peak-core samples, 1-second run telemetry (including host/slice CPU PSI and non-build busy cores), and aggregated `pkg_profiles` keyed by version-independent `pkg_key` (for example `firefox-unwrapped`, `python3-torch+cuda`, `linux-cachyos-lto`). Fresh databases initialize automatically; incompatible older early-dev database schemas fail cleanly with an actionable hint to back up or remove `state.db` (`mv state.db state.db.bak`). To carry learned profiles across a schema reset, run `pacer profile export -o backup.json` with your previous binary before upgrading and `pacer profile import backup.json` afterward.
- **`logs/`**: stores failure log tails (`run-<id>-<pkg>-<hash8>-a<attempt>.log`) with diagnostic headers; old failure logs (`> 30d` or beyond newest `100` files) and old telemetry (`> 30d` or beyond newest `20` runs) are pruned automatically on startup.
- **`gcroots/`**: holds durable indirect Nix GC root symlinks (`gcroot-<pid>-<seq>`) colocated with `state.db` and `run.lock`—pinning the evaluated top-level `.drv` closure (protecting all unbuilt transitive `.drv`s and `inputSrcs`), prefetched binary substitutes, realized intermediate outputs, and the final closure through activation so concurrent `nix-collect-garbage` or SSH logout cannot reap inputs or outputs mid-run. Symlinks are cleaned up on exit, and dead-PID leftovers are swept automatically at startup.
- **Fleet bootstrap**: export scrubbed profiles from an established host with `pacer profile export -o fleet.json` (`nixos-system-*` entries are excluded by default so local hostnames are never leaked) and seed a new host with `pacer profile import fleet.json` so your first build starts warm.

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

- [**Usage & Configuration Guide**](docs/usage.md) — NixOS module and policy reference, full CLI flag guide, failure logs, Perfetto `pacer trace` workflow and counter tracks, profile reporting, fleet profile import/export options, and `pacer doctor` tiers.
- [**Architecture & Design**](docs/architecture.md) — System pipeline, single-writer `SchedulerEngine` / `RunState`, `AdmissionController` vs. `sizer` separation, cgroup v2 attribution, build-scoped I/O PSI, CPU contention telemetry, multi-user `nixbld` detection, SQLite Schema v1 (`src/store/schema.sql`), and repository layout.
- [**Design Decisions & Algorithms**](docs/algorithms.md) — Mathematical specification of auto-budgets, two-parameter build timing, DAG downstream work bounds, static `BuildKind` classification, stateless batch core allocation, solo concentration, active-host wait-for-cores, lightweight fast lane, ZFS ARC effective RAM, sticky safe tail-phase release, pressure hysteresis, quiet-host gating, and Theil-Sen memory envelopes.

## Development

```sh
nix develop
cargo fmt -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
nix flake check -L
```

## Roadmap (v0.4.0)

1. **Closed-loop CPU contention pacing**: Use the `non_build_busy_cores` and `user.slice` CPU PSI signals already captured in telemetry to gently trim concurrent compute core budgets during interactive desktop or service load spikes, restoring smoothly when the host returns to idle.
2. **Pre-admission disk & tmpfs space guard**: Check live free space (`statvfs`) on `/nix/store` and the build temporary directory against learned per-package `io_write_bytes` before admitting heavy builds to prevent late `ENOSPC` failures mid-link.
3. **Slack-aware preemption, unified live priority & phase-aware models**: Factor critical-path slack into critical-pressure preemption, compute live priority dynamically against the active core pool and remaining build times, and model per-phase memory peaks and phase-progress ETAs for tighter headroom conservation and sharper backfill decisions.
4. **Offline trace replay, run diffing & live inspection**: Add `pacer replay` for offline scheduling simulation against recorded runs, `pacer run diff` to compare makespan, core utilization, peak RAM, and per-package regressions across runs, `pacer logs` for direct failure-log lookup, and `pacer watch` alongside live defer-reason and contention indicators in the terminal footer.
5. **Closure ETA, cache-miss summary & profile management**: Estimate whole-closure build time and highlight why top heavy derivations missed binary caches in `pacer plan`, plus add `pacer profile rebuild` and remote/flake seed profile sync for multi-host fleets.
6. **Packaging polish & opt-in NixOS isolation**: Generate build-time `bash`/`zsh`/`fish` shell completions and man pages in `nix/package.nix`, and add an opt-in NixOS daemon isolation preset (`programs.pacer.isolation.enable`) for one-line interactive workstation tuning.

## License

`nix-pacer` is licensed under the [MIT License](LICENSE).
