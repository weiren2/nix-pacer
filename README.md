# nix-pacer (`pacer`)

An adaptive, profiling local build orchestrator for NixOS.

Building NixOS configurations locally from source—for example with custom compiler flags, local overlays, CUDA/ROCm toolchains, or uncached upstream updates—puts static Nix concurrency settings in a bind. Conservative `max-jobs` and `cores` values leave hardware idle on standalone bottlenecks, while aggressive settings trigger kernel OOM kills, swap thrashing, and desktop freezes whenever heavy compiles or LTO links collide.

`pacer` replaces static guesses with a closed-loop scheduler that monitors your machine in real time, learns from every build, and sizes concurrency dynamically per derivation.

## Key Capabilities

- **Zero-tuning hardware adaptation**: Discovers effective CPU threads (`cpuset.cpus.effective`), RAM, swap topology (`disk`, `zram`, `hybrid`, `zswap`, or swapless), Linux PSI, build-user pools, and optional ZFS ARC at runtime—no per-host concurrency tuning required.
- **Elastic core allocation & desktop responsiveness**: Splits cores across ready builds via critical-path-weighted water-filling, saturates 100% of build threads when a job runs solo, drains siblings and waits for a quiet CPU on PGO builds, and releases unmaterialized RAM reserves once builds reach safe post-compile tail phases.
- **Cgroup v2 telemetry & ZFS ARC awareness**: Tracks per-derivation `nix-build@*` cgroup v2 memory, CPU, swap, PID, and OOM counters; isolates build I/O pressure via `nix-build.slice/io.pressure` so unrelated desktop or storage workloads never cause false stalls; and paces warm-ARC launches without static ARC caps.
- **Smart retries & saved failure logs**: Classifies build failures into five tiers—failing fast on deterministic compile/link/hash errors, halting safely on `ENOSPC`, and retrying OOM kills or flaky test suites solo with reduced cores—while saving failure log tails with structured headers under `~/.local/state/pacer/logs/` and printing a concise end-of-run summary.
- **Perfetto / Chrome Trace export**: Records 1-second system telemetry and ordered per-build phase timelines so `pacer trace` exports Perfetto-compatible timelines showing worker lanes, nested Nix phases, memory/ARC/swap/PSI counters, and pressure/OOM/retry markers.
- **Empirical profiling & fleet sharing**: Stores host-independent package profiles in local SQLite across routine version bumps, suggests portable declarative NixOS rules (`pacer profile suggest`), and exports/imports scrubbed JSON profile bundles (`pacer profile export` / `import`) to bootstrap new machines from an established build host.

## Installation

### 1. NixOS Module (Recommended)

Add `nix-pacer` to your flake inputs and enable `programs.pacer` on any NixOS host where you build locally:

```nix
{
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
    nix-pacer = {
      # Track the stable `main` branch, or pin a release tag / dev branch:
      #   "github:weiren2/nix-pacer/v0.2.0"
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
pacer 0.2.0 (a1b2c3d, nix)          # Pure Nix flake build
pacer 0.2.0 (a1b2c3d, release)      # Prebuilt GitHub Release binary
pacer 0.2.0-dev (a1b2c3d dev, cargo) # Local Cargo build from a Git checkout
```

## Quick Start

Always run `pacer` as your normal trusted user rather than under `sudo` so profiles and failure logs stay in `$XDG_STATE_HOME/pacer/` (`~/.local/state/pacer/`). Activation commands (`switch`, `test`, `boot`) invoke `sudo` only for the final system activation step.

```sh
# 1. Verify Nix trust, cgroup v2 telemetry, PSI, build users, and resolved budgets
pacer doctor

# 2. Preview the unbuilt DAG, scheduling modes, budgets, and critical-path order
pacer plan .#workstation

# 3. Build with live pacing and switch to the new system configuration
pacer switch .#workstation

# 4. Export the latest run's Perfetto / Chrome Trace timeline
pacer trace --latest -o run-trace.json

# 5. Inspect learned package memory, wall time, and parallelism profiles
pacer profile report --sort mem --top 25
```

## How It Works

### Runtime Core Allocation & Config Precedence

`pacer` launches each unbuilt derivation as an isolated `nix build --max-jobs 1 --cores <N>` worker (overriding static `max-jobs` and `cores` in `/etc/nix/nix.conf`), resolving budgets in strict order:

**Hardware auto-discovery** → **`programs.pacer.*` (`/etc/pacer/policy.json`)** → **CLI flags** (`--cores`, `--solo-cores`, `-j`).

- When multiple derivations are ready, `pacer` divides the active core pool across the ready queue weighted by dependency critical path (`fetch` downloads use 0 compute cores; `serial` and trivial local assembly derivations reserve 1 core immediately so they are never starved) and trims cores whenever live RAM headroom is tight.
- When only a single compute derivation can run—or when an `exclusive` build drains its siblings—`pacer` automatically expands to the full `solo` core budget.

### Pressure States (`solo`, `green`, `yellow`, `red`, `critical`)

| State | Meaning |
| --- | --- |
| **`solo`** | **100% of build threads** — awarded when a build runs alone (an `exclusive` job such as PGO, or a lone blocking derivation with no other ready compute work). |
| **`green`** | **Normal concurrent pool** — healthy RAM, swap, and PSI; keeps a bounded 1–4 thread reserve for your desktop, services, and kernel reclaim while running parallel builds. |
| **`yellow`** | **Throttled concurrent pool** ($\approx 57\%$ of `green`) — RAM headroom is tightening or swap/PSI is rising; paces new launches and prevents co-scheduling two memory-heavy builds. |
| **`red`** | **Launch freeze** — stops starting new builds while active builds finish and release memory. |
| **`critical`** | **Load shedding** — under sustained severe pressure (`15s`) with multiple compute builds active, cancels and re-queues the youngest non-exclusive victim to avert a kernel OOM kill. |

### Memory Heaviness vs. Solo Execution

Memory heaviness and solo scheduling are evaluated independently:

- **Heavy (`[heavy]`)** is computed dynamically against the **current host's RAM**: predicted peak RAM $\ge \max(\min(2\text{ GiB}, 0.25\,M), 0.125\,M)$ or historical OOM rate $\ge 15\%$. Two heavy builds can still overlap under `green` if both fit in live RAM, and automatically serialize under `yellow`.
- A build runs **solo** (zero sibling builds) in four situations:
  1. **`exclusive` mode**: auto-detected for PGO builds (drains siblings and waits for a quiet CPU via `quietGate`) or pinned via a manual rule (`quietHost = false` drains siblings without waiting for host background activity).
  2. **Retry isolation**: after an OOM kill, parallel `make` race, or flaky test failure, the retry runs solo with reduced cores and cannot be preempted.
  3. **Memory-driven solo**: a build too large to fit alongside active builds reserves the machine after siblings drain, using full available RAM (plus free off-RAM disk swap headroom if available).
  4. **Natural solo bottleneck**: when only one compute derivation is ready in the DAG, it receives the full `solo` budget automatically.

### Persistence, Logs & Fleet Bootstrap

All local state lives in **`$XDG_STATE_HOME/pacer/`** (default `~/.local/state/pacer/`):

- **`state.db`** (SQLite WAL, Schema v2): stores run history, fast-fail permanent failure markers, per-build cgroup/phase samples, 1-second run telemetry, and aggregated `pkg_profiles` keyed by version-independent `pkg_key` (for example `firefox-unwrapped`, `python3-torch+cuda`, `linux-cachyos-lto`).
- **`logs/`**: stores failure log tails (`run-<id>-<pkg>-<hash8>-a<attempt>.log`) with diagnostic headers; old failure logs (`> 30d` or beyond newest `100` files) and old telemetry (`> 30d` or beyond newest `20` runs) are pruned automatically on startup.
- **Fleet bootstrap**: export scrubbed profiles from an established host with `pacer profile export -o fleet.json` (`nixos-system-*` entries are excluded by default so local hostnames are never leaked) and seed a new host with `pacer profile import fleet.json` so your first build starts warm.

## Command Overview

| Command | Purpose |
| --- | --- |
| `pacer plan .#<host>` | Preview unbuilt derivations, modes, budgets (`--cores`, `--solo-cores`, `-j`, `--no-auto-profile`), and critical-path order |
| `pacer build .#<host>` | Build locally with adaptive pacing, live profiling, saved failure logs, and end-of-run summary |
| `pacer switch .#<host>` | Build and activate immediately (`test` and `boot` are also supported) |
| `pacer switch .#<host> --target-host user@host` | Build locally with pacing, then GC-root, `nix copy`, and activate on a remote host |
| `pacer trace [run_id \| --latest] [-o file.json]` | Export a Perfetto / Chrome Trace JSON timeline for a recorded run |
| `pacer profile report` | Rank learned profiles (`--sort mem\|time\|oversub\|flaky\|efficiency`, `--top`, `--json`) |
| `pacer profile inspect <pkg_key> [--history]` | Inspect memory fit, phase averages, flags, and recent samples for one package |
| `pacer profile suggest [--format nix\|diff\|json]` | Generate portable declarative `programs.pacer.rules` and flag stale manual rules |
| `pacer profile export` / `import` | Export or import scrubbed `pacer-profile-bundle/v1` fleet profile bundles |
| `pacer profile reset` | Clear profiles by `<pkg_key>`, `--stale-days <N>`, or `--all` |
| `pacer status [--json]` | Show active run lock, recent runs, permanent failure count, and profiled packages |
| `pacer doctor [--strict] [--json]` | Verify Nix, trust, cgroup v2 delegation, PSI, build users, swap/ZFS, policy, and DB |

## Documentation

- [**Usage & Configuration Guide**](docs/usage.md) — NixOS module and policy reference, full CLI flag guide, failure logs, Perfetto `pacer trace` workflow, fleet profile sharing, and `pacer doctor` tiers.
- [**Architecture & Design**](docs/architecture.md) — System pipeline, single-writer `SchedulerEngine` / `RunState`, cgroup v2 attribution and build-scoped I/O PSI, multi-user `nixbld` detection, SQLite Schema v2, and repository layout.
- [**Design Decisions & Algorithms**](docs/algorithms.md) — Mathematical specification of auto-budgets, water-filling core allocation, ZFS ARC effective RAM, tail-phase reserve release, pressure hysteresis, quiet-host gating, and Theil-Sen memory envelopes.

## Development

```sh
nix develop
cargo fmt -- --check
cargo clippy --all-targets -- -D warnings
cargo test --locked
nix flake check -L
```

## License

`nix-pacer` is licensed under the [MIT License](LICENSE).
