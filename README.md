# pacer

An adaptive, profiling local build orchestrator for NixOS.

Building NixOS configurations locally from source (for example, with custom CPU flags or local overlays) puts static Nix concurrency settings in a bind: conservative `max-jobs` and `cores` leave hardware idle on large standalone packages, while aggressive settings trigger OOM kills, swap thrashing, and desktop freezes when heavy builds collide.

`pacer` replaces static guesses with a live scheduler that watches your machine and learns from every build.

## Why pacer?

- **Adapts to your hardware automatically**: Reads live CPU, memory, swap, Linux pressure (PSI), and optional ZFS ARC signals at runtime—no per-host concurrency tuning required.
- **Maximizes throughput without starving your desktop**: Gives standalone or exclusive builds (such as Profile-Guided Optimization builds like Firefox) full CPU when running alone, and splits cores dynamically across concurrent builds when multiple packages are ready.
- **Retries smartly, fails fast on real bugs**: Retries OOM kills and flaky test suites with lower concurrency, stops immediately on deterministic compile errors, and halts safely if disk space runs out.
- **Learns over time**: Records per-package memory, parallelism, and failure patterns in a local SQLite database so subsequent rebuilds make better scheduling decisions automatically.

## Quick Start

### 1. Enable the NixOS module

Add `nix-pacer` to your flake and enable `programs.pacer` on any NixOS host where you build locally:

```nix
{
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
    nix-pacer = {
      url = "github:<your-org>/nix-pacer";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { nixpkgs, nix-pacer, ... }: {
    nixosConfigurations.my-host = nixpkgs.lib.nixosSystem {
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

Activate once with `sudo nixos-rebuild switch --flake .#my-host` to install `pacer` and generate `/etc/pacer/policy.json`.

### 2. Verify host setup and run your first rebuild

Run `pacer` as your normal trusted user (not under `sudo`—activation elevates automatically when needed):

```sh
pacer doctor              # Check Nix trust, cgroup v2 telemetry, PSI, and policy
pacer plan .#my-host      # Preview the build DAG, scheduling modes, and budgets
pacer switch .#my-host    # Build with live pacing and switch to the new system
```

## How It Works

### Runtime core allocation & config precedence

Core counts are decided dynamically at runtime—you do not need to tune per-host numbers in your NixOS flake. `pacer` launches every derivation as an isolated `nix build --max-jobs 1 --cores <N>` worker (overriding static `max-jobs` and `cores` in `/etc/nix/nix.conf`), following a simple precedence order:

**Hardware auto-discovery** → **`programs.pacer.*` (`/etc/pacer/policy.json`)** → **CLI flags** (`--cores`, `--solo-cores`, `-j`).

Because Nix fixes `--cores` when a build starts, `pacer` picks `N` at launch time for each derivation:
- When multiple builds are ready, it divides the active core pool across them weighted by dependency critical path (`fetch` downloads use 0 compute cores; `serial` builds reserve 1 core immediately so they aren't starved) and trims cores if live RAM headroom is tight.
- When only one compute build can run, it expands straight to the full solo budget.

### Budgets & pressure states (`solo`, `green`, `yellow`, `red`, `critical`)

| State | What it means |
| --- | --- |
| **`solo`** | **100% of build threads** — awarded when a build runs alone (an `exclusive` job like PGO, or a single blocking derivation with nothing else ready). |
| **`green`** | **Normal concurrent pool** — healthy memory and pressure; leaves a small thread reserve for your desktop, services, and kernel reclaim while running parallel builds. |
| **`yellow`** | **Throttled concurrent pool** (~57% of `green`) — RAM headroom is shrinking or swap/PSI is rising; slows new launches and prevents co-scheduling two heavy builds. |
| **`red`** | **Launch freeze** — stops starting new builds until running ones finish and free memory. |
| **`critical`** | **Load shedding** — under sustained severe pressure with multiple builds active, cancels and re-queues the youngest non-exclusive build to avoid a kernel OOM kill. |

### "Heavy" vs. "light", and when a build runs solo

Heaviness and solo execution are decided separately:

- **Heavy (`[heavy]`)** is evaluated dynamically relative to the **current machine's RAM** (predicted peak RAM ≥ 12.5% of host RAM, or a historical OOM rate ≥ 15%)—never frozen as a static class. Two heavy builds can still run concurrently under `green` if both fit in live RAM, and take turns under `yellow`.
- A build runs **solo** (zero sibling builds) in four situations:
  1. **`exclusive` mode**: auto-detected for PGO builds (drains siblings and waits for a quiet CPU by default) or pinned via a manual rule (`quietHost = false` drains siblings without waiting for other host activity).
  2. **Retry isolation**: after an OOM kill, parallel make race, or flaky test failure, the retry runs solo (blocking new siblings and preemption) with reduced cores.
  3. **Memory-driven solo**: a build too large to fit alongside active builds reserves the machine once siblings drain, using full available RAM (plus free disk swap headroom if needed).
  4. **Natural solo bottleneck**: when nothing else in the DAG is ready to build, `pacer` automatically gives the lone build the full `solo` core budget.

### Profiling & persistence (first run vs. later runs)

Build profiles are persisted locally per host in **`~/.local/state/pacer/state.db`** (`$XDG_STATE_HOME/pacer/state.db`), which is why `pacer` should be run as your normal user.

- **Initial run (cold start)**: With no prior data, `pacer` estimates starting memory and wall time from `.drv` metadata (fixed-output downloads, PGO, `big-parallel`, CUDA/ROCm). While each build runs, it samples per-build Linux cgroup v2 memory/CPU/swap stats and Nix log phases, persisting results immediately as each derivation finishes.
- **Later runs (warm start)**: Packages are matched across version updates by normalized `pkg_key` (e.g. `firefox-unwrapped`, `python3-torch+cuda`). Subsequent runs automatically use measured peak RAM (and calibrated per-core memory curves once built at multiple core counts), real critical-path wall times, and safe mode refinements (such as auto-detecting `serial`, `flaky`, `exclusive`, and OOM core caps).

## Common Commands

| Command | Purpose |
| --- | --- |
| `pacer plan .#<host>` | Preview unbuilt derivations, budgets, and scheduling order without building |
| `pacer build .#<host>` | Build locally with adaptive pacing and empirical profiling |
| `pacer switch .#<host>` | Build and activate immediately (`test` and `boot` are also supported) |
| `pacer switch .#<host> --target-host user@host` | Build locally with pacing, then copy and activate on a remote host |
| `pacer profile report` | View learned memory, wall-time, and parallelism profiles across packages |
| `pacer profile suggest --format nix` | Generate declarative `programs.pacer.rules` from build history |
| `pacer status` | Show active build lock, recent runs, and cached permanent failures |
| `pacer doctor [--strict]` | Verify Nix, cgroup v2, pressure metrics, policy, and profile database |

## Documentation

- [**Usage & Configuration Guide**](docs/usage.md) — NixOS module options, scheduling rules, CLI overrides, Nix argument passthrough, profiling workflow, and `pacer doctor` tiers.
- [**Architecture & Design**](docs/architecture.md) — System pipeline, the three-axis scheduling model, Nix worker isolation, retry behavior, and SQLite schema migrations.
- [**Design Decisions & Algorithms**](docs/algorithms.md) — Scaling formulas, water-filling core allocation, swap-topology memory conservation, fast quiet-host gating, and upper-envelope memory regression.

## Development

```sh
nix develop
cargo fmt -- --check
cargo clippy --all-targets -- -D warnings
cargo test
nix flake check
```
