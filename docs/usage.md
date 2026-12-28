# Usage & Configuration Guide

This guide covers setting up `pacer` on NixOS, customizing scheduling rules when needed, and running day-to-day rebuilds and profile maintenance.

---

## Prerequisites

`pacer` works on any NixOS host where your user can drive local Nix builds. For full per-build memory and CPU profiling, your host should have:

- **Nix >= 2.36** with `experimental-features = nix-command flakes cgroups` and `use-cgroups = true`.
- **Trusted user access**: your user (or `@wheel`) listed in `nix.settings.trusted-users` so `pacer` can pass per-worker `--cores` and `--max-jobs` overrides.
- **Linux cgroup v2 & PSI**: enabled by default on modern NixOS kernels, with systemd accounting enabled on `nix-daemon.service`.
- **Optional dedicated slice**: placing `nix-daemon.service` in a dedicated `nix-build.slice` with lower `CPUWeight`/`IOWeight` keeps your desktop responsive during heavy builds, though `pacer` works fine without it.

Run `pacer doctor` after installation to check all of these automatically.

---

## NixOS Module Configuration

With `programs.pacer.enable = true;`, `pacer` installs the CLI and writes `/etc/pacer/policy.json`. All resource budgets default to `null`, meaning `pacer` discovers your hardware and scales automatically at runtime.

```nix
programs.pacer = {
  enable = true;

  # Automatically apply high-confidence learned profiles (default: true).
  autoApplyProfiles = true;

  # Optional budget overrides. Leave unset to auto-scale from host hardware.
  # Core limits accept either a positive integer or a percentage string ("<pct>%").
  # budgets = {
  #   cores = "85%";
  #   soloCores = "100%";
  #   yellowCoreBudget = "50%";
  #   maxConcurrentJobs = 8;
  # };

  # Optional quiet-host threshold for exclusive builds with quietHost = true.
  # quietGate = {
  #   maxCpuBusyRatio = 0.15;
  #   maxCpuPsiSome10 = 5.0;
  #   maxWaitSeconds = 180;
  # };

  # Default retry budget for OOM kills and flaky test failures (default: 2).
  retry.defaultMaxRetries = 2;

  # Optional declarative overrides evaluated top-to-bottom (first match wins).
  rules = [
    { match.pkgKey = "firefox-unwrapped"; mode = "exclusive"; quietHost = true; }
    { match.pkgKey = "python3-torch+cuda"; maxCores = "50%"; }
    { match.regex = "^(librewolf|thunderbird)-unwrapped$"; mode = "exclusive"; }
  ];
};
```

### Understanding Scheduling Modes

Every derivation is assigned one behavioral mode—automatically via heuristics and learned history, or explicitly via `programs.pacer.rules`:

| Mode | Behavior | Typical Examples |
| --- | --- | --- |
| `fetch` | Fast-laned with zero compute cores (bounded by fetch concurrency and available build UIDs). | Fixed-output downloads, source tarballs |
| `serial` | Runs on 1 core and is reserved alongside parallel peers so single-threaded packages are not starved. | Small scripts, serial configure/build packages |
| `parallel` | Default elastic mode. Shares the concurrent core budget with other ready builds, or expands to the full solo budget when running alone. | Compilers, browsers, kernels, Rust/C++ packages |
| `flaky` | Caps concurrency and falls back to solo retries if a test suite or build race fails intermittently. | Packages with timing-sensitive check phases |
| `exclusive` | Drains all other active builds first, runs alone on the full solo core budget, and optionally waits for a quiet host. | Profile-Guided Optimization (PGO) builds like Firefox |

### Writing Rules (`programs.pacer.rules`)

Rules are evaluated in declaration order; the first matching rule wins.

- **Selectors** (specify exactly one per rule):
  - `match.pkgKey`: Exact normalized package key (for example `"firefox-unwrapped"` or `"python3-torch+cuda"`). Prefer this for precision—it is what `pacer profile suggest` emits.
  - `match.pname`: Exact derivation `pname`.
  - `match.regex`: Regular expression matched against the derivation `pname`/`name`.
- **Fields** (specify at least one per rule):
  - `mode`: Override the scheduling mode (`fetch`, `serial`, `parallel`, `flaky`, `exclusive`).
  - `quietHost`: Only valid when `mode = "exclusive"` (or auto-detected PGO). Defaults to `true` for exclusive builds so PGO runs on a quiet machine; set `false` if you only want to drain sibling Nix builds without waiting for other host activity to settle.
  - `minCores` / `maxCores`: Core floor and ceiling, given as an integer (e.g. `4`) or a host-relative percentage (e.g. `"50%"`). Percentage values stay portable across machines of different sizes.
  - `maxRetries`: Override the maximum retry count for retryable failures.

Invalid combinations (such as `quietHost = true` on a non-`exclusive` rule, or `minCores > maxCores`) are caught immediately during NixOS evaluation and validated again when `pacer` starts.

---

## Day-to-Day Workflow

Always run `pacer` as your normal user rather than under `sudo`. That keeps your profile database in `$XDG_STATE_HOME/pacer/state.db` (`~/.local/state/pacer/state.db`) and ensures Nix and SSH use your user configuration. When running `switch`, `test`, or `boot`, `pacer` invokes `sudo` only for the final system activation step.

### Building and Activating

```sh
# Inspect what will build and how pacer plans to schedule it
pacer plan .#my-host

# Build and switch the local machine
pacer switch .#my-host

# Build and activate temporarily without updating boot entries
pacer test .#my-host

# Build and register for next boot (useful for kernel updates)
pacer boot .#my-host

# Build without activating
pacer build .#my-host
```

Shorthand flake references like `.#my-host` automatically resolve to `.#nixosConfigurations.my-host.config.system.build.toplevel`. You can also pass a full flake attribute or a `/nix/store/*.drv` path.

### Remote Deployment

To pace a heavy build on a fast machine and deploy the resulting closure to a smaller host:

```sh
pacer switch .#remote-host --target-host user@remote-host
```

`pacer` holds a temporary GC root on the built system closure, copies it with `nix copy`, and activates it over interactive `ssh -t`.

### Per-Run Overrides & Nix Flag Passthrough

You can temporarily override budgets from the command line without editing NixOS config—for example, to leave headroom while gaming or streaming:

```sh
pacer build .#my-host --cores 50% --solo-cores 75% -j 4
```

Other useful flags:

- `--retry-failed`: Ignore cached permanent failure markers from an earlier run and attempt those derivations again.
- `--no-auto-profile`: Disable empirical profile auto-tuning for this run.
- `--ui auto|ansi|plain|json`: Choose the terminal output renderer (the default `ansi` mode uses an inline footer that preserves terminal scrollback).
- `-- <nix-args>...`: Forward extra Nix flags such as `--impure`, `--show-trace`, `--override-input`, or `--option substituters ...`. Flags that conflict with `pacer`'s own scheduling (`-j`, `--max-jobs`, `--cores`, `--builders`, `-k`, `--keep-going`, `--log-format`, `--out-link`, `--quiet`) are rejected up front so overrides never silently fight the scheduler.

### Interrupts & Status

- **First `Ctrl-C`**: Graceful stop. Active builds are terminated cleanly, already-finished builds remain in the Nix store, and collected samples are saved.
- **Second `Ctrl-C`**: Immediate force stop (`SIGKILL`) of active build process groups or activation commands.
- **`pacer status`**: Displays whether a build lock is currently active, recent run outcomes, permanently failed derivations, and total profiled packages.

---

## Working with Learned Profiles

As you rebuild, `pacer` learns each package's memory footprint, parallelism scaling, and reliability automatically.

```sh
# Rank the heaviest packages by peak memory (also supports --sort wall, oom, flaky)
pacer profile report --sort mem --top 25

# Inspect phase timings, memory scaling, and run history for a single package
pacer profile inspect firefox-unwrapped --history

# Generate declarative Nix rules for high-confidence findings and detect stale rules
pacer profile suggest --format nix

# Clear stale or outdated profiles
pacer profile reset <pkg_key>
pacer profile reset --stale-days 180
```

Because `autoApplyProfiles` is enabled by default, you do not need to copy every suggestion into NixOS config. Use `pacer profile suggest --format nix` when you want to pin an important rule declaratively across all your machines.

---

## Health Checks (`pacer doctor`)

`pacer doctor` groups checks into three tiers so you can distinguish blockers from optional host features:

- **Required** *(causes non-zero exit)*: Nix store trust status, policy parsing and host-thread validation, and write access to the SQLite state database.
- **Recommended** *(warns by default; causes non-zero exit with `pacer doctor --strict`)*: Nix >= 2.36, active `use-cgroups` with the `cgroups` experimental feature enabled, `nix-daemon` cgroup delegation and systemd accounting (cleanly passes even when `nix-daemon` is idle and socket-activated), Linux memory/IO PSI readability, and available build user UIDs.
- **Optional** *(informational only; never fails)*: Dedicated `nix-build.slice`, ZFS ARC telemetry (only shown on ZFS hosts), swap/zram/zswap topology, CPU PSI, and effective `cpuset` thread bounds.
