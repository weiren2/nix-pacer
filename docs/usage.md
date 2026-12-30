# Usage & Configuration Guide

This guide covers setting up `nix-pacer` on NixOS, configuring policies and scheduling rules, running day-to-day builds and activations, inspecting failure logs and Perfetto traces, reading learned timing/memory profiles, sharing profiles across a fleet, and diagnosing host capabilities with `nix-pacer doctor`.

For scheduler internals, cgroup v2 telemetry, and SQLite Schema v1 persistence, see [Architecture & Design](architecture.md). For scheduling rationale and the exact mathematical specification, see [Design Decisions & Algorithms](algorithms.md).

---

## 1. Prerequisites

`nix-pacer` runs on any NixOS host where your normal user can drive local Nix builds. For full per-derivation memory, CPU, peak active core, and I/O attribution, your host should have:

- **Nix >= 2.36** with `experimental-features = nix-command flakes cgroups` and `use-cgroups = true`.
- **Trusted user access**: your user (or `@wheel`) listed in `nix.settings.trusted-users` so `nix-daemon` honors per-worker `--cores`, `--max-jobs 1`, and `--option builders ""` flags.
- **Linux cgroup v2 & PSI**: mounted at `/sys/fs/cgroup` with `/proc/pressure/memory` and `/proc/pressure/io` readable, plus systemd delegation and accounting on `nix-daemon.service`.
- **Optional dedicated `nix-build.slice` & daemon deprioritization**: placing `nix-daemon.service` inside a dedicated slice with lower CPU/I/O weight and batch/idle scheduling lets interactive desktop tasks preempt builds immediately while giving `nix-pacer` isolated `nix-build.slice/io.pressure` and `system.slice/cpu.pressure` telemetry. `nix-pacer` still works cleanly without a dedicated slice.

```nix
# Recommended NixOS isolation for responsive interactive workstations:
# Place CPUWeight/IOWeight on top-level `nix.slice` (the cgroup v2 sibling of `user.slice`)
# while running `nix-daemon.service` inside `nix-build.slice` (`nix.slice/nix-build.slice`).
systemd.slices.nix.sliceConfig = {
  CPUWeight = 20;
  IOWeight = 20;
};
systemd.services.nix-daemon.serviceConfig.Slice = "nix-build.slice";
nix.daemonCPUSchedPolicy = "batch";
nix.daemonIOSchedClass = "idle";
```

> **Tip (`use-cgroups = true` vs. `log_only` hosts):** Enabling `nix.settings.use-cgroups = true` unlocks per-build RAM, CPU, peak active core, and useful-core-ceiling learning across concurrent builds. Hosts running without cgroups (`log_only`) still get full static `.drv` `BuildKind` classification, zero-core fast-lane dispatch for lightweight wrappers, host-scaled minimum parallel core protection, batch core sizing, and core-normalized wall-time learning.

Run `nix-pacer doctor` after installation to check all prerequisites (including `daemon_priority`) automatically.

---

## 2. Configuration

### NixOS Module (`programs.nix-pacer`)

Add `github:weiren2/nix-pacer` to your flake (tracking `main`, a release tag like `github:weiren2/nix-pacer/v0.3.0`, or `dev`) and import `nix-pacer.nixosModules.default`. Enabling `programs.nix-pacer.enable = true;` installs the `nix-pacer` package and writes `/etc/nix-pacer/policy.json`.

All budget fields default to `null`, letting `nix-pacer` discover host hardware and auto-scale at runtime (for example, `30/32` concurrent `green` cores, `32/32` `solo` cores, `16/32` `yellow` cores, and `min_par = 7` on a 32-thread workstation):

```nix
programs.nix-pacer = {
  enable = true;

  # Automatically apply high-confidence learned profiles (default: true).
  autoApplyProfiles = true;

  # Optional budget overrides. Leave unset to auto-scale from host hardware.
  # Core specs accept a positive integer (1..65535) or a percentage string ("<pct>%" in (0%, 100%]).
  # budgets = {
  #   cores = "85%";
  #   soloCores = "100%";
  #   yellowCoreBudget = "50%";
  #   maxConcurrentJobs = 8;
  # };

  # Optional quiet-host thresholds for `exclusive` builds with `quietHost = true`.
  # Note: `maxCpuBusyRatio` and `maxLoadAvg1m` are mutually exclusive.
  # quietGate = {
  #   maxCpuBusyRatio = 0.15;   # 5s rolling /proc/stat CPU busy ratio in (0, 1]
  #   maxCpuPsiSome10 = 5.0;    # /proc/pressure/cpu some.avg10 in (0, 100]
  #   # maxLoadAvg1m = 4.0;     # Optional 1-minute loadavg override
  #   maxWaitSeconds = 180;
  # };

  # Default retry budget for retryable failure classes (default: 2).
  retry.defaultMaxRetries = 2;

  # Ordered declarative overrides evaluated top-to-bottom (first match wins).
  rules = [
    { match.pkgKey = "firefox-unwrapped"; mode = "exclusive"; quietHost = true; }
    { match.pkgKey = "python3-torch+cuda"; maxCores = "50%"; }
    { match.pname = "chromium"; mode = "exclusive"; quietHost = false; }
    { match.regex = "^(librewolf|thunderbird)-unwrapped$"; mode = "exclusive"; }
  ];
};
```

### Standalone Policy JSON (`--policy`)

If you run `nix-pacer` without the NixOS module (or want to test an alternate policy), pass `--policy /path/to/policy.json`. By default, `nix-pacer` loads `/etc/nix-pacer/policy.json` if present and falls back to hardware auto defaults when missing. Unknown JSON fields are rejected to catch typos early.

```json
{
  "autoApplyProfiles": true,
  "budgets": {
    "cores": "85%",
    "soloCores": "100%",
    "yellowCoreBudget": "50%",
    "maxConcurrentJobs": 8
  },
  "quietGate": {
    "maxCpuBusyRatio": 0.15,
    "maxCpuPsiSome10": 5.0,
    "maxWaitSeconds": 180
  },
  "retry": {
    "defaultMaxRetries": 2
  },
  "rules": [
    {
      "match": { "pkgKey": "firefox-unwrapped" },
      "mode": "exclusive",
      "quietHost": true
    },
    {
      "match": { "pkgKey": "python3-torch+cuda" },
      "maxCores": "50%"
    }
  ]
}
```

### Understanding Scheduling Modes & Fast Lanes

**Why behavioral modes instead of size classes?** Notice that `programs.nix-pacer.rules` has no `small` or `heavy` mode: whether a package is memory-heavy depends on the current machine's RAM and is computed live from learned profiles rather than baked into rules. Behavioral modes capture only *how* a derivation executes across any host, keeping your declarative rules portable across laptops, desktops, and build servers.

Every derivation is assigned one behavioral mode—resolved in strict precedence **`Manual` > `Empirical` > `Heuristic` > `Default`**—alongside a static `BuildKind` (`fetch`, `lightweight`, `single-core`, `low-parallel`, `standard`, `parallel-tooling`, `big-parallel`, `cuda`, `rocm`, `exclusive-pgo`):

| Mode | Behavior | Typical Examples |
| --- | --- | --- |
| `fetch` | Fast-laned with 0 compute core footprint (bounded by `fetch_cap` and build UIDs). | Fixed-output downloads, source tarballs |
| `serial` | Runs on 1 core and can backfill immediately into free cores while larger parallel builds wait for their core floor. | Single-threaded configure/build tools, pure-Python wheel unpackers, `enableParallelBuilding = false` |
| `parallel` | Default elastic mode. Prioritizes critical-path prerequisites, sizes concurrent batches automatically within host core floors and learned `max_useful_cores`, expands to `solo` when running alone, and fast-lanes sub-second `[lightweight]` wrappers at 0 cores (see [Design Decisions & Algorithms](algorithms.md#3-build-timing-model-critical-path-priority--batch-core-allocation)). | Compilers, browsers, kernels, C++/Rust/CMake/Meson/Cargo packages, wrapper derivations |
| `flaky` | Caps concurrency to `safe_retry_cap(T)` (`clamp(floor(T/4), 2, 8)`) and isolates retries solo with lower concurrency. | Packages with timing-sensitive check phases |
| `exclusive` | Drains active sibling builds first, runs alone up to the full `solo` budget, and optionally waits for a quiet CPU (`quietHost = true`). | Profile-Guided Optimization (PGO) builds such as Firefox |

### Writing Rules (`programs.nix-pacer.rules`)

Rules are evaluated in declaration order; the first matching rule wins.

- **Selectors** *(specify exactly one per rule)*:
  - `match.pkgKey`: Exact normalized package key (e.g. `"firefox-unwrapped"`, `"python3-torch+cuda"`, `"linux-cachyos-lto"`). Recommended—this is what `nix-pacer profile suggest` generates.
  - `match.pname`: Exact derivation `pname`.
  - `match.regex`: Rust regular expression tested against `pname`, the version-stripped derivation name, and full `name`.
- **Effect fields** *(specify at least one per rule)*:
  - `mode`: Override behavioral mode (`fetch`, `serial`, `parallel`, `flaky`, `exclusive`).
  - `quietHost`: Boolean; setting `quietHost = true` requires `mode = "exclusive"`. Defaults to `true` for PGO builds; set `false` to drain sibling Nix builds without waiting for background host CPU activity to settle.
  - `minCores` / `maxCores`: Core floor and ceiling as a positive integer (e.g. `4`) or a host-relative percentage string (e.g. `"50%"`). Percentage values stay portable across workstations, laptops, and build servers of different core counts.
  - `maxRetries`: Override the retry cap for retryable failure classes (`0..=255`).

Invalid configurations—such as `quietHost = true` on a non-`exclusive` rule, `minCores > maxCores`, `yellowCoreBudget > cores`, or setting both `quietGate.maxCpuBusyRatio` and `quietGate.maxLoadAvg1m`—are caught at NixOS evaluation time and re-validated at `nix-pacer` startup against live host threads.

---

## 3. Day-to-Day Commands

Always run `nix-pacer` as your normal user (never `sudo nix-pacer ...`). This keeps your profile database and failure logs under `$XDG_STATE_HOME/nix-pacer/` (`~/.local/state/nix-pacer/`) and preserves user Nix/SSH settings. Local `switch`, `test`, and `boot` invoke `sudo` strictly for the final activation step.

### Target Resolution

`build`, `switch`, `test`, `boot`, and `plan` all accept:

- **Host shorthand**: `.#workstation` automatically resolves to `.#nixosConfigurations.workstation.config.system.build.toplevel`.
- **Full flake output attribute**: `.#packages.x86_64-linux.my-pkg`, `.#checks.x86_64-linux.default`, `.#nixosConfigurations.build-host.config.system.build.toplevel`, etc.
- **Direct derivation path**: `/nix/store/<hash>-<name>.drv` (useful for building or reproducing a single derivation without re-evaluating a flake).

### Planning (`nix-pacer plan`)

Inspect what will be fetched or built locally—including host budgets (`green`, `solo`, `min_par`, `max_jobs`), each derivation's `KIND` (`BuildKind`), resolved mode, `[lightweight]`/`[heavy]`/`[cuda]`/`[rocm]`/`[quiet]` badges, effective `MAX_C` core cap (or manual `min..max` range), `EST_WALL`, and `CRIT_PATH`—without running any builds:

```sh
nix-pacer plan .#workstation

# Preview how temporary budget overrides affect the plan
nix-pacer plan .#workstation --cores 50% --solo-cores 75% -j 4

# Preview scheduling without learned profiles, or include cached failures
nix-pacer plan .#workstation --no-auto-profile --retry-failed

# Machine-readable JSON output
nix-pacer plan .#workstation --ui json
```

`nix-pacer plan` flags:

| Flag | Description |
| --- | --- |
| `--cores <SPEC>` | Override concurrent `green` core budget (integer or `"<pct>%"`). |
| `--solo-cores <SPEC>` | Override `solo`/`exclusive` core budget (integer or `"<pct>%"`). |
| `-j`, `--max-jobs <N>` | Override maximum concurrent Nix build jobs. |
| `--no-auto-profile` | Disable automatic application of empirical mode and core-ceiling profiles for this plan. |
| `--retry-failed` | Ignore cached permanent failure markers from prior runs. |
| `--ui <auto\|ansi\|plain\|json>` | Output renderer (`auto` default; `json` prints structured plan JSON including `build_kind`, `is_lightweight`, `max_useful_cores`, `effective_max_cores`, `serial_sec`, `parallel_work_sec`, `est_wall_sec`, and `cp_sec`). |
| `--policy <PATH>` | Alternate policy JSON path (default `/etc/nix-pacer/policy.json` if present). |
| `--state-db <PATH>` | Alternate SQLite database path (default `$XDG_STATE_HOME/nix-pacer/state.db`). |
| `-- <NIX_ARGS>...` | Forward extra Nix flags to evaluation and dry-run planning. |

### Building & Activating (`build`, `switch`, `test`, `boot`)

```sh
# Build locally without activating
nix-pacer build .#workstation

# Build and activate immediately (updates system profile + boot menu)
nix-pacer switch .#workstation

# Build and activate temporarily without updating boot entries
nix-pacer test .#workstation

# Build and register for next boot (ideal for kernel updates)
nix-pacer boot .#workstation
```

All four commands support the same build flags as `nix-pacer plan` (`--cores`, `--solo-cores`, `-j`/`--max-jobs`, `--retry-failed`, `--no-auto-profile`, `--ui`, `--policy`, `--state-db`, and `-- <NIX_ARGS>...`).

**Per-run throttling example** (leave headroom while gaming, presenting, or streaming):

```sh
nix-pacer switch .#workstation --cores 50% --solo-cores 75% -j 4
```

Note that if you set `--cores` without setting `--solo-cores`, the solo budget is automatically capped to `--cores` so a lone build never silently exceeds your interactive throttle.

### Remote Deployment (`--target-host`)

`switch`, `test`, and `boot` accept `--target-host user@host` to pace a heavy build on a fast local machine and deploy the finished closure to a smaller remote host:

```sh
nix-pacer switch .#build-host --target-host deploy@build-host
```

`nix-pacer` keeps an indirect GC root pinned on the realized top-level closure, transfers it with `nix copy --to ssh-ng://deploy@build-host`, and activates it over an interactive `ssh -t` session before releasing the temporary GC root.

### Nix Flag Passthrough (`-- <NIX_ARGS>...`)

Pass extra Nix flags after `--`, such as `--impure`, `--show-trace`, `--override-input nixpkgs ...`, `--offline`, or `--option substituters ...`. `nix-pacer` routes eval-only, build-only, and shared flags to the appropriate Nix invocations automatically.

Flags and `--option` keys controlled by `nix-pacer`'s scheduler are rejected up front so they can never silently fight pacing or break log/cgroup parsing:

- Concurrency & builders: `-j`, `--max-jobs`, `--build-max-jobs`, `--cores`, `--build-cores`, `--builders`, `--extra-builders`
- Continuation & dry-run: `-k`, `--keep-going`, `--no-keep-going`, `--build-keep-going`, `--no-build-keep-going`, `--dry-run`
- Output & logging: `--log-format`, `--quiet`, `--no-build-output`, `--no-print-build-logs`, `--out-link`, `--no-link`
- Supervision & cgroups: `--use-cgroups`, `--no-use-cgroups`, `--timeout`, `--build-timeout`, `--max-silent-time`, `--build-max-silent-time`

### Signals & Cancellation

- **First `Ctrl-C` (`SIGINT`) / `SIGTERM`**: Graceful stop. `nix-pacer` stops dispatching new builds, sends `SIGTERM` to active worker process groups (escalating to `SIGKILL` after the grace period), preserves all already-realized store paths and collected telemetry, and skips activation.
- **Second `Ctrl-C`**: Immediate force stop (`SIGKILL`) of active build process groups or activation commands. (If local activation is already running under setuid `sudo` and denies `SIGTERM`/`SIGKILL` with `EPERM`, `nix-pacer` prints a clear notice on stderr instead of hanging silently.)

---

## 4. End-of-Run Summaries & Saved Failure Logs

### End-of-Run Summary

Every `build`, `switch`, `test`, and `boot` invocation (except `--ui json`, which keeps stdout pure JSON and prints failure details on stderr) concludes with a compact summary on stderr:

```text
nix-pacer: run #42 finished [partial_failed] in 14m22s
  builds  : realized=18 cached=64 failed=1 pruned=2 retried=1 preempted=0
  slowest :
    1. onnxruntime+cuda             11m04s  (30c, peak 48.2 GiB)
    2. eigen                         2m55s  (15c, peak 11.8 GiB)
  heaviest:
    1. onnxruntime+cuda           48.2 GiB  (30c, 11m04s)
    2. eigen                      11.8 GiB  (15c, 2m55s)
  FAILED my-broken-pkg [class=deterministic_compile, phase=buildPhase, exit=2]
    drv : /nix/store/aaaa...-my-broken-pkg-1.0.drv
    err : ld.lld: error: undefined symbol: foo_init
    log : /home/alice/.local/state/nix-pacer/logs/run-42-my-broken-pkg-aaaaaaaa-a1.log
  PRUNED 2 dependent derivation(s) blocked by failed upstream builds.
  trace   : nix-pacer trace 42
```

### Saved Failure Logs

Whenever a build attempt fails (whether permanently or before a retry), `nix-pacer` writes a self-contained failure log to **`$XDG_STATE_HOME/nix-pacer/logs/`** (default `~/.local/state/nix-pacer/logs/`, or `<dir-of-state-db>/logs/` when `--state-db` is set):

- **Filename format**: `run-<run_id>-<sanitized_pkg_key>-<drv_hash8>-a<attempt>.log`
- **Contents**: structured metadata header (`drv`, `pkg_key`, `attempt`, `cores`, `phase`, `exit_code`, `failure_class`, `oom_source`, `timestamp`) followed by up to 256 KiB of the build's buffered log tail.
- **Best-effort write**: if disk space is exhausted (`ENOSPC`) or the directory cannot be written, `nix-pacer` continues cleanly and falls back to printing `nix log <drv>`.
- **Failure-log retention**: startup maintenance automatically removes `.log` files older than **30 days** or beyond the newest **100** files.

### Active-Run GC Roots & Retention

- **Durable active-run GC roots (`$XDG_STATE_HOME/nix-pacer/gcroots/`)**: During `build`, `switch`, `test`, and `boot`, `nix-pacer` holds indirect GC root symlinks (`gcroot-<pid>-<seq>`) under `<state_dir>/gcroots/` covering the evaluated top-level `.drv` (protecting all unbuilt transitive `.drv`s and `inputSrcs`), prefetched binary substitutes, realized intermediate build outputs, and the final closure through activation. Storing roots alongside `state.db` instead of `$XDG_RUNTIME_DIR` keeps detached builds protected even if an SSH session logs out without linger, and all active roots are unlinked cleanly when `nix-pacer` exits.
- **Vanished-derivation recovery (`aborted_store_path_missing`)**: If a derivation still vanishes mid-run (for example due to manual store modification), `nix-pacer` classifies the failure as `store_path_missing`, halts scheduling with run outcome `aborted_store_path_missing` (cancelling in-flight siblings cleanly without pointless retries), and records `interrupted` in `drv_state` rather than `failed_permanent` so re-running `nix-pacer` recovers cleanly without `--retry-failed`.
- **SQLite & stale-root startup retention**: Each new build run automatically prunes:
  - Stale dead-PID GC-root symlinks (`gcroot-<pid>-*`) left behind by crashed processes in `<state_dir>/gcroots/` (as well as legacy `$XDG_RUNTIME_DIR/nix-pacer`).
  - Per-run time-series rows (`run_telemetry`) for runs older than **30 days** or beyond the newest **20** runs.
  - Raw `build_samples` older than **180 days** while always preserving at least the newest **24** samples per `pkg_key`.

---

## 5. Timeline Tracing (`nix-pacer trace`)

During every run, `nix-pacer` records sub-second build timestamps (`started_ms`, `finished_ms`), ordered Nix phase timelines, peak active cores, I/O totals, and 1-second host telemetry snapshots into SQLite. `nix-pacer trace` exports any recorded run as a Perfetto / Chrome Trace Event JSON file (`nix-pacer-trace/v1`):

```sh
# Export the most recent run to a file
nix-pacer trace --latest -o run-trace.json

# Export a specific run ID (from the end-of-run summary or `nix-pacer status`)
nix-pacer trace 42 -o run-42.json

# Omit both run_id and --latest to default to the latest run; omit -o to write to stdout
nix-pacer trace | jq '.metadata'
```

`nix-pacer trace` flags:

| Flag | Description |
| --- | --- |
| `[RUN_ID]` | Specific integer run ID to export (mutually exclusive with `--latest`; defaults to latest run when omitted). |
| `--latest` | Explicitly select the most recent recorded run. |
| `-o`, `--output <PATH>` | Write JSON to a file instead of stdout (parent directories are created automatically). |
| `--state-db <PATH>` | Alternate SQLite database path. |

### Opening Traces in Perfetto or Chrome

1. Open [ui.perfetto.dev](https://ui.perfetto.dev) (runs 100% locally in your browser; trace files are never uploaded) or navigate to `chrome://tracing` in a Chromium browser.
2. Drag and drop `run-trace.json` onto the page (or click **Open trace file**).

Each trace contains:

- **Builds process (`Worker 1..N` lanes)**: non-overlapping duration spans color-coded by outcome (`succeeded`, `failed`, `oom`, `preempted`); clicking any span reveals `drv`, `cores`, `mode`, `mode_source`, `attribution_source` (`cgroup_v2`, `proc_solo`, or `log_only`), `peak_active_cores` (when observed), `peak_ram_mib`, `peak_swap_bytes`, `io_read_bytes` and `io_write_bytes` (when recorded), `retry_count`, `failure_class`, `failed_phase`, `oom_source`, and `log_path`.
- **Nested Nix phase slices**: ordered spans (`unpackPhase`, `configurePhase`, `buildPhase`, `checkPhase`, `installPhase`, `fixupPhase`, ...) nested directly inside each build bar.
- **System Telemetry counter tracks**: `Active Jobs`, `Cores` (`cores_used` vs. `core_budget`), `Memory (MiB)` (`mem_avail_mib`, `effective_ram_mib`, `admit_budget_mib`), `ZFS ARC (MiB)` (`arc_size_mib`, `arc_reclaim_mib`, on ZFS hosts), `Swap (MiB)` (`disk_swap_used_mib`, `zram_used_mib`), `PSI (%)` (`psi_mem_some10`, `psi_mem_full10`, and `psi_io_full10` — preferring cgroup-scoped `build_io_psi` when available, falling back to global `/proc/pressure/io`), `CPU Busy (%)` (`cpu_busy_pct`), `CPU PSI (%)` (`psi_cpu_some10`, `user_psi_cpu_some10`, and `system_psi_cpu_some10` when a dedicated build slice is active), and `Non-Build Busy Cores` (`non_build_busy_cores`). Optional tracks and series appear only when sampled with finite values on the host, and runs without periodic telemetry samples still export build spans cleanly.
- **Event markers**: instant markers for `Pressure` band transitions, `Retry #N`, `OOM`, `Preempted`, and `Failed` events.

---

## 6. Working with Learned Profiles (`nix-pacer profile`)

As you build, `nix-pacer` continuously updates `pkg_profiles` in `state.db`. Because `autoApplyProfiles = true` by default, learned peak memory, calibrated per-core memory curves, serial/parallel build timing, empirical `max_useful_cores`, and safe mode refinements apply automatically on subsequent builds.

### Reporting & Inspecting

```sh
# Rank packages (supported --sort values: mem, time, oversub, flaky, efficiency)
nix-pacer profile report --sort mem --top 25
nix-pacer profile report --sort time --top 20
nix-pacer profile report --sort efficiency --json

# Inspect full memory model, timing & parallelism, phase breakdown, flags, and recent samples
nix-pacer profile inspect firefox-unwrapped --history
nix-pacer profile inspect python3-torch+cuda
```

`nix-pacer profile report` displays plain, readable columns:

| Column | Meaning |
| --- | --- |
| `PKG_KEY` | Normalized, version-independent package key. |
| `MODE(SRC)` | Effective scheduling mode and source (`man`, `emp`, `heu`, `def`). |
| `N` | Number of profile-eligible samples (non-preempted, excluding environmental aborts `disk_full` and `store_path_missing`) in the rolling window (up to 12). |
| `EST_WALL` | Predicted wall-clock duration at the package's reference tested core count. |
| `SERIAL` | Learned non-parallel serial time ($`t_{\mathrm{serial}}`$). |
| `PAR_WORK` | Learned total parallel CPU work ($`w_{\mathrm{par}}`$). |
| `PEAK_C` | Observed 75th-percentile 2-second peak active core usage. |
| `MAX_C` | Learned useful core ceiling (`max_useful_cores`, or `-` when uncapped). |
| `P95_COMMIT` | P90 ($N < 5$) / P95 ($N \ge 5$) peak working-set commit. |
| `BASE+PER_CORE` | Calibrated upper-envelope Theil-Sen memory fit (`-` until observed across core counts). |
| `OVERSUB` | Max `peak_pids / assigned_cores` ratio (`!` indicates an oversubscriber). |
| `FLAKY%` / `OOM%` | Episode flaky-retry and OOM kill rates across the rolling window. |

`nix-pacer profile inspect <pkg_key> --history` expands this view with `Serial time`, `Parallel work`, `Est wall`, `Peak active`, `Max useful cores`, `60%-eff cores`, average phase durations, detected flags, and a per-sample history table (`VERSION`, `MODE`, `CORES`, `PEAK_C`, `WALL`, `PEAK_MEM`, `SWAP`, `PIDS`, `SOURCE`, `STATUS`). `SOURCE` shows `attribution_source` (`cgroup_v2`, `proc_solo`, or `log_only`), and failed rows display their uppercase failure class (for example `DISK_FULL`, `STORE_PATH_MISSING`, or `DETERMINISTIC_COMPILE`) instead of a generic `FAIL`—including environmental aborts, which remain visible in `--history` even though they are excluded from profile aggregation.

### Generating Declarative Rules (`profile suggest`)

Generate declarative `programs.nix-pacer.rules` snippets for high-confidence findings and detect stale manual rules whose pinned mode diverges from empirical behavior:

```sh
# NixOS module snippet (default)
nix-pacer profile suggest --format nix --min-confidence 0.5

# Unified diff view or JSON
nix-pacer profile suggest --format diff
nix-pacer profile suggest --format json
```

- For packages with a chronic OOM rate ($\ge 15\%$), `nix-pacer profile suggest` emits **host-portable percentage caps** (`"25%"` to `"50%"`) annotated with the OOM host's RAM and core count in comments so suggestions remain safe when copied into a shared multi-host NixOS repository.
- For high-confidence non-oversubscribing packages with an empirical useful core ceiling strictly below their tested core count, `nix-pacer profile suggest` emits a portable absolute `maxCores` cap matching `max_useful_cores`.

### Sharing Profiles Across a Fleet (`profile export` & `profile import`)

When bringing up a new workstation or build server, you can seed its profile database from an established machine of the same architecture so heavy builds start warm on day one.

```sh
# On an established host: export all profiles (or filter with repeatable --pkg globs)
nix-pacer profile export -o fleet-profiles.json
nix-pacer profile export --pkg "python3-*" --pkg "*+cuda" --pkg "firefox-*" -o gpu-profiles.json

# On the new host: preview first with --dry-run (modifies nothing)
nix-pacer profile import fleet-profiles.json --dry-run

# Import with default `merge` strategy (or pipe via stdin using `-`)
nix-pacer profile import fleet-profiles.json
cat fleet-profiles.json | nix-pacer profile import - --strategy merge
```

**What gets exported (`nix-pacer-profile-bundle/v1`)**:
- Aggregated `profiles` plus up to the latest `12` profile-eligible `samples` per `pkg_key` (non-preempted and excluding environmental aborts `disk_full` and `store_path_missing`, including `peak_active_cores`).
- **Host-scrubbed by design**: `sample_id`, `run_id`, and `log_path` are stripped, and `nixos-system-*` profiles are excluded by default when no `--pkg` globs are provided so local machine hostnames are never leaked accidentally (opt in explicitly with `--pkg "nixos-system-*"` if ever needed).
- Including rolling-window samples ensures that subsequent local builds **preserve and merge** with imported history rather than overwriting an imported profile with a single new sample, and lets `profile import` recompute profiles atomically on the target host.

**Import options**:

| Flag | Default | Behavior |
| --- | --- | --- |
| `--strategy merge` | *(default)* | Deduplicates samples by `(pkg_key, drv_path, finished_at, assigned_cores, exit_code)`, inserts unseen samples, and recomputes affected profiles atomically. Safe to re-run idempotently. |
| `--strategy prefer-local` | — | Imports only packages not yet present locally; leaves any locally profiled `pkg_key` untouched. |
| `--strategy replace` | — | Replaces local samples and profile for each `pkg_key` present in the bundle (leaves unrelated local packages untouched). |
| `--allow-cross-arch` | `false` | Required when importing a bundle whose `arch`/`os` (e.g. `x86_64/linux`) differs from the current host (e.g. `aarch64/linux`). |
| `--dry-run` | `false` | Validates schema and architecture and prints exact package/sample counts without modifying SQLite. |

### Resetting Profiles (`profile reset`)

Clear outdated or experimental profiles (specify exactly one selector):

```sh
nix-pacer profile reset python3-torch+cuda
nix-pacer profile reset --stale-days 180
nix-pacer profile reset --all
```

---

## 7. Status, Version & Health Diagnostics

### `nix-pacer status` & `nix-pacer --version`

```sh
nix-pacer --version          # Version, embedded Git revision, and build source
nix-pacer status             # Active run lock (PID/flake ref), recent runs, permanent fails, profile count
nix-pacer status --json      # Same data plus `version` as JSON (safe while a build is running)
```

### `nix-pacer doctor`

`nix-pacer doctor` groups checks into three tiers so you can distinguish hard blockers from optional host capabilities:

```sh
nix-pacer doctor             # Human-readable 3-tier report
nix-pacer doctor --strict    # Also exit non-zero on any Tier 2 (Recommended) warning
nix-pacer doctor --json      # Structured JSON report including `version` and `probe_warnings`
```

| Tier | Checks | Exit Behavior |
| --- | --- | --- |
| **Tier 1: Required** | `nix_binary`, `trusted_user`, `policy_config` (JSON/regex/XOR/CoreSpec validation for host threads), `sqlite_store` (DB readability and Schema v1 compatibility), `cgroup_v2_mount` *(Linux)* | Any failure causes non-zero exit. |
| **Tier 2: Recommended** | `nix_version` (`>= 2.36`), `use_cgroups` (checks both `use-cgroups = true` and `cgroups` in `experimental-features`), `cgroup_v2_delegation` (passes cleanly even when `nix-daemon` is idle and socket-activated), `psi_pressure` (`/proc/pressure/{memory,io}`), `nix_build_users` (handles `auto-allocate-uids`, single-user stores, and multi-user `nixbld` detection), `remote_builders` *(info)* | Warns by default; causes non-zero exit with `--strict`. |
| **Tier 3: Optional / Host Capabilities** | `nix_build_slice`, `daemon_priority` (checks top-level dedicated slice / `nix-daemon` `CPUWeight` vs. `user.slice`, `Nice`, `CPUSchedulingPolicy`, and `IOWeight`; passes when deprioritized, warns with a copy-pasteable NixOS `systemd.slices.nix` / `nix-build.slice` / `daemonCPUSchedPolicy` hint when not deprioritized, and skips on non-Linux), `zfs_arcstats` *(skipped on non-ZFS hosts)*, `swap_topology` (`none`, `disk_only`, `zram_only`, `hybrid`, `+ zswap`), `psi_cpu`, `kernel_oom_journal`, `effective_cpus` (`cpuset` vs. online CPUs), `resolved_budgets` (e.g. `green=30c solo=32c yellow=16c min_par=7c max_jobs=8` on a 32-thread / 128 GiB workstation) | Informational only; never fails. |
