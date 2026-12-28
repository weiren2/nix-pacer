# Design Decisions & Algorithms

This document records the rationale behind `pacer`'s core architectural choices and specifies the scheduling, memory-control, and profiling algorithms implemented in the codebase.

For a high-level conceptual overview, see [Architecture & Design](architecture.md). For configuration and CLI usage, see [Usage & Configuration Guide](usage.md).

---

## 1. Key Design Decisions

### Why Three Orthogonal Axes Instead of Package Classes
Grouping packages into coarse classes like `small`, `heavy-mem`, or `heavy-cuda` conflates *how a build behaves* with *whether it is large relative to one machine's RAM*. A build that consumes 16 GiB of RAM is a solo giant on a 16 GiB laptop and an ordinary parallel job on a 256 GiB workstation.

`pacer` separates:
1. **Behavioral mode** (`fetch`, `serial`, `parallel`, `flaky`, `exclusive`) — an intrinsic property of the derivation.
2. **Physical profile** (peak RAM commit, memory-per-core slope, effective parallelism, OOM/flake rates) — measured physical quantities stored in SQLite.
3. **Live host capabilities** (effective build threads, total RAM, swap topology, ZFS ARC, PSI, build UID pool) — discovered at runtime.

Memory heaviness (`is_mem_heavy`) is computed dynamically at admission time against the *current* host's RAM rather than frozen into a static label.

### Why No Static RAM Partitioning
Capping ZFS ARC or setting hard `MemoryMax` walls on `nix-daemon.service` wastes memory whenever builds are not running, and still risks premature OOM kills during brief link spikes. Instead, `pacer` leaves ARC uncapped and relies on kernel reclaim ordering (systemd slice `MemoryLow` + dynamic ARC reclaim tuning) paired with closed-loop admission control.

### Why No Manual CCD / Core Pinning on Hybrid CPUs
On asymmetric CPUs (such as dual-CCD 3D V-Cache processors, hybrid P+E cores, or multi-socket NUMA systems), manually pinning builds to a subset of cores inside `pacer` would require elevated privileges and forfeit up to half of compile throughput. Modern Linux scheduling (EEVDF + `amd_pstate` / `amd_3d_vcache` + low `CPUWeight` / `SCHED_BATCH` on `nix-build.slice`) already prioritizes interactive and gaming workloads cleanly.

If an operator *does* want to restrict Nix builds to specific CPUs, setting `AllowedCPUs=` on `nix-build.slice` or `nix-daemon.service` works automatically: `pacer` reads `cpuset.cpus.effective` from the daemon's cgroup hierarchy at startup and treats that count as its effective thread pool.

### Why `match.pkgKey` Over Bare `pname` or Regex Rules
Normalized package keys distinguish fundamentally different builds of the same upstream package (for example `python3-torch` vs. `python3-torch+cuda`, or a kernel derivation vs. its tiny `-modules-shrunk` sub-derivation) while surviving routine version bumps. That allows `pacer profile suggest --format nix` to emit exact, low-maintenance rules without fragile regexes.

---

## 2. Host Capability Discovery & Auto-Budgets

At startup, `pacer` reads:
- **Effective build threads (`T`)**: parsed from `cpuset.cpus.effective` walking from `nix-daemon.service` and its slice up to `/sys/fs/cgroup`, falling back to `available_parallelism()`.
- **Total RAM (`M`)**: from `/proc/meminfo`.
- **Build UID cap (`J_uid`)**: unconstrained when `auto-allocate-uids = true` or `build-users-group = ""` (single-user store); otherwise the member count of `build-users-group`.

When budget overrides in `/etc/pacer/policy.json` are `null`, `pacer` derives defaults from `(T, M, J_uid)`:

```text
B_solo(T)       = T                                                (100% of build threads)
B_green(T)      = T                                                if T <= 4
                = T - clamp(floor(T / 8), 1, 4)                    if T > 4
B_yellow(T)     = max(1, floor(0.57 * B_green(T)))

J_max(T,M,Juid) = max(1, min(
                    T,
                    max(4, floor(T / 4)),
                    max(2, floor((M + 2 GiB) / 4 GiB)),
                    32,
                    J_uid
                  ))

fetch_cap       = min(4, J_max, J_uid)
R_reserve(M)    = clamp(0.05 * M, min(1.5 GiB, 0.10 * M), 8 GiB)
safe_retry_cap  = min(T, clamp(floor(T / 4), 2, 8))
```

A derivation with safety-margined predicted memory `P_hat` is treated as memory-heavy on the current host when:

```text
is_mem_heavy(P_hat, profile, M) <=>
  P_hat >= max(min(2 GiB, 0.25 * M), 0.125 * M)
  OR profile.oom_rate >= 0.15
```

Adding `+ 2 GiB` in the `J_max` RAM term avoids truncating usable RAM (such as 15.4 GiB reported on a 16 GiB machine) down to a lower bucket.

### How the Formulas Scale (Illustrative Examples)

| Effective `T` | Total `M` | `B_green` | `B_solo` | `B_yellow` | `J_max` | `R_reserve` | `is_mem_heavy` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 8 GiB | 4 | 4 | 2 | 2 | 0.8 GiB | >= 1.0 GiB |
| 8 | 16 GiB | 7 | 8 | 4 | 4 | 1.5 GiB | >= 2.0 GiB |
| 32 | 128 GiB | 28 | 32 | 16 | 8 | 6.4 GiB | >= 16.0 GiB |
| 64 | 256 GiB | 60 | 64 | 34 | 16 | 8.0 GiB | >= 32.0 GiB |

### Budget Precedence

`Hardware Auto` < `/etc/pacer/policy.json` < CLI flags (`--cores`, `--solo-cores`, `-j`).

If an operator sets an explicit concurrent cap (`budgets.cores` or `--cores`) without setting `--solo-cores`, `B_solo` is also capped at that value so throttling CPU during interactive work is never silently bypassed by a solo build.

---

## 3. Elastic Core Sizing & Water-Filling

Greedy schedulers hand almost all cores to the first ready derivation, starving subsequent ready derivations behind its serial `unpack`, `configure`, `link`, and `check` phases. Conversely, dividing cores evenly across a fixed `max-jobs` wastes CPU when only one heavy package is ready.

`pacer` combines two regimes:

### Strict Solo Bottleneck
When zero compute builds are active and only one compute derivation is ready—or when an `exclusive` build has drained all siblings—nothing else can make progress until it finishes. `pacer` switches the active core pool from `B_green` to `B_solo` (100% of build threads), bounded only by explicit rules, live memory headroom, and any applicable parallelism or OOM cap.

### Critical-Path-Weighted Water-Filling
When multiple compute builds are ready, `pacer` computes a lookahead batch `Q_k` across ready parallel, flaky, and non-solo serial derivations (bounded by remaining job slots, available RAM at each job's floor cores, and a minimum parallel grain `g_min = clamp(floor(B / J_max), 1, 4)`—with 1-core `serial` builds exempted from `g_min` so they are never starved behind a large parallel build):

1. **Resolve per-job bounds `(c_floor, c_ceiling)`** from rules, `safe_retry_cap`, right-censored parallelism cap, OOM core cap, and memory-safe core limit.
2. **Reserve floors**: assign every job in `Q_k` its `c_floor` (shrinking `k` if the sum exceeds available cores).
3. **Distribute remainder proportionally**: compute critical-path weights:
   ```text
   w_i = clamp(sqrt(cp_i / mean_cp), 0.75, 2.0)
   ```
   and allocate the remaining cores proportionally to `w_i`, capping each job at `c_ceiling_i` and iteratively redistributing any surplus until all remaining cores are placed or every job hits its ceiling.

**Worked trace on a 32-thread host (`B_green = 28`, `B_solo = 32`, `J_max = 8`):**
- 8 equal ready parallel builds → `4, 3, 4, 3, 4, 3, 4, 3` (all 8 overlap serial phases).
- 1 long critical-path build (`cp = 600s`) + 5 short builds (`cp = 45s`) → `10, 4, 4, 3, 4, 3`.
- 1 parallel build + 3 ready `serial` builds → `25, 1, 1, 1` (serial builds launch immediately instead of waiting).
- Final lone straggler or drained `exclusive` build → `32` cores.

### Right-Censored Parallelism Cap
A naive cap like `ceil(1.5 * build_parallelism_p50)` creates a trap: a package that scales linearly but happened to run on 4 cores records `p50 ~= 3.8`, which would permanently cap it at 6 cores even on a 32-thread machine.

`pacer` avoids right-censoring by applying `empirical_parallelism_cap` **only** when a package was demonstrably *not* core-saturated:

```text
apply cap ceil(1.5 * build_parallelism_p50)
  only if sample_count >= 3
      AND max_tested_cores >= 4
      AND build_parallelism_p50 < 0.70 * max_tested_cores
```

---

## 4. Memory Conservation, Swap Topologies, & Pressure Control

### Effective RAM & Unmaterialized Commit (`Unmat`)
Launching several compiles in rapid succession can overcommit RAM before any of them reaches its peak working set. Before admitting a new build, `pacer` computes:

```text
E_ram       = max(0, MemAvailable + alpha * ReclaimableARC - R_reserve)
Unmat       = sum over active builds of max(0, predicted_commit_j - live_ram_commit_j)
AdmitBudget = max(0, E_ram - Unmat)
```

- `ReclaimableARC` is `max(0, arc_size - arc_c_min)` when ZFS is present (`0` otherwise), discounted by `alpha = 0.70` in `Green` and `0.45` in `Yellow` so `pacer` never assumes instantaneous ARC eviction.
- `live_ram_commit_j` is read from each build's Linux cgroup v2 (`anon + shmem + kernel_stack + pagetables + slab_unreclaimable + zswap + swap_current * zram_ram_factor`).

### Swap Topology Awareness
At startup and during sampling, `pacer` inspects `/proc/swaps`, `/sys/block/zram*/mm_stat` (`mem_used_total`), and `/sys/module/zswap/parameters/enabled` to classify the host into one of four topologies: `None`, `DiskOnly`, `ZramOnly`, or `Hybrid`.

- **In-RAM `zram` conservation**: `zram_ram_factor = zram_mem_used / (zram_used + disk_used)` ensures compressed `zram` swap is counted at its real physical RAM cost inside `live_ram_commit_j`, while disk swap counts as `0` RAM commit.
- **Disk-only solo swap headroom**: `solo_swap_headroom_bytes()` counts free *disk* swap only (`0` on `ZramOnly` and `None` hosts) so `zram` is never double-counted as extra memory beyond physical RAM.
- **Swap-specific pressure gates**:
  - `DiskOnly` / `Hybrid`: evaluate disk swap usage ratio (`>= 20%` Yellow, `>= 40%` Orange/Red, `>= 65%` Critical/Red escalation).
  - `ZramOnly`: evaluate `zram` usage ratio (`>= 60%`, `>= 80%`, `>= 95%`) without firing false disk-swap alarms.
  - `None` (swapless): tighten all RAM headroom thresholds by `1.35x` to preserve an extra safety cushion before kernel OOM.

### Pressure State Machine & Hysteresis
RAM headroom thresholds scale linearly with `MemTotal` (`M`) with low-RAM floors:

```text
red_min        = max(128 MiB, 0.03 * M)
orange_min     = max(256 MiB, 0.06 * M)
yellow_min     = max(512 MiB, 0.12 * M)
green_min      = max(768 MiB, 0.18 * M)
hysteresis_pad = max(128 MiB, 0.02 * M)
```

Escalation (`Green -> Yellow -> Red -> Critical`) happens immediately when RAM headroom, swap ratio, or Linux memory/IO PSI crosses a threshold. De-escalation steps down strictly one level at a time after continuous dwell (`15s` Yellow→Green, `20s` Red→Yellow, `30s` Critical→Red) with headroom above the threshold plus `hysteresis_pad`.

In `Critical` pressure persisting for `15s` while multiple compute builds are running, `pacer` preempts the youngest non-exclusive, non-`force_solo`, non-fetch build (holding at least `1 GiB` commit) and re-queues it, with a `30s` cooldown between preemptions.

---

## 5. Fast Quiet-Host Gate (`quietGate`)

Traditional PGO guards gate on 1-minute `loadavg` (for example `loadavg_1m < 4.0`). Because Linux `loadavg_1m` decays exponentially as `L(t) = L_0 * exp(-t / 60)`, draining a busy 32-thread host from load `28` to `4` wastes nearly two full minutes (`60 * ln(28 / 4) ~= 117s`) while the machine sits completely idle—and storage I/O in uninterruptible D-state inflates `loadavg` even when CPUs are free.

Instead, when an `exclusive` build has `quietHost = true` and active Nix builds reach `0`, `pacer` checks:
1. `/proc/pressure/cpu` `some.avg10 < maxCpuPsiSome10` (default `5.0`, skipped if CPU PSI is unavailable), **and**
2. A **5-second rolling `/proc/stat` CPU busy ratio** (`< maxCpuBusyRatio`, default `0.15`), computing tick deltas with `saturating_sub` to guard against SMP `iowait` tick regressions (falling back to `loadavg_1m / T` only during the first ~2 seconds after startup before the window fills).

This unblocks in 5–10 seconds once background work settles, ignores D-state disk I/O, and caps total wait time at `maxWaitSeconds` (default `180s`) so a busy desktop never deadlocks the build.

---

## 6. Empirical Profiling & Memory Regression

### Cold-Start Priors
When `sample_count == 0` (and no manual rule overrides), `pacer` starts from conservative physical priors derived from `.drv` metadata:

| Cold Prior | Predicted Memory | Default Wall Estimate |
| --- | --- | ---: |
| `fetch` | `128 MiB + 0 / core` | `10s` |
| `serial` | `256 MiB + 256 MiB / core` | `30s` |
| `parallel` (standard) | `512 MiB + 600 MiB / core` | `45s` |
| `parallel` (`big-parallel`) | `1 GiB + 1.0 GiB / core` | `180s` |
| `parallel` (`+cuda` / `+rocm`) | `4 GiB + 3.2 GiB / core` | `900s` |
| `exclusive` (PGO) | `6 GiB + 1.5 GiB / core` | `1800s` |

### Upper-Envelope Theil-Sen Regression & OOM Right-Censoring
Build memory across samples is often bimodal (for example, a quick failure or cached sub-step vs. a full LTO link). Ordinary least-squares regression fits the *mean* and systematically under-predicts peak link spikes.

Over a rolling window of the latest `W = 12` samples per `pkg_key`:
- **OOM right-censoring**: An OOM-killed sample never finished allocating; its recorded peak is only a lower bound. `pacer` inflates OOM peaks by `1.25x` so the true requirement is never under-estimated.
- **Single-point scaling (`!is_calibrated`)**: Until samples span at least two distinct core counts with `max_cores / min_cores >= 1.5`, `pacer` avoids fabricating a linear slope and scales from the observed anchor `c_ref`:
  ```text
  pred(c) = peak_commit_bytes * clamp(0.35 + 0.65 * (c / c_ref), 0.45, 1.50)
  ```
- **Calibrated upper-envelope fit (`is_calibrated`)**: Once `max_cores / min_cores >= 1.5`, `pacer` computes the clamped Theil-Sen median pairwise slope (`mem_per_core >= 0`), then shifts `base_mem` upward to the `P90` (`n < 5`) or `P95` (`n >= 5`) residual quantile—and further up if needed so every right-censored OOM point sits below the envelope.
- **Safety margins**: Admission multiplies predicted memory by `1.25x` for low-sample profiles (`n < 3`), `1.15x` once `n >= 3`, and `1.35x` for oversubscribers or packages with a recorded OOM.
- **Host-contextualized OOM caps**: A prior OOM halves allowed cores (`last_oom_cores / 2`), **unless** the current host has at least `1.5x` the RAM of the host where the OOM occurred (`current_mem >= 1.5 * last_oom_host_mem`), preventing a small laptop's OOM from hobbling a large workstation.

### Asymmetric Mode Hysteresis & Package Key Normalization
- **Confidence curve**: `confidence = 1 - exp(-n / 2.5)` reaches `0.70` at `n = 3`.
- **Safe transitions**: Safety upgrades (`Exclusive` on observed PGO, `Flaky` on confirmed flaky retry pass) activate immediately; optimization downgrades (`Serial` when `max_tested_cores >= 4 && build_parallelism_p50 < 1.35`) require `n >= 3`, and relaxing `Flaky` back to `Parallel` requires `>= 5` consecutive clean passes plus a 3-build mode-change cooldown (`MODE_CHANGE_COOLDOWN = 3`).
- **Package keys (`pkg_key`)**: Strip package versions, collapse Linux kernel variants (including NixOS and CachyOS flavor/sub-output suffixes), normalize interpreter and compiler version slots (`python3-*`, `llvm`, `gcc`, `rustc`), and append `+cuda` or `+rocm` for fat GPU compute toolchains (deliberately omitting routine desktop dependencies like Vulkan).
