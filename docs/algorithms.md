# Design Decisions & Algorithms

This document presents the scheduling problem `nix-pacer` solves, explains why simpler heuristics break under real NixOS source builds, and gives the exact mathematical specification of the auto-budgeting, DAG priority, batch core allocation, memory-conservation, pressure-control, and profiling algorithms implemented in the codebase.

For runtime architecture, cgroup v2 attribution, and SQLite Schema v1 persistence, see [Architecture & Design](architecture.md). For operator workflows, configuration, and CLI flags, see [Usage & Configuration Guide](usage.md).

## Abstract & Scheduling Problem Formulation

Orchestrating a local NixOS build closure from source is an online DAG scheduling problem under four coupled constraints that break static concurrency settings (`max-jobs`, `cores`):

1. **Malleable at launch, rigid after launch**: Nix accepts `--cores N` only when a worker starts; once spawned, a derivation keeps its core allocation until completion. Over-splitting cores at launch locks a 20-minute compile into a tiny sliver, whereas under-splitting strands cores behind serial configure/link stages.
2. **Heterogeneous, largely unprofiled DAGs**: A single NixOS closure mixes sub-second wrapper scripts, single-threaded wheel unpackers, high-fan-out compiler prerequisites, bimodal compile-plus-LTO builds, and massive CUDA/ROCm toolchains—often encountering packages for the first time.
3. **Delayed, bursty memory peaks & shared ZFS ARC**: Compiles allocate memory gradually after launch and spike late during LTO linking or parallel test suites, while physical RAM on ZFS hosts is shared with an uncapped Adaptive Replacement Cache (ARC) invisible to Linux `MemAvailable`.
4. **Whole-host interference**: Unrelated desktop I/O spikes poison global `/proc/pressure/io`, non-build background/interactive CPU contention competes with build threads, and noisy sibling builds degrade Profile-Guided Optimization (PGO) binaries.

`nix-pacer` addresses these constraints with a closed-loop scheduler that separates behavioral modes, host-independent empirical profiles, and live hardware telemetry. Every mechanism in this specification targets a concrete failure mode:

| Failure Mode | Why Naive Heuristics Fail | `nix-pacer` Mechanism | Section |
| --- | --- | --- | --- |
| Hardware-coupled rules & static RAM caps | Size classes (`heavy-mem`) break across laptops vs. workstations; `MemoryMax` or ARC caps waste idle RAM and trigger premature OOMs | Three orthogonal axes, live `is_mem_heavy` against host RAM $M$, and deterministic auto-budgets | [§1](#1-key-design-decisions), [§2](#2-host-capability-discovery--auto-budgets) |
| Core fragmentation, prerequisite starvation & stale ETAs | Greedy dispatch packs leftover 1–3c slivers; static pool priority misranks under throttling; unphased ETAs ignore phase progress | Live-pool bitset downstream priority, zero-core fast lanes, host/choke-point core floors, phase-progress ETAs, and stateless `plan_ready_batch` | [§3](#3-build-timing-model-critical-path-priority--batch-core-allocation) |
| Launch-burst RAM overcommit & warm-ARC thrash | Admitting whenever `MemAvailable >= peak` ignores in-flight warmup, `zram` RAM cost, and slow ZFS ARC eviction | Unmaterialized forecast conservation, swap-aware `ram_commit`, discounted ARC credit + 9s ramp pacing, and sticky safe-tail release | [§4](#4-memory-conservation-zfs-arc-tail-phase-release--admission-control) |
| Band flapping, desktop I/O poisoning, ZFS Yellow trap & blind preemption | Global I/O PSI fires on unrelated apps; raw thresholds oscillate; lower Yellow ARC credit traps ZFS; youngest-first preemption kills critical-path bottlenecks | Cgroup-scoped `build_io_psi`, immediate escalation, `15s`/`20s`/`30s` dwell with target-band ARC evaluation, and slack-aware victim ranking | [§5](#5-pressure-state-machine-cgroup-scoped-io-psi--hysteresis) |
| Noisy PGO builds & `loadavg` idle stalls | Concurrent compiles distort PGO profiles; 1-minute `loadavg` decays slowly ($\approx 117\text{s}$) and inflates on D-state disk I/O | `Exclusive` drain barrier + 5-second `/proc/stat` busy ratio and CPU PSI `quietGate` | [§6](#6-fast-quiet-host-gate-quietgate) |
| Cold-start blindness, OLS under-prediction & mid-run stale classifications | Mean regression under-predicts bimodal/OOM peaks; average CPU parallelism under-bounds compile+LTO concurrency; static `.drv` guesses persist mid-run | Static `.drv` `BuildKind`, upper-envelope Theil-Sen memory fit, 2-second rolling `peak_active_cores`, automatic re-probing, and mid-run `refresh_pkg_policy` | [§7](#7-static-classification-buildkind-empirical-timing--memory-regression) |
| Interactive desktop stutter vs. harmless background cores | Static core caps starve empty builds; raw host CPU busy % throttles builds on spare non-build cores or uncontended sleep | Spare-core subtraction, slice-isolated CPU PSI corroboration, 2.5s/15s asymmetric hysteresis, and `min_par` floor clamp (`CpuContentionController`) | [§8](#8-closed-loop-cpu-contention-pacing) |

## Contents

- [Abstract & Scheduling Problem Formulation](#abstract--scheduling-problem-formulation)
- [Notation Quick-Reference](#notation-quick-reference)
- [1. Key Design Decisions](#1-key-design-decisions)
- [2. Host Capability Discovery & Auto-Budgets](#2-host-capability-discovery--auto-budgets)
- [3. Build Timing Model, Critical-Path Priority & Batch Core Allocation](#3-build-timing-model-critical-path-priority--batch-core-allocation)
- [4. Memory Conservation, ZFS ARC, Tail-Phase Release & Admission Control](#4-memory-conservation-zfs-arc-tail-phase-release--admission-control)
- [5. Pressure State Machine, Cgroup-Scoped I/O PSI & Hysteresis](#5-pressure-state-machine-cgroup-scoped-io-psi--hysteresis)
- [6. Fast Quiet-Host Gate (`quietGate`)](#6-fast-quiet-host-gate-quietgate)
- [7. Static Classification (`BuildKind`), Empirical Timing & Memory Regression](#7-static-classification-buildkind-empirical-timing--memory-regression)
- [8. Closed-Loop CPU Contention Pacing](#8-closed-loop-cpu-contention-pacing)

## Notation Quick-Reference

| Symbol | Meaning |
| --- | --- |
| $T$, $`T_{\text{online}}`$ | Effective build CPU threads (`cpuset.cpus.effective`) and total online host CPUs. |
| $M$ | Total host physical RAM (`MemTotal`). |
| $`B_{\text{green}}`$, $`B_{\text{solo}}`$, $`B_{\text{yellow}}`$ | Base concurrent `Green`, full `Solo`, and throttled `Yellow` core budgets ($`B_{\text{pool}}`$ denotes the active concurrent pool after pressure throttling and CPU contention trim). |
| $`g_{\text{host}}(B)`$ | Host-scaled minimum parallel core floor baseline ($\mathrm{clamp}(\lfloor B/4 \rfloor, 2, 10)$ for $B \ge 4$). |
| $`J_{\text{uid}}`$, $`J_{\max}`$ | Static build-user UID pool cap and resolved maximum concurrent job count. |
| $`R_{\text{reserve}}(M)`$ | Host-scaled physical RAM safety reserve held unallocated during admission. |
| $`R_{\text{arc}}`$ | Reclaimable ZFS ARC bytes above `max(arc_c_min, arc_dnode_size)` ($0$ on non-ZFS hosts). |
| $`E_{\text{ram}}(b)`$, $`B_{\text{admit}}`$ | Effective available RAM in pressure band $b$ and live admission RAM budget after subtracting unmaterialized forecasts. |
| $`T_i(c)`$, $`t_{\mathrm{serial},i}`$, $`w_{\mathrm{par},i}`$ | Two-parameter modeled wall time at $c$ cores, non-parallel serial time, and total parallel work for build $i$. |
| $`c_{\min,i}`$, $`c_{\max,i}`$, $`f_{\min,i}`$ | Minimum parallel launch core floor, empirical useful core ceiling (`max_useful_cores`), and effective pool core footprint at $`c_{\min,i}`$ for build $i$. |
| $`L_{\mathrm{down}}(u, B)`$ | Downstream completion lower bound behind DAG node $u$ across a $B$-core pool ($`\max(CP_{\mathrm{down}}(u), W_{\mathrm{down}}(u)/B)`$). |
| $`\hat{P}(c)`$ | Safety-margined predicted peak RAM of a build at $c$ cores. |
| $`\text{IO}_{\text{eff}}`$ | Effective build I/O PSI (cgroup-scoped `nix-build.slice/io.pressure` when readable; corroborated global fallback otherwise). |
| $`H`$, $`\mathrm{slack}_a`$ | Live DAG makespan horizon and schedule slack of running build $a$ (`update_active_slacks`). |
| $`\tau`$, $`c_{\mathrm{non\_build\_busy}}`$, $`p_{\mathrm{corr}}`$ | Active CPU contention core trim, 5s rolling non-build busy core count, and slice-isolated corroborating CPU PSI (`CpuContentionController`). |

---

## 1. Key Design Decisions

### Why Three Orthogonal Axes Instead of Package Classes

Grouping packages into coarse buckets like `small`, `heavy-mem`, or `heavy-cuda` conflates *how a build behaves* with *whether it is large relative to one machine's RAM*. A build consuming $16\text{ GiB}$ of RAM is a solo giant on a $16\text{ GiB}$ laptop and an ordinary parallel job on a $256\text{ GiB}$ workstation.

`nix-pacer` separates:
1. **Behavioral mode** (`fetch`, `serial`, `parallel`, `flaky`, `exclusive`) — an intrinsic property of the derivation.
2. **Physical profile** (serial and parallel timing, peak active cores, useful core ceiling, peak working-set commit, memory-per-core slope, OOM/flaky rates) — host-independent measurements persisted in SQLite.
3. **Live host capabilities** (effective `cpuset` build threads $T$, total RAM $M$, swap topology, ZFS ARC, PSI, static build UID pool $`J_{\text{uid}}`$) — discovered at runtime.

Memory heaviness is computed live against the current host's $M$ at planning and admission time rather than baked into a static package class.

### Why No Static RAM Partitioning

Capping ZFS ARC or placing hard `MemoryMax` limits on `nix-daemon.service` wastes RAM whenever builds are idle and still causes premature OOM kills during brief link spikes. `nix-pacer` instead leaves ZFS ARC uncapped and combines discounted reclaimable ARC accounting with closed-loop admission control and warm-ARC launch pacing.

### Why No Manual Core / CCD Pinning

Manually pinning builds to specific CPU subsets on hybrid or multi-CCD processors requires elevated privileges and forfeits compile throughput. Linux EEVDF scheduling paired with low `CPUWeight`/`IOWeight` on the top-level `nix.slice` (sibling of `user.slice`) and `Slice = "nix-build.slice"` keeps interactive workloads responsive automatically. Operators who *do* wish to restrict Nix builds to a CPU subset can configure `AllowedCPUs=` on `nix-build.slice` or `nix-daemon.service`; `nix-pacer` reads `cpuset.cpus.effective` at startup and treats that count as $T$.

### Why `match.pkgKey` Over Bare `pname` or Regex Rules

Normalized package keys distinguish fundamentally different builds of the same upstream package (such as `python3-torch` vs. `python3-torch+cuda`, `linux-cachyos-lto` vs. `linux-cachyos-lto-modules-shrunk`, or `app` vs. `app-wrapper` / `app-fhsenv-rootfs`) while surviving version bumps and interpreter minor-version upgrades. That lets `nix-pacer profile suggest --format nix` emit exact, low-maintenance rules without fragile regexes or wrapper-profile collisions.

---

## 2. Host Capability Discovery & Auto-Budgets

At startup, `nix-pacer` discovers:
- **Effective build threads $T$**: parsed from `cpuset.cpus.effective` walking `nix-daemon.service` and its slice ancestors up to `/sys/fs/cgroup`, falling back to `available_parallelism()`.
- **Online host threads $`T_{\text{online}}`$**: total online CPUs from `/sys/devices/system/cpu/online` (falling back to `/proc/stat` `cpu<N>` lines and $T$), used to compute host-wide non-build CPU usage even when builds are `cpuset`-constrained.
- **Total RAM $M$**: from `/proc/meminfo` (`MemTotal`).
- **Build UID cap $`J_{\text{uid}}`$**: unconstrained ($\infty$) when `auto-allocate-uids = true` or `build-users-group = ""` (single-user store); otherwise the member count of `build-users-group` (resolved via `nix config show`, `/etc/nix/nix.conf` fallback, and `/etc/group` + `/etc/passwd`).
- **Daemon scheduling priority**: `nix-daemon` `CPUWeight` (compared against `user.slice/cpu.weight`), `Nice`, `CPUSchedulingPolicy`, and `IOWeight`, surfaced by `nix-pacer doctor`.

### Why These Auto-Budget Formulas

A zero-tuning default must balance four tensions simultaneously across hosts from 4-thread VMs to 128-thread build servers:

- **Concurrent reserve vs. solo saturation ($`B_{\text{green}}`$ vs. $`B_{\text{solo}}`$)**: Running parallel build waves at 100% of threads leaves zero slack for kernel/ZFS/`nix-daemon` threads, mild compiler overshoot, zero-footprint fast-lane jobs, and interactive desktop work; reserving `1..4` threads ($\approx 6.25\%$ from 16T to 64T) absorbs concurrent jitter while keeping `nix-pacer plan` deterministic from $T$, and awarding $`B_{\text{solo}} = T`$ when only one build runs avoids leaving threads idle on lone bottlenecks.
- **Host-scaled core floor ($`g_{\text{host}}(B) = \lfloor B/4 \rfloor`$) & decoupled `Yellow` budget ($`B_{\text{yellow}} = \lfloor T/2 \rfloor`$)**: Using pure integer floor $\lfloor B/4 \rfloor$ guarantees at least 4-way concurrent high-parallel execution across every pool in `8..=43` while stopping parallel builds from launching crippled at 1–3 cores. Computing $`B_{\text{yellow}}`$ directly from $T$ keeps pressure throttling consistent regardless of `Green` reserve tuning.
- **Multi-bottleneck job cap ($`J_{\max}`$)**: Concurrency can saturate CPU, RAM, or static `nixbld` UIDs independently. Taking the minimum across all three (plus a hard cap of `32`)—and adding $+2\text{ GiB}$ inside the RAM term so kernel-reported usable memory like $15.4\text{ GiB}$ on a $16\text{ GiB}$ host rounds to its nearest $4\text{ GiB}$ bucket instead of truncating downward—prevents over-spawning on memory- or UID-constrained machines.
- **Host-relative `is_mem_heavy`**: Fixing a static GiB threshold either marks every Rust crate heavy on a $128\text{ GiB}$ workstation or lets $3\text{ GiB}$ jobs collide on an $8\text{ GiB}$ laptop; scaling with $M$ adapts automatically to the current machine.

When overrides in `/etc/nix-pacer/policy.json` are `null`, default budgets are derived deterministically from $`(T, M, J_{\text{uid}})`$:

```math
\begin{aligned}
B_{\text{solo}}(T) &= T \\[4pt]
B_{\text{green}}(T) &= \begin{cases}
  T & \text{if } T \le 4, \\
  \max\!\Big(1,\; T - \mathrm{clamp}\big(\lfloor T / 16 \rfloor,\; 1,\; 4\big)\Big) & \text{if } T > 4,
\end{cases} \\[4pt]
B_{\text{yellow}}(T) &= \min\!\Big(B_{\text{green}}(T),\; \max\!\big(1,\; \lfloor T / 2 \rfloor\big)\Big) \\[4pt]
g_{\text{host}}(B) &= \begin{cases}
  1 & \text{if } B < 4, \\
  \mathrm{clamp}\!\big(\lfloor B / 4 \rfloor,\; 2,\; 10\big) & \text{if } B \ge 4,
\end{cases} \\[4pt]
J_{\max}(T, M, J_{\text{uid}}) &= \max\!\Bigg(1,\; \min\!\Bigg(T,\; \max\!\big(4, \lfloor T/4 \rfloor\big),\; \max\!\left(2, \left\lfloor \frac{M + 2\text{ GiB}}{4\text{ GiB}} \right\rfloor\right),\; 32,\; J_{\text{uid}}\Bigg)\Bigg) \\[4pt]
\text{fetch\_cap} &= \text{lightweight\_cap} = \max\!\big(1,\; \min(4,\; J_{\max},\; J_{\text{uid}})\big) \\[4pt]
R_{\text{reserve}}(M) &= \mathrm{clamp}\Big(\lfloor 0.05\,M \rfloor,\; \min\!\big(1.5\text{ GiB},\; \lfloor 0.10\,M \rfloor\big),\; 8\text{ GiB}\Big) \\[4pt]
\text{safe\_retry\_cap}(T) &= \min\!\Big(T,\; \mathrm{clamp}\big(\lfloor T/4 \rfloor,\; 2,\; 8\big)\Big)
\end{aligned}
```

A derivation with safety-margined predicted memory $\hat{P}$ is classified as memory-heavy on the current host iff:

```math
\text{is\_mem\_heavy}(\hat{P}, \text{profile}, M) \iff
\hat{P} \ge \max\!\Big(\min\!\big(2\text{ GiB},\; \lfloor 0.25\,M \rfloor\big),\; \lfloor 0.125\,M \rfloor\Big)
\;\lor\; \text{profile.oom\_rate} \ge 0.15
```

### Auto-Budget Scaling Examples

| Effective $T$ | Total $M$ | $`B_{\text{green}}`$ | $`B_{\text{solo}}`$ | $`B_{\text{yellow}}`$ | $`g_{\text{host}}(B_{\text{green}})`$ | $`J_{\max}`$ | $`R_{\text{reserve}}`$ | `is_mem_heavy` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 8 GiB | 4 | 4 | 2 | 2 | 2 | 0.8 GiB | $\ge 2.0\text{ GiB}$ |
| 8 | 16 GiB | 7 | 8 | 4 | 2 | 4 | 1.5 GiB | $\ge 2.0\text{ GiB}$ |
| 16 | 32 GiB | 15 | 16 | 8 | 3 | 4 | 1.6 GiB | $\ge 4.0\text{ GiB}$ |
| 32 | 128 GiB | 30 | 32 | 16 | 7 | 8 | 6.4 GiB | $\ge 16.0\text{ GiB}$ |
| 64 | 256 GiB | 60 | 64 | 32 | 10 | 16 | 8.0 GiB | $\ge 32.0\text{ GiB}$ |
| 128 | 512 GiB | 124 | 128 | 64 | 10 | 32 | 8.0 GiB | $\ge 64.0\text{ GiB}$ |

### Budget Precedence

```math
\text{Hardware Auto} \;<\; \texttt{/etc/nix-pacer/policy.json} \;<\; \text{CLI flags } (\texttt{--cores},\; \texttt{--solo-cores},\; \texttt{-j})
```

Percentage `CoreSpec` values (`"<pct>%"` in $(0, 100]$) resolve as $\mathrm{clamp}(\mathrm{round}(T \cdot \text{pct}/100),\, 1,\, T)$. If `budgets.cores` or `--cores` is set explicitly while `soloCores`/`--solo-cores` is omitted, $`B_{\text{solo}}`$ is also capped to the explicit concurrent budget so interactive CPU throttling is never bypassed by a lone build.

---

## 3. Build Timing Model, Critical-Path Priority & Batch Core Allocation

Every dispatch cycle answers three coupled scheduling questions: **(1) in what order** should ready derivations run, **(2) should the scheduler launch now or wait briefly** for finishing siblings to free cores, and **(3) how wide should the batch be and how many cores** should each build receive? The subsections below answer each question from bottom-up timing models through stateless batch optimization.

### Two-Parameter Per-Build Timing Model (`BuildTiming`)

**Why this model?** A single scalar wall-time estimate cannot tell the scheduler whether adding 8 more cores saves 5 minutes or 2 seconds. Because Nix locks `--cores` at process launch, `nix-pacer` needs each build's *marginal wall-time reduction per added core* and its *parallel efficiency falloff*. Modeling wall time as Amdahl's law plus an empirical core ceiling captures both with just three interpretable parameters:

```math
T_i(c) = t_{\mathrm{serial},i} + \frac{w_{\mathrm{par},i}}{\min(c,\; c_{\max,i})}
```

Here $`c_{\max,i} = \infty`$ when `max_useful_cores` is `None`. Three derived quantities drive scheduling decisions:

```math
\begin{aligned}
\Delta T_i(c) &= \begin{cases}
  0 & \text{if } c \ge c_{\max,i}, \\
  \max\!\big(0,\; T_i(c) - T_i(c + 1)\big) & \text{otherwise} \quad (\text{marginal wall-time saved by core } c+1),
\end{cases} \\[4pt]
R_i &= 1 + \frac{w_{\mathrm{par},i}}{\max(t_{\mathrm{serial},i},\; 10^{-6})} \qquad (\text{ratio of 1-core work to serial time}), \\[4pt]
c_{\mathrm{eff}}(i,\; \eta_{\min}) &= \mathrm{clamp}\!\left(\left\lfloor \frac{t_{\mathrm{serial},i} + w_{\mathrm{par},i}}{\eta_{\min}\, t_{\mathrm{serial},i}} - \frac{w_{\mathrm{par},i}}{t_{\mathrm{serial},i}} \right\rfloor,\; 1,\; c_{\max,i}\right) \qquad (\text{largest } c \text{ with } \tfrac{T_i(1)}{c\,T_i(c)} \ge \eta_{\min}).
\end{aligned}
```

### DAG Critical-Path & Downstream Blocked-Work Priority

**Why not single-chain critical path alone?** Ranking derivations only by longest chain depth $`CP_{\mathrm{down}}(u)`$ misprioritizes wide fan-out prerequisites: a compiler or core library blocking 30 medium packages may have a shallow single chain, yet the *total parallel work* trapped behind it far exceeds a deeper but narrow leaf chain. Conversely, naively summing descendant durations over a DAG double-counts shared diamonds.

For each unbuilt derivation $u$, `BuildDag` evaluates its nominal wall duration $`\hat{d}(u) = T_u(c_{\mathrm{nom},u})`$ via `nominal_cores_for_node`:
- `1` core for `Fetch`, `Serial`, and `Lightweight` nodes,
- $`B_{\text{solo}}`$ for `Exclusive` nodes,
- $`\min(g_{\text{host}}(B_{\text{green}}),\; \text{safe\_retry\_cap}(T))`$ for `Flaky` nodes,
- $`g_{\text{host}}(B_{\text{green}})`$ for general `Parallel` compute nodes,
clamped by empirical `max_useful_cores` and any manual `minCores`/`maxCores` bounds.

In one reverse-topological pass (`BuildDag::compute_critical_paths`, run at construction, after failure pruning, and after mid-run timing refreshes) using transient descendant bitsets in $O(|E|\cdot|V|/64)$ so diamond subgraphs are never double-counted and failed, pruned, and fast-lane nodes are excluded, `nix-pacer` computes three exact downstream quantities:

- **Chain critical path** $`CP_{\mathrm{down}}(u)`$: longest single-chain duration downstream of $u$.
- **Downstream compute count** $`N_{\mathrm{down}}(u)`$: exact count of transitive non-fast-lane compute descendants blocked behind $u$.
- **Downstream compute work** $`W_{\mathrm{down}}(u)`$: exact sum of 1-core minimum work $`T_v(1) = t_{\mathrm{serial},v} + w_{\mathrm{par},v}`$ across those transitive compute descendants.

Combining chain depth with the physical work lower bound across a $B$-core pool yields each node's downstream lower bound and scheduling priority:

```math
\begin{aligned}
CP(u) &= \hat{d}(u) + \max_{v \in \mathrm{dependents}(u)} CP(v), \qquad
CP_{\mathrm{down}}(u) = \max\!\big(0,\; CP(u) - \hat{d}(u)\big), \\[4pt]
W_{\mathrm{down}}(u) &= \sum_{v \in \mathrm{desc\_compute}(u)} T_v(1), \\[4pt]
L_{\mathrm{down}}(u, B) &= \max\!\left(CP_{\mathrm{down}}(u),\; \frac{W_{\mathrm{down}}(u)}{\max(1,\; B)}\right), \\[4pt]
\mathrm{Priority}(u, B) &= \hat{d}(u) + L_{\mathrm{down}}(u, B).
\end{aligned}
```

Ready compute candidates are ordered dynamically against the **live concurrent pool budget** $`B_{\mathrm{pool}} = \mathrm{core\_budget}(T)`$ (`ready_compute_candidates_for(pool_cores)` and `unstarted_compute_nodes_for(pool_cores)`), descending by $`\mathrm{Priority}(u, B_{\mathrm{pool}})`$, tie-breaking by descending $\hat{d}(u)$, then lexicographically ascending `drv_path`. Evaluating $`W_{\mathrm{down}}(u) / B_{\mathrm{pool}}`$ against the live pool rather than static $`B_{\text{green}}`$ automatically re-ranks queues under `Yellow` throttling or active CPU contention trims—elevating high-fan-out prerequisites whose downstream parallel work takes proportionally longer to drain on a narrower pool. Even before profiling data exists, high-fan-out prerequisites sort ahead of shallow leaves. When a build finishes mid-run, `SchedulerEngine` calls `dag.refresh_pkg_policy` (falling back to `dag.refresh_pkg_timing`) across all still-unstarted (`Pending`, `Ready`, `RetryWait`) nodes of that `pkg_key` and recomputes critical paths so newly learned policy, heaviness, and timing update priority and sizing within the same run ([§7](#mid-run-policy-heaviness--timing-refresh)).

### Fast Lane for `Fetch` and `Lightweight` Derivations

**Why a zero-core fast lane?** A typical NixOS build includes dozens of sub-second wrapper scripts, desktop-file generators, and source tarballs. If they compete for compute cores, they either wait behind 10-minute compiles (delaying downstream unlocks) or steal core slots during batch sizing and fragment parallel compile waves.

Sub-second packaging scripts, config generators, and wrappers (`BuildKind::Lightweight`, `is_lightweight = true`) share a dedicated fast lane with fixed-output downloads (`Fetch`):

- **Zero compute core footprint**: Both run as `--cores 1` workers with `effective_core_footprint = 0` and separate concurrency caps (`fetch_cap` and `lightweight_cap`).
- **Safety invariants**: Fast-lane dispatches are gated by `DrainController` (`Exclusive` and `force_solo` `ReservedGiant` barriers block both `Fetch` and `Lightweight` so active count drains to zero, while a normal RAM-headroom `ReservedGiant` barrier blocks `Lightweight` and compute while keeping `Fetch` fast-laned), active `Exclusive`/`force_solo` builds, `Red`/`Critical` pressure when any build is active, `MemoryExhaustedHalt`, `uid_cap`, `lightweight_cap`/`fetch_cap`, and live `admit_budget_bytes` ($128\text{ MiB}$). They are exempt from `YellowPacing` and `ArcRampPacing`.
- **Isolation from compute logic**: `ActiveBuild::is_fast_lane()` excludes fast-lane workers from `active_compute`, `Strict Solo` checks, and `Critical` preemption (so one heavy build plus one lightweight wrapper never triggers preemption). All active builds—including fast-lane builds—remain counted in `concurrent_jobs_max` so fallback `ProcSolo` attribution stays uncontaminated.
- **Automatic demotion**: A derivation leaves the lightweight fast lane (`is_lightweight = false`) whenever a manual rule sets `mode`, `minCores > 1`, `maxCores > 1`, or `quietHost`; whenever `mode != Parallel` or a retry constraint is active; or whenever empirical history shows $`T(1) \ge 5\text{s}`$, peak commit $\ge 512\text{ MiB}$, or `peak_active_cores` $\ge 1.5$.

### Core Bounds, Host-Scaled Floor & Cold-Start Choke-Point Floor

**What breaks without core floors?** When 28 of 30 cores are busy, a greedy scheduler launches the next queued C++ compiler at `2` cores. Once locked at `2` cores, that compiler runs for 15 minutes even after its siblings finish seconds later—a core-fragmentation death spiral. Conversely, on Run 1 (before profiles exist), an unprofiled compiler blocking 40 downstream packages looks indistinguishable in wall time from a leaf sibling and would otherwise be diluted into a narrow 7-core wave.

For every compute candidate $i$, `resolve_core_bounds` computes $`[l_i, u_i]`$ from the active core pool $`B_{\text{pool}}`$, manual `minCores`/`maxCores`, static `BuildKind` `max_useful_cores`, empirical `max_useful_cores` (when `autoApplyProfiles = true` and not re-probing), `Serial` (`1c`, except a one-off `4c` re-probe on empirical `Serial`—never on manual `mode = "serial"`), `Flaky` (`safe_retry_cap(T)`), host-contextualized OOM cap, and retry core cap.

To prevent starved launches, `min_parallel_cores` establishes a hard launch floor $`c_{\min,i}`$. If $`u_i \le 1`$, `mode = Serial`, $`w_{\mathrm{par},i} < 12\text{s}`$, or $`R_i < 2.2`$, the floor is simply $`\mathrm{clamp}(l_i, 1, u_i)`$. Otherwise, `nix-pacer` computes a base floor bounded by both the build's 60%-efficiency core count and the maximum core count fitting in total effective host RAM $`E_{\text{ram}}`$:

```math
\begin{aligned}
c_{\mathrm{ram},i} &= \max\!\big\{c \in [1, u_i] : \hat{P}_i(c) \le E_{\text{ram}}\big\} \quad (\text{or } 1 \text{ if none fits}), \\[4pt]
c_{\min,i}^{\text{base}} &= \mathrm{clamp}\!\Big(\max\!\big(\min(2, u_i, c_{\mathrm{ram},i}),\; \min(u_i,\; g_{\text{host}}(B_{\text{pool}}),\; c_{\mathrm{eff}}(i, 0.60),\; c_{\mathrm{ram},i})\big),\; l_i,\; u_i\Big).
\end{aligned}
```

When a parallelizable build is **unprofiled** (`profile` absent) and is a major DAG choke point—$`c_{\min,i}^{\text{base}} \ge 2`$, $`N_{\mathrm{down}}(i) \ge 4`$, and $`L_{\mathrm{down}}(i, B_{\text{pool}}) \ge 2.0 \cdot T_i(c_{\min,i}^{\text{base}})`$—its launch floor rises to half the core pool (capped by $`u_i`$ and $`c_{\mathrm{ram},i}`$):

```math
c_{\min,i} = \mathrm{clamp}\!\Big(\min\!\big(u_i,\; c_{\mathrm{ram},i},\; \max\!\big(c_{\min,i}^{\text{base}},\; \lfloor B_{\text{pool}} / 2 \rfloor\big)\big),\; l_i,\; u_i\Big).
```

This gives an unprofiled prerequisite half the machine on Run 1 while still allowing two equal choke points to split evenly (`[15, 15]` on $`B_{\text{green}} = 30`$). Capping by $`c_{\mathrm{ram},i}`$ against full effective host RAM guarantees a memory-heavy build on a smaller-RAM machine never waits for a core count that could not fit even on an empty host.

### Stateless Batch Core Allocation (`plan_ready_batch`)

`AdmissionController::plan_next_launches` evaluates solo-gated (`Exclusive` and idle-host top `force_solo`) builds first, then dispatches fast-lane (`Fetch`, `Lightweight`) builds, and then passes eligible ready compute builds to the pure stateless `sizer::plan_ready_batch` function. Shared helpers in `src/scheduler/dispatch_common.rs` (`collect_ready_dispatch_candidates`, `update_drain_barrier_for`, `compute_effective_cores`, `build_active_build_record`) keep candidate preparation (including demoting profile-disqualified `[lightweight]` nodes and re-sorting), drain-barrier updates, and live active core accounting consistent across live scheduling (`dispatch.rs`), dry-run planning (`cli/plan.rs`), and offline replay (`profiler/replay.rs`). Keeping `plan_ready_batch` stateless guarantees deterministic decisions with zero timer drift or hidden wait-state deadlocks.

#### Strict Solo Bottleneck

When zero compute builds are active and only one compute build is ready (or the build is `Exclusive`), it receives $`\min(B_{\text{solo}}, u_i, c_{\mathrm{ram}})`$ cores—saturating the host while respecting `max_useful_cores` so a lone low-parallel package does not claim unused threads.

#### Under-Floor Core Hold & Active-Host Core-Concentration Wait (`WaitForCores`)

**Why wait instead of launching immediately?** Even when enough cores are free to clear a build's minimum floor (say 8 free cores out of 30), launching a 20-minute build now locks it into 8 cores when two active builds are only 20 seconds from exiting and freeing the whole machine. Waiting 20 seconds to run at 30–32 cores saves over 10 minutes—provided the wait is bounded and overrun-safe so a misestimated sibling can never cause starvation.

#### Phase-Progress ETA Refinement (`PhaseProgressProfile`) & Remaining Wall Time

**Why refine remaining wall time by phase?** A package with a 30-second `configurePhase` followed by a 20-minute `buildPhase` looks identical early on to a 20-minute `configurePhase` + 30-second `buildPhase` build if only total elapsed time is tracked—and once a slow build finishes `buildPhase` and enters `installPhase`, an unphased linear estimate still assumes compile work remains. Averaging historical phase durations from `build_samples` (`PhaseProgressProfile`) and scaling only non-serial phases to the launch core count $c$ tracks real progress across Nix phases while keeping conservative anti-optimism floors.

At run start, `build_phase_progress_profiles` averages positive durations $`\bar{d}_p`$ over the latest $W = 12$ succeeded, non-preempted, non-environmental-abort samples per `pkg_key`; during execution, succeeded phased completions refresh only the completed `pkg_key`'s entry incrementally via `build_pkg_phase_progress_profile` (`list_non_preempted_samples_for_pkg`). When a build launches at $c$ cores with modeled wall estimate $`T(c) = \hat{d}_a`$, `scale_phase_profile` preserves strictly serial Nix phases $`\mathcal{P}_{\mathrm{serial}}`$ (`unpackPhase`, `patchPhase`, `updateAutotoolsGnuConfigScriptsPhase`, `configurePhase`, `fixupPhase`, `distPhase`, `stripPhase`, `pythonOutputDistPhase`) and scales remaining (compile/check/install) phases to match $`\hat{d}_a`$:

```math
S_{\mathrm{serial}} = \sum_{p \in \mathcal{P}_{\mathrm{serial}}} \bar{d}_p, \qquad
S_{\mathrm{par}} = \sum_{p \notin \mathcal{P}_{\mathrm{serial}}} \bar{d}_p, \qquad
d'_p = \begin{cases}
  \bar{d}_p & \text{if } S_{\mathrm{par}} > 0 \;\land\; S_{\mathrm{serial}} < \hat{d}_a \;\land\; p \in \mathcal{P}_{\mathrm{serial}}, \\
  \bar{d}_p \cdot \dfrac{\hat{d}_a - S_{\mathrm{serial}}}{S_{\mathrm{par}}} & \text{if } S_{\mathrm{par}} > 0 \;\land\; S_{\mathrm{serial}} < \hat{d}_a \;\land\; p \notin \mathcal{P}_{\mathrm{serial}}, \\
  \bar{d}_p \cdot \dfrac{\hat{d}_a}{S_{\mathrm{serial}} + S_{\mathrm{par}}} & \text{otherwise.}
\end{cases}
```

During execution, if an active build $a$ is not in a safe tail phase and its current phase $p^*$ (entered at elapsed time $`t_{p^*}`$) appears in its `PhaseProgressProfile` with total $`D_{\mathrm{prof}} = \max(\text{total\_profiled\_sec}, \sum_p d'_p)`$, `ActiveBuild::estimate_remaining_sec` maps canonical non-hook phases (`pre*`/`post*` hooks excluded) to an ordered stage index $\mathrm{stage}(p) \in \{0,\dots,9\}$ (`unpack`, `patch`, `configure`, `build`/`compile`, `profiling`, `check`/`test`, `install`, `fixup`/`strip`, `installCheck`, `dist`) to compute completed prior phase time $`D_{\mathrm{prior}}`$ and remaining phase-aware time $`\hat{r}_{\mathrm{phase},a}`$:

```math
\begin{aligned}
t_{\mathrm{in}} &= \max(0,\; t_{\mathrm{elapsed},a} - t_{p^*}), \qquad
D_{\mathrm{prior}} = \begin{cases}
  \sum_{p \ne p^*,\, \mathrm{stage}(p) < \mathrm{stage}(p^*)} d'_p & \text{if } \mathrm{stage}(p^*) \text{ defined}, \\
  \min\!\big(t_{p^*},\; \max(0,\; D_{\mathrm{prof}} - d'_{p^*})\big) & \text{otherwise},
\end{cases} \\[4pt]
\hat{r}_{\mathrm{phase},a} &= \max\!\big(0,\; d'_{p^*} - t_{\mathrm{in}}\big) + \max\!\big(0,\; D_{\mathrm{prof}} - D_{\mathrm{prior}} - d'_{p^*}\big).
\end{aligned}
```

Every active compute build $a$ exposes a conservative remaining wall-time estimate $\hat{r}_a$ (used for UI ETAs, batch makespan scoring, active-host core-concentration waits, and live slack computation), bounded below by an anti-optimism floor ($`E = \hat{d}_a`$ when positive, else $`D_{\mathrm{prof}}`$):

```math
\hat{r}_a = \begin{cases}
  5.0\text{s} & \text{if } \mathrm{is\_in\_safe\_tail}(a), \\
  \max\!\Big(1.0\text{s},\; \hat{r}_{\mathrm{phase},a},\; \mathrm{floor}_a(E)\Big) & \text{if matched in } \texttt{PhaseProgressProfile}, \\
  \max\!\Big(1.0\text{s},\; \hat{d}_a - t_{\mathrm{elapsed},a},\; \mathrm{floor}_a(\hat{d}_a)\Big) & \text{if } \hat{d}_a > 0 \;\land\; t_{\mathrm{elapsed},a} \le \hat{d}_a \text{ (unphased)}, \\
  \max\!\big(1.0\text{s},\; 0.5\,t_{\mathrm{elapsed},a}\big) & \text{otherwise,}
\end{cases}
\qquad
\mathrm{floor}_a(E) = \begin{cases}
  0.25\,E & \text{if } E > 0 \;\land\; t_{\mathrm{elapsed},a} \le E, \\
  0.5\,t_{\mathrm{elapsed},a} & \text{otherwise.}
\end{cases}
```

When active compute builds are running, `plan_ready_batch` avoids starving the highest-priority ready build `top` in two complementary cases:

- **Under-floor core hold**: Let $`f_{\min,\mathrm{top}}`$ be `top`'s effective pool core footprint at $`c_{\min,\mathrm{top}}`$ (`top.min_footprint`, equal to $`c_{\min,\mathrm{top}}`$ normally and the oversubscriber's empirical footprint for oversubscribers). If $`f_{\min,\mathrm{top}} > 1`$ and $`C_{\text{avail}} < f_{\min,\mathrm{top}}`$, `nix-pacer` holds those free cores rather than launching `top` below its floor. Before returning `WaitForCores`, it scans the remaining ready queue for a backfill build fitting both $`C_{\text{avail}}`$ and $`B_{\text{admit}}`$ at its own $`c_{\min}`$ that either has $`c_{\min} = 1`$ or is predicted to finish within $`1.05 \times t_{\text{next\_done}}`$ of the earliest active compute build.
- **Active-host core-concentration wait**: Even when $`C_{\text{avail}} \ge f_{\min,\mathrm{top}}`$ and `top` fits RAM right now at $`c_{\mathrm{now}}`$, `nix-pacer` sorts active compute builds by ascending $`\hat{r}_a`$ up to a hard cap $`\mathrm{MAX\_CORE\_WAIT} = 90\text{s}`$. For each prefix of $m$ active builds finishing within $`w_m = \hat{r}_m \le 90\text{s}`$, it predicts the core count $`c_{\mathrm{later}}`$ that `top` will actually receive once those $m$ builds release their cores and memory: when `top` is the lone ready build it expands directly up to $`B_{\text{solo}}`$ (when $m$ clears all active compute builds) or $`B_{\text{pool}}`$, bounded by `top`'s upper core limit and combined RAM headroom; when ready siblings exist, it queries the non-recursive batch selector on the hypothetical post-wait state so `top` never waits for cores that will immediately be shared with ready peers. If $`c_{\mathrm{later}} > c_{\mathrm{now}}`$ and waiting wins decisively under a $1.5\times$ wait-overrun safety margin:

```math
1.5\,w_m + T_{\mathrm{top}}(c_{\mathrm{later}}) \le 0.90\,T_{\mathrm{top}}(c_{\mathrm{now}})
\;\land\;
T_{\mathrm{top}}(c_{\mathrm{now}}) - \big(w_m + T_{\mathrm{top}}(c_{\mathrm{later}})\big) \ge 15.0\text{s},
```

`nix-pacer` holds for core concentration instead of locking `top` into a small leftover sliver. Before returning `WaitForCores`, it allows **strictly duration-bounded backfill** ($`T_j(c_j) \le 1.05\,w_m`$—never an unbounded `1c` job that could delay concentrated or solo execution). Because overrun estimates grow as $`0.5\,t_{\text{elapsed}}`$ alongside the $`90\text{s}`$ cap, active-host waiting is completely stateless and starvation-free.

#### RAM-Blocked Skipping

When $`C_{\text{avail}} \ge f_{\min,\mathrm{top}}`$ but current admission headroom $`B_{\text{admit}}`$ cannot fit `top` at $`c_{\min,\mathrm{top}}`$, `nix-pacer` does not crush `top` below $`c_{\min,\mathrm{top}}`$ and does not stall smaller ready peers: it skips `top` in this batch so lower-RAM peers that fit cleanly can run immediately, while `DrainController::ReservedGiant` drains siblings for `top` after $60\text{s}$ using `top`'s predicted RAM at $`c_{\min,\mathrm{top}}`$.

#### Joint-RAM Batch Width Search, Idle-Core Tail Accounting & Idle-Host Solo Concentration

**Intuition before the equations**: Choosing batch width $k$ trades two opposing inefficiencies. Running too few builds wastes cores on each build's serial phases (Amdahl's law) and delays downstream unlocks; running too many builds dilutes cores across a dominant bottleneck or creates an **idle tail** where short siblings finish early and leave freed cores idle behind one long job. Evaluating each feasible width $`k \in \{1, \dots, |Q|\}`$ via the maximum of four physical lower bounds captures every trade-off cleanly:

1. **Batch critical path ($`M_{\mathrm{cp}}(k)`$)**: The slowest build launched in this batch plus its downstream work—penalizing widths that starve a critical-path build of cores.
2. **Deferred-wave lower bound ($`M_{\mathrm{def}}(k)`$)**: Eligible ready builds left out of the batch cannot start until the earliest finish $`t_{\text{next}}(k)`$, and every prefix sharing a downstream tail must clear both the pool's core capacity and its concurrent job-slot cap ($`S_m`$)—penalizing widths that leave heavy ready work sitting idle.
3. **Active-build floor ($`M_{\mathrm{act}}`$)**: The longest already-running build.
4. **Total work with unfillable idle-core tail ($`W_{\text{tail\_idle}}(k)`$)**: Sum of batch work, unallocated pool cores, active/unstarted work, *plus* core-seconds left idle after shorter batch siblings exit before the slowest job $m^*$—discounting only independent unstarted work not blocked behind $m^*$.

Finally, on an idle host (`active_compute == 0`), evaluating $k = 1$ at the full solo budget $`B_{\text{solo}}`$ with a **Solo-margin guard** eliminates the sharp cliff between 1 and 2 ready jobs: a 20-minute build paired with a 10-second `1c` leaf sibling runs `Solo` at `32c` instead of locking into `[29c, 1c]` for 20 minutes, while balanced pairs (two 15-minute builds) still split cleanly at `[15c, 15c]`.

Eligible packable builds $`Q`$ (in descending priority order, bounded by remaining cores, $`B_{\text{admit}}`$, job slots, oversubscriber footprints, and at most one heavy build under `Yellow`) are evaluated across every feasible batch width $`k \in \{1, \dots, |Q|\}`$.

For each width $`k`$, `nix-pacer` seeds every job $`i \in \{1, \dots, k\}`$ at $`c_i = c_{\min,i}`$ (subtracting its core footprint and predicted RAM $`\hat{P}_i(c_{\min,i})`$ from remaining cores and RAM), then assigns remaining cores one by one up to each build's full resolved upper bound $`u_i`$ (subject to remaining cores and joint RAM headroom) to the build maximizing priority-weighted marginal wall-time reduction:

```math
i^* = \arg\max_{i \in \{1,\dots,k\}} \left[ \mathrm{clamp}\!\left(\frac{\mathrm{Priority}_i}{\mathrm{Priority}_{\max}},\; 0.10,\; 1.0\right) \cdot \Delta T_i(c_i) \right]
```

Allocating up to full $`u_i`$ ensures pool cores are never stranded idle and prevents bimodal builds (parallel compiles with serial configure/link/check phases) from being artificially throttled when shorter siblings wait.

For eligible ready builds $`D_k = \{j \in \text{ready} \setminus Q_k : \hat{P}_j(c_{\min,j}) \le B_{\text{admit}}\}`$ ordered by descending downstream lower bound $`q_j = L_{\mathrm{down}}(j, B_{\text{pool}})`$, with earliest launch opening $`t_{\text{next}}(k) = \min(\min_{i \le k} T_i(c_i),\; \min_{a \in \mathrm{active}} \hat{r}_a)`$, effective slot cap $`S_m = \min(S_{\text{total}}, m)`$, and slowest batch job $`m^* = \arg\max_{i \le k} T_i(c_i)`$ finishing at $`T_{\max}(k)`$, each width $k$ is scored by $`(\mathrm{Makespan}(k),\; \overline{T}(k))`$:

```math
\begin{aligned}
M_{\mathrm{cp}}(k) &= \max_{i \le k}\Big(T_i(c_i) + L_{\mathrm{down}}(i, B_{\text{pool}})\Big), \qquad
M_{\mathrm{act}} = \max_{a \in \mathrm{active}} \hat{r}_a, \\[4pt]
t_{\text{wave}}(m) &= \max\!\left(
  \frac{\sum_{j \le m} c_{\min,j}\, T_j(c_{\min,j})}{B_{\text{pool}}},\;
  \frac{\sum_{j \le m} T_j(\min(u_j, B_{\text{pool}}))}{S_m},\;
  \frac{1}{2}\sum_{j \le m}\!\left(\sqrt{\frac{t_{\mathrm{serial},j}}{S_m}} + \sqrt{\frac{w_{\mathrm{par},j}}{B_{\text{pool}}}}\right)^2
\right), \\[4pt]
M_{\mathrm{def}}(k) &= \max_{1 \le m \le |D_k|} \Big(t_{\text{next}}(k) + \max\big(T_{d_m}(\min(u_{d_m}, B_{\text{pool}})),\; t_{\text{wave}}(m)\big) + q_m\Big), \\[4pt]
W_{\mathrm{batch}}(k) &= \sum_{i \le k} f_i\, T_i(c_i), \qquad
W_{\mathrm{idle}}(k) = C_{\mathrm{rem}}(k) \cdot \min_{i \le k} T_i(c_i), \\[4pt]
W_{\text{act,in}}(k) &= \sum_{a \in \mathrm{active}} f_a \cdot \min(\hat{r}_a,\; T_{\max}(k)), \\[4pt]
G_{\text{gap}}(k) &= \max\!\big(0,\; B_{\text{pool}}\,T_{\max}(k) - W_{\mathrm{batch}}(k) - W_{\mathrm{idle}}(k) - W_{\text{act,in}}(k)\big), \\[4pt]
W_{\text{unstarted}}(k) &= \sum_{j \in \mathrm{unstarted} \setminus Q_k} c_{\min,j}\, T_j(c_{\min,j}), \qquad
W_{\text{unstarted},1}(k) = \sum_{j \in \mathrm{unstarted} \setminus Q_k} T_j(1), \\[4pt]
W_{\text{blocked}}(k) &= W_{\text{unstarted}}(k) \cdot \mathrm{clamp}\!\left(\frac{W_{\mathrm{down}}(m^*)}{\max(W_{\text{unstarted},1}(k),\; 10^{-6})},\; 0,\; 1\right), \\[4pt]
W_{\text{tail\_idle}}(k) &= \max\!\Big(0,\; G_{\text{gap}}(k) - \max\big(0,\; W_{\text{unstarted}}(k) - W_{\text{blocked}}(k)\big)\Big), \\[4pt]
W_{\mathrm{rest}}(k) &= W_{\text{unstarted}}(k) + \sum_{a \in \mathrm{active}} f_a\, \hat{r}_a, \\[4pt]
\mathrm{Makespan}(k) &= \max\!\left(M_{\mathrm{cp}}(k),\; M_{\mathrm{def}}(k),\; M_{\mathrm{act}},\; \frac{W_{\mathrm{batch}}(k) + W_{\mathrm{idle}}(k) + W_{\text{tail\_idle}}(k) + W_{\mathrm{rest}}(k)}{B_{\text{pool}}}\right), \qquad
\overline{T}(k) = \frac{1}{k}\sum_{i \le k} T_i(c_i).
\end{aligned}
```

**Idle-host $k = 1$ Solo scoring & Solo-margin guard**: When zero compute builds are active (`active_compute == 0`), the $k = 1$ candidate is evaluated against the full solo budget $`B_{\text{solo}}`$ (bounded by `resolve_core_bounds` under $`B_{\text{solo}}`$ and `admit_budget_bytes`, tagged `AllocationReason::Solo`, with work bound $`T_1(c_1) + W_{\text{unstarted}}(1) / B_{\text{pool}}`$ because the solo job occupies the entire machine for $`T_1(c_1)`$). Whenever $`k = 1 < |Q|`$ assigns cores above $`c_{\mathrm{eff}}(1, 0.35)`$ while ready siblings exist, `nix-pacer` selects Solo over the best multi-job width $`k_{\text{multi}}^* \ge 2`$ only when Solo saves meaningfully:

```math
\Delta M = \mathrm{Makespan}(k_{\text{multi}}^*) - \mathrm{Makespan}(\text{solo}), \qquad
\Delta M \ge 10.0\text{s} \;\lor\; \Delta M \ge 0.05\,\mathrm{Makespan}(k_{\text{multi}}^*).
```

#### Atomic Batch Commit

`AdmissionController` walks the winning batch in order against running virtual headroom (`rem_admit_bytes`, `rem_direct_bytes`, `rem_cores` using `solo_cores` when `AllocationReason::Solo` and `pool_cores` otherwise, and pacing gates), committing each build at `sizer`'s exact core count. If item $`i > 0`$ triggers `YellowPacing` or `ArcRampPacing`, item `0` still launches with its balanced batch width so the remaining cores stay reserved for item `1` once the short pacing window clears.

**Illustrative behavior on a 32-thread host ($`B_{\text{green}} = 30`$, $`B_{\text{solo}} = 32`$, $`g_{\text{host}} = 7`$):**
- 2 long heavy builds alongside 6 short builds $\rightarrow$ `[15, 15]` (batch width selection concentrates cores on the heavy builds instead of diluting them beside short peers).
- 1 long parallel build alongside 1 tiny 1-core leaf sibling on an idle host $\rightarrow$ `Solo [32]` (idle-host Solo concentration avoids leaving 3 cores idle for the entire build after the 1-core sibling finishes).
- 4 ready C++ builds of equal weight $\rightarrow$ `[8, 8, 7, 7]` (each clears its `7c` floor, overlapping serial phases cleanly).
- 1 unprofiled choke-point prerequisite blocking 20+ packages plus 2 ready parallel siblings $\rightarrow$ `[16, 8, 6]` (cold-start choke-point floor protects the prerequisite on Run 1).
- 1 large profiled build arriving with `10c` free while 2 active builds have `~30s` remaining $\rightarrow$ holds briefly and launches concentrated at `32c` once active builds exit rather than locking into `10c`.
- 3 active builds occupying `24c` (`6c` free) with a big parallel build next in line (`min = 7c`) plus a ready `SingleCore` tool $\rightarrow$ holds the `6c` against launching the big build starved, and backfills the `SingleCore` tool (`1c`) immediately.
- 6 ready sub-second wrappers alongside 4 C++ builds $\rightarrow$ wrappers launch immediately on the `0c` fast lane without reducing the C++ wave below `[8, 8, 7, 7]`.
- Lone straggler or drained `exclusive` build $\rightarrow$ up to `32` cores (clamped by `max_useful_cores` and RAM).

### Host-Contextualized OOM Core Cap with Clean-Streak Decay

After a recorded OOM at $`c_{\text{oom}}`$ cores on a host with $`M_{\text{oom}}`$ RAM, `effective_oom_cores_cap` limits cores to:

```math
C_{\text{oom}} = \begin{cases}
  \text{none} & \text{if } \text{clean\_streak} \ge 3 \;\land\; \text{oom\_rate} < 0.15, \\
  \text{none} & \text{if } M_{\text{host}} \ge 1.5 \cdot M_{\text{oom}}, \\
  \max\!\big(1,\; \lfloor c_{\text{oom}} / 2 \rfloor\big) & \text{otherwise.}
\end{cases}
```

Thus a one-off transient OOM heals automatically after 3 consecutive clean builds, and an OOM recorded on a small laptop never throttles a large workstation.

---

## 4. Memory Conservation, ZFS ARC, Tail-Phase Release & Admission Control

### Why Naive `MemAvailable >= Peak` Fails

Four real-world Linux behaviors break a naive free-RAM admission check:

1. **Launch-burst overcommit**: Freshly launched compilers use almost no RAM for the first 5–30 seconds and spike minutes later during LTO linking. Checking only live `MemAvailable` admits four $20\text{ GiB}$ builds back-to-back on a $64\text{ GiB}$ host before the first one finishes unpacking. `nix-pacer` therefore subtracts every active build's **unmaterialized forecast** from effective RAM.
2. **Swap topology asymmetry (`ram_commit` vs. `live_commit`)**: Profiling needs a package's *canonical working set* (anonymous pages + swapped pages, independent of how much swap happened to trigger), whereas admission conservation must measure *physical RAM currently materialized*—counting compressed `zram` pages at their real RAM cost while counting off-RAM disk swap as `0` physical RAM.
3. **Hidden ZFS ARC & eviction lag**: OpenZFS ABD buffers are invisible to Linux `MemAvailable`, so ignoring ARC wastes tens of GiB on ZFS workstations; conversely, launching several multi-GiB builds instantly into warm ARC outruns ARC eviction threads and triggers premature pressure spikes. `nix-pacer` credits discounted reclaimable ARC and spaces ARC-reclaim launches by $9\text{s}$.
4. **Stranded tail-phase resources**: Holding 15 cores and $20\text{ GiB}$ of unmaterialized RAM while a finished build spends 45 seconds running `strip` and `patchelf` stalls the next wave unnecessarily. Sticky safe-tail release unlocks both cores and unmaterialized RAM strictly after compilation finishes—without touching `installPhase`, where packages can still launch parallel doc/asset builds.

### Effective RAM & ZFS ARC Accounting

When `/proc/spl/kstat/zfs/arcstats` is present, reclaimable ARC above both the floor `c_min` and pinned `dnode_size` metadata is:

```math
R_{\text{arc}} = \max\!\Big(0,\; \text{arc\_size} - \max(\text{arc\_c\_min},\; \text{arc\_dnode\_size})\Big)
```

Effective available RAM for pressure band $b$ is:

```math
E_{\text{ram}}(b) = \max\!\Big(0,\; \text{MemAvailable} + \alpha(b)\cdot R_{\text{arc}} - R_{\text{reserve}}(M)\Big),
\qquad
\alpha(b) = \begin{cases}
  0.70 & \text{if } b = \text{Green}, \\
  0.55 & \text{if } b \in \{\text{Yellow}, \text{Red}, \text{Critical}\}.
\end{cases}
```

On non-ZFS hosts, $`R_{\text{arc}} = 0`$.

### Physical-RAM Commit Across Swap Topologies

For each cgroup v2 build sample, `nix-pacer` distinguishes canonical working set (for profiling) from physical RAM materialized right now (for admission conservation):

```math
\begin{aligned}
\text{anon\_commit} &= \text{anon} + \text{shmem} + \text{kernel\_stack} + \text{pagetables} + \text{slab\_unreclaimable} \\[4pt]
\text{live\_commit} &= \text{anon\_commit} + \text{swap\_current} \qquad\text{(canonical working set; excludes file cache \& zswap)} \\[4pt]
f_{\text{zram}} &= \mathrm{clamp}\left(\frac{\text{zram\_mem\_used}}{\text{zram\_used} + \text{disk\_used}},\; 0,\; 1\right) \\[4pt]
\text{ram\_commit} &= \text{anon\_commit} + \text{zswap} + \mathrm{round}\big(\text{swap\_current} \cdot f_{\text{zram}}\big)
\end{aligned}
```

When `/sys/block/zram*/mm_stat` is hidden by container sysfs, `zram_mem_used` conservatively defaults to $`0.5 \cdot \text{zram\_used}`$.

### Unmaterialized Commit & Safe Tail-Phase Resource Release

`compute_headroom` subtracts the unmaterialized forecast of all active builds. Once a build enters a strictly post-compile packaging/stripping phase (`is_safe_tail_phase`: `fixupPhase`, `distPhase`, `stripPhase`, `pythonOutputDistPhase`), `ActiveBuild::update_phase` latches `in_safe_tail = true`, releasing **both** its unmaterialized RAM forecast and its excess core footprint:

```math
\begin{aligned}
\text{ram\_used}_j &= \begin{cases}
  0 & \text{if } t_{\text{elapsed},j} < 5\text{s} \quad (\text{memory warmup window}), \\
  \text{ram\_commit}_j & \text{otherwise (with slice-proportional fallback only if per-drv cgroups are unavailable)},
\end{cases} \\[4pt]
F_j &= \begin{cases}
  \min\!\big(\hat{P}_j,\; \max(\text{ram\_used}_j,\; 512\text{ MiB})\big) & \text{if } \mathrm{is\_in\_safe\_tail}(j), \\
  \hat{P}_j & \text{otherwise},
\end{cases} \\[4pt]
f_j &= \begin{cases}
  0 & \text{if } \text{build } j \text{ is fast-lane}, \\
  \min(1,\; \text{effective\_core\_footprint}_j) & \text{if } \mathrm{is\_in\_safe\_tail}(j), \\
  \text{effective\_core\_footprint}_j & \text{otherwise},
\end{cases} \\[4pt]
\text{Unmat} &= \sum_{j \in \text{active}} \max(0,\; F_j - \text{ram\_used}_j), \qquad
B_{\text{admit}} = \max\!\big(0,\; E_{\text{ram}}(b) - \text{Unmat}\big).
\end{aligned}
```

Once latched, `in_safe_tail` persists across benign custom post-fixup hooks (such as `postPatchMkspecs`, `postFixup`, `wrapQtAppsHook`, or `autoPatchelfHook`) so custom packaging hooks never cause the build to snap back to full core/RAM reservation mid-tail. If a derivation subsequently enters an explicit compute or check phase (`is_compute_reentry_phase`, such as `installCheckPhase`, `checkPhase`, `pytestCheckPhase`, `buildPhase`, `installPhase`, or `configurePhase`), `in_safe_tail` resets to `false` and restores the full core and RAM footprint automatically. Entering a safe tail phase also triggers an immediate dispatch pass so released cores are put to work without waiting for the next timer tick.

> **Why `installPhase` is excluded from tail-phase release:** Real builds (such as `eigen` running parallel Doxygen documentation builds inside `installPhase`) can spawn heavy parallel work during `installPhase`. Releasing cores and unmaterialized RAM strictly in post-install packaging/stripping phases unblocks queued builds immediately without risking CPU or memory collisions.

### Warm-ARC Ramp Pacing

Let remaining direct (non-ARC) RAM and the host-RAM-scaled reclaim threshold be:

```math
D_{\text{rem}} = \max\!\Big(0,\; \max\!\big(0,\; \text{MemAvailable} - R_{\text{reserve}}(M)\big) - \text{Unmat}\Big),
\qquad
R_{\text{pace}}(M) = \min\!\big(4\text{ GiB},\; \lfloor 0.10\,M \rfloor\big).
```

A candidate requires ARC reclaim pacing iff:

```math
\neg\text{is\_fast\_lane}
\;\land\; \hat{P} \ge 1\text{ GiB}
\;\land\; \hat{P} > D_{\text{rem}}
\;\land\; R_{\text{arc}} > R_{\text{pace}}(M).
```

Consecutive ARC-reclaim launches are paced by $9\text{s}$ (`ArcRampPacing`). Exempting fast-lane (`Fetch` and `Lightweight`) and sub-$1\text{ GiB}$ builds guarantees warm ARC never stalls downloads or lightweight derivations.

### Solo Progress, Disk-Only Swap Headroom & Anti-Starvation

- **Disk-only solo swap headroom**: Off-RAM spill capacity strictly excludes in-RAM `zram`:

```math
S_{\text{solo}} = \begin{cases}
  \left\lfloor \dfrac{\max\!\big(0,\; \text{disk\_free} - \lfloor 0.15\,\text{disk\_total}\rfloor\big)}{2} \right\rfloor & \text{if } \text{disk\_total} > 0, \\
  0 & \text{otherwise.}
\end{cases}
```

- **Solo swap admission**: When zero compute builds are active and no other ready job fits directly in RAM, a large build with resolved upper core bound $`u_i \ge 1`$ may spill into $`B_{\text{admit}} + S_{\text{solo}}`$ at up to $`\min(u_i,\; \max(2,\; \lfloor u_i / 2 \rfloor))`$ cores (waiting up to $60\text{s}$ if pressure is `Red`/`Critical`).
- **Per-derivation starvation guard**: If the same lone candidate still cannot fit for $120\text{s}$ while swap is below its safety limit ($< 85\%$ disk swap, $< 90\%$ zram, or not memory-exhausted on swapless hosts), `nix-pacer` admits it solo with forced progress capped at $2$ cores (swapless/`ZramOnly`) or $4$ cores (`DiskOnly`/`Hybrid`).
- **Reserved-giant / `force_solo` drain**: If the highest-priority ready compute job is blocked by running siblings for $60\text{s}$ (either `force_solo`, or $`E_{\text{ram}} \ge \hat{P}(c_{\min}) > B_{\text{admit}}`$), `DrainController` transitions to `ReservedGiant` using the build's predicted RAM at $`c_{\min}`$ (`min_parallel_cores`) and pauses competing launches until siblings drain enough memory for the giant build to launch cleanly.

---

## 5. Pressure State Machine, Cgroup-Scoped I/O PSI & Hysteresis

### Three Failure Modes Solved

1. **Global I/O PSI poisoning**: On desktop workstations, an unrelated `io_uring` app or a backup scrubbing a separate HDD pool can push global `/proc/pressure/io` above 50–80% while NVMe Nix builds are idle. `PressureController` therefore reads cgroup-scoped `nix-build.slice/io.pressure` directly and accepts global I/O PSI only when corroborated by memory PSI or active swapout.
2. **Band flapping**: Instantaneous threshold checks oscillate rapidly between `Green` and `Yellow` as linkers spike and drop. `nix-pacer` escalates immediately on alarm, but steps down strictly one band at a time only after continuous dwell (`15s`/`20s`/`30s`) with both calm PSI and extra RAM padding $`\Delta_{\text{pad}}`$.
3. **The ZFS "Yellow trap"**: Because ARC credit tightens from $`\alpha(\text{Green}) = 0.70`$ to $`\alpha(\text{Yellow}) = 0.55`$ on entering `Yellow`, testing `Yellow -> Green` exit against `Yellow`'s reduced ARC credit could hold a ZFS host permanently in `Yellow` after pressure subsides. Evaluating exit conditions against the **target band's** effective RAM $`E_{\text{ram}}(b')`$ eliminates the trap cleanly.

```mermaid
stateDiagram-v2
  [*] --> Green
  Green --> Yellow: Immediate escalation on RAM, swap, or build PSI
  Yellow --> Red: Immediate escalation on severe pressure
  Red --> Critical: Immediate escalation on critical mem PSI or swap
  Critical --> Critical: 15s sustained with >=2 compute jobs - preempt victim
  Critical --> Red: 30s dwell at Red ARC credit + calm PSI and RAM
  Red --> Yellow: 20s dwell at Yellow ARC credit + calm PSI and RAM
  Yellow --> Green: 15s dwell at Green ARC credit + calm PSI and RAM
```

### Effective Build I/O PSI

`PressureController` resolves build I/O pressure $`\text{IO}_{\text{eff}}`$ as:

```math
\text{IO}_{\text{eff}} = \begin{cases}
  \text{build\_io\_psi.full\_avg10} & \text{if cgroup } \texttt{io.pressure} \text{ is readable}, \\
  \text{global\_io\_psi.full\_avg10} & \text{if corroborated by } \text{PSI}_{\text{mem,some10}} \ge 2.0 \;\lor\; \text{PSI}_{\text{mem,full10}} \ge 0.5 \;\lor\; r_{\text{swapout}} \ge 1\text{ MiB/s}, \\
  0.0 & \text{otherwise.}
\end{cases}
```

Here $`r_{\text{swapout}} = \max(0, \Delta \text{disk\_swap\_used}) / \Delta t`$ evaluated over consecutive samples with $0 < \Delta t \le 30\text{s}$.

### Host-Scaled Headroom Thresholds

Base RAM headroom thresholds scale linearly with `MemTotal` ($M$) with low-RAM floors valid down to $2\text{–}4\text{ GiB}$ VMs, and tighten by $1.35\times$ on swapless hosts (`SwapKind::None`):

```math
\begin{aligned}
\theta_{\text{red}} &= \max(128\text{ MiB},\; 0.03\,M), &
\theta_{\text{low}} &= \max(256\text{ MiB},\; 0.06\,M), &
\theta_{\text{yellow}} &= \max(512\text{ MiB},\; 0.12\,M), \\
\theta_{\text{green}} &= \max(768\text{ MiB},\; 0.18\,M), &
\Delta_{\text{pad}} &= \max(128\text{ MiB},\; 0.02\,M), &
\theta' &= 1.35\,\theta \quad (\text{when swapless}).
\end{aligned}
```

### Escalation & Hysteresis Exit Rules

Escalation (`Green -> Yellow -> Red -> Critical`) occurs immediately on any tick where PSI, RAM headroom, or swap-topology alarms trigger:

| Band | PSI Escalation *(when PSI readable)* | `DiskOnly` / `Hybrid` RAM & Swap Escalation | `ZramOnly` Escalation | `None` (Swapless, $1.35\times$ tightened) |
| --- | --- | --- | --- | --- |
| **`Yellow`** | $`\text{mem}_{\text{some10}} \ge 10`$ or $`\text{mem}_{\text{full10}} \ge 2`$ or $`\text{IO}_{\text{eff}} \ge 40`$ | $`E_{\text{ram}} < \theta_{\text{low}}`$ (or $`<\theta_{\text{yellow}}`$ w/o PSI), or $`s_{\text{disk}} \ge 0.20`$ with ($`E_{\text{ram}} < \theta_{\text{yellow}}`$ or $`\text{mem}_{\text{some10}} \ge 5`$) | $`E_{\text{ram}} < \theta_{\text{yellow}}`$, or $`s_{\text{zram}} \ge 0.60`$ with ($`E_{\text{ram}} < \theta_{\text{green}}`$ or $`\text{mem}_{\text{some10}} \ge 5`$) | $`E_{\text{ram}} < \theta'_{\text{yellow}}`$ |
| **`Red`** | $`\text{mem}_{\text{some10}} \ge 25`$ or $`\text{mem}_{\text{full10}} \ge 8`$ or $`\text{mem}_{\text{some60}} \ge 15`$ or $`\text{IO}_{\text{eff}} \ge 65`$ | $`E_{\text{ram}} < \theta_{\text{red}}`$ (or $`<\theta_{\text{low}}`$ w/o PSI), or $`s_{\text{disk}} \ge 0.40`$ with ($`E_{\text{ram}} < \theta_{\text{yellow}}`$ or $`\text{mem}_{\text{some10}} \ge 10`$) | $`E_{\text{ram}} < \theta_{\text{low}}`$, or $`s_{\text{zram}} \ge 0.80`$ with ($`E_{\text{ram}} < \theta_{\text{yellow}}`$ or $`\text{mem}_{\text{some10}} \ge 10`$) | $`E_{\text{ram}} < \theta'_{\text{low}}`$ |
| **`Critical`** | $`\text{mem}_{\text{full10}} \ge 25`$ or $`\text{mem}_{\text{full60}} \ge 12`$ | $`s_{\text{disk}} \ge 0.65`$ with ($`E_{\text{ram}} < \theta_{\text{low}}`$ or $`\text{mem}_{\text{full10}} \ge 8`$), or ($`E_{\text{ram}} < \theta_{\text{red}}`$ w/o PSI) | $`E_{\text{ram}} < \theta_{\text{red}}`$, or $`s_{\text{zram}} \ge 0.95`$ with ($`E_{\text{ram}} < \theta_{\text{low}}`$ or $`\text{mem}_{\text{full10}} \ge 8`$) | $`E_{\text{ram}} < \theta'_{\text{red}}`$ |

### Target-Band Hysteresis De-Escalation

De-escalation steps down **strictly one band at a time** after continuous dwell ($30\text{s}$ `Critical -> Red`, $20\text{s}$ `Red -> Yellow`, $15\text{s}$ `Yellow -> Green`). When testing whether band $b$ may step down to $`b' = \text{step\_down\_one}(b)`$, `PressureController` evaluates both raw escalation and the exit condition using the **target band's** effective RAM $`E_{\text{ram}}(b')`$.

Exit thresholds require calm PSI (`Yellow`: $`\text{mem}_{\text{some10}} < 4`$, $`\text{mem}_{\text{full10}} < 0.5`$, $`\text{IO}_{\text{eff}} < 20`$; `Red`: $`\text{mem}_{\text{some10}} < 10`$, $`\text{mem}_{\text{full10}} < 2`$, $`\text{mem}_{\text{some60}} < 8`$, $`\text{IO}_{\text{eff}} < 35`$; `Critical`: $`\text{mem}_{\text{full10}} < 8`$) plus RAM above the band floor plus $`\Delta_{\text{pad}}`$ and swap below its release threshold (`< 0.15`/`0.35`/`0.55` disk, `< 0.50`/`0.70`/`0.85` zram—or ample RAM so cold idle swap never sticks).

### Slack-Aware Preemption & Memory Exhaustion Halt

**Why slack-aware victim selection instead of youngest-first?** When `Critical` memory pressure triggers with two or more compute builds running, always killing the youngest build can abort a critical-path compiler bottleneck that started 10 seconds after a non-critical leaf package—delaying the entire closure makespan. Computing instantaneous schedule slack across the live DAG lets `select_preemption_victim` shed high-slack side branches first while protecting zero-slack critical-path builds.

- **Live schedule slack (`BuildDag::update_active_slacks`)**: On every $500\text{ms}$ system poll, `SchedulerEngine` evaluates the live makespan horizon $H$ over all running and unstarted (`Pending`, `Ready`, `RetryWait`) nodes and assigns each running build $a$ its non-negative schedule slack:

```math
H = \max\!\left(\max_{a \in \mathrm{Running}} \big(\hat{r}_a + CP_{\mathrm{down}}(a)\big),\; \max_{u \in \mathrm{Unstarted}} CP(u)\right), \qquad
\mathrm{slack}_a = \max\!\Big(0,\; H - \big(\hat{r}_a + CP_{\mathrm{down}}(a)\big)\Big).
```

- **Critical preemption (`select_preemption_victim`)**: If `Critical` persists continuously for $15\text{s}$ with $\ge 2$ active compute builds (excluding fast-lane builds) and no preemption in flight or in its $30\text{s}$ post-preemption cooldown, `select_preemption_victim` filters eligible candidates (non-exclusive, non-`force_solo`, non-fast-lane, not already preempting). Among candidates holding `live_commit >= 1 GiB`, it selects the victim minimizing effective makespan cost:

```math
\mathrm{Cost}_{\mathrm{preempt}}(a) = \max\!\big(0,\; t_{\mathrm{elapsed},a} - \mathrm{slack}_a\big),
```

  breaking ties by ascending $`t_{\mathrm{elapsed},a}`$, descending `live_commit`, and lexicographically ascending `drv_path` (falling back to largest `live_commit`, then descending cost, if no eligible build holds $\ge 1\text{ GiB}$). Preemption does not consume a retry attempt.
- **Memory exhaustion halt (`is_memory_exhausted`)**: When zero builds are active, launches pause if $`\text{MemAvailable} + R_{\text{arc}} < \theta_{\text{red}}`$ (on `DiskOnly`/`Hybrid` when $`s_{\text{disk}} \ge 0.90`$; on `ZramOnly` unconditionally or when $`s_{\text{zram}} \ge 0.95`$ and below $`\theta_{\text{low}}`$; on swapless hosts unconditionally).

---

## 6. Fast Quiet-Host Gate (`quietGate`)

**Why not `loadavg`?** Gating PGO builds on 1-minute `loadavg` suffers from exponential decay $`L(t) = L_0 e^{-t/60}`$: draining a busy 32-thread host from load $28$ to $4$ wastes $60 \ln(28/4) \approx 117\text{s}$ while CPUs sit completely idle, and uninterruptible D-state disk I/O inflates `loadavg` even at 0% CPU.

When an `exclusive` build with `quietHost = true` has drained all active builds to $0$, `DrainController::is_host_quiet` evaluates a fast 3-tier gate:

1. **CPU PSI gate (primary stall signal)**: Requires `/proc/pressure/cpu` `some.avg10 < maxCpuPsiSome10` (default $5.0$; skipped if CPU PSI is unavailable).
2. **Active CPU utilization gate**: If `maxLoadAvg1m` is explicitly configured in policy, requires `loadavg_1m < maxLoadAvg1m`; otherwise checks the **5-second rolling `/proc/stat` CPU busy ratio** (`< maxCpuBusyRatio`, default $0.15$), seeded at probe initialization and computed with `saturating_sub` to ignore SMP `iowait` tick regressions.
3. **Startup / non-Linux fallback**: On tick-0 startup before two `/proc/stat` samples exist, if Linux CPU PSI is present and calm, `nix-pacer` passes without falling back to `loadavg_1m / T` so D-state storage tasks never falsely block quiet entry; it falls back to `loadavg_1m / T` only when both `/proc/stat` and CPU PSI are unavailable.

Total waiting is bounded by `maxWaitSeconds` (default $180\text{s}$) so an active desktop never deadlocks the build.

---

## 7. Static Classification (`BuildKind`), Empirical Timing & Memory Regression

### From Run 1 Cold Start to Run N Convergence

Every `pkg_key` moves through a continuous learning lifecycle without requiring manual hints:

1. **Run 1 (Cold Start)**: Static `.drv` analysis assigns a `BuildKind` with conservative initial memory, timing, and core-ceiling priors—immediately separating fast-lane wrappers, single-core wheels, standard compiles, and heavy GPU/PGO builds.
2. **Runs 1–2 (Single-Point Learning)**: After the first build completes, `nix-pacer` anchors peak working-set commit, updates `(serial_sec, parallel_work_sec)` via contention-damped EWMA, and refreshes remaining unstarted stages of that `pkg_key` within the same run via `refresh_pkg_policy`.
3. **Runs 3+ (Calibrated Profiles & Safe Optimization)**: Once observations span distinct core counts ($`c_{\max}/c_{\min} \ge 1.5`$), upper-envelope Theil-Sen fits a per-core memory slope; measured 2-second `peak_active_cores` bounds `max_useful_cores`; and asymmetric hysteresis promotes persistently serial packages while re-probing automatically if upstream parallelism improves.

### Mid-Run Policy, Heaviness & Timing Refresh

Whenever a build completes and updates `pkg_profiles` in SQLite (`commit_completion_and_notify`), `SchedulerEngine` invokes `BuildDag::refresh_pkg_policy` across all still-unstarted (`Pending`, `Ready`, `RetryWait`) nodes matching `pkg_key` before dispatching unblocked dependents:

- **Bidirectional `is_mem_heavy` promotion & demotion**: Re-evaluates `is_mem_heavy` against live host RAM $M$ using the updated profile—demoting nodes whose cold-start `BuildKind` (`big-parallel`, `cuda`) over-predicted RAM (unlocking `Yellow` co-scheduling mid-run) and promoting `standard` nodes whose first observed sample exceeded the host's heavy threshold.
- **`Manual` rule preservation**: Nodes governed by `ModeSource::Manual` strictly retain their pinned `mode`, `mode_source`, `quiet_host`, `manual_min_cores`/`manual_max_cores`, and `max_retries` (updating `build_kind`/`accelerator` only when mode-compatible), whereas non-manual nodes adopt updated `mode`, `mode_source`, `build_kind`, and `accelerator` classifications.
- **`is_lightweight` & DAG recomputation**: Re-evaluates `is_lightweight` (demoting any `pkg_key` whose sample disqualified fast-lane execution while preserving existing `RetryConstraint`s), applies updated `timing` via `apply_node_timing`, and recomputes `compute_critical_paths()` if any node changed (falling back to `refresh_pkg_timing` when no node matched re-classification).

### Static Derivation Classification (`BuildKind` & `InitialProfile`)

Before empirical samples exist (and as fallback parallel-fraction hints on hosts without cgroups), `classify_build_kind` in `src/config/heuristics.rs` (re-exported via `src/config/matcher.rs`) inspects each `.drv` file's `builder`, `builder_args`, `env`, `input_drvs`, and `requiredSystemFeatures` to assign a `BuildKind` with an initial memory and timing profile:

| `BuildKind` | Static `.drv` Signals | Base + Per-Core Memory | Initial `serial_sec` | Initial `parallel_work_sec` | Initial `max_useful_cores` | Default Parallel Fraction |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `fetch` | Fixed-output derivation (`outputHash`) or `builtin:fetch*` | $128\text{ MiB} + 0/\text{c}$ | $10.0\text{s}$ | $0.0\text{s}$ | `1` | $0.00$ |
| `lightweight` | Non-fetch `builtin:*`; non-`default-builder.sh` scripts, `stdenv-no-cc`, or `buildCommand` without compilers/compressors/`NIX_BUILD_CORES`; `preferLocalBuild=1` with **explicitly false** `allowSubstitutes` (`""`/`"0"`/`"false"`) and no `NIX_BUILD_CORES`/`zstd`/`mksquashfs`/`pigz` | $128\text{ MiB} + 0/\text{c}$ | $1.0\text{s}$ | $0.0\text{s}$ | `1` | $0.00$ |
| `single-core` | `mode = Serial`; `dontBuild=1` without parallel build/install/compressors/`pytest-xdist`; `format="wheel"` or `wheel-unpack-hook` (including `+cuda` wheels); explicit `enableParallelBuilding` falsy without parallel build-system hooks | $256\text{ MiB} + 256\text{ MiB}/\text{c}$ | $30.0\text{s}$ | $0.0\text{s}$ | `1` | $0.00$ |
| `low-parallel` | Pure-Python packaging hooks (`pypa-build-hook`, `setuptools-build-hook`, `flit`, `hatch`, `poetry-core`, `pip-install-hook`) without native parallel toolchains (`cmake`, `meson`, `ninja`, `cargo`, `rustc`, `maturin`, `cython`, `cuda_nvcc`, `hipcc`, etc.) | $256\text{ MiB} + 256\text{ MiB}/\text{c}$ | $11.2\text{s}$ | $3.8\text{s}$ | `2` | $0.25$ |
| `standard` | Default for general `Parallel`/`Flaky` derivations | $512\text{ MiB} + 600\text{ MiB}/\text{c}$ | $22.5\text{s}$ | $90.0\text{s}$ | uncapped | $0.80$ |
| `parallel-tooling` | `enableParallelBuilding` truthy, or `cmake`, `meson`, `ninja`, `cargo`, `rustc`, `go`, `zig`, `qmake`, `ghc`, `dune` in inputs | $512\text{ MiB} + 600\text{ MiB}/\text{c}$ | $16.4\text{s}$ | $114.5\text{s}$ | uncapped | $0.875$ |
| `big-parallel` | `big-parallel` in `requiredSystemFeatures` | $1\text{ GiB} + 1\text{ GiB}/\text{c}$ | $60.8\text{s}$ | $953.2\text{s}$ | uncapped | $0.94$ |
| `cuda` | Compiler-gated CUDA inputs/env (`cuda_nvcc`, `cudatoolkit`; runtime-only wrappers keep `+cuda` identity without receiving `BuildKind::Cuda`) | $4\text{ GiB} + 2253\text{ MiB}/\text{c}$ | $405.6\text{s}$ | $6354.9\text{s}$ | uncapped | $0.94$ |
| `rocm` | Compiler-gated ROCm/HIP toolchain inputs or build env (`hipcc`, `clr`, `rocm-comgr`, `rocm-device-libs`, `rocm-core`, or ROCm build env; runtime-only wrappers retain `+rocm` identity without receiving `BuildKind::Rocm`) | $4\text{ GiB} + 3277\text{ MiB}/\text{c}$ | $304.2\text{s}$ | $4766.2\text{s}$ | uncapped | $0.94$ |
| `exclusive-pgo` | Static or empirical PGO markers (`profilingPhase`, `enablePgo`, `profileserver.py`, or `observed_pgo`); manual non-PGO `exclusive` rules retain their underlying compiler/toolchain `BuildKind` | $6\text{ GiB} + 1536\text{ MiB}/\text{c}$ | $608.5\text{s}$ | $9532.4\text{s}$ | uncapped | $0.94$ |

### Rolling-Window Upper-Envelope Theil-Sen Memory Model

**Why upper-envelope Theil-Sen instead of OLS mean regression?** Build memory usage is asymmetric and outlier-prone: a cached incremental rebuild or an early failure uses far less RAM than a full link, whereas an OOM-killed attempt died *below* its true peak. Ordinary least squares fits the *mean*—systematically under-predicting link peaks and inviting repeat OOMs—and reacts wildly to single outliers. Computing the non-negative median pairwise slope (Theil-Sen) and shifting the intercept up to the P90/P95 residual quantile (strictly above inflated OOM observations) stays both outlier-resistant and conservatively peak-hugging.

Over the latest $W = 12$ profile-eligible samples for a `pkg_key`—non-preempted and excluding environmental aborts (`disk_full` and `store_path_missing`, which remain stored in `build_samples` for `nix-pacer trace` and `profile inspect --history`):

1. **OOM memory inflation**: An OOM-killed sample terminated before finishing allocation, so its effective memory observation is inflated by $1.25\times$ (non-OOM samples contribute `peak_total_mem_bytes` only when `telemetry_completeness == Full`):

```math
m_i^{\text{eff}} = \mathrm{round}\Big(1.25 \cdot \max(\text{peak\_total\_mem}_i,\; \text{cgroup\_memory\_peak}_i)\Big)
```

2. **Peak watermark**: $`P_{\text{peak}} = \max\big(Q_q(\{m_i^{\text{eff}}\}),\, \max_{i \in \text{OOM}} m_i^{\text{eff}}\big)`$ using linear-interpolated quantile $q = 0.90$ for $`n_{\text{mem}} < 5`$ and $q = 0.95$ for $`n_{\text{mem}} \ge 5`$.
3. **Calibrated upper-envelope Theil-Sen regression**: Once samples span distinct core counts with $`c_{\max} / c_{\min} \ge 1.5`$, `fit_theil_sen_envelope` computes the non-negative median pairwise slope and shifts the intercept up to the upper residual quantile (and strictly above every inflated OOM observation):

```math
\begin{aligned}
s &= \max\!\left(0,\; \mathrm{median}_{i < j,\; c_i \ne c_j}\, \frac{m_j^{\text{eff}} - m_i^{\text{eff}}}{c_j - c_i}\right), \\[4pt]
r_i &= m_i^{\text{eff}} - s \cdot c_i, \qquad
q = \begin{cases} 0.90 & n_{\text{mem}} < 5, \\ 0.95 & n_{\text{mem}} \ge 5, \end{cases} \\[4pt]
b &= \max\!\Bigg(0,\; Q_q(\{r_i\}),\; \max_{k \in \text{OOM}} \big(m_k^{\text{eff}} - s \cdot c_k\big)\Bigg).
\end{aligned}
```

4. **Prediction $`\hat{P}_{\text{raw}}(c)`$**:

```math
\hat{P}_{\text{raw}}(c) = \begin{cases}
  P_{\text{peak}} & \text{if } \text{is\_oversubscriber} \quad (\text{inelastic}), \\
  b + s \cdot c & \text{if } \text{is\_calibrated}, \\
  \mathrm{round}\Big(P_{\text{peak}} \cdot \mathrm{clamp}\big(0.35 + 0.65\,(c / c_{\text{ref}}),\; 0.45,\; 1.50\big)\Big) & \text{otherwise (single-point anchor } c_{\text{ref}}\text{)}.
\end{cases}
```

5. **Admission safety margin with OOM clean-streak decay**: $`\hat{P}(c) = \mathrm{round}(\hat{P}_{\text{raw}}(c) \cdot \mu)`$ where:
   - Base margin: $`\mu_0 = 1.00`$ (initial profile), $1.25$ ($n < 3$), $1.15$ ($n \ge 3$), or $1.35$ (`is_oversubscriber`).
   - Active OOM floor: if `last_oom_cores` is recorded, $`\mu = \max(\mu_0, 1.35)`$ **unless** decayed by $`\text{clean\_streak} \ge 5 \land \text{oom\_rate} < 0.15`$.

### Per-Sample Timing Estimation, Wrapper Filtering & EWMA Aggregation

**Why CPU inversion + contention-damped EWMA?** Measuring only wall time at one core count cannot separate serial overhead from parallel work. With cgroup CPU accounting (`cpu_user + cpu_sys`), inverting total CPU time against wall time recovers $`(s_{\mathrm{est}}, w_{\mathrm{est}})`$ across the entire build—capturing parallel work inside `installPhase` or `*CheckPhase`—while halving the EWMA learning rate under heavy concurrency or pressure prevents noisy, contended runs from skewing clean timing profiles.

To estimate core-count-invariant `(serial_sec, parallel_work_sec)` from each completed build sample (`estimate_sample_timing`):

- **Full cgroup telemetry at $c \ge 2$**: Uses whole-build CPU inversion across total CPU time (`cpu_user + cpu_sys`) with a 5% serial floor and exact wall-time consistency ($`s_{\mathrm{est}} + w_{\mathrm{est}} / c = t_{\mathrm{wall}}`$):

```math
\begin{aligned}
u &= \mathrm{clamp}\!\big(\text{cpu}_{\text{user}} + \text{cpu}_{\text{sys}},\; 0,\; c \cdot t_{\text{wall}}\big), \\[4pt]
w_{\text{raw}} &= \frac{c}{c - 1}\,\max(0,\; u - t_{\text{wall}}), \\[4pt]
s_{\text{est}} &= \max\!\left(0.05\,t_{\text{wall}},\; t_{\text{wall}} - \frac{w_{\text{raw}}}{c}\right), \qquad
w_{\text{est}} = \max\!\big(0,\; (t_{\text{wall}} - s_{\text{est}})\,c\big).
\end{aligned}
```

- **Single-core or `log_only` / `wall_only` samples**: Computes `known_serial_frac` strictly from unconditionally serial Nixpkgs phases (`unpackPhase`, `patchPhase`, `updateAutotoolsGnuConfigScriptsPhase`, `configurePhase`, `fixupPhase`, `distPhase`, `stripPhase`, `pythonOutputDistPhase`—never assuming `installPhase` or `*CheckPhase` is serial), clamps the `BuildKind` fallback parallel fraction $`p_0`$ to $`[0, 1 - \text{known\_serial\_frac}]`$, and reconstructs $`t_{1c} = t_{\text{wall}} / ((1 - p_{\text{est}}) + p_{\text{est}} / c)`$, $`s_{\text{est}} = (1 - p_{\text{est}})\,t_{1c}`$, $`w_{\text{est}} = p_{\text{est}}\,t_{1c}`$.

- **Wrapper-collision filter & contention-damped EWMA**: Before aggregating timing and parallelism, sub-second (`< 1.0s`) or `< 2.0s` unphased rows are excluded whenever the rolling window contains a phased or `>= 2.0s` real build. Across remaining succeeded samples, `(serial_sec, parallel_work_sec)` updates via contention-damped EWMA:

```math
(\hat{s}_i,\; \hat{w}_i) = \alpha_i\,(s_{\text{est},i},\; w_{\text{est},i}) + (1 - \alpha_i)\,(\hat{s}_{i-1},\; \hat{w}_{i-1}), \qquad
\alpha_i = \begin{cases}
  0.175 & \text{if } \text{concurrent\_jobs\_max}_i > 2 \;\lor\; \text{band}_i \ne \text{Green}, \\
  0.35  & \text{otherwise.}
\end{cases}
```

### Peak Active Cores, Saturation Detection, `max_useful_cores` & Re-Probing

**Why measured 2-second peak active cores instead of average CPU parallelism?** Whole-build or even `buildPhase`-average CPU utilization is only a *lower bound* on true parallelism: a bimodal package that saturates 32 cores during C++ compilation and then spends 5 minutes in a single-threaded LTO link averages 6 active cores, yet throttling it to 8 cores would quadruple its compile phase. Measuring the peak 2.0-second rolling CPU rate captures bursty compile parallelism directly, and automatic re-probing ensures a package is never permanently trapped under a stale cap if an upstream release improves build parallelism.

During each build, `RunningBuildTracker` maintains a 2.0-second sliding window of `(elapsed_sec, total_cpu_sec)` from the 200ms cgroup polls (requiring a window span $\ge 1.0\text{s}$ before updating and clamping to $T$) to measure `peak_active_cores` (for samples where `peak_active_cores` was not captured—such as short builds finishing faster than the 2-second window or imported samples without window readings—the aggregator falls back to $`\max(\text{cpu}_{\text{build}} / t_{\text{build}},\, \text{cpu}_{\text{total}} / t_{\text{wall}})`$ for saturation and profile display only).

- **Per-sample saturation**: A full-telemetry sample with assigned core count $c$ is considered saturated iff:

```math
\text{saturated}(i) \iff \begin{cases}
  \text{peak\_active\_cores}_i \ge 0.85\,c & \text{if } \text{peak\_active\_cores}_i \text{ is recorded}, \\
  \max\!\left(\dfrac{\text{cpu}_{\text{build},i}}{t_{\text{build},i}},\; \dfrac{\text{cpu}_{\text{total},i}}{t_{\text{wall},i}}\right) \ge 0.70\,c & \text{otherwise.}
\end{cases}
```

- **Profile `peak_active_cores` & strict measured-peak `max_useful_cores`**: `peak_active_cores` is the 75th percentile across succeeded full samples (preferring $`c \ge 4`$ and excluding samples that saturated a strictly smaller core count than `max_tested_cores`). Because average CPU parallelism is never a safe upper bound on bimodal builds, `max_useful_cores` is inferred **strictly from samples with a measured 2-second rolling `peak_active_cores`**. Across uncontended full samples with $`c \ge 4`$, $`t_{\text{wall}} \ge 5\text{s}`$, and measured `peak_active_cores`, if the package is an oversubscriber or any uncontended sample saturated at $`c \ge c_{\max,\text{nonsat}}`$, `max_useful_cores` stays `None` (uncapped); otherwise:

```math
c_{\max} = \mathrm{clamp}\!\Big(\big\lceil 1.25 \cdot Q_{0.75}(\text{peak\_active\_cores}_{\text{nonsat}}) \big\rceil,\; 1,\; c_{\max,\text{nonsat}}\Big).
```

- **Automatic re-probing (`should_reprobe_parallelism`)**: So packages whose upstream build systems become more parallel over time are never trapped under a stale empirical ceiling (manual rules are never re-probed), `nix-pacer` allows a one-off higher-core re-probe when:
  1. The newest 3 succeeded full-telemetry samples ($\ge 5\text{s}$) all ran at $`c \ge c_{\max}`$ and saturated $`c_{\max}`$, **or**
  2. An empirically `Serial` package completes 8 consecutive clean `< 4c` builds since its last multi-core check (granting a one-off `4c` re-probe), **or**
  3. An empirically `Serial` package experiences a $\ge 2\times$ wall-time jump over its prior median on a `< 4c` build.

- **Oversubscriber detection**: A package is flagged `is_oversubscriber = true` if any full sample has `peak_pids > max(24, 4c)` **and** either `peak_active_cores > 1.35 c` or (`peak_pids >= 0.85 T` while `c <= T/2`). Oversubscribers use inelastic peak memory, keep `max_useful_cores = None`, and reserve their observed core footprint during admission.

### Confidence Curve & Asymmetric Mode Hysteresis

```math
\text{confidence}(n_{\text{mem}}) = \mathrm{round}_2\big(1 - e^{-n_{\text{mem}} / 2.5}\big)
```

At $`n_{\text{mem}} = 3`$, $\text{confidence} = 0.70$, aligning with the optimization gate:

- **Safety escalations (`Exclusive`, `Flaky`)** apply immediately at $n \ge 1$ (`Exclusive` upon observed PGO; `Flaky` when $`\text{flaky\_rate} \ge 0.25`$ with $\ge 1$ confirmed flaky retry pass).
- **Optimization (`Serial`)** requires $`n_{\text{mem}} \ge 3`$, $\text{confidence} \ge 0.70$, $`T(1) \ge 15\text{s}`$, $`C_{\max} \ge 4`$, `peak_active_cores` $< 1.35$, and `!is_oversubscriber` (exiting back to `Parallel` only when `peak_active_cores` $> 1.85$ or `is_oversubscriber`).
- **Downgrades & mode cooldown**: Relaxing `Flaky -> Parallel` requires $`\text{flaky\_rate} < 0.10`$ and $`\text{clean\_streak} \ge 5`$; non-safety mode changes enforce `MODE_CHANGE_COOLDOWN = 3` builds (`builds_since_mode_change`) between transitions.

### Package Key Normalization (`pkg_key`)

`src/profiler/identity.rs` normalizes derivations into stable keys so profiles persist across updates without conflating distinct build variants:

- **FOD prefix**: Fixed-output derivations receive `fod:<normalized>`.
- **Interpreter namespaces**: Versioned prefixes (`python3.14-*`, `perl5.40-*`, `lua5.4-*`, `ruby3.3-*`, `php8.3-*`) collapse to `python3-*`, `perl5-*`, `lua5-*`, `ruby-*`, `php-*`.
- **Linux kernels**: Collapses kernel versions across vanilla and flavored NixOS kernels (`cachyos`, `zen`, `xanmod`, `lqx`, `hardened`, `rt`, `lts`, `libre`) while preserving flavor tags and sub-derivations (`linux-cachyos-lto`, `linux-zen-modules-shrunk`), and never mangles `linux-headers`, `linux-firmware`, `linux-pam`, or `linux-api-headers`.
- **Toolchains & semantic/structural variants**: Normalizes versioned compiler slots (`llvm`, `clang`, `lld`, `gcc`, `rustc`, `ghc`, `openjdk`, `dotnet-sdk`), preserves semantic tags (`-unwrapped`, `-lto`, `-static`, `-debug`, `-minimal`, `-bin`, `-docs`), and preserves post-version structural Nixpkgs sub-derivation suffixes (`-extracted`, `-fhs`, `-fhsenv`, `-rootfs`, `-bwrap`, `-init`, `-desktop`, `-wrapper`, `-wrapped`, including chains such as `-fhsenv-rootfs`) even when `pname` matches the parent package—and keeps unambiguous wrapper tags (`-wrapper`, `-wrapped`) separated even when `env["version"]` includes the suffix—so fast wrappers never pollute real build profiles.
- **GPU accelerator suffix**: Appends `+cuda` or `+rocm` when GPU compute toolchains are detected, separating heavy GPU builds from CPU-only builds of the same package.

---

## 8. Closed-Loop CPU Contention Pacing

### Why Subtract Spare Non-Build Cores and Corroborate with Slice PSI?

Throttling builds whenever raw host CPU usage rises breaks two real-world cases:
1. **Spare & `cpuset`-isolated threads**: On a 32-thread workstation with $`B_{\text{green}} = 30`$ (2 reserved OS threads), or a `cpuset`-constrained `nix-build.slice` limited to $T = 16$ of $`T_{\text{online}} = 32`$ CPUs, non-build workloads using those $`T_{\text{online}} - B_{\text{green}}`$ spare cores do not contend with builds at all.
2. **Harmless background work vs. interactive stutter**: Low-priority background batch tasks occupying spare cores without inducing scheduler stalls (`user.slice/cpu.pressure` calm) should not cause false trims, whereas direct interactive stalls in `user.slice` demand prompt relief even when total non-build CPU utilization is modest.

`CpuContentionController` (`src/control/contention.rs`) runs orthogonally to the memory/I/O `PressureBand` state machine inside `AdmissionController::update_pressure`.

### Synchronized Non-Build Busy Cores & Slice-Isolated PSI Corroboration

On each $500\text{ms}$ system poll, `LinuxProbe` updates two synchronized 5-second rolling estimators (`min_span = 2.0s`): host `/proc/stat` busy ratio $`r_{\text{host}}`$ (`CpuBusyWindow`) and Nix build cgroup `cpu.stat` (`usage_usec`) active cores $`c_{\text{build\_busy}}`$ (`CgroupCpuBusyWindow` over `nix-build.slice` or `nix-daemon.service`). Non-build busy cores (`compute_non_build_busy_cores`) isolate external CPU demand:

```math
c_{\mathrm{non\_build\_busy}} = \max\!\Big(0,\; \mathrm{clamp}(r_{\text{host}}, 0, 1)\cdot T_{\text{online}} - \max(0, c_{\text{build\_busy}})\Big).
```

To confirm real scheduling contention rather than harmless idle-core utilization, `CpuContentionController` computes spare non-build threads $`c_{\mathrm{spare}}`$ and excess busy cores $`c_{\mathrm{excess}}`$, alongside slice-isolated CPU PSI $`p_{\mathrm{corr}}`$ (`some.avg10` from `user.slice/cpu.pressure` `user_psi_cpu` $`p_{\mathrm{user}}`$, `system.slice/cpu.pressure` `system_psi_cpu` $`p_{\mathrm{sys}}`$ when `dedicated_build_slice` is true, and global `/proc/pressure/cpu` `psi_cpu` $`p_{\mathrm{global}}`$ strictly as fallback when slice PSI is absent or `nix-daemon` shares `system.slice`):

```math
\begin{aligned}
c_{\mathrm{spare}} &= \max\!\big(0,\; T_{\text{online}} - B_{\text{green}}\big), \qquad
c_{\mathrm{excess}} = \max\!\big(0,\; c_{\mathrm{non\_build\_busy}} - c_{\mathrm{spare}}\big), \\[4pt]
p_{\mathrm{corr}} &= \begin{cases}
  \max(p_{\mathrm{user}}, p_{\mathrm{sys}}) & \text{if } p_{\mathrm{user}}, p_{\mathrm{sys}} \text{ both present}, \\
  \max(p_{\mathrm{user}}, p_{\mathrm{global}}) & \text{if } p_{\mathrm{user}} \text{ present, } p_{\mathrm{sys}} \text{ absent, and } \neg\text{dedicated\_build\_slice}, \\
  p_{\mathrm{user}} & \text{if } p_{\mathrm{user}} \text{ present, } p_{\mathrm{sys}} \text{ absent, and } \text{dedicated\_build\_slice}, \\
  p_{\mathrm{sys}} & \text{if } p_{\mathrm{user}} \text{ absent and } p_{\mathrm{sys}} \text{ present}, \\
  p_{\mathrm{global}} \text{ (or } 0\text{)} & \text{otherwise.}
\end{cases}
\end{aligned}
```

### Dual-Trigger Target Trim & Floor Clamp

Let $`c_{\mathrm{floor}} = \max\!\big(1,\; \min(g_{\mathrm{host}}(T),\; B_{\text{green}})\big)`$ and maximum allowable trim $`\tau_{\max} = \max(0,\; B_{\text{green}} - c_{\mathrm{floor}})`$ so CPU contention pacing can never crush the concurrent pool below the host's parallel core floor. `compute_target_trim` combines a corroborated busy-core trigger with a direct `user.slice` interactive PSI trigger:

```math
\begin{aligned}
\theta_{\mathrm{psi}}(\tau) &= \begin{cases}
  0.5 & \text{if } \tau > 0 \quad (\text{hold}), \\
  2.0 & \text{if } \tau = 0 \quad (\text{engage}),
\end{cases} \\[4pt]
\tau_{\mathrm{excess}} &= \begin{cases}
  \max\!\big(1,\; \mathrm{round}(c_{\mathrm{excess}})\big) & \text{if } c_{\mathrm{excess}} \ge 1.0 \;\land\; p_{\mathrm{corr}} \ge \theta_{\mathrm{psi}}(\tau), \\
  0 & \text{otherwise},
\end{cases} \\[4pt]
\psi_{\mathrm{trim}}(p) &= \max\!\left(1,\; \mathrm{round}\!\left(B_{\text{green}} \cdot \mathrm{clamp}\!\left(\frac{p}{50.0},\; 0,\; 0.50\right)\right)\right), \\[4pt]
\tau_{\mathrm{psi}} &= \begin{cases}
  \psi_{\mathrm{trim}}(p_{\mathrm{user}}) & \text{if } p_{\mathrm{user}} \ge 5.0, \\
  \min\!\big(\tau,\; \psi_{\mathrm{trim}}(5.0)\big) & \text{if } \tau > 0 \;\land\; 2.5 \le p_{\mathrm{user}} < 5.0, \\
  0 & \text{otherwise},
\end{cases} \\[4pt]
\tau_{\mathrm{target}} &= \min\!\big(\tau_{\max},\; \max(\tau_{\mathrm{excess}},\; \tau_{\mathrm{psi}})\big).
\end{aligned}
```

### Asymmetric Engage/Recover Hysteresis & Budget Application

To absorb transient desktop bursts without oscillation while responding swiftly to sustained contention, `CpuContentionController::update` applies asymmetric dwell timers:

- **Engage / escalate ($`\tau_{\mathrm{target}} > \tau`$)** after continuous dwell of $`\Delta t_{\mathrm{engage}} = 2.5\text{s}`$: jumps directly to $`\tau \leftarrow \tau_{\mathrm{target}}`$.
- **Step-down recovery ($`\tau_{\mathrm{target}} < \tau`$)** after continuous dwell of $`\Delta t_{\mathrm{recover}} = 15.0\text{s}`$ per step: halves the remaining gap via ceiling division so build concurrency recovers smoothly without sudden re-saturation spikes:

```math
\tau \leftarrow \max\!\left(\tau_{\mathrm{target}},\; \tau - \max\!\left(1,\; \left\lceil \frac{\tau - \tau_{\mathrm{target}}}{2} \right\rceil\right)\right).
```

Finally, `AdmissionController::core_budget` and `solo_core_budget` subtract the active trim clamped safely to each band's parallel floor:

```math
\begin{aligned}
B_{\mathrm{base}}(b) &= \begin{cases} B_{\text{green}} & b = \text{Green}, \\ B_{\text{yellow}} & \text{otherwise}, \end{cases}
\qquad
B_{\mathrm{solo,base}}(b) = \begin{cases} B_{\text{solo}} & b = \text{Green}, \\ B_{\text{yellow}} & \text{otherwise}, \end{cases} \\[4pt]
c_{\mathrm{floor}}(b) &= \max\!\big(1,\; \min(g_{\mathrm{host}}(T),\; B_{\mathrm{base}}(b))\big),
\qquad
c_{\mathrm{floor,solo}}(b) = \max\!\big(1,\; \min(g_{\mathrm{host}}(T),\; B_{\mathrm{solo,base}}(b))\big), \\[4pt]
\tau_{\mathrm{eff}}(b) &= \min\!\big(\tau,\; B_{\mathrm{base}}(b) - c_{\mathrm{floor}}(b)\big), \\[4pt]
B_{\mathrm{pool}}(b) &= \max\!\big(c_{\mathrm{floor}}(b),\; B_{\mathrm{base}}(b) - \tau_{\mathrm{eff}}(b)\big), \qquad
B_{\mathrm{solo,pool}}(b) = \max\!\big(c_{\mathrm{floor,solo}}(b),\; B_{\mathrm{solo,base}}(b) - \tau_{\mathrm{eff}}(b)\big).
\end{aligned}
```

`dispatch_common::compute_effective_cores` sums active build footprints (`active_core_footprint()`, which is `0` for fast-lane builds and `min(1, effective_core_footprint)` in safe tail phases) as `cores_used` and reports the effective displayed `core_budget` as $`B_{\mathrm{solo,pool}}(b)`$ when a single active compute build intentionally exceeds $`B_{\mathrm{pool}}(b)`$ (and $`B_{\mathrm{pool}}(b)`$ otherwise). The applied trim (`base_core_budget`, `cpu_contention_trim`) alongside live `non_build_busy_cores`, `user_psi_cpu_some10`, `system_psi_cpu_some10`, `psi_cpu_some10`, and per-build `active_cores` are emitted in `UiSnapshot`, `live.json`, and `run_telemetry` for observability across live builds (`user PSI`, plus `sys PSI` under an isolated build slice or fallback host `cpu PSI`), `nix-pacer watch`, `nix-pacer trace`, and `nix-pacer run diff`.
