# Design Decisions & Algorithms

This document records the rationale behind `pacer`'s architectural choices and gives the exact mathematical specification of the scheduling, batch core allocation, memory-conservation, pressure-control, and profiling algorithms implemented in the codebase.

For system structure and data flow, see [Architecture & Design](architecture.md). For operator workflows and CLI flags, see [Usage & Configuration Guide](usage.md).

## Contents

- [Notation Quick-Reference](#notation-quick-reference)
- [1. Key Design Decisions](#1-key-design-decisions)
- [2. Host Capability Discovery & Auto-Budgets](#2-host-capability-discovery--auto-budgets)
- [3. Build Timing Model, Critical-Path Priority & Batch Core Allocation](#3-build-timing-model-critical-path-priority--batch-core-allocation)
- [4. Memory Conservation, ZFS ARC, Tail-Phase Release & Admission Control](#4-memory-conservation-zfs-arc-tail-phase-release--admission-control)
- [5. Pressure State Machine, Cgroup-Scoped I/O PSI & Hysteresis](#5-pressure-state-machine-cgroup-scoped-io-psi--hysteresis)
- [6. Fast Quiet-Host Gate (`quietGate`)](#6-fast-quiet-host-gate-quietgate)
- [7. Static Classification (`BuildKind`), Empirical Timing & Memory Regression](#7-static-classification-buildkind-empirical-timing--memory-regression)

## Notation Quick-Reference

| Symbol | Meaning |
| --- | --- |
| $T$, $`T_{\text{online}}`$ | Effective build CPU threads (`cpuset.cpus.effective`) and total online host CPUs. |
| $M$ | Total host physical RAM (`MemTotal`). |
| $`B_{\text{green}}`$, $`B_{\text{solo}}`$, $`B_{\text{yellow}}`$ | Concurrent `Green`, full `Solo`, and throttled `Yellow` core budgets ($`B_{\text{pool}}`$ denotes the active concurrent pool). |
| $`g_{\text{host}}(B)`$ | Host-scaled minimum parallel core floor baseline ($\mathrm{clamp}(\lfloor B/4 \rfloor, 2, 10)$ for $B \ge 4$). |
| $`J_{\text{uid}}`$, $`J_{\max}`$ | Static build-user UID pool cap and resolved maximum concurrent job count. |
| $`R_{\text{reserve}}(M)`$ | Host-scaled physical RAM safety reserve held unallocated during admission. |
| $`R_{\text{arc}}`$ | Reclaimable ZFS ARC bytes above `max(arc_c_min, arc_dnode_size)` ($0$ on non-ZFS hosts). |
| $`E_{\text{ram}}(b)`$, $`B_{\text{admit}}`$ | Effective available RAM in pressure band $b$ and live admission RAM budget after subtracting unmaterialized forecasts. |
| $`T_i(c)`$, $`t_{\mathrm{serial},i}`$, $`w_{\mathrm{par},i}`$ | Two-parameter modeled wall time at $c$ cores, non-parallel serial time, and total parallel work for build $i$. |
| $`c_{\min,i}`$, $`c_{\max,i}`$ | Minimum parallel launch core floor and empirical useful core ceiling (`max_useful_cores`) for build $i$. |
| $`L_{\mathrm{down}}(u, B)`$ | Downstream completion lower bound behind DAG node $u$ across a $B$-core pool ($`\max(CP_{\mathrm{down}}(u), W_{\mathrm{down}}(u)/B)`$). |
| $`\hat{P}(c)`$ | Safety-margined predicted peak RAM of a build at $c$ cores. |
| $`\text{IO}_{\text{eff}}`$ | Effective build I/O PSI (cgroup-scoped `nix-build.slice/io.pressure` when readable; corroborated global fallback otherwise). |

---

## 1. Key Design Decisions

### Why Three Orthogonal Axes Instead of Package Classes

Grouping packages into coarse buckets like `small`, `heavy-mem`, or `heavy-cuda` conflates *how a build behaves* with *whether it is large relative to one machine's RAM*. A build consuming $16\text{ GiB}$ of RAM is a solo giant on a $16\text{ GiB}$ laptop and an ordinary parallel job on a $256\text{ GiB}$ workstation.

`pacer` separates:
1. **Behavioral mode** (`fetch`, `serial`, `parallel`, `flaky`, `exclusive`) — an intrinsic property of the derivation.
2. **Physical profile** (serial and parallel timing, peak active cores, useful core ceiling, peak working-set commit, memory-per-core slope, OOM/flaky rates) — host-independent measurements persisted in SQLite.
3. **Live host capabilities** (effective `cpuset` build threads $T$, total RAM $M$, swap topology, ZFS ARC, PSI, static build UID pool $`J_{\text{uid}}`$) — discovered at runtime.

Memory heaviness is computed live against the current host's $M$ at planning and admission time rather than baked into a static package class.

### Why No Static RAM Partitioning

Capping ZFS ARC or placing hard `MemoryMax` limits on `nix-daemon.service` wastes RAM whenever builds are idle and still causes premature OOM kills during brief link spikes. `pacer` instead leaves ZFS ARC uncapped and combines discounted reclaimable ARC accounting with closed-loop admission control and warm-ARC launch pacing.

### Why No Manual Core / CCD Pinning

Manually pinning builds to specific CPU subsets on hybrid or multi-CCD processors requires elevated privileges and forfeits compile throughput. Linux EEVDF scheduling paired with low `CPUWeight`/`IOWeight` on the top-level `nix.slice` (sibling of `user.slice`) and `Slice = "nix-build.slice"` keeps interactive workloads responsive automatically. Operators who *do* wish to restrict Nix builds to a CPU subset can configure `AllowedCPUs=` on `nix-build.slice` or `nix-daemon.service`; `pacer` reads `cpuset.cpus.effective` at startup and treats that count as $T$.

### Why `match.pkgKey` Over Bare `pname` or Regex Rules

Normalized package keys distinguish fundamentally different builds of the same upstream package (such as `python3-torch` vs. `python3-torch+cuda`, `linux-cachyos-lto` vs. `linux-cachyos-lto-modules-shrunk`, or `app` vs. `app-wrapper` / `app-fhsenv-rootfs`) while surviving version bumps and interpreter minor-version upgrades. That lets `pacer profile suggest --format nix` emit exact, low-maintenance rules without fragile regexes or wrapper-profile collisions.

---

## 2. Host Capability Discovery & Auto-Budgets

At startup, `pacer` discovers:
- **Effective build threads $T$**: parsed from `cpuset.cpus.effective` walking `nix-daemon.service` and its slice ancestors up to `/sys/fs/cgroup`, falling back to `available_parallelism()`.
- **Online host threads $`T_{\text{online}}`$**: total online CPUs from `/sys/devices/system/cpu/online` (falling back to `/proc/stat` `cpu<N>` lines and $T$), used to compute host-wide non-build CPU usage even when builds are `cpuset`-constrained.
- **Total RAM $M$**: from `/proc/meminfo` (`MemTotal`).
- **Build UID cap $`J_{\text{uid}}`$**: unconstrained ($\infty$) when `auto-allocate-uids = true` or `build-users-group = ""` (single-user store); otherwise the member count of `build-users-group` (resolved via `nix config show`, `/etc/nix/nix.conf` fallback, and `/etc/group` + `/etc/passwd`).
- **Daemon scheduling priority**: `nix-daemon` `CPUWeight` (compared against `user.slice/cpu.weight`), `Nice`, `CPUSchedulingPolicy`, and `IOWeight`, surfaced by `pacer doctor`.

When overrides in `/etc/pacer/policy.json` are `null`, default budgets are derived deterministically from $`(T, M, J_{\text{uid}})`$:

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

The concurrent green reserve (`~6.25%` from 16T through 64T, bounded to `1..4` threads) cushions kernel/ZFS/`nix-daemon` overhead, mild unflagged build overshoot, zero-footprint fast-lane jobs, and concurrent host services while leaving `pacer plan` deterministic from $T$. Using pure integer floor $\lfloor B / 4 \rfloor$ for $`g_{\text{host}}(B)`$ guarantees at least 4-way concurrent high-parallel execution across every pool in `8..=43`, and decoupling $`B_{\text{yellow}}(T)`$ directly to $\lfloor T / 2 \rfloor$ keeps Yellow memory/I/O throttling consistent regardless of reserve tuning. Adding $+2\text{ GiB}$ inside the RAM term of $`J_{\max}`$ rounds usable kernel-reported memory (for example $15.4\text{ GiB}$ on a $16\text{ GiB}$ host) to its nearest $4\text{ GiB}$ bucket instead of truncating downward.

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
\text{Hardware Auto} \;<\; \texttt{/etc/pacer/policy.json} \;<\; \text{CLI flags } (\texttt{--cores},\; \texttt{--solo-cores},\; \texttt{-j})
```

Percentage `CoreSpec` values (`"<pct>%"` in $(0, 100]$) resolve as $\mathrm{clamp}(\mathrm{round}(T \cdot \text{pct}/100),\, 1,\, T)$. If `budgets.cores` or `--cores` is set explicitly while `soloCores`/`--solo-cores` is omitted, $`B_{\text{solo}}`$ is also capped to the explicit concurrent budget so interactive CPU throttling is never bypassed by a lone build.

---

## 3. Build Timing Model, Critical-Path Priority & Batch Core Allocation

### Two-Parameter Per-Build Timing Model (`BuildTiming`)

Because Nix fixes `--cores` at worker process launch, predicting how much faster a derivation finishes when given additional cores is essential for choosing how many builds to run concurrently. `pacer` models every derivation's wall time as the sum of a non-parallel serial portion and a parallel work term bounded by the package's useful core ceiling:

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

For each unbuilt derivation $u$, `BuildDag` evaluates its nominal wall duration $`\hat{d}(u) = T_u(c_{\mathrm{nom},u})`$ using `1` core for `Fetch`, `Serial`, and `Lightweight` nodes and $`g_{\text{host}}(B_{\text{green}})`$ (clamped by any manual core bounds and `max_useful_cores`) for parallel compute nodes. In one reverse-topological pass (`BuildDag::compute_critical_paths`, run at construction and after failure pruning) using transient descendant bitsets in $O(|E|\cdot|V|/64)$ so diamond subgraphs are never double-counted and failed, pruned, and fast-lane nodes are excluded, `pacer` computes three exact downstream quantities:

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

Ready compute candidates are ordered by descending $`\mathrm{Priority}(u, B_{\text{green}})`$, tie-breaking by descending $\hat{d}(u)$, then lexicographically ascending `drv_path`. High-fan-out prerequisites (compilers, standard libraries, core toolkits) therefore sort ahead of shallow leaves even before profiling data exists. During live dispatch, `SchedulerEngine` resolves each candidate's `BuildTiming` from the latest in-memory `PkgProfile` (`resolve_node_timing`) so packages profiled earlier in the same run inform later stages sharing the same `pkg_key` immediately.

### Fast Lane for `Fetch` and `Lightweight` Derivations

Sub-second packaging scripts, config generators, and wrappers (`BuildKind::Lightweight`, `is_lightweight = true`) share a dedicated fast lane with fixed-output downloads (`Fetch`):

- **Zero compute core footprint**: Both run as `--cores 1` workers with `effective_core_footprint = 0` and separate concurrency caps (`fetch_cap` and `lightweight_cap`). This prevents tiny wrappers from waiting behind long C++ builds when the core pool is full and stops them from fragmenting core budgets during large parallel waves.
- **Safety invariants**: Fast-lane dispatches are always gated by `DrainController` (`Exclusive` and `ReservedGiant` barriers block them), active `Exclusive`/`force_solo` builds, `Red`/`Critical` pressure when any build is active, `MemoryExhaustedHalt`, `uid_cap`, `lightweight_cap`/`fetch_cap`, and live `admit_budget_bytes` ($128\text{ MiB}$). They are exempt from `YellowPacing` and `ArcRampPacing`.
- **Isolation from compute logic**: `ActiveBuild::is_fast_lane()` excludes fast-lane workers from `active_compute`, `Strict Solo` checks, and `Critical` preemption (so one heavy build plus one lightweight wrapper never triggers preemption). All active builds—including fast-lane builds—remain counted in `concurrent_jobs_max` so fallback `ProcSolo` attribution stays uncontaminated.
- **Automatic demotion**: A derivation leaves the lightweight fast lane (`is_lightweight = false`) whenever a manual rule sets `mode`, `minCores > 1`, `maxCores > 1`, or `quietHost`; whenever `mode != Parallel` or a retry constraint is active; or whenever empirical history shows $`T(1) \ge 5\text{s}`$, peak commit $\ge 512\text{ MiB}$, or `peak_active_cores` $\ge 1.5$.

### Core Bounds, Host-Scaled Floor & Cold-Start Choke-Point Floor

For every compute candidate $i$, `resolve_core_bounds` computes $`[l_i, u_i]`$ from the active core pool $`B_{\text{pool}}`$, manual `minCores`/`maxCores`, static `BuildKind` `max_useful_cores`, empirical `max_useful_cores` (when `autoApplyProfiles = true` and not re-probing), `Serial` (`1c`, except a one-off `4c` re-probe on empirical `Serial`—never on manual `mode = "serial"`), `Flaky` (`safe_retry_cap(T)`), host-contextualized OOM cap, and retry core cap.

To prevent multi-core builds from being launched crippled at `1..3` cores just because a few cores happen to be free between siblings, `min_parallel_cores` establishes a hard launch floor $`c_{\min,i}`$. If $`u_i \le 1`$, `mode = Serial`, $`w_{\mathrm{par},i} < 12\text{s}`$, or $`R_i < 2.2`$, the floor is simply $`\mathrm{clamp}(l_i, 1, u_i)`$. Otherwise, `pacer` computes a base floor bounded by both the build's 60%-efficiency core count and the maximum core count fitting in total effective host RAM $`E_{\text{ram}}`$:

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

This prevents unprofiled high-fan-out prerequisites (such as a compiler or base library blocking dozens of downstream builds) from being diluted into narrow 6–7 core waves on Run 1 while still allowing two equal cold-start choke points to split evenly (`[15, 15]` on $`B_{\text{green}} = 30`$). Capping by $`c_{\mathrm{ram},i}`$ against full effective host RAM guarantees a memory-heavy build on a smaller-RAM machine never waits for a core count that could not fit even on an empty host.

### Stateless Batch Core Allocation (`plan_ready_batch`)

`AdmissionController::plan_next_launches` evaluates solo-gated (`Exclusive` and idle-host top `force_solo`) builds first, then dispatches fast-lane (`Fetch`, `Lightweight`) builds, and then passes eligible ready compute builds to the pure stateless `sizer::plan_ready_batch` function.

#### Strict Solo Bottleneck

When zero compute builds are active and only one compute build is ready (or the build is `Exclusive`), it receives $`\min(B_{\text{solo}}, u_i, c_{\mathrm{ram}})`$ cores—saturating the host while respecting `max_useful_cores` so a lone low-parallel package does not claim unused threads.

#### Under-Floor Core Hold & Active-Host Core-Concentration Wait (`WaitForCores`)

Every active compute build $a$ exposes a conservative remaining wall-time estimate (`ActiveBuild::estimate_remaining_sec`):

```math
\hat{r}_a = \begin{cases}
  5.0\text{s} & \text{if } \mathrm{is\_in\_safe\_tail}(a), \\
  \max\!\big(1.0\text{s},\; \max(\hat{d}_a - t_{\text{elapsed},a},\; 0.25\,\hat{d}_a)\big) & \text{if } \hat{d}_a > 0 \;\land\; t_{\text{elapsed},a} \le \hat{d}_a, \\
  \max\!\big(1.0\text{s},\; 0.5\,t_{\text{elapsed},a}\big) & \text{otherwise.}
\end{cases}
```

When active compute builds are running, `plan_ready_batch` avoids locking the highest-priority ready build `top` into a starved core sliver in two complementary cases.

**Under-floor core hold**: If $`C_{\text{avail}} < c_{\min,\mathrm{top}}`$ (for $`c_{\min,\mathrm{top}} > 1`$), `pacer` holds those free cores rather than launching `top` below its floor. Before returning `WaitForCores`, it scans the remaining ready queue for a backfill build fitting both $`C_{\text{avail}}`$ and $`B_{\text{admit}}`$ at its own $`c_{\min}`$ that either has $`c_{\min} = 1`$ or is predicted to finish within $`1.05 \times t_{\text{next\_done}}`$ of the earliest active compute build.

**Active-host core-concentration wait**: Even when $`C_{\text{avail}} \ge c_{\min,\mathrm{top}}`$ and `top` fits RAM right now at $`c_{\mathrm{now}}`$, `pacer` sorts active compute builds by ascending $`\hat{r}_a`$ up to a hard cap $`\mathrm{MAX\_CORE\_WAIT} = 90\text{s}`$. For each prefix of $m$ active builds finishing within $`w_m = \hat{r}_m \le 90\text{s}`$, it predicts the core count $`c_{\mathrm{later}}`$ that `top` will actually receive once those $m$ builds release their cores and memory: when `top` is the lone ready build it expands directly up to $`B_{\text{solo}}`$ (when $m$ clears all active compute builds) or $`B_{\text{pool}}`$, bounded by `top`'s upper core limit and combined RAM headroom; when ready siblings exist, it queries the non-recursive batch selector on the hypothetical post-wait state so `top` never waits for cores that will immediately be shared with ready peers. If $`c_{\mathrm{later}} > c_{\mathrm{now}}`$ and waiting wins decisively under a $1.5\times$ wait-overrun safety margin:

```math
1.5\,w_m + T_{\mathrm{top}}(c_{\mathrm{later}}) \le 0.90\,T_{\mathrm{top}}(c_{\mathrm{now}})
\;\land\;
T_{\mathrm{top}}(c_{\mathrm{now}}) - \big(w_m + T_{\mathrm{top}}(c_{\mathrm{later}})\big) \ge 15.0\text{s},
```

`pacer` holds for core concentration instead of locking `top` into a small leftover sliver. Before returning `WaitForCores`, it allows **strictly duration-bounded backfill** ($`T_j(c_j) \le 1.05\,w_m`$—never an unbounded `1c` job that could delay concentrated or solo execution). Because overrun estimates grow as $`0.5\,t_{\text{elapsed}}`$ alongside the $`90\text{s}`$ cap, active-host waiting is completely stateless and starvation-free.

#### RAM-Blocked Skipping

When $`C_{\text{avail}} \ge c_{\min,\mathrm{top}}`$ but current admission headroom $`B_{\text{admit}}`$ cannot fit `top` at $`c_{\min,\mathrm{top}}`$, `pacer` does not crush `top` below $`c_{\min,\mathrm{top}}`$ and does not stall smaller ready peers: it skips `top` in this batch so lower-RAM peers that fit cleanly can run immediately, while `DrainController::ReservedGiant` drains siblings for `top` after $60\text{s}$ using `top`'s predicted RAM at $`c_{\min,\mathrm{top}}`$.

#### Joint-RAM Batch Width Search, Idle-Core Tail Accounting & Idle-Host Solo Concentration

Eligible packable builds $`Q`$ (in descending priority order, bounded by remaining cores, $`B_{\text{admit}}`$, job slots, oversubscriber footprints, and at most one heavy build under `Yellow`) are evaluated across every feasible batch width $`k \in \{1, \dots, |Q|\}`$.

For each width $`k`$, `pacer` seeds every job $`i \in \{1, \dots, k\}`$ at $`c_i = c_{\min,i}`$ (subtracting its core footprint and predicted RAM $`\hat{P}_i(c_{\min,i})`$ from remaining cores and RAM), then assigns remaining cores one by one up to each build's full resolved upper bound $`u_i`$ (subject to remaining cores and joint RAM headroom) to the build maximizing priority-weighted marginal wall-time reduction:

```math
i^* = \arg\max_{i \in \{1,\dots,k\}} \left[ \mathrm{clamp}\!\left(\frac{\mathrm{Priority}_i}{\mathrm{Priority}_{\max}},\; 0.10,\; 1.0\right) \cdot \Delta T_i(c_i) \right]
```

Allocating up to full $`u_i`$ ensures pool cores are never stranded idle and prevents bimodal builds (parallel compiles with serial configure/link/check phases) from being artificially throttled when shorter siblings wait.

Each candidate width $`k`$ is scored by estimated total remaining makespan—combining the batch critical path $`M_{\mathrm{cp}}(k)`$, the deferred ready-wave lower bound $`M_{\mathrm{def}}(k)`$, the longest active build $`M_{\mathrm{act}}`$, and the work bound **with idle-core tail accounting**—breaking ties lexicographically by mean batch wall time $`\overline{T}(k)`$.

For eligible ready builds $`D_k = \{j \in \text{ready} \setminus Q_k : \hat{P}_j(c_{\min,j}) \le B_{\text{admit}}\}`$ ordered by descending downstream lower bound $`q_j = L_{\mathrm{down}}(j, B_{\text{pool}})`$, no deferred build can start before $`t_{\text{next}}(k) = \min(\min_{i \le k} T_i(c_i),\; \min_{a \in \mathrm{active}} \hat{r}_a)`$, and every prefix $`D_k^{(m)} = \{d_1, \dots, d_m\}`$ sharing tail $`q_m`$ must clear its work across the core pool $`B_{\text{pool}}`$ and effective concurrent slot limit $`S_m = \min(S_{\text{total}}, m)`$ before $`q_m`$ can execute. Furthermore, if the slowest job $`m^* = \arg\max_{i \le k} T_i(c_i)`$ finishes at $`T_{\max}(k)`$ while shorter batch siblings finish early, any freed core-seconds $`G_{\text{gap}}(k)`$ that cannot be filled by independent unstarted work (excluding work blocked behind $`m^*`$) contribute directly as idle tail work $`W_{\text{tail\_idle}}(k)`$:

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

**Idle-host $k = 1$ Solo scoring & Solo-margin guard**: When zero compute builds are active (`active_compute == 0`), the $k = 1$ candidate is evaluated against the full solo budget $`B_{\text{solo}}`$ (bounded by `resolve_core_bounds` under $`B_{\text{solo}}`$ and `admit_budget_bytes`, tagged `AllocationReason::Solo`, with work bound $`T_1(c_1) + W_{\text{unstarted}}(1) / B_{\text{pool}}`$ because the solo job occupies the entire machine for $`T_1(c_1)`$). Whenever $`k = 1 < |Q|`$ assigns cores above $`c_{\mathrm{eff}}(1, 0.35)`$ while ready siblings exist, `pacer` selects Solo over the best multi-job width $`k_{\text{multi}}^* \ge 2`$ only when Solo saves meaningfully:

```math
\Delta M = \mathrm{Makespan}(k_{\text{multi}}^*) - \mathrm{Makespan}(\text{solo}), \qquad
\Delta M \ge 10.0\text{s} \;\lor\; \Delta M \ge 0.05\,\mathrm{Makespan}(k_{\text{multi}}^*).
```

This eliminates the sharp cliff between 1 and 2 ready jobs: a 20-minute build paired with a 10-second `1c` leaf sibling runs `Solo` at `32c` instead of locking into `[29c, 1c]` for 20 minutes, while balanced concurrent pairs (such as two 15-minute builds) still split cleanly at `[15c, 15c]`.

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

### Effective RAM & ZFS ARC Accounting

On Linux, OpenZFS ABD allocations are excluded from `/proc/meminfo` `MemAvailable`. When `/proc/spl/kstat/zfs/arcstats` is present, reclaimable ARC above both the floor `c_min` and pinned `dnode_size` metadata is:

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

For each cgroup v2 build sample, `pacer` distinguishes canonical working set (for profiling) from physical RAM materialized right now (for admission conservation):

```math
\begin{aligned}
\text{anon\_commit} &= \text{anon} + \text{shmem} + \text{kernel\_stack} + \text{pagetables} + \text{slab\_unreclaimable} \\[4pt]
\text{live\_commit} &= \text{anon\_commit} + \text{swap\_current} \qquad\text{(canonical working set; excludes file cache \& zswap)} \\[4pt]
f_{\text{zram}} &= \mathrm{clamp}\left(\frac{\text{zram\_mem\_used}}{\text{zram\_used} + \text{disk\_used}},\; 0,\; 1\right) \\[4pt]
\text{ram\_commit} &= \text{anon\_commit} + \text{zswap} + \mathrm{round}\big(\text{swap\_current} \cdot f_{\text{zram}}\big)
\end{aligned}
```

When `/sys/block/zram*/mm_stat` is hidden by container sysfs, `zram_mem_used` conservatively defaults to $`0.5 \cdot \text{zram\_used}`$. Because `zram` lives inside physical RAM while disk swap does not, $`\text{ram\_commit}`$ counts compressed `zram` pages at their real RAM cost and counts disk swap as $0$ physical RAM.

### Unmaterialized Commit & Safe Tail-Phase Resource Release

To prevent rapid-fire launches from overcommitting RAM before compiles warm up, `compute_headroom` subtracts the unmaterialized forecast of all active builds. Once a build enters a strictly post-compile packaging/stripping phase (`is_safe_tail_phase`: `fixupPhase`, `distPhase`, `stripPhase`, `pythonOutputDistPhase`), `ActiveBuild::update_phase` latches `in_safe_tail = true`, releasing **both** its unmaterialized RAM forecast and its excess core footprint:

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

When ZFS ARC is warm and `MemAvailable` sits near $`R_{\text{reserve}}`$, launching several large jobs back-to-back in `Green` can outpace ARC eviction threads. Let remaining direct (non-ARC) RAM and the host-RAM-scaled reclaim threshold be:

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

- **Solo swap admission**: When zero compute builds are active and no other ready job fits directly in RAM, a large build may spill into $`B_{\text{admit}} + S_{\text{solo}}`$ at up to $`\max(2, \lfloor c_{\text{target}}/2 \rfloor)`$ cores (waiting up to $60\text{s}$ if pressure is `Red`/`Critical`).
- **Per-derivation starvation guard**: If the same lone candidate still cannot fit for $120\text{s}$ while swap is below its safety limit ($< 85\%$ disk swap, $< 90\%$ zram, or not memory-exhausted on swapless hosts), `pacer` admits it solo with forced progress capped at $2$ cores (swapless/`ZramOnly`) or $4$ cores (`DiskOnly`/`Hybrid`).
- **Reserved-giant / `force_solo` drain**: If the highest-priority ready compute job is blocked by running siblings for $60\text{s}$ (either `force_solo`, or $`E_{\text{ram}} \ge \hat{P}(c_{\min}) > B_{\text{admit}}`$), `DrainController` transitions to `ReservedGiant` using the build's predicted RAM at $`c_{\min}`$ (`min_parallel_cores`) and pauses competing launches until siblings drain enough memory for the giant build to launch cleanly.

---

## 5. Pressure State Machine, Cgroup-Scoped I/O PSI & Hysteresis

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

De-escalation steps down **strictly one band at a time** after continuous dwell ($30\text{s}$ `Critical -> Red`, $20\text{s}$ `Red -> Yellow`, $15\text{s}$ `Yellow -> Green`). Crucially, when testing whether band $b$ may step down to $`b' = \text{step\_down\_one}(b)`$, `PressureController` evaluates both raw escalation and the exit condition using the **target band's** effective RAM $`E_{\text{ram}}(b')`$. Evaluating against $`\alpha(\text{Green}) = 0.70`$ instead of $`\alpha(\text{Yellow}) = 0.55`$ guarantees that a lower `Yellow` ARC credit can never trap a ZFS host permanently in `Yellow` once PSI returns to calm.

Exit thresholds require calm PSI (`Yellow`: $`\text{mem}_{\text{some10}} < 4`$, $`\text{mem}_{\text{full10}} < 0.5`$, $`\text{IO}_{\text{eff}} < 20`$; `Red`: $`\text{mem}_{\text{some10}} < 10`$, $`\text{mem}_{\text{full10}} < 2`$, $`\text{mem}_{\text{some60}} < 8`$, $`\text{IO}_{\text{eff}} < 35`$; `Critical`: $`\text{mem}_{\text{full10}} < 8`$) plus RAM above the band floor plus $`\Delta_{\text{pad}}`$ and swap below its release threshold (`< 0.15`/`0.35`/`0.55` disk, `< 0.50`/`0.70`/`0.85` zram—or ample RAM so cold idle swap never sticks).

### Preemption & Memory Exhaustion Halt

- **Critical preemption**: If `Critical` persists continuously for $15\text{s}$ with $\ge 2$ active compute builds (excluding fast-lane builds) and no preemption in flight or in its $30\text{s}$ post-preemption cooldown, `select_preemption_victim` cancels and re-queues the youngest (`min elapsed_sec`, tie-broken by largest `live_commit`) non-exclusive, non-`force_solo`, non-fast-lane active build holding at least $1\text{ GiB}$ commit (falling back to largest `live_commit` if none reaches $1\text{ GiB}$). Preemption does not consume a retry attempt.
- **Memory exhaustion halt (`is_memory_exhausted`)**: When zero builds are active, launches pause if $`\text{MemAvailable} + R_{\text{arc}} < \theta_{\text{red}}`$ (on `DiskOnly`/`Hybrid` when $`s_{\text{disk}} \ge 0.90`$; on `ZramOnly` unconditionally or when $`s_{\text{zram}} \ge 0.95`$ and below $`\theta_{\text{low}}`$; on swapless hosts unconditionally).

---

## 6. Fast Quiet-Host Gate (`quietGate`)

Gating PGO builds on 1-minute `loadavg` suffers from exponential decay $`L(t) = L_0 e^{-t/60}`$: draining a busy 32-thread host from load $28$ to $4$ wastes $60 \ln(28/4) \approx 117\text{s}$ while CPUs sit idle, and uninterruptible D-state disk I/O inflates `loadavg` even at 0% CPU.

When an `exclusive` build with `quietHost = true` has drained all active builds to $0$, `DrainController::is_host_quiet` checks:

1. `/proc/pressure/cpu` `some.avg10 < maxCpuPsiSome10` (default $5.0$; skipped if CPU PSI is unavailable), **and**
2. If `maxLoadAvg1m` is explicitly configured: `loadavg_1m < maxLoadAvg1m`; otherwise the **5-second rolling `/proc/stat` CPU busy ratio** (`< maxCpuBusyRatio`, default $0.15$), seeded at probe initialization and computed with `saturating_sub` to ignore SMP `iowait` tick regressions.
3. On tick-0 startup before two `/proc/stat` samples exist, if Linux CPU PSI is present and calm, `pacer` avoids falling back to `loadavg_1m / T` so D-state storage tasks never falsely block quiet entry (falling back to `loadavg_1m / T` only on platforms lacking both `/proc/stat` and CPU PSI).

Total waiting is bounded by `maxWaitSeconds` (default $180\text{s}$) so an active desktop never deadlocks the build.

---

## 7. Static Classification (`BuildKind`), Empirical Timing & Memory Regression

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

Over the latest $W = 12$ non-preempted samples for a `pkg_key`:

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

To estimate core-count-invariant `(serial_sec, parallel_work_sec)` from each completed build sample (`estimate_sample_timing`):

- **Full cgroup telemetry at $c \ge 2$**: Uses whole-build CPU inversion across total CPU time (`cpu_user + cpu_sys`) so parallel work in `installPhase` or `*CheckPhase` is captured automatically, with a 5% serial floor and exact wall-time consistency ($`s_{\mathrm{est}} + w_{\mathrm{est}} / c = t_{\mathrm{wall}}`$):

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

During each build, `RunningBuildTracker` maintains a 2.0-second sliding window of `(elapsed_sec, total_cpu_sec)` from the 200ms cgroup polls (requiring a window span $\ge 1.0\text{s}$ before updating and clamping to $T$) to measure `peak_active_cores`. Measuring the peak 2-second CPU rate captures short bursty compile phases even when surrounded by long serial configure/link phases (for samples where `peak_active_cores` was not captured—such as short builds finishing faster than the 2-second window or imported samples without window readings—the aggregator falls back to $`\max(\text{cpu}_{\text{build}} / t_{\text{build}},\, \text{cpu}_{\text{total}} / t_{\text{wall}})`$).

- **Per-sample saturation**: A full-telemetry sample with assigned core count $c$ is considered saturated iff:

```math
\text{saturated}(i) \iff \begin{cases}
  \text{peak\_active\_cores}_i \ge 0.85\,c & \text{if } \text{peak\_active\_cores}_i \text{ is recorded}, \\
  \max\!\left(\dfrac{\text{cpu}_{\text{build},i}}{t_{\text{build},i}},\; \dfrac{\text{cpu}_{\text{total},i}}{t_{\text{wall},i}}\right) \ge 0.70\,c & \text{otherwise.}
\end{cases}
```

- **Profile `peak_active_cores` & strict measured-peak `max_useful_cores`**: `peak_active_cores` is the 75th percentile across succeeded full samples (preferring $`c \ge 4`$ and excluding samples that saturated a strictly smaller core count than `max_tested_cores`). Because whole-build/phase average CPU parallelism is a valid lower bound on true peak concurrency (safe for proving scaling, saturation, oversubscription, or `Serial` behavior) but never an upper bound on bimodal builds (parallel compilation followed by long single-threaded LTO/link/check stages), `max_useful_cores` is inferred **strictly from samples with a measured 2-second rolling `peak_active_cores`**. Across uncontended full samples with $`c \ge 4`$, $`t_{\text{wall}} \ge 5\text{s}`$, and measured `peak_active_cores`, if the package is an oversubscriber or any uncontended sample saturated at $`c \ge c_{\max,\text{nonsat}}`$, `max_useful_cores` stays `None` (uncapped); otherwise:

```math
c_{\max} = \mathrm{clamp}\!\Big(\big\lceil 1.25 \cdot Q_{0.75}(\text{peak\_active\_cores}_{\text{nonsat}}) \big\rceil,\; 1,\; c_{\max,\text{nonsat}}\Big).
```

- **Automatic re-probing (`should_reprobe_parallelism`)**: So packages whose upstream build systems become more parallel over time are never trapped under a stale empirical ceiling (manual rules are never re-probed), `pacer` allows a one-off higher-core re-probe when:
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
- **Downgrades & mode cooldown**: Relaxing `Flaky -> Parallel` requires $`\text{flaky\_rate} < 0.10`$ and $`\text{clean\_streak} \ge 5`$; non-safety mode changes enforce `MODE_CHANGE_COOLDOWN = 3` builds between transitions.

### Package Key Normalization (`pkg_key`)

`src/profiler/identity.rs` normalizes derivations into stable keys so profiles persist across updates without conflating distinct build variants:

- **FOD prefix**: Fixed-output derivations receive `fod:<normalized>`.
- **Interpreter namespaces**: Versioned prefixes (`python3.14-*`, `perl5.40-*`, `lua5.4-*`, `ruby3.3-*`, `php8.3-*`) collapse to `python3-*`, `perl5-*`, `lua5-*`, `ruby-*`, `php-*`.
- **Linux kernels**: Collapses kernel versions across vanilla and flavored NixOS kernels (`cachyos`, `zen`, `xanmod`, `lqx`, `hardened`, `rt`, `lts`, `libre`) while preserving flavor tags and sub-derivations (`linux-cachyos-lto`, `linux-zen-modules-shrunk`), and never mangles `linux-headers`, `linux-firmware`, `linux-pam`, or `linux-api-headers`.
- **Toolchains & semantic/structural variants**: Normalizes versioned compiler slots (`llvm`, `clang`, `lld`, `gcc`, `rustc`, `ghc`, `openjdk`, `dotnet-sdk`), preserves semantic tags (`-unwrapped`, `-lto`, `-static`, `-debug`, `-minimal`, `-bin`, `-docs`), and preserves post-version structural Nixpkgs sub-derivation suffixes (`-extracted`, `-fhs`, `-fhsenv`, `-rootfs`, `-bwrap`, `-init`, `-desktop`, `-wrapper`, `-wrapped`, including chains such as `-fhsenv-rootfs`) even when `pname` matches the parent package—and keeps unambiguous wrapper tags (`-wrapper`, `-wrapped`) separated even when `env["version"]` includes the suffix—so fast wrappers never pollute real build profiles.
- **GPU accelerator suffix**: Appends `+cuda` or `+rocm` when GPU compute toolchains are detected, separating heavy GPU builds from CPU-only builds of the same package.
