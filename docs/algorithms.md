# Design Decisions & Algorithms

This document records the rationale behind `pacer`'s architectural choices and gives the exact mathematical specification of the scheduling, memory-conservation, pressure-control, and profiling algorithms implemented in the codebase.

For system structure and data flow, see [Architecture & Design](architecture.md). For operator workflows and CLI flags, see [Usage & Configuration Guide](usage.md).

---

## 1. Key Design Decisions

### Why Three Orthogonal Axes Instead of Package Classes

Grouping packages into coarse buckets like `small`, `heavy-mem`, or `heavy-cuda` conflates *how a build behaves* with *whether it is large relative to one machine's RAM*. A build consuming $16\text{ GiB}$ of RAM is a solo giant on a $16\text{ GiB}$ laptop and an ordinary parallel job on a $256\text{ GiB}$ workstation.

`pacer` separates:
1. **Behavioral mode** (`fetch`, `serial`, `parallel`, `flaky`, `exclusive`) — an intrinsic property of the derivation.
2. **Physical profile** (peak working-set commit, memory-per-core slope, effective parallelism, OOM/flaky rates) — host-independent measurements persisted in SQLite.
3. **Live host capabilities** (effective `cpuset` build threads $T$, total RAM $M$, swap topology, ZFS ARC, PSI, static build UID pool $`J_{\text{uid}}`$) — discovered at runtime.

Memory heaviness is computed live against the current host's $M$ at planning and admission time rather than baked into a static package class.

### Why No Static RAM Partitioning

Capping ZFS ARC or placing hard `MemoryMax` limits on `nix-daemon.service` wastes RAM whenever builds are idle and still causes premature OOM kills during brief link spikes. `pacer` instead leaves ZFS ARC uncapped and combines discounted reclaimable ARC accounting with closed-loop admission control and warm-ARC launch pacing.

### Why No Manual Core / CCD Pinning

Manually pinning builds to specific CPU subsets on hybrid or multi-CCD processors requires elevated privileges and forfeits compile throughput. Linux EEVDF scheduling paired with low `CPUWeight`/`IOWeight` on a dedicated `nix-build.slice` keeps interactive workloads responsive automatically. Operators who *do* wish to restrict Nix builds to a CPU subset can configure `AllowedCPUs=` on `nix-build.slice` or `nix-daemon.service`; `pacer` reads `cpuset.cpus.effective` at startup and treats that count as $T$.

### Why `match.pkgKey` Over Bare `pname` or Regex Rules

Normalized package keys distinguish fundamentally different builds of the same upstream package (such as `python3-torch` vs. `python3-torch+cuda`, or `linux-cachyos-lto` vs. `linux-cachyos-lto-modules-shrunk`) while surviving version bumps and interpreter minor-version upgrades. That lets `pacer profile suggest --format nix` emit exact, low-maintenance rules without fragile regexes.

---

## 2. Host Capability Discovery & Auto-Budgets

At startup, `pacer` discovers:
- **Effective build threads $T$**: parsed from `cpuset.cpus.effective` walking `nix-daemon.service` and its slice ancestors up to `/sys/fs/cgroup`, falling back to `available_parallelism()`.
- **Total RAM $M$**: from `/proc/meminfo` (`MemTotal`).
- **Build UID cap $`J_{\text{uid}}`$**: unconstrained ($\infty$) when `auto-allocate-uids = true` or `build-users-group = ""` (single-user store); otherwise the member count of `build-users-group` (resolved via `nix config show`, `/etc/nix/nix.conf` fallback, and `/etc/group` + `/etc/passwd`).

When overrides in `/etc/pacer/policy.json` are `null`, default budgets are derived from $`(T, M, J_{\text{uid}})`$:

```math
\begin{aligned}
B_{\text{solo}}(T) &= T \\[4pt]
B_{\text{green}}(T) &= \begin{cases}
  T & \text{if } T \le 4, \\
  \max\!\Big(1,\; T - \operatorname{clamp}\!\big(\lfloor T / 8 \rfloor,\; 1,\; 4\big)\Big) & \text{if } T > 4,
\end{cases} \\[4pt]
B_{\text{yellow}}(T) &= \max\!\left(1,\; \left\lfloor \frac{4\,B_{\text{green}}(T)}{7} \right\rfloor\right) \\[4pt]
J_{\max}(T, M, J_{\text{uid}}) &= \max\!\Bigg(1,\; \min\!\Bigg(T,\; \max\!\big(4, \lfloor T/4 \rfloor\big),\; \max\!\left(2, \left\lfloor \frac{M + 2\text{ GiB}}{4\text{ GiB}} \right\rfloor\right),\; 32,\; J_{\text{uid}}\Bigg)\Bigg) \\[4pt]
\text{fetch\_cap} &= \max\!\big(1,\; \min(4,\; J_{\max},\; J_{\text{uid}})\big) \\[4pt]
R_{\text{reserve}}(M) &= \operatorname{clamp}\!\Big(\lfloor 0.05\,M \rfloor,\; \min\!\big(1.5\text{ GiB},\; \lfloor 0.10\,M \rfloor\big),\; 8\text{ GiB}\Big) \\[4pt]
\text{safe\_retry\_cap}(T) &= \min\!\Big(T,\; \operatorname{clamp}\!\big(\lfloor T/4 \rfloor,\; 2,\; 8\big)\Big)
\end{aligned}
```

Adding $+2\text{ GiB}$ inside the RAM term of $`J_{\max}`$ rounds usable kernel-reported memory (for example $15.4\text{ GiB}$ on a $16\text{ GiB}$ host) to its nearest $4\text{ GiB}$ bucket instead of truncating downward.

A derivation with safety-margined predicted memory $\hat{P}$ is classified as memory-heavy on the current host iff:

```math
\text{is\_mem\_heavy}(\hat{P}, \text{profile}, M) \iff
\hat{P} \ge \max\!\Big(\min\!\big(2\text{ GiB},\; \lfloor 0.25\,M \rfloor\big),\; \lfloor 0.125\,M \rfloor\Big)
\;\lor\; \text{profile.oom\_rate} \ge 0.15
```

### Auto-Budget Scaling Examples

| Effective $T$ | Total $M$ | $`B_{\text{green}}`$ | $`B_{\text{solo}}`$ | $`B_{\text{yellow}}`$ | $`J_{\max}`$ | $`R_{\text{reserve}}`$ | `is_mem_heavy` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 4 GiB | 4 | 4 | 2 | 2 | 0.4 GiB | $\ge 1.0\text{ GiB}$ |
| 4 | 8 GiB | 4 | 4 | 2 | 2 | 0.8 GiB | $\ge 2.0\text{ GiB}$ |
| 8 | 16 GiB | 7 | 8 | 4 | 4 | 1.5 GiB | $\ge 2.0\text{ GiB}$ |
| 32 | 128 GiB | 28 | 32 | 16 | 8 | 6.4 GiB | $\ge 16.0\text{ GiB}$ |
| 64 | 256 GiB | 60 | 64 | 34 | 16 | 8.0 GiB | $\ge 32.0\text{ GiB}$ |
| 128 | 512 GiB | 124 | 128 | 70 | 32 | 8.0 GiB | $\ge 64.0\text{ GiB}$ |

### Budget Precedence

```math
\text{Hardware Auto} \;<\; \texttt{/etc/pacer/policy.json} \;<\; \text{CLI flags } (\texttt{--cores},\; \texttt{--solo-cores},\; \texttt{-j})
```

Percentage `CoreSpec` values (`"<pct>%"` in $(0, 100]$) resolve as $\operatorname{clamp}(\operatorname{round}(T \cdot \text{pct}/100),\, 1,\, T)$. If `budgets.cores` or `--cores` is set explicitly while `soloCores`/`--solo-cores` is omitted, $`B_{\text{solo}}`$ is also capped to the explicit concurrent budget so interactive CPU throttling is never bypassed by a lone build.

---

## 3. Critical-Path Priority & Elastic Core Allocation

### DAG Critical-Path Priority Ordering

For each unbuilt derivation $u$ with estimated wall time $\hat{d}(u)$ (empirical EWMA wall time when available, otherwise its cold prior's default wall time), `BuildDag` computes bottom-up critical-path length in reverse topological order in $O(|V| + |E|)$:

```math
CP(u) = \hat{d}(u) + \max_{v \in \text{dependents}(u)} CP(v)
```

Ready candidates are ordered by `compare_by_critical_path`: descending $CP(u)$, tie-breaking by descending $\hat{d}(u)$, then lexicographically ascending `drv_path`.

### Strict Solo Bottleneck vs. Bilateral Water-Filling

Because Nix fixes `--cores` at process launch, `pacer` chooses core counts dynamically across two regimes:

1. **Strict Solo Bottleneck**: When zero compute builds are active and only one compute derivation is ready (or the candidate has `mode = Exclusive`), no sibling can make progress until it finishes. The active core pool switches from $`B_{\text{green}}`$ to $`B_{\text{solo}}`$ (under `Green`; `Yellow`/`Red`/`Critical` remain bounded by $`B_{\text{yellow}}`$). `Fetch`, `Serial`, and `Flaky` never trigger solo saturation.
2. **Queue-Aware Bilateral Water-Filling**: When multiple compute builds are ready, `allocate_ready_queue` forms a feasible lookahead batch $`Q_k`$ bounded by remaining compute job slots (accounting for static build UIDs already occupied by active fetches), live admission budget $`B_{\text{admit}}`$, and a minimum parallel grain:

```math
g_{\min} = \operatorname{clamp}\!\left(\left\lfloor \frac{B_{\text{pool}}}{J_{\max}} \right\rfloor,\; 1,\; 4\right), \qquad
k_{\text{grain}} = \max\!\left(1,\; \left\lfloor \frac{C_{\text{avail}}}{g_{\min}} \right\rfloor\right)
```

One-core `Serial` and `Trivial` builds ($`u_i = 1`$) are exempted from $`k_{\text{grain}}`$ so they reserve their single core immediately alongside long parallel peers instead of starving behind them.

For each job $`i \in Q_k`$, `pacer` resolves bounds $`[l_i, u_i]`$ (respecting manual rules, `safe_retry_cap`, right-censored parallelism caps, OOM core caps, and retry caps). When $`|Q_k| > 1`$, each job's water-filling ceiling is further clamped to the maximum core count fitting within $`B_{\text{admit}}`$ so cores that a memory-heavy build cannot safely use flow automatically to ready siblings.

Given critical-path weights:

```math
w_i = \operatorname{clamp}\!\left(\sqrt{\frac{CP_i}{\overline{CP}}},\; 0.75,\; 2.0\right), \qquad
\overline{CP} = \frac{1}{|Q_k|} \sum_{j \in Q_k} CP_j
```

`water_fill` solves iteratively for the unique monotone water level $\lambda > 0$ satisfying:

```math
\sum_{i \in Q_k} \operatorname{clamp}(\lambda\,w_i,\; l_i,\; u_i) = C_{\text{avail}}
```

Because the sum is monotonically non-decreasing in $\lambda$, each iteration pins strictly the provably binding side (floors when the clamped sum exceeds remaining cores, ceilings when it falls short), guaranteeing exact convergence without oscillation even under simultaneous floor and ceiling constraints. Interior fractional values are rounded to integers via largest-remainder allocation so allocated cores sum exactly to $`C_{\text{avail}}`$.

**Illustrative traces on a 32-thread host ($`B_{\text{green}} = 28`$, $`B_{\text{solo}} = 32`$, $`J_{\max} = 8`$):**
- 8 equal ready parallel builds $\rightarrow$ `[4, 4, 4, 4, 3, 3, 3, 3]` (all 8 overlap serial phases).
- 1 critical-path build ($CP = 600\text{s}$) + 5 short builds ($CP = 45\text{s}$) $\rightarrow$ `[10, 4, 4, 4, 3, 3]`.
- 1 parallel build + 3 ready `serial` builds $\rightarrow$ `[25, 1, 1, 1]`.
- Lone straggler or drained `exclusive` build $\rightarrow$ `32` cores.

### Right-Censored Parallelism Cap & Decaying OOM Core Cap

- **Right-censored empirical parallelism cap**: To avoid trapping a linearly scaling package that merely happened to run on few cores earlier, `empirical_parallelism_cap` caps cores at $`\lceil 1.5 \cdot P_{50} \rceil`$ **only** when the package was demonstrably non-saturated:

```math
C_{\text{par}} = \left\lceil 1.5 \cdot P_{50} \right\rceil
\quad \text{iff} \quad
n \ge 3 \;\land\; C_{\max} \ge 4 \;\land\; P_{50} < 0.70 \cdot C_{\max}
```

- **Host-contextualized OOM core cap with clean-streak decay**: After a recorded OOM at $`c_{\text{oom}}`$ cores on a host with $`M_{\text{oom}}`$ RAM, `effective_oom_cores_cap` limits cores to:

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
f_{\text{zram}} &= \operatorname{clamp}\!\left(\frac{\text{zram\_mem\_used}}{\text{zram\_used} + \text{disk\_used}},\; 0,\; 1\right) \\[4pt]
\text{ram\_commit} &= \text{anon\_commit} + \text{zswap} + \operatorname{round}\!\big(\text{swap\_current} \cdot f_{\text{zram}}\big)
\end{aligned}
```

When `/sys/block/zram*/mm_stat` is hidden by container sysfs, `zram_mem_used` conservatively defaults to $`0.5 \cdot \text{zram\_used}`$. Because `zram` lives inside physical RAM while disk swap does not, $`\text{ram\_commit}`$ counts compressed `zram` pages at their real RAM cost and counts disk swap as $0$ physical RAM.

### Unmaterialized Commit & Safe Tail-Phase Reserve Release

To prevent rapid-fire launches from overcommitting RAM before compiles warm up, `compute_headroom` subtracts the unmaterialized forecast of all active builds:

```math
\begin{aligned}
\text{ram\_used}_j &= \begin{cases}
  0 & \text{if } t_{\text{elapsed},j} < 5\text{s} \quad (\text{memory warmup window}), \\
  \text{ram\_commit}_j & \text{otherwise (with slice-proportional fallback only if per-drv cgroups are unavailable)},
\end{cases} \\[4pt]
F_j &= \begin{cases}
  \min\!\big(\hat{P}_j,\; \max(\text{ram\_used}_j,\; 512\text{ MiB})\big) & \text{if } \text{phase}_j \in \{\texttt{fixupPhase}, \texttt{distPhase}, \texttt{stripPhase}, \texttt{pythonOutputDistPhase}\}, \\
  \hat{P}_j & \text{otherwise},
\end{cases} \\[4pt]
\text{Unmat} &= \sum_{j \in \text{active}} \max(0,\; F_j - \text{ram\_used}_j), \qquad
B_{\text{admit}} = \max\!\big(0,\; E_{\text{ram}}(b) - \text{Unmat}\big).
\end{aligned}
```

> **Why `installPhase` is excluded from tail-phase release:** Real builds (such as `eigen` running parallel Doxygen documentation builds inside `installPhase`) can spawn heavy parallel work during `installPhase`. Releasing unmaterialized reserves strictly in post-install packaging/stripping phases unblocks queued heavy builds immediately without risking memory collisions.

### Warm-ARC Ramp Pacing

When ZFS ARC is warm and `MemAvailable` sits near $`R_{\text{reserve}}`$, launching several large jobs back-to-back in `Green` can outpace ARC eviction threads. Let remaining direct (non-ARC) RAM and the host-RAM-scaled reclaim threshold be:

```math
D_{\text{rem}} = \max\!\Big(0,\; \max\!\big(0,\; \text{MemAvailable} - R_{\text{reserve}}(M)\big) - \text{Unmat}\Big),
\qquad
R_{\text{pace}}(M) = \min\!\big(4\text{ GiB},\; \lfloor 0.10\,M \rfloor\big).
```

A candidate requires ARC reclaim pacing iff:

```math
\text{mode} \ne \text{Fetch}
\;\land\; \hat{P} \ge 1\text{ GiB}
\;\land\; \hat{P} > D_{\text{rem}}
\;\land\; R_{\text{arc}} > R_{\text{pace}}(M).
```

Consecutive ARC-reclaim launches are paced by $9\text{s}$ (`ArcRampPacing`). Exempting `Fetch` and sub-$1\text{ GiB}$ builds guarantees warm ARC never stalls downloads or lightweight derivations.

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
- **Reserved-giant / `force_solo` drain**: If the highest-priority ready compute job is blocked by running siblings for $60\text{s}$ (either `force_solo`, or $`E_{\text{ram}} \ge \hat{P}_{\min} > B_{\text{admit}}`$), `DrainController` transitions to `ReservedGiant` and pauses competing launches until siblings drain (`Fetch` stays fast-laned unless the reservation is `force_solo`).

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

- **Critical preemption**: If `Critical` persists continuously for $15\text{s}$ with $\ge 2$ active compute builds and no preemption in flight or in its $30\text{s}$ post-preemption cooldown, `select_preemption_victim` cancels and re-queues the youngest (`min elapsed_sec`, tie-broken by largest `live_commit`) non-exclusive, non-`force_solo`, non-fetch active build holding at least $1\text{ GiB}$ commit (falling back to largest `live_commit` if none reaches $1\text{ GiB}$). Preemption does not consume a retry attempt.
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

## 7. Empirical Profiling, Cold-Start Priors & Regression

### Cold-Start Priors ($n = 0$)

When a package has no recorded memory samples (`sample_count == 0` or `peak_commit_bytes == None`), `pacer` predicts memory $`\hat{P}_{\text{cold}}(c) = b_0 + m_0 \cdot c`$ and initial wall time from `.drv` metadata (`ColdPrior` in `src/types.rs` and `PolicyMatcher` in `src/config/matcher.rs`):

| Cold Prior | Trigger | Base + Per-Core Memory | Default Wall | Notes |
| --- | --- | --- | ---: | --- |
| `Fetch` | Fixed-output derivation (`outputHash`) | $128\text{ MiB} + 0/\text{core}$ | $10\text{s}$ | 0 compute cores |
| `Trivial` | `preferLocalBuild=1` with `allowSubstitutes` disabled/empty/unset (and not FOD/PGO/`big-parallel`/CUDA-compiler/ROCm) | $128\text{ MiB} + 0/\text{core}$ | $1\text{s}$ | Auto-capped to 1 core in `Parallel` unless overridden or proven parallel ($`P_{50} \ge 1.5`$ or wall $\ge 15\text{s}$) |
| `Serial` | `mode = Serial` | $256\text{ MiB} + 256\text{ MiB}/\text{core}$ | $30\text{s}$ | 1 core |
| `Standard` | Default `Parallel` / `Flaky` | $512\text{ MiB} + 600\text{ MiB}/\text{core}$ | $45\text{s}$ | General-purpose compile prior |
| `BigParallel` | `big-parallel` in `requiredSystemFeatures` | $1\text{ GiB} + 1\text{ GiB}/\text{core}$ | $180\text{s}$ | Heavy multi-core packages |
| `Cuda` | **CUDA compiler-gated**: `cuda_nvcc` or `cudatoolkit` in inputs/env | $4\text{ GiB} + 2253\text{ MiB}/\text{core}$ ($\approx 2.2\text{ GiB/c}$) | $1200\text{s}$ | Runtime-only wrappers linking `cuda_cudart`/`libcublas` keep `+cuda` identity without receiving `ColdPrior::Cuda` |
| `Rocm` | ROCm/HIP toolchain inputs or env (`hipcc`, `rocm-core`, `rocblas`, etc.) | $4\text{ GiB} + 3277\text{ MiB}/\text{core}$ ($\approx 3.2\text{ GiB/c}$) | $900\text{s}$ | Separate from `Cuda` |
| `ExclusivePgo` | PGO markers (`profilingPhase`, `enablePgo`, `profileserver.py`) | $6\text{ GiB} + 1536\text{ MiB}/\text{core}$ ($1.5\text{ GiB/c}$) | $1800\text{s}$ | Exclusive + `quietHost` by default |

### Rolling-Window Upper-Envelope Theil-Sen Memory Model

Over the latest $W = 12$ non-preempted samples for a `pkg_key`:

1. **OOM right-censoring**: An OOM-killed sample was terminated before finishing allocation; its effective memory observation is inflated by $1.25\times$:
   ```math
   m_i^{\text{eff}} = \operatorname{round}\!\Big(1.25 \cdot \max(\text{peak\_total\_mem}_i,\; \text{cgroup\_memory\_peak}_i)\Big)
   ```
   Non-OOM samples contribute `peak_total_mem_bytes` only when `telemetry_completeness == Full`.
2. **Peak watermark**: $`P_{\text{peak}} = \max\big(Q_q(\{m_i^{\text{eff}}\}),\, \max_{i \in \text{OOM}} m_i^{\text{eff}}\big)`$ using linear-interpolated quantile $q = 0.90$ for $`n_{\text{mem}} < 5`$ and $q = 0.95$ for $`n_{\text{mem}} \ge 5`$.
3. **Calibrated upper-envelope Theil-Sen regression**: Once samples span distinct core counts with $`c_{\max} / c_{\min} \ge 1.5`$, `fit_theil_sen_envelope` computes the non-negative median pairwise slope and shifts the intercept up to the upper residual quantile (and strictly above every inflated OOM observation):

```math
\begin{aligned}
s &= \max\!\left(0,\; \operatorname{median}_{i < j,\; c_i \ne c_j} \frac{m_j^{\text{eff}} - m_i^{\text{eff}}}{c_j - c_i}\right), \\[4pt]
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
  \operatorname{round}\!\Big(P_{\text{peak}} \cdot \operatorname{clamp}\!\big(0.35 + 0.65\,(c / c_{\text{ref}}),\; 0.45,\; 1.50\big)\Big) & \text{otherwise (single-point anchor } c_{\text{ref}}\text{)}.
\end{cases}
```

5. **Admission safety margin with OOM clean-streak decay**: $`\hat{P}(c) = \operatorname{round}(\hat{P}_{\text{raw}}(c) \cdot \mu)`$ where:
   - Base margin: $`\mu_0 = 1.00`$ (cold prior), $1.25$ ($n < 3$), $1.15$ ($n \ge 3$), or $1.35$ (`is_oversubscriber`).
   - Active OOM floor: if `last_oom_cores` is recorded, $`\mu = \max(\mu_0, 1.35)`$ **unless** decayed by $`\text{clean\_streak} \ge 5 \land \text{oom\_rate} < 0.15`$.

### EWMA Wall Time, Parallelism & Oversubscription

- **Contention-damped EWMA wall time**: Over succeeded samples with finite positive $`t_i = \text{wall\_sec}_i`$:
  ```math
  \hat{d}_i = \alpha_i\,t_i + (1 - \alpha_i)\,\hat{d}_{i-1}, \qquad
  \alpha_i = \begin{cases}
    0.175 & \text{if } \text{concurrent\_jobs\_max}_i > 2 \;\lor\; \text{band}_i \ne \text{Green}, \\
    0.35  & \text{otherwise.}
  \end{cases}
  ```
- **Build parallelism & core efficiency**: Recognized build phases are `buildPhase`, `build`, `compilePhase`, and any `*BuildPhase`/`*CompilePhase` not starting with `pre` or `post`. For each full sample with $`t_i \ge 5\text{s}`$:
  ```math
  \text{par}_i = \max\!\left(\frac{\text{cpu}_{\text{build},i}}{t_{\text{build},i}},\; \frac{\text{cpu}_{\text{user},i} + \text{cpu}_{\text{sys},i}}{t_i}\right), \qquad
  \text{eff}_i = \frac{\text{cpu}_{\text{user},i} + \text{cpu}_{\text{sys},i}}{t_i \cdot c_i}
  ```
  Taking the maximum over build-phase parallelism and overall CPU/wall parallelism prevents packages whose heavy parallel work runs in another phase (such as `installPhase`) from being under-measured and wrongly core-capped. `build_parallelism_p50` is the contention-weighted median (`1.0` uncontended, `0.5` contended), preferring samples with $`c_i \ge 4`$.
- **Oversubscriber detection**: A package is flagged `is_oversubscriber = true` if any full sample has `peak_pids > max(24, 4c)` **and** either `par_i > 1.35 c` or (`peak_pids >= 0.85 T` while `c <= T/2`). Oversubscribers use inelastic peak memory and reserve their empirical core footprint during admission.

### Confidence Curve & Asymmetric Mode Hysteresis

```math
\text{confidence}(n_{\text{mem}}) = \operatorname{round}_2\!\big(1 - e^{-n_{\text{mem}} / 2.5}\big)
```

At $`n_{\text{mem}} = 3`$, $\text{confidence} = 0.70$, aligning with the optimization gate:

- **Safety escalations (`Exclusive`, `Flaky`)** apply immediately at $n \ge 1$ (`Exclusive` upon observed PGO; `Flaky` when $`\text{flaky\_rate} \ge 0.25`$ with $\ge 1$ confirmed flaky retry pass).
- **Optimization (`Serial`)** requires $`n_{\text{mem}} \ge 3`$, $\text{confidence} \ge 0.70$, $\hat{d} \ge 15\text{s}$, $`C_{\max} \ge 4`$, $`P_{50} < 1.35`$, and `!is_oversubscriber` (exiting back to `Parallel` only when $`P_{50} > 1.85`$ or `is_oversubscriber`).
- **Downgrades & mode cooldown**: Relaxing `Flaky -> Parallel` requires $`\text{flaky\_rate} < 0.10`$ and $`\text{clean\_streak} \ge 5`$; non-safety mode changes enforce `MODE_CHANGE_COOLDOWN = 3` builds between transitions.

### Package Key Normalization (`pkg_key`)

`src/profiler/identity.rs` normalizes derivations into stable keys so profiles persist across updates without conflating distinct build variants:

- **FOD prefix**: Fixed-output derivations receive `fod:<normalized>`.
- **Interpreter namespaces**: Versioned prefixes (`python3.14-*`, `perl5.40-*`, `lua5.4-*`, `ruby3.3-*`, `php8.3-*`) collapse to `python3-*`, `perl5-*`, `lua5-*`, `ruby-*`, `php-*`.
- **Linux kernels**: Collapses kernel versions across vanilla and flavored NixOS kernels (`cachyos`, `zen`, `xanmod`, `lqx`, `hardened`, `rt`, `lts`, `libre`) while preserving flavor tags and sub-derivations (`linux-cachyos-lto`, `linux-zen-modules-shrunk`), and never mangles `linux-headers`, `linux-firmware`, `linux-pam`, or `linux-api-headers`.
- **Toolchains & semantic variants**: Normalizes versioned compiler slots (`llvm`, `clang`, `lld`, `gcc`, `rustc`, `ghc`, `openjdk`, `dotnet-sdk`) and preserves `-unwrapped`, `-lto`, `-static`, `-debug`, `-minimal`, `-bin`, `-docs`.
- **GPU accelerator suffix**: Appends `+cuda` or `+rocm` when GPU compute toolchains are detected, separating heavy GPU builds from CPU-only builds of the same package.
