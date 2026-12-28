use crate::types::{MIB, PressureBand, SwapKind, SystemSnapshot};

const SWAPLESS_TIGHTEN_FACTOR: f64 = 1.35;
const GLOBAL_IO_CORROBORATION_MEM_PSI_SOME10: f64 = 2.0;
const GLOBAL_IO_CORROBORATION_MEM_PSI_FULL10: f64 = 0.5;
const GLOBAL_IO_CORROBORATION_SWAPOUT_BYTES_PER_SEC: f64 = MIB as f64;
const SWAPOUT_RATE_MAX_INTERVAL_SEC: f64 = 30.0;

/// RAM headroom thresholds scaled proportionally from host `MemTotal` with low-RAM floors
/// valid down to 2-4 GiB VMs. Swapless hosts tighten every band by `1.35x`.
///
/// `low_ram_min` (6% of `MemTotal`, floor 256 MiB) gates Yellow on DiskOnly/Hybrid hosts
/// (where disk swap provides spill headroom) and gates Red on ZramOnly/swapless hosts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadroomThresholds {
    pub red_min: u64,
    pub low_ram_min: u64,
    pub yellow_min: u64,
    pub green_min: u64,
    pub hysteresis_pad: u64,
}

impl HeadroomThresholds {
    pub fn for_host(mem_total_bytes: u64, swap_kind: SwapKind) -> Self {
        let mem_total = mem_total_bytes as f64;
        let base_red = (128 * MIB).max((0.03 * mem_total).round() as u64);
        let base_low_ram = (256 * MIB).max((0.06 * mem_total).round() as u64);
        let base_yellow = (512 * MIB).max((0.12 * mem_total).round() as u64);
        let base_green = (768 * MIB).max((0.18 * mem_total).round() as u64);
        let base_pad = (128 * MIB).max((0.02 * mem_total).round() as u64);

        if swap_kind == SwapKind::None {
            let tighten = |bytes: u64| ((bytes as f64) * SWAPLESS_TIGHTEN_FACTOR).round() as u64;
            Self {
                red_min: tighten(base_red),
                low_ram_min: tighten(base_low_ram),
                yellow_min: tighten(base_yellow),
                green_min: tighten(base_green),
                hysteresis_pad: tighten(base_pad),
            }
        } else {
            Self {
                red_min: base_red,
                low_ram_min: base_low_ram,
                yellow_min: base_yellow,
                green_min: base_green,
                hysteresis_pad: base_pad,
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PressureConfig {
    pub dwell_yellow_to_green_sec: f64,
    pub dwell_red_to_yellow_sec: f64,
    pub dwell_critical_to_red_sec: f64,
}

impl Default for PressureConfig {
    fn default() -> Self {
        Self {
            dwell_yellow_to_green_sec: 15.0,
            dwell_red_to_yellow_sec: 20.0,
            dwell_critical_to_red_sec: 30.0,
        }
    }
}

/// 4-state pressure hysteresis controller combining optional PSI telemetry with host-scaled
/// RAM headroom and swap-topology rules (`None`, `DiskOnly`, `ZramOnly`, `Hybrid`).
#[derive(Clone, Debug)]
pub struct PressureController {
    band: PressureBand,
    deescalate_since: Option<f64>,
    psi_mem_io_available: bool,
    config: PressureConfig,
    last_disk_swap_sample: Option<(f64, u64)>,
}

impl PressureController {
    pub fn new(psi_mem_io_available: bool) -> Self {
        Self::with_config(psi_mem_io_available, PressureConfig::default())
    }

    pub fn with_config(psi_mem_io_available: bool, config: PressureConfig) -> Self {
        Self {
            band: PressureBand::Green,
            deescalate_since: None,
            psi_mem_io_available,
            config,
            last_disk_swap_sample: None,
        }
    }

    pub fn band(&self) -> PressureBand {
        self.band
    }

    pub fn psi_mem_io_available(&self) -> bool {
        self.psi_mem_io_available
    }

    pub fn set_psi_mem_io_available(&mut self, available: bool) {
        self.psi_mem_io_available = available;
    }

    fn observe_disk_swapout(&mut self, disk_used_bytes: u64, now_sec: f64) -> bool {
        if !now_sec.is_finite() {
            return false;
        }
        match self.last_disk_swap_sample {
            Some((prev_sec, prev_bytes)) if now_sec > prev_sec => {
                let dt = now_sec - prev_sec;
                let delta = disk_used_bytes.saturating_sub(prev_bytes);
                self.last_disk_swap_sample = Some((now_sec, disk_used_bytes));
                dt <= SWAPOUT_RATE_MAX_INTERVAL_SEC
                    && (delta as f64 / dt) >= GLOBAL_IO_CORROBORATION_SWAPOUT_BYTES_PER_SEC
            }
            Some((prev_sec, _)) if now_sec < prev_sec => {
                self.last_disk_swap_sample = Some((now_sec, disk_used_bytes));
                false
            }
            Some(_) => false,
            None => {
                self.last_disk_swap_sample = Some((now_sec, disk_used_bytes));
                false
            }
        }
    }

    /// Updates the pressure band at virtual time `now_sec`. Escalates immediately; de-escalates
    /// strictly one level per tick after continuous dwell (`15s` / `20s` / `30s`).
    pub fn update(
        &mut self,
        snapshot: &SystemSnapshot,
        effective_ram_for_band: impl Fn(PressureBand) -> u64,
        now_sec: f64,
    ) -> Option<(PressureBand, PressureBand)> {
        let old = self.band;
        let active_disk_swapout =
            self.observe_disk_swapout(snapshot.mem.swap.disk_used_bytes, now_sec);
        let current_ram_bytes = effective_ram_for_band(self.band);
        let raw = raw_escalation_band_with_swapout(
            snapshot,
            current_ram_bytes,
            self.psi_mem_io_available,
            active_disk_swapout,
        );

        if raw > self.band {
            self.band = raw;
            self.deescalate_since = None;
            return Some((old, self.band));
        }

        if self.band > PressureBand::Green {
            // Evaluate de-escalation against the target band's ARC credit so a steeper Yellow
            // `arc_alpha` cannot trap a ZFS host permanently in Yellow once PSI returns to calm.
            let target_band = step_down_one(self.band);
            let target_ram_bytes = effective_ram_for_band(target_band);
            let raw_at_target = raw_escalation_band_with_swapout(
                snapshot,
                target_ram_bytes,
                self.psi_mem_io_available,
                active_disk_swapout,
            );
            if raw_at_target < self.band
                && exit_condition_holds_with_swapout(
                    self.band,
                    snapshot,
                    target_ram_bytes,
                    self.psi_mem_io_available,
                    active_disk_swapout,
                )
            {
                let since = *self.deescalate_since.get_or_insert(now_sec);
                let dwell = match self.band {
                    PressureBand::Critical => self.config.dwell_critical_to_red_sec,
                    PressureBand::Red => self.config.dwell_red_to_yellow_sec,
                    PressureBand::Yellow => self.config.dwell_yellow_to_green_sec,
                    PressureBand::Green => 0.0,
                };
                if now_sec - since >= dwell {
                    self.band = target_band;
                    // Re-evaluate against the next lower band to arm the next dwell timer without
                    // ever stepping down twice in one tick.
                    if self.band > PressureBand::Green {
                        let next_target_band = step_down_one(self.band);
                        let next_ram_bytes = effective_ram_for_band(next_target_band);
                        let next_raw = raw_escalation_band_with_swapout(
                            snapshot,
                            next_ram_bytes,
                            self.psi_mem_io_available,
                            active_disk_swapout,
                        );
                        if next_raw < self.band
                            && exit_condition_holds_with_swapout(
                                self.band,
                                snapshot,
                                next_ram_bytes,
                                self.psi_mem_io_available,
                                active_disk_swapout,
                            )
                        {
                            self.deescalate_since = Some(now_sec);
                        } else {
                            self.deescalate_since = None;
                        }
                    } else {
                        self.deescalate_since = None;
                    }
                    return Some((old, self.band));
                }
            } else {
                self.deescalate_since = None;
            }
        }

        None
    }
}

/// Returns `true` when global `/proc/pressure/io` is corroborated by memory or swapout pressure,
/// preventing unrelated host `io_uring` workloads or separate storage pools from causing false
/// Yellow/Red stalls when cgroup-scoped `build_io_psi` is unavailable.
pub fn is_global_io_psi_corroborated(snapshot: &SystemSnapshot, active_disk_swapout: bool) -> bool {
    active_disk_swapout
        || snapshot.psi_memory.some_avg10 >= GLOBAL_IO_CORROBORATION_MEM_PSI_SOME10
        || snapshot.psi_memory.full_avg10 >= GLOBAL_IO_CORROBORATION_MEM_PSI_FULL10
}

/// Resolves the effective I/O `full_avg10` pressure for build scheduling: prefers cgroup-scoped
/// `build_io_psi` when available, otherwise uses global `psi_io` only when corroborated by memory
/// or disk swapout pressure.
pub fn effective_io_psi_full_avg10(snapshot: &SystemSnapshot, active_disk_swapout: bool) -> f64 {
    if let Some(build_io) = &snapshot.build_io_psi {
        build_io.full_avg10
    } else if is_global_io_psi_corroborated(snapshot, active_disk_swapout) {
        snapshot.psi_io.full_avg10
    } else {
        0.0
    }
}

/// Evaluates instantaneous escalation pressure band using PSI (when available), `MemTotal`-scaled
/// headroom thresholds, and swap-topology alarms.
pub fn raw_escalation_band(
    snapshot: &SystemSnapshot,
    effective_ram_bytes: u64,
    psi_mem_io_available: bool,
) -> PressureBand {
    raw_escalation_band_with_swapout(snapshot, effective_ram_bytes, psi_mem_io_available, false)
}

fn raw_escalation_band_with_swapout(
    snapshot: &SystemSnapshot,
    effective_ram_bytes: u64,
    psi_mem_io_available: bool,
    active_disk_swapout: bool,
) -> PressureBand {
    let psi_mem = &snapshot.psi_memory;
    let effective_io_full10 = effective_io_psi_full_avg10(snapshot, active_disk_swapout);
    let swap_kind = snapshot.mem.swap.kind();
    let thresholds = HeadroomThresholds::for_host(snapshot.mem.mem_total_bytes, swap_kind);

    let psi_critical =
        psi_mem_io_available && (psi_mem.full_avg10 >= 25.0 || psi_mem.full_avg60 >= 12.0);
    let psi_red = psi_mem_io_available
        && (psi_mem.some_avg10 >= 25.0
            || psi_mem.full_avg10 >= 8.0
            || psi_mem.some_avg60 >= 15.0
            || effective_io_full10 >= 65.0);
    let psi_yellow = psi_mem_io_available
        && (psi_mem.some_avg10 >= 10.0 || psi_mem.full_avg10 >= 2.0 || effective_io_full10 >= 40.0);

    let (mem_critical, mem_red, mem_yellow) = match swap_kind {
        SwapKind::DiskOnly | SwapKind::Hybrid => {
            let disk_swap_ratio = snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0);
            let crit = (disk_swap_ratio >= 0.65
                && (effective_ram_bytes < thresholds.low_ram_min
                    || (psi_mem_io_available && psi_mem.full_avg10 >= 8.0)))
                || (!psi_mem_io_available && effective_ram_bytes < thresholds.red_min);
            let red = effective_ram_bytes < thresholds.red_min
                || (!psi_mem_io_available && effective_ram_bytes < thresholds.low_ram_min)
                || (disk_swap_ratio >= 0.40
                    && (effective_ram_bytes < thresholds.yellow_min
                        || (psi_mem_io_available && psi_mem.some_avg10 >= 10.0)));
            let yellow = effective_ram_bytes < thresholds.low_ram_min
                || (!psi_mem_io_available && effective_ram_bytes < thresholds.yellow_min)
                || (disk_swap_ratio >= 0.20
                    && (effective_ram_bytes < thresholds.yellow_min
                        || (psi_mem_io_available && psi_mem.some_avg10 >= 5.0)));
            (crit, red, yellow)
        }
        SwapKind::ZramOnly => {
            let zram_used_ratio = snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0);
            let crit = effective_ram_bytes < thresholds.red_min
                || (zram_used_ratio >= 0.95
                    && (effective_ram_bytes < thresholds.low_ram_min
                        || (psi_mem_io_available && psi_mem.full_avg10 >= 8.0)));
            let red = effective_ram_bytes < thresholds.low_ram_min
                || (zram_used_ratio >= 0.80
                    && (effective_ram_bytes < thresholds.yellow_min
                        || (psi_mem_io_available && psi_mem.some_avg10 >= 10.0)));
            let yellow = effective_ram_bytes < thresholds.yellow_min
                || (zram_used_ratio >= 0.60
                    && (effective_ram_bytes < thresholds.green_min
                        || (psi_mem_io_available && psi_mem.some_avg10 >= 5.0)));
            (crit, red, yellow)
        }
        SwapKind::None => {
            // Swapless hosts have zero swap spill buffer: never fire swap alarms, gate directly
            // on the 1.35x tightened RAM headroom bands.
            (
                effective_ram_bytes < thresholds.red_min,
                effective_ram_bytes < thresholds.low_ram_min,
                effective_ram_bytes < thresholds.yellow_min,
            )
        }
    };

    if psi_critical || mem_critical {
        PressureBand::Critical
    } else if psi_red || mem_red {
        PressureBand::Red
    } else if psi_yellow || mem_yellow {
        PressureBand::Yellow
    } else {
        PressureBand::Green
    }
}

/// Evaluates whether the hysteresis exit condition holds for `band`.
pub fn exit_condition_holds(
    band: PressureBand,
    snapshot: &SystemSnapshot,
    effective_ram_bytes: u64,
    psi_mem_io_available: bool,
) -> bool {
    exit_condition_holds_with_swapout(
        band,
        snapshot,
        effective_ram_bytes,
        psi_mem_io_available,
        false,
    )
}

fn exit_condition_holds_with_swapout(
    band: PressureBand,
    snapshot: &SystemSnapshot,
    effective_ram_bytes: u64,
    psi_mem_io_available: bool,
    active_disk_swapout: bool,
) -> bool {
    let psi_mem = &snapshot.psi_memory;
    let effective_io_full10 = effective_io_psi_full_avg10(snapshot, active_disk_swapout);
    let swap_kind = snapshot.mem.swap.kind();
    let thresholds = HeadroomThresholds::for_host(snapshot.mem.mem_total_bytes, swap_kind);

    let psi_ok = if !psi_mem_io_available {
        true
    } else {
        match band {
            PressureBand::Green => true,
            PressureBand::Yellow => {
                psi_mem.some_avg10 < 4.0 && psi_mem.full_avg10 < 0.5 && effective_io_full10 < 20.0
            }
            PressureBand::Red => {
                psi_mem.some_avg10 < 10.0
                    && psi_mem.full_avg10 < 2.0
                    && psi_mem.some_avg60 < 8.0
                    && effective_io_full10 < 35.0
            }
            PressureBand::Critical => psi_mem.full_avg10 < 8.0,
        }
    };

    if !psi_ok {
        return false;
    }

    match (band, swap_kind) {
        (PressureBand::Green, _) => true,
        (PressureBand::Yellow, SwapKind::DiskOnly | SwapKind::Hybrid) => {
            let disk_swap_ratio = snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0);
            let ram_floor = if psi_mem_io_available {
                thresholds
                    .low_ram_min
                    .saturating_add(thresholds.hysteresis_pad)
            } else {
                thresholds.green_min
            };
            effective_ram_bytes >= ram_floor
                && (disk_swap_ratio < 0.15 || effective_ram_bytes >= thresholds.green_min)
        }
        (PressureBand::Red, SwapKind::DiskOnly | SwapKind::Hybrid) => {
            let disk_swap_ratio = snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0);
            let ram_floor = if psi_mem_io_available {
                thresholds.red_min.saturating_add(thresholds.hysteresis_pad)
            } else {
                thresholds
                    .low_ram_min
                    .saturating_add(thresholds.hysteresis_pad)
            };
            effective_ram_bytes >= ram_floor
                && (disk_swap_ratio < 0.35
                    || effective_ram_bytes
                        >= thresholds
                            .yellow_min
                            .saturating_add(thresholds.hysteresis_pad))
        }
        (PressureBand::Critical, SwapKind::DiskOnly | SwapKind::Hybrid) => {
            let disk_swap_ratio = snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0);
            let ram_ok = psi_mem_io_available
                || effective_ram_bytes
                    >= thresholds.red_min.saturating_add(thresholds.hysteresis_pad);
            // Allow Critical -> Red when RAM is ample so cold idle swap never traps Critical.
            ram_ok
                && (disk_swap_ratio < 0.55
                    || effective_ram_bytes
                        >= thresholds
                            .low_ram_min
                            .saturating_add(thresholds.hysteresis_pad))
        }
        (PressureBand::Yellow, SwapKind::ZramOnly) => {
            let zram_used_ratio = snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0);
            effective_ram_bytes
                >= thresholds
                    .yellow_min
                    .saturating_add(thresholds.hysteresis_pad)
                && (zram_used_ratio < 0.50
                    || effective_ram_bytes
                        >= thresholds
                            .green_min
                            .saturating_add(thresholds.hysteresis_pad))
        }
        (PressureBand::Red, SwapKind::ZramOnly) => {
            let zram_used_ratio = snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0);
            effective_ram_bytes
                >= thresholds
                    .low_ram_min
                    .saturating_add(thresholds.hysteresis_pad)
                && (zram_used_ratio < 0.70
                    || effective_ram_bytes
                        >= thresholds
                            .yellow_min
                            .saturating_add(thresholds.hysteresis_pad))
        }
        (PressureBand::Critical, SwapKind::ZramOnly) => {
            let zram_used_ratio = snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0);
            effective_ram_bytes >= thresholds.red_min.saturating_add(thresholds.hysteresis_pad)
                && (zram_used_ratio < 0.85
                    || effective_ram_bytes
                        >= thresholds
                            .low_ram_min
                            .saturating_add(thresholds.hysteresis_pad))
        }
        (PressureBand::Yellow, SwapKind::None) => effective_ram_bytes >= thresholds.green_min,
        (PressureBand::Red, SwapKind::None) => {
            effective_ram_bytes
                >= thresholds
                    .low_ram_min
                    .saturating_add(thresholds.hysteresis_pad)
        }
        (PressureBand::Critical, SwapKind::None) => {
            effective_ram_bytes >= thresholds.red_min.saturating_add(thresholds.hysteresis_pad)
        }
    }
}

/// Hard safety halt when host RAM and off-RAM swap are both nearly exhausted.
pub fn is_memory_exhausted(snapshot: &SystemSnapshot) -> bool {
    let swap_kind = snapshot.mem.swap.kind();
    let thresholds = HeadroomThresholds::for_host(snapshot.mem.mem_total_bytes, swap_kind);
    let avail_plus_arc = snapshot
        .mem
        .mem_available_bytes
        .saturating_add(snapshot.reclaimable_arc_bytes());

    match swap_kind {
        SwapKind::DiskOnly | SwapKind::Hybrid => {
            let disk_swap_ratio = snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0);
            disk_swap_ratio >= 0.90 && avail_plus_arc < thresholds.red_min
        }
        SwapKind::ZramOnly => {
            let zram_used_ratio = snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0);
            avail_plus_arc < thresholds.red_min
                || (zram_used_ratio >= 0.95 && avail_plus_arc < thresholds.low_ram_min)
        }
        SwapKind::None => avail_plus_arc < thresholds.red_min,
    }
}

fn step_down_one(band: PressureBand) -> PressureBand {
    match band {
        PressureBand::Critical => PressureBand::Red,
        PressureBand::Red => PressureBand::Yellow,
        PressureBand::Yellow | PressureBand::Green => PressureBand::Green,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{GIB, MemInfo, PsiMetric, SwapInfo};

    fn make_snap(mem_total: u64, mem_avail: u64, swap: SwapInfo) -> SystemSnapshot {
        SystemSnapshot {
            mem: MemInfo {
                mem_total_bytes: mem_total,
                mem_available_bytes: mem_avail,
                swap,
            },
            psi_memory: PsiMetric::default(),
            psi_io: PsiMetric::default(),
            host_threads: 32,
            ..Default::default()
        }
    }

    #[test]
    fn headroom_thresholds_scale_from_mem_total_and_tighten_when_swapless() {
        let vm4 = HeadroomThresholds::for_host(4 * GIB, SwapKind::DiskOnly);
        assert_eq!(vm4.red_min, 128 * MIB);
        assert_eq!(vm4.low_ram_min, 256 * MIB);
        assert_eq!(vm4.yellow_min, 512 * MIB);
        assert_eq!(vm4.green_min, 768 * MIB);
        assert_eq!(vm4.hysteresis_pad, 128 * MIB);

        let big = HeadroomThresholds::for_host(128 * GIB, SwapKind::DiskOnly);
        assert_eq!(big.red_min, ((128 * GIB) as f64 * 0.03).round() as u64);
        assert_eq!(big.low_ram_min, ((128 * GIB) as f64 * 0.06).round() as u64);
        assert_eq!(big.yellow_min, ((128 * GIB) as f64 * 0.12).round() as u64);
        assert_eq!(big.green_min, ((128 * GIB) as f64 * 0.18).round() as u64);
        assert_eq!(
            big.hysteresis_pad,
            ((128 * GIB) as f64 * 0.02).round() as u64
        );

        let swapless = HeadroomThresholds::for_host(8 * GIB, SwapKind::None);
        let disk8 = HeadroomThresholds::for_host(8 * GIB, SwapKind::DiskOnly);
        assert_eq!(
            swapless.yellow_min,
            ((disk8.yellow_min as f64) * 1.35).round() as u64
        );
        assert_eq!(
            swapless.red_min,
            ((disk8.red_min as f64) * 1.35).round() as u64
        );
    }

    #[test]
    fn disk_and_hybrid_use_disk_swap_ratios_while_zram_only_uses_zram_ratios() {
        let disk_swap = |pct: f64| SwapInfo {
            disk_total_bytes: 100 * GIB,
            disk_used_bytes: (100.0 * pct * GIB as f64) as u64,
            ..Default::default()
        };

        // Hybrid with full zram (90%) but low disk swap (10%) stays Green when RAM is ample.
        let hybrid_ok = make_snap(
            64 * GIB,
            32 * GIB,
            SwapInfo {
                disk_total_bytes: 64 * GIB,
                disk_used_bytes: (64.0 * 0.10 * GIB as f64) as u64,
                zram_total_bytes: 8 * GIB,
                zram_used_bytes: (8.0 * 0.90 * GIB as f64) as u64,
                zram_mem_used_bytes: 2 * GIB,
                zswap_enabled: false,
            },
        );
        assert_eq!(
            raw_escalation_band(&hybrid_ok, hybrid_ok.effective_ram_bytes(0.70), true),
            PressureBand::Green
        );

        // DiskOnly: 0.20 / 0.40 / 0.65 thresholds when RAM is below yellow/orange bands.
        let s_y = make_snap(128 * GIB, 18 * GIB, disk_swap(0.22));
        assert_eq!(
            raw_escalation_band(&s_y, s_y.effective_ram_bytes(0.70), true),
            PressureBand::Yellow
        );
        let s_r = make_snap(128 * GIB, 18 * GIB, disk_swap(0.45));
        assert_eq!(
            raw_escalation_band(&s_r, s_r.effective_ram_bytes(0.70), true),
            PressureBand::Red
        );
        let s_c = make_snap(128 * GIB, 12 * GIB, disk_swap(0.70));
        assert_eq!(
            raw_escalation_band(&s_c, s_c.effective_ram_bytes(0.70), true),
            PressureBand::Critical
        );

        // ZramOnly (16 GiB host): 50% zram stays Green; 65% -> Yellow; 85% -> Red; 96% -> Critical.
        let zram_swap = |pct: f64| SwapInfo {
            zram_total_bytes: 8 * GIB,
            zram_used_bytes: (8.0 * pct * GIB as f64) as u64,
            zram_mem_used_bytes: (8.0 * pct * 0.25 * GIB as f64) as u64,
            ..Default::default()
        };
        let z_ok = make_snap(16 * GIB, 6 * GIB, zram_swap(0.50));
        assert_eq!(
            raw_escalation_band(&z_ok, z_ok.effective_ram_bytes(0.70), true),
            PressureBand::Green
        );
        let z_y = make_snap(16 * GIB, 4 * GIB, zram_swap(0.65));
        assert_eq!(
            raw_escalation_band(&z_y, z_y.effective_ram_bytes(0.70), true),
            PressureBand::Yellow
        );
        let z_r = make_snap(16 * GIB, 3 * GIB, zram_swap(0.85));
        assert_eq!(
            raw_escalation_band(&z_r, z_r.effective_ram_bytes(0.70), true),
            PressureBand::Red
        );
        let z_c = make_snap(16 * GIB, 2 * GIB, zram_swap(0.96));
        assert_eq!(
            raw_escalation_band(&z_c, z_c.effective_ram_bytes(0.70), true),
            PressureBand::Critical
        );
    }

    #[test]
    fn skips_psi_gates_when_psi_unavailable_and_handles_swapless_tightening() {
        let mut noisy_psi = make_snap(
            32 * GIB,
            24 * GIB,
            SwapInfo {
                disk_total_bytes: 16 * GIB,
                ..Default::default()
            },
        );
        noisy_psi.psi_memory.full_avg10 = 80.0;
        noisy_psi.psi_io.full_avg10 = 90.0;

        assert_eq!(
            raw_escalation_band(&noisy_psi, noisy_psi.effective_ram_bytes(0.70), true),
            PressureBand::Critical
        );
        assert_eq!(
            raw_escalation_band(&noisy_psi, noisy_psi.effective_ram_bytes(0.70), false),
            PressureBand::Green
        );

        // Swapless 8 GiB host: reserve = 0.8 GiB, tightened yellow_min' ~= 1.33 GiB.
        // At MemAvailable = 2.0 GiB -> e_ram = 1.2 GiB < 1.33 GiB -> Yellow!
        let swapless_y = make_snap(8 * GIB, 2 * GIB, SwapInfo::default());
        assert_eq!(
            raw_escalation_band(&swapless_y, swapless_y.effective_ram_bytes(0.70), true),
            PressureBand::Yellow
        );
        // Same RAM on a DiskOnly 8 GiB host (yellow_min = 0.96 GiB) stays Green.
        let disk_g = make_snap(
            8 * GIB,
            2 * GIB,
            SwapInfo {
                disk_total_bytes: 8 * GIB,
                ..Default::default()
            },
        );
        assert_eq!(
            raw_escalation_band(&disk_g, disk_g.effective_ram_bytes(0.70), true),
            PressureBand::Green
        );
    }

    #[test]
    fn dwell_steps_down_one_band_at_a_time_and_idle_swap_is_not_sticky() {
        let mut ctrl = PressureController::new(true);
        let disk_swap = |pct: f64| SwapInfo {
            disk_total_bytes: 128 * GIB,
            disk_used_bytes: (128.0 * pct * GIB as f64) as u64,
            ..Default::default()
        };
        let mut crit = make_snap(128 * GIB, 60 * GIB, disk_swap(0.75));
        crit.psi_memory.full_avg10 = 30.0;

        assert_eq!(
            ctrl.update(&crit, |_| crit.effective_ram_bytes(0.70), 0.0),
            Some((PressureBand::Green, PressureBand::Critical))
        );

        // Calm PSI with ample RAM (60 GiB) must exit Critical -> Red -> Yellow -> Green even at 75% idle swap.
        let calm = make_snap(128 * GIB, 60 * GIB, disk_swap(0.75));
        assert_eq!(
            ctrl.update(&calm, |_| calm.effective_ram_bytes(0.45), 1.0),
            None
        );
        assert_eq!(
            ctrl.update(&calm, |_| calm.effective_ram_bytes(0.45), 31.0),
            Some((PressureBand::Critical, PressureBand::Red))
        );
        assert_eq!(
            ctrl.update(&calm, |_| calm.effective_ram_bytes(0.45), 51.0),
            Some((PressureBand::Red, PressureBand::Yellow))
        );
        assert_eq!(
            ctrl.update(&calm, |_| calm.effective_ram_bytes(0.45), 66.0),
            Some((PressureBand::Yellow, PressureBand::Green))
        );
    }

    #[test]
    fn prefers_build_cgroup_io_psi_and_requires_corroboration_for_global_io_psi() {
        let disk = SwapInfo {
            disk_total_bytes: 128 * GIB,
            disk_used_bytes: 4 * GIB,
            ..Default::default()
        };

        // Case 1: Poisoned global /proc/pressure/io (e.g. idle io_uring app at 82%) with clean
        // build cgroup io.pressure (0%) -> must stay Green even with mild memory reclaim.
        let mut poisoned_with_build_cg = make_snap(128 * GIB, 96 * GIB, disk);
        poisoned_with_build_cg.psi_io.full_avg10 = 82.8;
        poisoned_with_build_cg.psi_memory.some_avg10 = 3.0;
        poisoned_with_build_cg.build_io_psi = Some(PsiMetric {
            some_avg10: 0.2,
            full_avg10: 0.0,
            ..Default::default()
        });
        assert_eq!(
            raw_escalation_band(
                &poisoned_with_build_cg,
                poisoned_with_build_cg.effective_ram_bytes(0.70),
                true,
            ),
            PressureBand::Green
        );

        // Case 2: Genuine build cgroup I/O stall escalates Yellow -> Red and exits cleanly.
        let mut build_io_yellow = make_snap(128 * GIB, 96 * GIB, disk);
        build_io_yellow.build_io_psi = Some(PsiMetric {
            full_avg10: 45.0,
            ..Default::default()
        });
        assert_eq!(
            raw_escalation_band(
                &build_io_yellow,
                build_io_yellow.effective_ram_bytes(0.70),
                true,
            ),
            PressureBand::Yellow
        );
        let mut build_io_red = build_io_yellow.clone();
        build_io_red.build_io_psi = Some(PsiMetric {
            full_avg10: 70.0,
            ..Default::default()
        });
        assert_eq!(
            raw_escalation_band(&build_io_red, build_io_red.effective_ram_bytes(0.70), true),
            PressureBand::Red
        );

        // Case 3: No build_io_psi available, global psi_io poisoned at 82%, calm memory -> Green!
        let mut poisoned_global_only = make_snap(128 * GIB, 96 * GIB, disk);
        poisoned_global_only.psi_io.full_avg10 = 82.8;
        assert_eq!(
            raw_escalation_band(
                &poisoned_global_only,
                poisoned_global_only.effective_ram_bytes(0.70),
                true,
            ),
            PressureBand::Green
        );

        // Case 4: No build_io_psi, global psi_io 70% corroborated by psi_memory.some_avg10 >= 2.0 -> Red!
        let mut corroborated_mem = poisoned_global_only.clone();
        corroborated_mem.psi_io.full_avg10 = 70.0;
        corroborated_mem.psi_memory.some_avg10 = 2.5;
        assert_eq!(
            raw_escalation_band(
                &corroborated_mem,
                corroborated_mem.effective_ram_bytes(0.70),
                true,
            ),
            PressureBand::Red
        );

        // Case 5: No build_io_psi, global psi_io 50% corroborated by active disk swapout >= 1 MiB/s -> Yellow!
        let mut ctrl = PressureController::new(true);
        let mut s0 = make_snap(128 * GIB, 96 * GIB, disk);
        s0.psi_io.full_avg10 = 50.0;
        assert_eq!(
            ctrl.update(&s0, |_| s0.effective_ram_bytes(0.70), 0.0),
            None
        );
        assert_eq!(ctrl.band(), PressureBand::Green);

        let mut s1 = s0.clone();
        s1.mem.swap.disk_used_bytes += 4 * MIB; // 4 MiB/s swapout rate
        assert_eq!(
            ctrl.update(&s1, |_| s1.effective_ram_bytes(0.70), 1.0),
            Some((PressureBand::Green, PressureBand::Yellow))
        );

        // Once swapout stops (global psi_io still 50% from unrelated app), Yellow exits cleanly!
        let s2 = s1.clone();
        assert_eq!(
            ctrl.update(&s2, |_| s2.effective_ram_bytes(0.70), 2.0),
            None
        );
        assert_eq!(
            ctrl.update(&s2, |_| s2.effective_ram_bytes(0.70), 17.0),
            Some((PressureBand::Yellow, PressureBand::Green))
        );
    }

    #[test]
    fn zfs_yellow_exits_cleanly_using_target_band_arc_alpha() {
        use crate::types::ZfsArc;

        let mut ctrl = PressureController::new(true);
        let disk = SwapInfo {
            disk_total_bytes: 128 * GIB,
            disk_used_bytes: 0,
            ..Default::default()
        };
        let mut snap = make_snap(128 * GIB, 4 * GIB, disk);
        snap.zfs_arc = Some(ZfsArc {
            size_bytes: 29 * GIB,
            c_min_bytes: 4 * GIB,
            c_max_bytes: 120 * GIB,
            dnode_size_bytes: 4 * GIB,
        });
        // Reclaimable ARC = 25 GiB, reserve = 6.4 GiB:
        //   Green (0.70): 4 + 17.5 - 6.4 = 15.1 GiB (well above low_ram_min + pad = 10.24 GiB)
        //   Yellow (0.45): 4 + 11.25 - 6.4 = 8.85 GiB (below 10.24 GiB — previously trapped!)
        let ram_for_band = |band: PressureBand| match band {
            PressureBand::Green => snap.effective_ram_bytes(0.70),
            PressureBand::Yellow | PressureBand::Red | PressureBand::Critical => {
                snap.effective_ram_bytes(0.45)
            }
        };

        let mut blip = snap.clone();
        blip.psi_memory.some_avg10 = 12.0;
        assert_eq!(
            ctrl.update(&blip, ram_for_band, 0.0),
            Some((PressureBand::Green, PressureBand::Yellow))
        );

        // PSI returns to 0.0 with identical RAM/ARC -> must exit Yellow -> Green after 15s dwell!
        assert_eq!(ctrl.update(&snap, ram_for_band, 1.0), None);
        assert_eq!(
            ctrl.update(&snap, ram_for_band, 16.0),
            Some((PressureBand::Yellow, PressureBand::Green))
        );
    }
}
