use crate::types::{MIB, PressureBand, SwapKind, SystemSnapshot};

const SWAPLESS_TIGHTEN_FACTOR: f64 = 1.35;

/// RAM headroom thresholds scaled proportionally from host `MemTotal` (`M`) with low-RAM floors
/// valid down to 2-4 GiB VMs. Swapless hosts tighten every band by `1.35x`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadroomThresholds {
    pub red_min: u64,
    pub orange_min: u64,
    pub yellow_min: u64,
    pub green_min: u64,
    pub hysteresis_pad: u64,
}

impl HeadroomThresholds {
    pub fn for_host(mem_total_bytes: u64, swap_kind: SwapKind) -> Self {
        let m = mem_total_bytes as f64;
        let base_red = (128 * MIB).max((0.03 * m).round() as u64);
        let base_orange = (256 * MIB).max((0.06 * m).round() as u64);
        let base_yellow = (512 * MIB).max((0.12 * m).round() as u64);
        let base_green = (768 * MIB).max((0.18 * m).round() as u64);
        let base_pad = (128 * MIB).max((0.02 * m).round() as u64);

        if swap_kind == SwapKind::None {
            let tighten = |bytes: u64| ((bytes as f64) * SWAPLESS_TIGHTEN_FACTOR).round() as u64;
            Self {
                red_min: tighten(base_red),
                orange_min: tighten(base_orange),
                yellow_min: tighten(base_yellow),
                green_min: tighten(base_green),
                hysteresis_pad: tighten(base_pad),
            }
        } else {
            Self {
                red_min: base_red,
                orange_min: base_orange,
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

    /// Updates the pressure band at virtual time `now_sec`. Escalates immediately; de-escalates
    /// strictly one level per tick after continuous dwell (`15s` / `20s` / `30s`).
    pub fn update(
        &mut self,
        snapshot: &SystemSnapshot,
        e_ram_for_band: impl Fn(PressureBand) -> u64,
        now_sec: f64,
    ) -> Option<(PressureBand, PressureBand)> {
        let old = self.band;
        let e_ram = e_ram_for_band(self.band);
        let raw = raw_escalation_band(snapshot, e_ram, self.psi_mem_io_available);

        if raw > self.band {
            self.band = raw;
            self.deescalate_since = None;
            return Some((old, self.band));
        }

        if self.band > PressureBand::Green {
            if raw < self.band
                && exit_condition_holds(self.band, snapshot, e_ram, self.psi_mem_io_available)
            {
                let since = *self.deescalate_since.get_or_insert(now_sec);
                let dwell = match self.band {
                    PressureBand::Critical => self.config.dwell_critical_to_red_sec,
                    PressureBand::Red => self.config.dwell_red_to_yellow_sec,
                    PressureBand::Yellow => self.config.dwell_yellow_to_green_sec,
                    PressureBand::Green => 0.0,
                };
                if now_sec - since >= dwell {
                    self.band = step_down_one(self.band);
                    // Re-evaluate with the stepped-down band's ARC alpha to arm the next dwell
                    // timer without ever stepping down twice in one tick.
                    let next_e_ram = e_ram_for_band(self.band);
                    let next_raw =
                        raw_escalation_band(snapshot, next_e_ram, self.psi_mem_io_available);
                    if self.band > PressureBand::Green
                        && next_raw < self.band
                        && exit_condition_holds(
                            self.band,
                            snapshot,
                            next_e_ram,
                            self.psi_mem_io_available,
                        )
                    {
                        self.deescalate_since = Some(now_sec);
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

/// Evaluates instantaneous escalation pressure band using PSI (when available), `MemTotal`-scaled
/// headroom thresholds, and swap-topology alarms.
pub fn raw_escalation_band(
    snapshot: &SystemSnapshot,
    e_ram: u64,
    psi_mem_io_available: bool,
) -> PressureBand {
    let mem = &snapshot.psi_memory;
    let io = &snapshot.psi_io;
    let swap_kind = snapshot.mem.swap.kind();
    let t = HeadroomThresholds::for_host(snapshot.mem.mem_total_bytes, swap_kind);

    let psi_critical = psi_mem_io_available && (mem.full_avg10 >= 25.0 || mem.full_avg60 >= 12.0);
    let psi_red = psi_mem_io_available
        && (mem.some_avg10 >= 25.0
            || mem.full_avg10 >= 8.0
            || mem.some_avg60 >= 15.0
            || io.full_avg10 >= 65.0);
    let psi_yellow = psi_mem_io_available
        && (mem.some_avg10 >= 10.0 || mem.full_avg10 >= 2.0 || io.full_avg10 >= 40.0);

    let (mem_critical, mem_red, mem_yellow) = match swap_kind {
        SwapKind::DiskOnly | SwapKind::Hybrid => {
            let s_disk = snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0);
            let crit = (s_disk >= 0.65
                && (e_ram < t.orange_min || (psi_mem_io_available && mem.full_avg10 >= 8.0)))
                || (!psi_mem_io_available && e_ram < t.red_min);
            let red = e_ram < t.red_min
                || (!psi_mem_io_available && e_ram < t.orange_min)
                || (s_disk >= 0.40
                    && (e_ram < t.yellow_min || (psi_mem_io_available && mem.some_avg10 >= 10.0)));
            let yellow = e_ram < t.orange_min
                || (!psi_mem_io_available && e_ram < t.yellow_min)
                || (s_disk >= 0.20
                    && (e_ram < t.yellow_min || (psi_mem_io_available && mem.some_avg10 >= 5.0)));
            (crit, red, yellow)
        }
        SwapKind::ZramOnly => {
            let s_zram = snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0);
            let crit = e_ram < t.red_min
                || (s_zram >= 0.95
                    && (e_ram < t.orange_min || (psi_mem_io_available && mem.full_avg10 >= 8.0)));
            let red = e_ram < t.orange_min
                || (s_zram >= 0.80
                    && (e_ram < t.yellow_min || (psi_mem_io_available && mem.some_avg10 >= 10.0)));
            let yellow = e_ram < t.yellow_min
                || (s_zram >= 0.60
                    && (e_ram < t.green_min || (psi_mem_io_available && mem.some_avg10 >= 5.0)));
            (crit, red, yellow)
        }
        SwapKind::None => {
            // Swapless hosts have zero swap spill buffer: never fire swap alarms, gate directly
            // on the 1.35x tightened RAM headroom bands.
            (
                e_ram < t.red_min,
                e_ram < t.orange_min,
                e_ram < t.yellow_min,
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
    e_ram: u64,
    psi_mem_io_available: bool,
) -> bool {
    let mem = &snapshot.psi_memory;
    let io = &snapshot.psi_io;
    let swap_kind = snapshot.mem.swap.kind();
    let t = HeadroomThresholds::for_host(snapshot.mem.mem_total_bytes, swap_kind);

    let psi_ok = if !psi_mem_io_available {
        true
    } else {
        match band {
            PressureBand::Green => true,
            PressureBand::Yellow => {
                mem.some_avg10 < 4.0 && mem.full_avg10 < 0.5 && io.full_avg10 < 20.0
            }
            PressureBand::Red => {
                mem.some_avg10 < 10.0
                    && mem.full_avg10 < 2.0
                    && mem.some_avg60 < 8.0
                    && io.full_avg10 < 35.0
            }
            PressureBand::Critical => mem.full_avg10 < 8.0,
        }
    };

    if !psi_ok {
        return false;
    }

    match (band, swap_kind) {
        (PressureBand::Green, _) => true,
        (PressureBand::Yellow, SwapKind::DiskOnly | SwapKind::Hybrid) => {
            let s_disk = snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0);
            let ram_floor = if psi_mem_io_available {
                t.orange_min.saturating_add(t.hysteresis_pad)
            } else {
                t.green_min
            };
            e_ram >= ram_floor && (s_disk < 0.15 || e_ram >= t.green_min)
        }
        (PressureBand::Red, SwapKind::DiskOnly | SwapKind::Hybrid) => {
            let s_disk = snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0);
            let ram_floor = if psi_mem_io_available {
                t.red_min.saturating_add(t.hysteresis_pad)
            } else {
                t.orange_min.saturating_add(t.hysteresis_pad)
            };
            e_ram >= ram_floor
                && (s_disk < 0.35 || e_ram >= t.yellow_min.saturating_add(t.hysteresis_pad))
        }
        (PressureBand::Critical, SwapKind::DiskOnly | SwapKind::Hybrid) => {
            let s_disk = snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0);
            let ram_ok =
                psi_mem_io_available || e_ram >= t.red_min.saturating_add(t.hysteresis_pad);
            // Allow Critical -> Red when RAM is ample so cold idle swap never traps Critical.
            ram_ok && (s_disk < 0.55 || e_ram >= t.orange_min.saturating_add(t.hysteresis_pad))
        }
        (PressureBand::Yellow, SwapKind::ZramOnly) => {
            let s_zram = snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0);
            e_ram >= t.yellow_min.saturating_add(t.hysteresis_pad)
                && (s_zram < 0.50 || e_ram >= t.green_min.saturating_add(t.hysteresis_pad))
        }
        (PressureBand::Red, SwapKind::ZramOnly) => {
            let s_zram = snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0);
            e_ram >= t.orange_min.saturating_add(t.hysteresis_pad)
                && (s_zram < 0.70 || e_ram >= t.yellow_min.saturating_add(t.hysteresis_pad))
        }
        (PressureBand::Critical, SwapKind::ZramOnly) => {
            let s_zram = snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0);
            e_ram >= t.red_min.saturating_add(t.hysteresis_pad)
                && (s_zram < 0.85 || e_ram >= t.orange_min.saturating_add(t.hysteresis_pad))
        }
        (PressureBand::Yellow, SwapKind::None) => e_ram >= t.green_min,
        (PressureBand::Red, SwapKind::None) => {
            e_ram >= t.orange_min.saturating_add(t.hysteresis_pad)
        }
        (PressureBand::Critical, SwapKind::None) => {
            e_ram >= t.red_min.saturating_add(t.hysteresis_pad)
        }
    }
}

/// Hard safety halt when host RAM and off-RAM swap are both nearly exhausted.
pub fn is_memory_exhausted(snapshot: &SystemSnapshot) -> bool {
    let swap_kind = snapshot.mem.swap.kind();
    let t = HeadroomThresholds::for_host(snapshot.mem.mem_total_bytes, swap_kind);
    let avail_plus_arc = snapshot
        .mem
        .mem_available_bytes
        .saturating_add(snapshot.reclaimable_arc_bytes());

    match swap_kind {
        SwapKind::DiskOnly | SwapKind::Hybrid => {
            let s_disk = snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0);
            s_disk >= 0.90 && avail_plus_arc < t.red_min
        }
        SwapKind::ZramOnly => {
            let s_zram = snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0);
            avail_plus_arc < t.red_min || (s_zram >= 0.95 && avail_plus_arc < t.orange_min)
        }
        SwapKind::None => avail_plus_arc < t.red_min,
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
        assert_eq!(vm4.orange_min, 256 * MIB);
        assert_eq!(vm4.yellow_min, 512 * MIB);
        assert_eq!(vm4.green_min, 768 * MIB);
        assert_eq!(vm4.hysteresis_pad, 128 * MIB);

        let big = HeadroomThresholds::for_host(128 * GIB, SwapKind::DiskOnly);
        assert_eq!(big.red_min, ((128 * GIB) as f64 * 0.03).round() as u64);
        assert_eq!(big.orange_min, ((128 * GIB) as f64 * 0.06).round() as u64);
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
}
