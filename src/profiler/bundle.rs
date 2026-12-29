use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::str::FromStr;

use anyhow::{Context, Result, bail};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::profiler::aggregator::{ROLLING_WINDOW, aggregate_profile};
use crate::store::db::Store;
use crate::types::{BuildSample, EnumParseError, FailureClass, PkgKey, PkgProfile};

pub const PROFILE_BUNDLE_SCHEMA_VERSION: &str = "pacer-profile-bundle/v2";

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ImportStrategy {
    #[default]
    Merge,
    PreferLocal,
    Replace,
}

impl ImportStrategy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Merge => "merge",
            Self::PreferLocal => "prefer-local",
            Self::Replace => "replace",
        }
    }
}

impl fmt::Display for ImportStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ImportStrategy {
    type Err = EnumParseError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "merge" => Ok(Self::Merge),
            "prefer-local" => Ok(Self::PreferLocal),
            "replace" => Ok(Self::Replace),
            other => Err(EnumParseError {
                kind: "ImportStrategy",
                value: other.to_owned(),
            }),
        }
    }
}

/// Versioned, host-scrubbed fleet profile bundle carrying both aggregated profiles and the
/// latest rolling window of non-preempted build samples so subsequent local builds merge
/// cleanly instead of overwriting imported profiles.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProfileBundle {
    pub schema_version: String,
    pub exported_at: i64,
    pub arch: String,
    pub os: String,
    pub pacer_version: String,
    pub profiles: Vec<PkgProfile>,
    pub samples: Vec<BuildSample>,
}

#[derive(Clone, Debug)]
pub struct ImportOptions {
    pub strategy: ImportStrategy,
    pub allow_cross_arch: bool,
    pub dry_run: bool,
    pub host_threads: u16,
    pub target_arch: String,
    pub target_os: String,
    pub now_unix: i64,
}

impl ImportOptions {
    pub fn for_current_host(
        strategy: ImportStrategy,
        allow_cross_arch: bool,
        dry_run: bool,
        host_threads: u16,
        now_unix: i64,
    ) -> Self {
        Self {
            strategy,
            allow_cross_arch,
            dry_run,
            host_threads: host_threads.max(1),
            target_arch: std::env::consts::ARCH.to_owned(),
            target_os: std::env::consts::OS.to_owned(),
            now_unix,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportSummary {
    pub imported_packages: usize,
    pub merged_packages: usize,
    pub replaced_packages: usize,
    pub skipped_packages: usize,
    pub inserted_samples: usize,
    pub deduped_samples: usize,
    pub dry_run: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SampleDedupKey {
    pkg_key: String,
    drv_path: String,
    finished_at: i64,
    assigned_cores: u16,
    exit_code: i32,
}

impl SampleDedupKey {
    fn from_sample(sample: &BuildSample) -> Self {
        Self {
            pkg_key: sample.pkg_key.as_str().to_owned(),
            drv_path: sample.drv_path.as_str().to_owned(),
            finished_at: sample.finished_at,
            assigned_cores: sample.assigned_cores,
            exit_code: sample.exit_code,
        }
    }
}

/// Compiles a simple glob pattern (`*` and `?` wildcards) into a full-string anchored regex.
pub fn compile_pkg_glob(pattern: &str) -> Result<Regex> {
    let mut regex_src = String::with_capacity(pattern.len() * 2 + 2);
    regex_src.push('^');
    for ch in pattern.chars() {
        match ch {
            '*' => regex_src.push_str(".*"),
            '?' => regex_src.push('.'),
            other => regex_src.push_str(&regex::escape(&other.to_string())),
        }
    }
    regex_src.push('$');
    Regex::new(&regex_src).with_context(|| format!("invalid package glob pattern {pattern:?}"))
}

/// Exports profiles and up to `ROLLING_WINDOW` non-preempted samples per `pkg_key` into a
/// scrubbed `pacer-profile-bundle/v2` payload (no local run IDs, log paths, or hostnames).
pub fn export_profile_bundle(
    store: &Store,
    pkg_globs: &[String],
    pacer_version: &str,
    now_unix: i64,
) -> Result<ProfileBundle> {
    export_profile_bundle_for_target(
        store,
        pkg_globs,
        pacer_version,
        std::env::consts::ARCH,
        std::env::consts::OS,
        now_unix,
    )
}

pub fn export_profile_bundle_for_target(
    store: &Store,
    pkg_globs: &[String],
    pacer_version: &str,
    arch: &str,
    os: &str,
    now_unix: i64,
) -> Result<ProfileBundle> {
    let matchers: Vec<Regex> = pkg_globs
        .iter()
        .map(|g| compile_pkg_glob(g))
        .collect::<Result<Vec<_>>>()?;

    let mut profiles: Vec<PkgProfile> = store
        .list_all_pkg_profiles()
        .context("failed to read package profiles for export")?
        .into_iter()
        .filter(|profile| {
            let key = profile.pkg_key.as_str();
            if matchers.is_empty() {
                // Skip host-specific NixOS system closures by default so local hostnames are
                // never leaked into shared fleet bundles unless explicitly requested via `--pkg`.
                !key.starts_with("nixos-system-")
            } else {
                matchers.iter().any(|re| re.is_match(key))
            }
        })
        .collect();
    profiles.sort_by(|a, b| a.pkg_key.cmp(&b.pkg_key));

    let mut samples = Vec::new();
    for profile in &profiles {
        let mut pkg_samples = store
            .list_non_preempted_samples_for_pkg(&profile.pkg_key, ROLLING_WINDOW)
            .with_context(|| format!("failed to read build samples for `{}`", profile.pkg_key))?;
        for sample in &mut pkg_samples {
            scrub_sample_for_sharing(sample);
        }
        pkg_samples.sort_by(|a, b| {
            a.finished_at
                .cmp(&b.finished_at)
                .then_with(|| a.drv_path.cmp(&b.drv_path))
                .then_with(|| a.assigned_cores.cmp(&b.assigned_cores))
        });
        samples.extend(pkg_samples);
    }

    Ok(ProfileBundle {
        schema_version: PROFILE_BUNDLE_SCHEMA_VERSION.to_owned(),
        exported_at: now_unix,
        arch: arch.to_owned(),
        os: os.to_owned(),
        pacer_version: pacer_version.to_owned(),
        profiles,
        samples,
    })
}

fn scrub_sample_for_sharing(sample: &mut BuildSample) {
    sample.sample_id = None;
    sample.run_id = None;
    sample.log_path = None;
}

pub fn validate_bundle(bundle: &ProfileBundle, options: &ImportOptions) -> Result<()> {
    if bundle.schema_version != PROFILE_BUNDLE_SCHEMA_VERSION {
        bail!(
            "unsupported profile bundle schema_version {:?} (expected {:?})",
            bundle.schema_version,
            PROFILE_BUNDLE_SCHEMA_VERSION
        );
    }

    let arch_mismatch = bundle.arch != options.target_arch || bundle.os != options.target_os;
    if arch_mismatch && !options.allow_cross_arch {
        bail!(
            "profile bundle targets {}/{} but this host is {}/{}; re-run with `--allow-cross-arch` to import anyway",
            bundle.arch,
            bundle.os,
            options.target_arch,
            options.target_os
        );
    }

    for profile in &bundle.profiles {
        if profile.pkg_key.as_str().trim().is_empty() {
            bail!("profile bundle contains an empty pkg_key");
        }
    }
    for sample in &bundle.samples {
        if sample.pkg_key.as_str().trim().is_empty() {
            bail!("profile bundle contains a build sample with an empty pkg_key");
        }
    }

    Ok(())
}

struct GroupedBundlePackage<'a> {
    profile: Option<&'a PkgProfile>,
    samples: Vec<BuildSample>,
}

fn is_profile_sample(sample: &BuildSample) -> bool {
    !sample.preempted
        && !matches!(
            sample.failure_class,
            Some(FailureClass::DiskFull | FailureClass::StorePathMissing)
        )
}

fn group_bundle_by_pkg(bundle: &ProfileBundle) -> BTreeMap<PkgKey, GroupedBundlePackage<'_>> {
    let mut grouped: BTreeMap<PkgKey, GroupedBundlePackage<'_>> = BTreeMap::new();

    for profile in &bundle.profiles {
        grouped
            .entry(profile.pkg_key.clone())
            .or_insert_with(|| GroupedBundlePackage {
                profile: None,
                samples: Vec::new(),
            })
            .profile = Some(profile);
    }

    for sample in &bundle.samples {
        if !is_profile_sample(sample) {
            continue;
        }
        let mut clean = sample.clone();
        scrub_sample_for_sharing(&mut clean);
        grouped
            .entry(clean.pkg_key.clone())
            .or_insert_with(|| GroupedBundlePackage {
                profile: None,
                samples: Vec::new(),
            })
            .samples
            .push(clean);
    }

    grouped
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PackageImportOutcome {
    Imported,
    Merged,
    Replaced,
    Skipped,
}

struct PackageImportPlan {
    outcome: PackageImportOutcome,
    delete_existing: bool,
    samples_to_insert: Vec<BuildSample>,
    deduped_samples: usize,
    recompute_profile: bool,
    preserve_existing_profile: bool,
}

impl PackageImportPlan {
    fn record_in(&self, summary: &mut ImportSummary) {
        summary.inserted_samples += self.samples_to_insert.len();
        summary.deduped_samples += self.deduped_samples;
        match self.outcome {
            PackageImportOutcome::Imported => summary.imported_packages += 1,
            PackageImportOutcome::Merged => summary.merged_packages += 1,
            PackageImportOutcome::Replaced => summary.replaced_packages += 1,
            PackageImportOutcome::Skipped => summary.skipped_packages += 1,
        }
    }
}

fn plan_package_import(
    strategy: ImportStrategy,
    incoming_samples: &[BuildSample],
    existing_profile: Option<&PkgProfile>,
    existing_samples: &[BuildSample],
) -> PackageImportPlan {
    let has_local = existing_profile.is_some() || existing_samples.iter().any(is_profile_sample);

    match strategy {
        ImportStrategy::PreferLocal => {
            if has_local {
                return PackageImportPlan {
                    outcome: PackageImportOutcome::Skipped,
                    delete_existing: false,
                    samples_to_insert: Vec::new(),
                    deduped_samples: 0,
                    recompute_profile: false,
                    preserve_existing_profile: false,
                };
            }
            let (unique, dupes) = dedup_samples(incoming_samples, &[]);
            PackageImportPlan {
                outcome: PackageImportOutcome::Imported,
                delete_existing: false,
                samples_to_insert: unique,
                deduped_samples: dupes,
                recompute_profile: true,
                preserve_existing_profile: false,
            }
        }
        ImportStrategy::Merge => {
            let (unique, dupes) = dedup_samples(incoming_samples, existing_samples);
            let changed = !unique.is_empty() || existing_profile.is_none();
            let outcome = if !has_local {
                PackageImportOutcome::Imported
            } else if changed {
                PackageImportOutcome::Merged
            } else {
                PackageImportOutcome::Skipped
            };
            PackageImportPlan {
                outcome,
                delete_existing: false,
                samples_to_insert: unique,
                deduped_samples: dupes,
                recompute_profile: changed,
                preserve_existing_profile: true,
            }
        }
        ImportStrategy::Replace => {
            let (unique, dupes) = dedup_samples(incoming_samples, &[]);
            let outcome = if has_local {
                PackageImportOutcome::Replaced
            } else {
                PackageImportOutcome::Imported
            };
            PackageImportPlan {
                outcome,
                delete_existing: true,
                samples_to_insert: unique,
                deduped_samples: dupes,
                recompute_profile: true,
                preserve_existing_profile: false,
            }
        }
    }
}

/// Computes the exact import outcome without mutating SQLite (used for `--dry-run`).
pub fn preview_profile_import(
    store: Option<&Store>,
    bundle: &ProfileBundle,
    options: &ImportOptions,
) -> Result<ImportSummary> {
    validate_bundle(bundle, options)?;
    let grouped = group_bundle_by_pkg(bundle);
    let mut summary = ImportSummary {
        dry_run: true,
        ..Default::default()
    };

    for (pkg_key, incoming) in grouped {
        let existing_profile = match store {
            Some(s) => s.get_pkg_profile(&pkg_key)?,
            None => None,
        };
        let existing_samples = match store {
            Some(s) => s.list_all_samples_for_pkg(&pkg_key)?,
            None => Vec::new(),
        };
        let plan = plan_package_import(
            options.strategy,
            &incoming.samples,
            existing_profile.as_ref(),
            &existing_samples,
        );
        plan.record_in(&mut summary);
    }

    Ok(summary)
}

/// Imports a validated `ProfileBundle` atomically in a single SQLite transaction.
pub fn import_profile_bundle(
    store: &mut Store,
    bundle: &ProfileBundle,
    options: &ImportOptions,
) -> Result<ImportSummary> {
    if options.dry_run {
        return preview_profile_import(Some(store), bundle, options);
    }

    validate_bundle(bundle, options)?;
    let grouped = group_bundle_by_pkg(bundle);
    let tx = store
        .begin_tx()
        .context("failed to begin profile import transaction")?;
    let mut summary = ImportSummary::default();

    for (pkg_key, incoming) in grouped {
        let existing_profile = tx.get_pkg_profile(&pkg_key)?;
        let existing_samples = tx.list_all_samples_for_pkg(&pkg_key)?;
        let plan = plan_package_import(
            options.strategy,
            &incoming.samples,
            existing_profile.as_ref(),
            &existing_samples,
        );

        if plan.delete_existing {
            tx.delete_samples_for_pkg(&pkg_key)?;
            tx.delete_pkg_profile(&pkg_key)?;
        }
        for sample in &plan.samples_to_insert {
            tx.insert_build_sample(sample)?;
        }
        if plan.recompute_profile {
            let prev_profile = plan
                .preserve_existing_profile
                .then_some(existing_profile.as_ref())
                .flatten();
            recompute_or_seed_profile(
                &tx,
                &pkg_key,
                incoming.profile,
                prev_profile,
                options.host_threads,
                options.now_unix,
            )?;
        }
        plan.record_in(&mut summary);
    }

    tx.commit()
        .context("failed to commit profile import transaction")?;
    Ok(summary)
}

fn recompute_or_seed_profile(
    tx: &crate::store::StoreTx<'_>,
    pkg_key: &PkgKey,
    incoming_profile: Option<&PkgProfile>,
    existing_profile: Option<&PkgProfile>,
    host_threads: u16,
    now_unix: i64,
) -> Result<()> {
    let window = tx.list_non_preempted_samples_for_pkg(pkg_key, ROLLING_WINDOW)?;
    if !window.is_empty() {
        let prev = existing_profile.or(incoming_profile);
        let updated = aggregate_profile(pkg_key, &window, prev, host_threads, now_unix);
        tx.upsert_pkg_profile(&updated)?;
    } else if let Some(profile) = incoming_profile {
        tx.upsert_pkg_profile(profile)?;
    }
    Ok(())
}

fn dedup_samples(incoming: &[BuildSample], existing: &[BuildSample]) -> (Vec<BuildSample>, usize) {
    let mut seen: HashSet<SampleDedupKey> =
        existing.iter().map(SampleDedupKey::from_sample).collect();
    let mut unique = Vec::new();
    let mut dupes = 0usize;

    for sample in incoming {
        let key = SampleDedupKey::from_sample(sample);
        if seen.insert(key) {
            unique.push(sample.clone());
        } else {
            dupes += 1;
        }
    }

    (unique, dupes)
}

pub fn format_import_summary(summary: &ImportSummary, strategy: ImportStrategy) -> String {
    let prefix = if summary.dry_run {
        "Dry-run profile import"
    } else {
        "Profile import complete"
    };
    format!(
        "{prefix} (strategy={strategy}): imported={} merged={} replaced={} skipped={} | samples inserted={} deduped={}\n",
        summary.imported_packages,
        summary.merged_packages,
        summary.replaced_packages,
        summary.skipped_packages,
        summary.inserted_samples,
        summary.deduped_samples,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        AttributionSource, DrvPath, GIB, ModeSource, OomAttributionSource, PressureBand,
        ScheduleMode, TelemetryCompleteness,
    };

    fn sample_for(
        pkg: &str,
        cores: u16,
        peak_gib: u64,
        finished_at: i64,
        drv_suffix: &str,
    ) -> BuildSample {
        BuildSample {
            sample_id: None,
            run_id: None,
            drv_path: DrvPath::from(format!(
                "/nix/store/0123456789abcdef0123456789abcdef-{pkg}-{drv_suffix}.drv"
            )),
            pkg_key: PkgKey::from(pkg),
            pname: pkg.to_owned(),
            version: "1.0".to_owned(),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            assigned_cores: cores,
            concurrent_jobs_start: 1,
            concurrent_jobs_max: 1,
            wall_sec: 120.0,
            phase_durations_json: r#"{"buildPhase":110.0}"#.to_owned(),
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: Some(110.0 * f64::from(cores) * 0.8),
            cpu_sys_sec: Some(5.0),
            build_phase_cpu_sec: Some(110.0 * f64::from(cores) * 0.8),
            peak_anon_commit_bytes: Some(peak_gib * GIB),
            peak_total_mem_bytes: Some(peak_gib * GIB),
            cgroup_memory_peak_bytes: Some((peak_gib + 1) * GIB),
            peak_swap_bytes: Some(0),
            peak_pids: Some(u32::from(cores) * 2),
            io_read_bytes: Some(0),
            io_write_bytes: Some(0),
            attribution_source: AttributionSource::CgroupV2,
            telemetry_completeness: TelemetryCompleteness::Full,
            oom_killed: false,
            oom_attribution_source: OomAttributionSource::None,
            preempted: false,
            exit_code: 0,
            succeeded: true,
            failure_class: None,
            failed_phase: None,
            retry_count: 0,
            flaky_pass: false,
            pressure_band_at_start: PressureBand::Green,
            mem_avail_at_start: Some(64 * GIB),
            host_mem_total_bytes: Some(128 * GIB),
            host_threads: Some(32),
            finished_at,
            started_ms: Some((finished_at - 120) * 1000),
            finished_ms: Some(finished_at * 1000),
            phase_timeline_json: None,
            log_path: Some("/home/alice/.local/state/pacer/logs/run-99-secret.log".into()),
            peak_active_cores: Some(f64::from(cores) * 0.90),
        }
    }

    fn seed_pkg(store: &Store, pkg: &str, samples: &[BuildSample], now_unix: i64) -> PkgProfile {
        for s in samples {
            store.insert_build_sample(s).unwrap();
        }
        let key = PkgKey::from(pkg);
        let window = store
            .list_non_preempted_samples_for_pkg(&key, ROLLING_WINDOW)
            .unwrap();
        let profile = aggregate_profile(&key, &window, None, 32, now_unix);
        store.upsert_pkg_profile(&profile).unwrap();
        profile
    }

    #[test]
    fn export_scrubs_local_paths_and_run_ids_caps_window_and_filters_globs() {
        let store = Store::open_in_memory().unwrap();
        let top = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
        let run_id = store
            .create_run(
                ".#private-box",
                Some("admin@private-box"),
                crate::types::ActivateAction::Build,
                &top,
                1000,
            )
            .unwrap();

        // Insert 15 non-preempted samples + 2 preempted samples for `python3-torch+cuda`.
        let mut torch_samples = Vec::new();
        for i in 0..15_i64 {
            let mut s = sample_for("python3-torch+cuda", 8, 12, 1000 + i * 10, &format!("v{i}"));
            s.run_id = Some(run_id);
            torch_samples.push(s);
        }
        let mut preempted = sample_for("python3-torch+cuda", 8, 12, 2000, "preempted");
        preempted.run_id = Some(run_id);
        preempted.preempted = true;
        torch_samples.push(preempted);
        seed_pkg(&store, "python3-torch+cuda", &torch_samples, 2100);

        let mut rustc_s = sample_for("rustc", 16, 10, 1500, "r1");
        rustc_s.run_id = Some(run_id);
        seed_pkg(&store, "rustc", &[rustc_s], 2100);

        let bundle = export_profile_bundle_for_target(
            &store,
            &["python3-*".to_owned()],
            "0.3.0-dev",
            "x86_64",
            "linux",
            2200,
        )
        .unwrap();

        assert_eq!(bundle.schema_version, "pacer-profile-bundle/v2");
        assert_eq!(bundle.schema_version, PROFILE_BUNDLE_SCHEMA_VERSION);
        assert_eq!(bundle.profiles.len(), 1);
        assert_eq!(bundle.profiles[0].pkg_key.as_str(), "python3-torch+cuda");
        assert_eq!(bundle.samples.len(), ROLLING_WINDOW);
        assert!(bundle.samples.iter().all(|s| s.run_id.is_none()));
        assert!(bundle.samples.iter().all(|s| s.sample_id.is_none()));
        assert!(bundle.samples.iter().all(|s| s.log_path.is_none()));
        assert!(bundle.samples.iter().all(|s| !s.preempted));
        assert!(bundle.samples.iter().all(|s| s.peak_active_cores.is_some()));

        let serialized = serde_json::to_string_pretty(&bundle).unwrap();
        assert!(serialized.contains("\"peak_active_cores\""));
        assert!(!serialized.contains("private-box"));
        assert!(!serialized.contains("/home/alice"));
        assert!(!serialized.contains("run-99-secret.log"));
    }

    #[test]
    fn import_validates_schema_and_arch_and_supports_all_three_strategies_dedup_and_dry_run() {
        // Source store with two packages (`pkg-shared`, `pkg-new`).
        let src = Store::open_in_memory().unwrap();
        let shared_4c = sample_for("pkg-shared", 4, 8, 1000, "s1");
        let shared_16c = sample_for("pkg-shared", 16, 20, 1100, "s2");
        seed_pkg(&src, "pkg-shared", &[shared_4c.clone(), shared_16c], 1200);
        let mut new_8c = sample_for("pkg-new", 8, 6, 1300, "n1");
        new_8c.peak_active_cores = Some(3.2);
        seed_pkg(&src, "pkg-new", &[new_8c], 1400);

        let bundle =
            export_profile_bundle_for_target(&src, &[], "0.3.0-dev", "x86_64", "linux", 1500)
                .unwrap();
        let json = serde_json::to_string(&bundle).unwrap();
        let bundle: ProfileBundle = serde_json::from_str(&json).unwrap();

        // Schema mismatch (including legacy v1) fails cleanly.
        let mut bad_schema = bundle.clone();
        bad_schema.schema_version = "pacer-profile-bundle/v1".to_owned();
        let mut dst = Store::open_in_memory().unwrap();
        let opts_x86 = ImportOptions {
            strategy: ImportStrategy::Merge,
            allow_cross_arch: false,
            dry_run: false,
            host_threads: 32,
            target_arch: "x86_64".to_owned(),
            target_os: "linux".to_owned(),
            now_unix: 2000,
        };
        assert!(import_profile_bundle(&mut dst, &bad_schema, &opts_x86).is_err());

        // Arch mismatch fails unless `--allow-cross-arch` is enabled.
        let mut opts_arm = opts_x86.clone();
        opts_arm.target_arch = "aarch64".to_owned();
        assert!(import_profile_bundle(&mut dst, &bundle, &opts_arm).is_err());
        opts_arm.allow_cross_arch = true;
        opts_arm.dry_run = true;
        let dry_summary = import_profile_bundle(&mut dst, &bundle, &opts_arm).unwrap();
        assert!(dry_summary.dry_run);
        assert_eq!(dry_summary.imported_packages, 2);
        assert_eq!(dry_summary.inserted_samples, 3);
        assert!(dst.list_all_pkg_profiles().unwrap().is_empty());

        // Strategy 1: Merge on store that already has `shared_4c` + a local `pkg-shared` sample.
        let local_shared = sample_for("pkg-shared", 8, 12, 1050, "local");
        seed_pkg(&dst, "pkg-shared", &[shared_4c.clone(), local_shared], 1600);
        let merge_summary = import_profile_bundle(&mut dst, &bundle, &opts_x86).unwrap();
        assert_eq!(merge_summary.imported_packages, 1); // pkg-new
        assert_eq!(merge_summary.merged_packages, 1); // pkg-shared
        assert_eq!(merge_summary.inserted_samples, 2); // shared_16c + new_8c
        assert_eq!(merge_summary.deduped_samples, 1); // shared_4c deduplicated!

        // Re-importing the exact same bundle under Merge must dedup everything and skip cleanly.
        let repeat = import_profile_bundle(&mut dst, &bundle, &opts_x86).unwrap();
        assert_eq!(repeat.inserted_samples, 0);
        assert_eq!(repeat.deduped_samples, 3);
        assert_eq!(repeat.skipped_packages, 2);

        // Verify imported timing and parallelism fields (`serial_sec`, `parallel_work_sec`,
        // `peak_active_cores`, `max_useful_cores`) were recomputed cleanly on import.
        let imported_new = dst
            .get_pkg_profile(&PkgKey::from("pkg-new"))
            .unwrap()
            .unwrap();
        assert!(imported_new.serial_sec > 0.0);
        assert!(imported_new.parallel_work_sec > 0.0);
        assert_eq!(imported_new.peak_active_cores, Some(3.2));
        assert_eq!(imported_new.max_useful_cores, Some(4));

        // Verify local-recompute preservation: adding 1 new local build sample for `pkg-new`
        // keeps the imported sample in the rolling window instead of wiping it out!
        let local_new_16c = sample_for("pkg-new", 16, 14, 2100, "local-after-import");
        dst.insert_build_sample(&local_new_16c).unwrap();
        let window = dst
            .list_non_preempted_samples_for_pkg(&PkgKey::from("pkg-new"), ROLLING_WINDOW)
            .unwrap();
        assert_eq!(window.len(), 2);
        let recomputed = aggregate_profile(&PkgKey::from("pkg-new"), &window, None, 32, 2100);
        assert_eq!(recomputed.sample_count, 2);
        assert!(recomputed.is_calibrated); // 8c (imported) + 16c (local) => calibrated slope!

        // Strategy 2: PreferLocal skips existing `pkg-shared`, imports missing `pkg-new`.
        let mut dst_pref = Store::open_in_memory().unwrap();
        let local_only = sample_for("pkg-shared", 4, 2, 1000, "local-small");
        seed_pkg(&dst_pref, "pkg-shared", &[local_only], 1600);
        let mut pref_opts = opts_x86.clone();
        pref_opts.strategy = ImportStrategy::PreferLocal;
        let pref_summary = import_profile_bundle(&mut dst_pref, &bundle, &pref_opts).unwrap();
        assert_eq!(pref_summary.skipped_packages, 1);
        assert_eq!(pref_summary.imported_packages, 1);
        assert_eq!(pref_summary.inserted_samples, 1);
        assert_eq!(
            dst_pref
                .get_pkg_profile(&PkgKey::from("pkg-shared"))
                .unwrap()
                .unwrap()
                .peak_commit_bytes,
            Some(2 * GIB)
        );

        // Strategy 3: Replace overwrites local `pkg-shared` with imported samples and profile.
        let mut repl_opts = opts_x86.clone();
        repl_opts.strategy = ImportStrategy::Replace;
        let repl_summary = import_profile_bundle(&mut dst_pref, &bundle, &repl_opts).unwrap();
        assert_eq!(repl_summary.replaced_packages, 2);
        assert_eq!(repl_summary.inserted_samples, 3);
        let replaced_shared = dst_pref
            .get_pkg_profile(&PkgKey::from("pkg-shared"))
            .unwrap()
            .unwrap();
        assert_eq!(replaced_shared.sample_count, 2);
        assert!(replaced_shared.is_calibrated);
    }

    #[test]
    fn export_excludes_nixos_system_host_closures_by_default_and_allows_explicit_opt_in() {
        let store = Store::open_in_memory().unwrap();
        let pkg_sample = sample_for("llvm", 16, 12, 1000, "llvm");
        let host_sample = sample_for("nixos-system-private-box", 1, 1, 1010, "sys");
        seed_pkg(&store, "llvm", &[pkg_sample], 1500);
        seed_pkg(&store, "nixos-system-private-box", &[host_sample], 1500);

        let default_bundle =
            export_profile_bundle_for_target(&store, &[], "0.3.0-dev", "x86_64", "linux", 2000)
                .unwrap();
        assert_eq!(default_bundle.profiles.len(), 1);
        assert_eq!(default_bundle.profiles[0].pkg_key.as_str(), "llvm");
        assert!(
            default_bundle
                .samples
                .iter()
                .all(|s| !s.pkg_key.as_str().starts_with("nixos-system-"))
        );
        let default_json = serde_json::to_string(&default_bundle).unwrap();
        assert!(
            !default_json.contains("\"log_path\""),
            "scrubbed bundle JSON should omit null log_path fields"
        );

        let opt_in_bundle = export_profile_bundle_for_target(
            &store,
            &["nixos-system-*".to_owned()],
            "0.3.0-dev",
            "x86_64",
            "linux",
            2000,
        )
        .unwrap();
        assert_eq!(opt_in_bundle.profiles.len(), 1);
        assert_eq!(
            opt_in_bundle.profiles[0].pkg_key.as_str(),
            "nixos-system-private-box"
        );
        assert_eq!(opt_in_bundle.samples.len(), 1);
    }

    #[test]
    fn dry_run_preview_matches_live_import_across_all_strategies() {
        let src = Store::open_in_memory().unwrap();
        let shared_4c = sample_for("pkg-shared", 4, 8, 1000, "s1");
        let shared_16c = sample_for("pkg-shared", 16, 20, 1100, "s2");
        seed_pkg(&src, "pkg-shared", &[shared_4c.clone(), shared_16c], 1200);
        let new_8c = sample_for("pkg-new", 8, 6, 1300, "n1");
        seed_pkg(&src, "pkg-new", std::slice::from_ref(&new_8c), 1400);
        let same_4c = sample_for("pkg-same", 4, 4, 1450, "same");
        seed_pkg(&src, "pkg-same", std::slice::from_ref(&same_4c), 1460);

        let mut bundle =
            export_profile_bundle_for_target(&src, &[], "0.3.0-dev", "x86_64", "linux", 1500)
                .unwrap();
        // Add an intra-bundle duplicate sample and a profile-only package (no samples).
        let mut dup_new = new_8c;
        scrub_sample_for_sharing(&mut dup_new);
        bundle.samples.push(dup_new);
        let mut profile_only = bundle.profiles[0].clone();
        profile_only.pkg_key = PkgKey::from("pkg-profile-only");
        bundle.profiles.push(profile_only);

        for strategy in [
            ImportStrategy::Merge,
            ImportStrategy::PreferLocal,
            ImportStrategy::Replace,
        ] {
            let mut dst = Store::open_in_memory().unwrap();
            seed_pkg(&dst, "pkg-shared", std::slice::from_ref(&shared_4c), 1600);
            seed_pkg(&dst, "pkg-same", std::slice::from_ref(&same_4c), 1600);

            let opts = ImportOptions {
                strategy,
                allow_cross_arch: false,
                dry_run: false,
                host_threads: 32,
                target_arch: "x86_64".to_owned(),
                target_os: "linux".to_owned(),
                now_unix: 2000,
            };

            let preview = preview_profile_import(Some(&dst), &bundle, &opts).unwrap();
            let live = import_profile_bundle(&mut dst, &bundle, &opts).unwrap();

            assert!(preview.dry_run);
            assert!(!live.dry_run);
            assert_eq!(
                ImportSummary {
                    dry_run: false,
                    ..preview
                },
                live,
                "preview and live import drifted for strategy={strategy}"
            );
        }
    }

    #[test]
    fn environmental_abort_samples_never_export_or_wipe_imported_profiles() {
        let src = Store::open_in_memory().unwrap();
        let good = sample_for("pkg-clean", 8, 6, 1000, "good");
        seed_pkg(&src, "pkg-clean", std::slice::from_ref(&good), 1100);

        let mut disk_full = sample_for("pkg-clean", 8, 1, 1200, "enospc");
        disk_full.succeeded = false;
        disk_full.exit_code = 1;
        disk_full.failure_class = Some(FailureClass::DiskFull);
        src.insert_build_sample(&disk_full).unwrap();

        let mut missing = sample_for("pkg-clean", 8, 1, 1300, "missing");
        missing.succeeded = false;
        missing.exit_code = 1;
        missing.failure_class = Some(FailureClass::StorePathMissing);
        src.insert_build_sample(&missing).unwrap();

        // Export excludes environmental abort rows from shared fleet bundles.
        let mut bundle =
            export_profile_bundle_for_target(&src, &[], "0.3.0-dev", "x86_64", "linux", 1500)
                .unwrap();
        assert_eq!(bundle.samples.len(), 1);
        assert_eq!(bundle.samples[0].failure_class, None);

        // Destination host has ONLY a local `StorePathMissing` sample (no profile row) for
        // `pkg-env-only`; importing a profile-only calibrated entry via `--strategy merge` must
        // preserve the imported profile instead of overwriting it with `sample_count = 0`.
        let mut env_only_profile = bundle.profiles[0].clone();
        env_only_profile.pkg_key = PkgKey::from("pkg-env-only");
        env_only_profile.sample_count = 4;
        env_only_profile.confidence = 0.80;
        bundle.profiles.push(env_only_profile);

        // Even if a bundle manually carries an environmental abort sample, import skips it.
        let mut bundled_abort = missing;
        bundled_abort.pkg_key = PkgKey::from("pkg-env-only");
        scrub_sample_for_sharing(&mut bundled_abort);
        bundle.samples.push(bundled_abort);

        for strategy in [ImportStrategy::Merge, ImportStrategy::PreferLocal] {
            let mut dst = Store::open_in_memory().unwrap();
            let mut local_abort = sample_for("pkg-env-only", 8, 1, 1400, "local-missing");
            local_abort.succeeded = false;
            local_abort.exit_code = 1;
            local_abort.failure_class = Some(FailureClass::StorePathMissing);
            dst.insert_build_sample(&local_abort).unwrap();

            let opts = ImportOptions {
                strategy,
                allow_cross_arch: false,
                dry_run: false,
                host_threads: 32,
                target_arch: "x86_64".to_owned(),
                target_os: "linux".to_owned(),
                now_unix: 2000,
            };
            import_profile_bundle(&mut dst, &bundle, &opts).unwrap();

            let imported = dst
                .get_pkg_profile(&PkgKey::from("pkg-env-only"))
                .unwrap()
                .expect("imported profile must be persisted");
            assert_eq!(imported.sample_count, 4);
            assert!((imported.confidence - 0.80).abs() < 1e-9);
        }
    }
}
