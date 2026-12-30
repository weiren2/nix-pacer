use std::collections::{BTreeMap, HashSet};
use std::fmt::{self, Write as _};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{Context, Result, bail};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::profiler::aggregator::{ROLLING_WINDOW, aggregate_profile};
use crate::store::{Store, seeded_state_path};
use crate::types::{BuildSample, EnumParseError, HostCapabilities, PkgKey, PkgProfile};

pub const PROFILE_BUNDLE_SCHEMA_VERSION: &str = "nix-pacer-profile-bundle/v1";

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
    pub nix_pacer_version: String,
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
/// scrubbed `nix-pacer-profile-bundle/v1` payload (no local run IDs, log paths, or hostnames).
pub fn export_profile_bundle(
    store: &Store,
    pkg_globs: &[String],
    nix_pacer_version: &str,
    now_unix: i64,
) -> Result<ProfileBundle> {
    export_profile_bundle_for_target(
        store,
        pkg_globs,
        nix_pacer_version,
        std::env::consts::ARCH,
        std::env::consts::OS,
        now_unix,
    )
}

pub fn export_profile_bundle_for_target(
    store: &Store,
    pkg_globs: &[String],
    nix_pacer_version: &str,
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
        nix_pacer_version: nix_pacer_version.to_owned(),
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
        if !sample.is_profile_eligible() {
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
    let has_local = existing_profile.is_some()
        || existing_samples
            .iter()
            .any(BuildSample::is_profile_eligible);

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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebuildSummary {
    pub rebuilt_packages: usize,
    pub skipped_fod: usize,
    pub skipped_no_eligible_samples: usize,
}

/// Recomputes `pkg_profiles` from existing `build_samples` inside a single SQLite transaction
/// (for one `<pkg_key>` when provided, or across all distinct `pkg_key`s in `build_samples`).
pub fn rebuild_pkg_profiles(
    store: &mut Store,
    target_pkg: Option<&PkgKey>,
    host_threads: u16,
    now_unix: i64,
) -> Result<RebuildSummary> {
    let keys = match target_pkg {
        Some(key) => vec![key.clone()],
        None => store
            .list_distinct_sample_pkg_keys()
            .context("failed to list package keys from build_samples")?,
    };
    let threads = host_threads.max(1);
    let tx = store
        .begin_tx()
        .context("failed to begin profile rebuild transaction")?;
    let mut summary = RebuildSummary::default();

    for key in &keys {
        if key.as_str().starts_with("fod:") {
            summary.skipped_fod += 1;
            continue;
        }
        let window = tx
            .list_non_preempted_samples_for_pkg(key, ROLLING_WINDOW)
            .with_context(|| format!("failed to load samples for `{key}`"))?;
        if window.is_empty() {
            if target_pkg.is_some() && tx.list_all_samples_for_pkg(key)?.is_empty() {
                bail!("no build samples recorded for package key `{key}`");
            }
            summary.skipped_no_eligible_samples += 1;
            continue;
        }
        let profile = aggregate_profile(key, &window, None, threads, now_unix);
        tx.upsert_pkg_profile(&profile)
            .with_context(|| format!("failed to persist rebuilt profile for `{key}`"))?;
        summary.rebuilt_packages += 1;
    }

    tx.commit()
        .context("failed to commit profile rebuild transaction")?;
    Ok(summary)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeededBundleRecord {
    pub path: PathBuf,
    pub content_hash: String,
    pub seeded_at: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeededState {
    #[serde(default)]
    pub seeded: Vec<SeededBundleRecord>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeedSummary {
    pub total_paths: usize,
    pub newly_seeded_files: usize,
    pub already_seeded_files: usize,
    pub skipped_files: usize,
    pub imported_packages: usize,
    pub merged_packages: usize,
    pub skipped_packages: usize,
    pub inserted_samples: usize,
    pub deduped_samples: usize,
    pub dry_run: bool,
    pub warnings: Vec<String>,
}

enum SeedTarget<'a> {
    Apply(&'a mut Store),
    Preview(Option<&'a Store>),
}

/// Idempotently imports unseen bundles listed in `seed_profiles` using `ImportStrategy::Merge`,
/// tracking `{ path, content_hash, seeded_at }` in `<state_dir>/seeded.json`. Missing paths,
/// invalid JSON, and cross-arch bundles emit warnings without failing the caller.
pub fn apply_policy_seed_profiles(
    store: &mut Store,
    state_dir: &Path,
    seed_profiles: &[PathBuf],
    caps: &HostCapabilities,
    now_unix: i64,
) -> Result<SeedSummary> {
    run_policy_seed_profiles(
        SeedTarget::Apply(store),
        state_dir,
        seed_profiles,
        caps,
        now_unix,
    )
}

/// Previews declarative or explicit seed bundles without modifying SQLite or `seeded.json`.
pub fn preview_policy_seed_profiles(
    store: Option<&Store>,
    state_dir: &Path,
    seed_profiles: &[PathBuf],
    caps: &HostCapabilities,
    now_unix: i64,
) -> Result<SeedSummary> {
    run_policy_seed_profiles(
        SeedTarget::Preview(store),
        state_dir,
        seed_profiles,
        caps,
        now_unix,
    )
}

enum SeedBundleLoad {
    Loaded {
        bundle: ProfileBundle,
        content_hash: String,
    },
    AlreadySeeded,
    Skipped,
}

fn load_validated_seed_bundle(
    path: &Path,
    state: &SeededState,
    opts: &ImportOptions,
    warnings: &mut Vec<String>,
) -> SeedBundleLoad {
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(err) => {
            warnings.push(format!("seed profile {} skipped: {err}", path.display()));
            return SeedBundleLoad::Skipped;
        }
    };
    let content_hash = sha256_hex(&bytes);
    if state
        .seeded
        .iter()
        .any(|r| r.path == *path && r.content_hash == content_hash)
    {
        return SeedBundleLoad::AlreadySeeded;
    }

    let bundle: ProfileBundle = match serde_json::from_slice(&bytes) {
        Ok(b) => b,
        Err(err) => {
            warnings.push(format!(
                "seed profile {} skipped (invalid JSON): {err}",
                path.display()
            ));
            return SeedBundleLoad::Skipped;
        }
    };
    if let Err(err) = validate_bundle(&bundle, opts) {
        warnings.push(format!("seed profile {} skipped: {err}", path.display()));
        return SeedBundleLoad::Skipped;
    }

    SeedBundleLoad::Loaded {
        bundle,
        content_hash,
    }
}

/// Loads existing profiles from `store` (if any) and merges any unseen `seed_profiles` bundles
/// strictly in memory without mutating SQLite or `seeded.json`, returning `(profiles, warnings)`
/// for read-only parity in `nix-pacer plan`.
pub fn load_policy_seed_profiles_in_memory(
    store: Option<&Store>,
    state_dir: &Path,
    seed_profiles: &[PathBuf],
    caps: &HostCapabilities,
    now_unix: i64,
) -> Result<(BTreeMap<PkgKey, PkgProfile>, Vec<String>)> {
    let mut profiles: BTreeMap<PkgKey, PkgProfile> = match store {
        Some(db) => db
            .list_all_pkg_profiles()
            .context("failed to load package profiles")?
            .into_iter()
            .map(|p| (p.pkg_key.clone(), p))
            .collect(),
        None => BTreeMap::new(),
    };
    if seed_profiles.is_empty() {
        return Ok((profiles, Vec::new()));
    }

    let mut warnings = Vec::new();
    let state = if store.is_some() {
        load_seeded_state(&seeded_state_path(state_dir), &mut warnings)
    } else {
        SeededState::default()
    };
    let mut seen_hashes: HashSet<String> = state
        .seeded
        .iter()
        .map(|r| r.content_hash.clone())
        .collect();
    let opts = ImportOptions::for_current_host(
        ImportStrategy::Merge,
        false,
        true,
        caps.host_threads.max(1),
        now_unix,
    );
    let mut in_memory_samples: BTreeMap<PkgKey, Vec<BuildSample>> = BTreeMap::new();

    for path in seed_profiles {
        let (bundle, content_hash) =
            match load_validated_seed_bundle(path, &state, &opts, &mut warnings) {
                SeedBundleLoad::Loaded {
                    bundle,
                    content_hash,
                } => (bundle, content_hash),
                SeedBundleLoad::AlreadySeeded | SeedBundleLoad::Skipped => continue,
            };
        if !seen_hashes.insert(content_hash) {
            continue;
        }

        let grouped = group_bundle_by_pkg(&bundle);
        for (pkg_key, incoming) in grouped {
            if !in_memory_samples.contains_key(&pkg_key) {
                let db_samples = match store {
                    Some(db) => db.list_all_samples_for_pkg(&pkg_key)?,
                    None => Vec::new(),
                };
                in_memory_samples.insert(pkg_key.clone(), db_samples);
            }
            let existing_samples = in_memory_samples
                .get_mut(&pkg_key)
                .expect("inserted sample buffer");
            let existing_profile = profiles.get(&pkg_key).cloned();
            let plan = plan_package_import(
                ImportStrategy::Merge,
                &incoming.samples,
                existing_profile.as_ref(),
                existing_samples,
            );
            existing_samples.extend(plan.samples_to_insert);

            if plan.recompute_profile {
                let mut eligible: Vec<(usize, &BuildSample)> = existing_samples
                    .iter()
                    .enumerate()
                    .filter(|(_, s)| s.is_profile_eligible())
                    .collect();
                eligible.sort_by(|(idx_a, a), (idx_b, b)| {
                    b.finished_at
                        .cmp(&a.finished_at)
                        .then_with(|| b.sample_id.is_none().cmp(&a.sample_id.is_none()))
                        .then_with(|| b.sample_id.cmp(&a.sample_id))
                        .then_with(|| idx_b.cmp(idx_a))
                });
                let window: Vec<BuildSample> = eligible
                    .into_iter()
                    .take(ROLLING_WINDOW)
                    .map(|(_, s)| s.clone())
                    .collect();

                if !window.is_empty() {
                    let prev = existing_profile.as_ref().or(incoming.profile);
                    let updated = aggregate_profile(
                        &pkg_key,
                        &window,
                        prev,
                        opts.host_threads,
                        opts.now_unix,
                    );
                    profiles.insert(pkg_key, updated);
                } else if let Some(profile) = incoming.profile {
                    profiles.insert(pkg_key, profile.clone());
                }
            }
        }
    }

    Ok((profiles, warnings))
}

fn run_policy_seed_profiles(
    mut target: SeedTarget<'_>,
    state_dir: &Path,
    seed_profiles: &[PathBuf],
    caps: &HostCapabilities,
    now_unix: i64,
) -> Result<SeedSummary> {
    let is_dry_run = matches!(target, SeedTarget::Preview(_));
    let mut summary = SeedSummary {
        total_paths: seed_profiles.len(),
        dry_run: is_dry_run,
        ..Default::default()
    };
    if seed_profiles.is_empty() {
        return Ok(summary);
    }

    let state_path = seeded_state_path(state_dir);
    let mut state = load_seeded_state(&state_path, &mut summary.warnings);
    let mut seen_hashes: HashSet<String> = state
        .seeded
        .iter()
        .map(|r| r.content_hash.clone())
        .collect();
    let mut state_dirty = false;
    let opts = ImportOptions::for_current_host(
        ImportStrategy::Merge,
        false,
        is_dry_run,
        caps.host_threads.max(1),
        now_unix,
    );

    for path in seed_profiles {
        let (bundle, content_hash) =
            match load_validated_seed_bundle(path, &state, &opts, &mut summary.warnings) {
                SeedBundleLoad::Loaded {
                    bundle,
                    content_hash,
                } => (bundle, content_hash),
                SeedBundleLoad::AlreadySeeded => {
                    summary.already_seeded_files += 1;
                    continue;
                }
                SeedBundleLoad::Skipped => {
                    summary.skipped_files += 1;
                    continue;
                }
            };

        if !seen_hashes.contains(&content_hash) {
            let import_res = match &mut target {
                SeedTarget::Apply(store) => import_profile_bundle(store, &bundle, &opts)?,
                SeedTarget::Preview(store) => preview_profile_import(*store, &bundle, &opts)?,
            };
            summary.newly_seeded_files += 1;
            summary.imported_packages += import_res.imported_packages;
            summary.merged_packages += import_res.merged_packages;
            summary.skipped_packages += import_res.skipped_packages;
            summary.inserted_samples += import_res.inserted_samples;
            summary.deduped_samples += import_res.deduped_samples;
            seen_hashes.insert(content_hash.clone());
        } else {
            summary.already_seeded_files += 1;
        }

        upsert_seeded_record(
            &mut state,
            SeededBundleRecord {
                path: path.clone(),
                content_hash,
                seeded_at: now_unix,
            },
        );
        state_dirty = true;
    }

    if !is_dry_run && state_dirty {
        write_seeded_state_atomic(&state_path, &state)?;
    }

    Ok(summary)
}

fn load_seeded_state(path: &Path, warnings: &mut Vec<String>) -> SeededState {
    match std::fs::read_to_string(path) {
        Ok(raw) => match serde_json::from_str::<SeededState>(&raw) {
            Ok(state) => state,
            Err(err) => {
                warnings.push(format!(
                    "failed to parse {} ({err}); treating seed cache as empty",
                    path.display()
                ));
                SeededState::default()
            }
        },
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => SeededState::default(),
        Err(err) => {
            warnings.push(format!(
                "failed to read {} ({err}); treating seed cache as empty",
                path.display()
            ));
            SeededState::default()
        }
    }
}

fn upsert_seeded_record(state: &mut SeededState, record: SeededBundleRecord) {
    if let Some(existing) = state.seeded.iter_mut().find(|r| r.path == record.path) {
        *existing = record;
    } else {
        state.seeded.push(record);
    }
}

fn write_seeded_state_atomic(path: &Path, state: &SeededState) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create state directory {}", parent.display()))?;
    }
    let tmp_name = format!(
        "{}.tmp.{}",
        path.file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("seeded.json"),
        std::process::id()
    );
    let tmp_path = path.with_file_name(tmp_name);
    let payload = serde_json::to_string_pretty(state)?;
    std::fs::write(&tmp_path, format!("{payload}\n")).with_context(|| {
        format!(
            "failed to write temporary seed state {}",
            tmp_path.display()
        )
    })?;
    std::fs::rename(&tmp_path, path)
        .with_context(|| format!("failed to persist seed state {}", path.display()))?;
    Ok(())
}

pub fn format_seed_summary(summary: &SeedSummary) -> String {
    let prefix = if summary.dry_run {
        "Dry-run profile seed"
    } else {
        "Profile seed complete"
    };
    format!(
        "{prefix}: files total={} new={} already_seeded={} skipped={} | packages imported={} merged={} skipped={} | samples inserted={} deduped={}\n",
        summary.total_paths,
        summary.newly_seeded_files,
        summary.already_seeded_files,
        summary.skipped_files,
        summary.imported_packages,
        summary.merged_packages,
        summary.skipped_packages,
        summary.inserted_samples,
        summary.deduped_samples,
    )
}

fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, &word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(word);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = String::with_capacity(7 + 64);
    out.push_str("sha256:");
    for word in h {
        let _ = write!(out, "{word:08x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        AttributionSource, DrvPath, FailureClass, GIB, ModeSource, OomAttributionSource,
        PressureBand, ScheduleMode, TelemetryCompleteness,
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
            concurrent_jobs_max: 1,
            wall_sec: 120.0,
            phase_durations_json: r#"{"buildPhase":110.0}"#.to_owned(),
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: Some(110.0 * f64::from(cores) * 0.8),
            cpu_sys_sec: Some(5.0),
            build_phase_cpu_sec: Some(110.0 * f64::from(cores) * 0.8),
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
            host_mem_total_bytes: Some(128 * GIB),
            host_threads: Some(32),
            finished_at,
            started_ms: (finished_at - 120) * 1000,
            finished_ms: finished_at * 1000,
            phase_timeline_json: None,
            log_path: Some("/home/alice/.local/state/nix-pacer/logs/run-99-secret.log".into()),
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

        assert_eq!(bundle.schema_version, "nix-pacer-profile-bundle/v1");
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

        // Schema mismatch fails cleanly.
        let mut bad_schema = bundle.clone();
        bad_schema.schema_version = "nix-pacer-profile-bundle/v0".to_owned();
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

    #[test]
    fn rebuild_pkg_profiles_recomputes_from_samples_and_skips_fod() {
        let mut store = Store::open_in_memory().unwrap();
        let s1 = sample_for("alpha", 8, 6, 1000, "a1");
        let s2 = sample_for("alpha", 16, 10, 1100, "a2");
        let fod = sample_for("fod:source", 1, 1, 1200, "f1");
        let mut preempted = sample_for("only-preempted", 8, 4, 1300, "p1");
        preempted.preempted = true;

        store.insert_build_sample(&s1).unwrap();
        store.insert_build_sample(&s2).unwrap();
        store.insert_build_sample(&fod).unwrap();
        store.insert_build_sample(&preempted).unwrap();

        // Single-package rebuild fails cleanly when unknown.
        assert!(
            rebuild_pkg_profiles(&mut store, Some(&PkgKey::from("missing")), 16, 2000).is_err()
        );

        // Single-package rebuild updates `alpha`.
        let single =
            rebuild_pkg_profiles(&mut store, Some(&PkgKey::from("alpha")), 16, 2000).unwrap();
        assert_eq!(single.rebuilt_packages, 1);
        let alpha = store
            .get_pkg_profile(&PkgKey::from("alpha"))
            .unwrap()
            .unwrap();
        assert_eq!(alpha.sample_count, 2);
        assert!(alpha.is_calibrated);

        // All-package rebuild skips `fod:*` and `only-preempted`.
        let all = rebuild_pkg_profiles(&mut store, None, 16, 2100).unwrap();
        assert_eq!(all.rebuilt_packages, 1);
        assert_eq!(all.skipped_fod, 1);
        assert_eq!(all.skipped_no_eligible_samples, 1);
        assert!(
            store
                .get_pkg_profile(&PkgKey::from("fod:source"))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            sha256_hex(b""),
            "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn apply_policy_seed_profiles_is_idempotent_handles_warnings_and_tracks_content_changes() {
        let dir = tempfile::TempDir::new().unwrap();
        let src = Store::open_in_memory().unwrap();
        let s1 = sample_for("seeded-pkg", 8, 6, 1000, "s1");
        seed_pkg(&src, "seeded-pkg", &[s1], 1100);

        let matching_bundle = export_profile_bundle_for_target(
            &src,
            &[],
            "0.3.0",
            std::env::consts::ARCH,
            std::env::consts::OS,
            1200,
        )
        .unwrap();
        let matching_path = dir.path().join("matching.json");
        std::fs::write(
            &matching_path,
            serde_json::to_string(&matching_bundle).unwrap(),
        )
        .unwrap();

        let cross_arch_bundle = export_profile_bundle_for_target(
            &src,
            &[],
            "0.3.0",
            "sparc64-nonexistent",
            std::env::consts::OS,
            1200,
        )
        .unwrap();
        let cross_arch_path = dir.path().join("cross-arch.json");
        std::fs::write(
            &cross_arch_path,
            serde_json::to_string(&cross_arch_bundle).unwrap(),
        )
        .unwrap();

        let bad_json_path = dir.path().join("broken.json");
        std::fs::write(&bad_json_path, "{not valid json").unwrap();
        let missing_path = dir.path().join("missing.json");

        let mut dst = Store::open(&dir.path().join("state.db")).unwrap();
        let caps = HostCapabilities {
            host_threads: 16,
            ..Default::default()
        };
        let paths = vec![
            missing_path,
            bad_json_path,
            cross_arch_path,
            matching_path.clone(),
        ];

        // First seed applies matching bundle and records warnings for missing/invalid/cross-arch.
        let sum1 = apply_policy_seed_profiles(&mut dst, dir.path(), &paths, &caps, 2000).unwrap();
        assert_eq!(sum1.total_paths, 4);
        assert_eq!(sum1.newly_seeded_files, 1);
        assert_eq!(sum1.skipped_files, 3);
        assert_eq!(sum1.warnings.len(), 3);
        assert_eq!(sum1.imported_packages, 1);
        assert!(
            dst.get_pkg_profile(&PkgKey::from("seeded-pkg"))
                .unwrap()
                .is_some()
        );

        let state_raw = std::fs::read_to_string(seeded_state_path(dir.path())).unwrap();
        let state: SeededState = serde_json::from_str(&state_raw).unwrap();
        assert_eq!(state.seeded.len(), 1);
        assert_eq!(state.seeded[0].path, matching_path);
        assert!(state.seeded[0].content_hash.starts_with("sha256:"));
        assert_eq!(state.seeded[0].seeded_at, 2000);

        // Second seed with unchanged matching bundle skips it as already seeded.
        let sum2 = apply_policy_seed_profiles(
            &mut dst,
            dir.path(),
            std::slice::from_ref(&matching_path),
            &caps,
            2100,
        )
        .unwrap();
        assert_eq!(sum2.already_seeded_files, 1);
        assert_eq!(sum2.newly_seeded_files, 0);

        // Updating content at the same path triggers re-import via Merge and updates seeded.json.
        let s2 = sample_for("seeded-pkg-2", 16, 12, 1300, "s2");
        seed_pkg(&src, "seeded-pkg-2", &[s2], 1400);
        let updated_bundle = export_profile_bundle_for_target(
            &src,
            &[],
            "0.3.0",
            std::env::consts::ARCH,
            std::env::consts::OS,
            1500,
        )
        .unwrap();
        std::fs::write(
            &matching_path,
            serde_json::to_string(&updated_bundle).unwrap(),
        )
        .unwrap();

        let sum3 = apply_policy_seed_profiles(
            &mut dst,
            dir.path(),
            std::slice::from_ref(&matching_path),
            &caps,
            2200,
        )
        .unwrap();
        assert_eq!(sum3.newly_seeded_files, 1);
        assert_eq!(sum3.imported_packages, 1);
        assert!(
            dst.get_pkg_profile(&PkgKey::from("seeded-pkg-2"))
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn load_policy_seed_profiles_in_memory_merges_without_mutating_db_or_seeded_state() {
        let dir = tempfile::TempDir::new().unwrap();
        let src = Store::open_in_memory().unwrap();
        let s16 = sample_for("seeded-pkg", 16, 12, 1100, "s16");
        seed_pkg(&src, "seeded-pkg", &[s16], 1200);

        let bundle = export_profile_bundle_for_target(
            &src,
            &[],
            "0.4.0",
            std::env::consts::ARCH,
            std::env::consts::OS,
            1250,
        )
        .unwrap();
        let bundle_path = dir.path().join("fleet.json");
        std::fs::write(&bundle_path, serde_json::to_string(&bundle).unwrap()).unwrap();
        let missing_path = dir.path().join("missing.json");

        let state_dir = dir.path().join("readonly-state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let db_path = state_dir.join("state.db");
        let caps = HostCapabilities {
            host_threads: 16,
            ..Default::default()
        };
        let paths = vec![missing_path.clone(), bundle_path.clone()];

        // 1. No DB yet: loads bundle in memory and emits warning without creating DB or seeded.json.
        let (mem_empty, warnings) =
            load_policy_seed_profiles_in_memory(None, &state_dir, &paths, &caps, 2000).unwrap();
        assert_eq!(warnings.len(), 1);
        assert!(mem_empty.contains_key(&PkgKey::from("seeded-pkg")));
        assert!(!db_path.exists());
        assert!(!seeded_state_path(&state_dir).exists());

        // 2. Existing DB with local 8c sample (and no seeded.json): merges 16c seed sample in
        //    memory -> calibrated 2-sample profile, leaving DB untouched at 1 sample.
        {
            let rw = Store::open(&db_path).unwrap();
            let s8 = sample_for("seeded-pkg", 8, 6, 1000, "s8");
            seed_pkg(&rw, "seeded-pkg", &[s8], 1050);
        }
        let ro = Store::open_read_only(&db_path).unwrap().unwrap();
        let (mem_merged, warnings2) =
            load_policy_seed_profiles_in_memory(Some(&ro), &state_dir, &paths, &caps, 2100)
                .unwrap();
        assert_eq!(warnings2.len(), 1);
        let merged_prof = mem_merged.get(&PkgKey::from("seeded-pkg")).unwrap();
        assert_eq!(merged_prof.sample_count, 2);
        assert!(merged_prof.is_calibrated);

        let persisted = ro
            .get_pkg_profile(&PkgKey::from("seeded-pkg"))
            .unwrap()
            .unwrap();
        assert_eq!(persisted.sample_count, 1);
        assert!(!seeded_state_path(&state_dir).exists());
    }
}
