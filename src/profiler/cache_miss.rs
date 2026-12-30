//! Closure cache-miss root-cause attribution for `nix-pacer plan`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{self, Write as _};
use std::path::Path;
use std::time::Duration;

use tokio::process::Command;

use crate::config::heuristics::detect_fod;
use crate::nix::cli::apply_env_sanitized_nix_config;
use crate::profiler::identity::pkg_key;
use crate::supervisor::child::{DEFAULT_GRACE_PERIOD, TerminationKind, run_piped_command};
use crate::types::{BuildCancel, DrvMeta, DrvPath, DryRunPlan, PkgKey, StorePath};
use crate::ui::truncate_chars;
use serde::{Deserialize, Serialize};

const MAX_PROBE_PATHS: usize = 32;
const MAX_PROBE_SUBSTITUTERS: usize = 3;
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
const HUMAN_MAX_ROOT_CAUSES: usize = 10;

const OVERRIDE_ENV_KEYS: [&str; 8] = [
    "NIX_CFLAGS_COMPILE",
    "NIX_CXXFLAGS_COMPILE",
    "NIX_LDFLAGS",
    "NIX_RUSTFLAGS",
    "CARGO_BUILD_RUSTFLAGS",
    "CFLAGS",
    "CXXFLAGS",
    "RUSTFLAGS",
];

const FLAG_TUNING_KEYS: [&str; 3] = ["cmakeFlags", "mesonFlags", "configureFlags"];

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CacheMissReason {
    PreferLocalOrNoSubstitute,
    FixedOutput,
    CompilerOrEnvOverride,
    LocalSource,
    CustomBuilder,
    UncachedLeaf,
}

impl CacheMissReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PreferLocalOrNoSubstitute => "prefer-local/no-substitutes",
            Self::FixedOutput => "fixed-output",
            Self::CompilerOrEnvOverride => "compiler/env-override",
            Self::LocalSource => "local-source",
            Self::CustomBuilder => "custom-builder",
            Self::UncachedLeaf => "uncached-leaf",
        }
    }
}

impl fmt::Display for CacheMissReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheMissRoot {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub reason: CacheMissReason,
    pub detail: String,
    pub downstream_rebuild_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub out_path: Option<StorePath>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub substituter_hit: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheMissReasonCount {
    pub reason: CacheMissReason,
    pub count: usize,
    pub downstream_rebuilds: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheProbeSummary {
    pub enabled: bool,
    pub substituters: Vec<String>,
    pub checked_paths: usize,
    pub hits_in_substituter: usize,
    pub misses_confirmed: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_note: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheMissSummary {
    pub total_to_build: usize,
    pub root_miss_count: usize,
    pub transitive_rebuild_count: usize,
    pub reason_breakdown: Vec<CacheMissReasonCount>,
    pub root_causes: Vec<CacheMissRoot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe: Option<CacheProbeSummary>,
}

pub fn attribute_cache_misses(
    dry_run: &DryRunPlan,
    metas: &BTreeMap<DrvPath, DrvMeta>,
) -> CacheMissSummary {
    let build_set: BTreeSet<&DrvPath> = dry_run.to_build.iter().collect();
    if build_set.is_empty() {
        return CacheMissSummary::default();
    }

    let ordered: Vec<&DrvPath> = build_set.iter().copied().collect();
    let idx_of: HashMap<&DrvPath, usize> =
        ordered.iter().enumerate().map(|(i, &d)| (d, i)).collect();
    let n = ordered.len();

    let mut in_deg = vec![0usize; n];
    let mut deps_in_build: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];

    for (i, &drv) in ordered.iter().enumerate() {
        if let Some(meta) = metas.get(drv) {
            for dep in meta.input_drvs.keys() {
                if let Some(&dep_idx) = idx_of.get(dep) {
                    deps_in_build[i].push(dep_idx);
                    dependents[dep_idx].push(i);
                    in_deg[i] += 1;
                }
            }
        }
    }

    let leaf_indices: Vec<usize> = (0..n).filter(|&i| in_deg[i] == 0).collect();
    let leaf_count = leaf_indices.len();
    let words = leaf_count.div_ceil(64).max(1);

    let mut leaf_slot: Vec<Option<usize>> = vec![None; n];
    let mut reach_bits: Vec<Vec<u64>> = vec![vec![0u64; words]; n];
    for (slot, &node_idx) in leaf_indices.iter().enumerate() {
        leaf_slot[node_idx] = Some(slot);
        reach_bits[node_idx][slot / 64] |= 1u64 << (slot % 64);
    }

    // Kahn topological sweep propagating root-cause reachability down to transitive dependents.
    let mut queue: Vec<usize> = leaf_indices.clone();
    let mut cursor = 0usize;
    while cursor < queue.len() {
        let u = queue[cursor];
        cursor += 1;
        for &v in &dependents[u] {
            let (left, right) = if u < v {
                let (a, b) = reach_bits.split_at_mut(v);
                (&a[u], &mut b[0])
            } else {
                let (a, b) = reach_bits.split_at_mut(u);
                (&b[0], &mut a[v])
            };
            for (dst, &src) in right.iter_mut().zip(left.iter()) {
                *dst |= src;
            }
            in_deg[v] -= 1;
            if in_deg[v] == 0 {
                queue.push(v);
            }
        }
    }

    let mut leaf_downstream_counts = vec![0usize; leaf_count];
    for (node_idx, bits) in reach_bits.iter().enumerate() {
        if leaf_slot[node_idx].is_some() {
            continue;
        }
        for (word_idx, &word) in bits.iter().enumerate() {
            let mut w = word;
            let base = word_idx * 64;
            while w != 0 {
                let tz = w.trailing_zeros() as usize;
                let slot = base + tz;
                if slot < leaf_count {
                    leaf_downstream_counts[slot] += 1;
                }
                w &= w - 1;
            }
        }
    }

    let mut root_causes = Vec::with_capacity(leaf_count);
    let mut breakdown_map: BTreeMap<CacheMissReason, (usize, usize)> = BTreeMap::new();

    for (slot, &node_idx) in leaf_indices.iter().enumerate() {
        let drv = ordered[node_idx];
        let downstream = leaf_downstream_counts[slot];
        let (key, reason, detail, out_path) = match metas.get(drv) {
            Some(meta) => {
                let (reason, detail) = classify_leaf_reason(meta);
                let out_path = meta
                    .outputs
                    .get("out")
                    .or_else(|| meta.outputs.values().next())
                    .cloned();
                (pkg_key(meta), reason, detail, out_path)
            }
            None => (
                PkgKey::from(drv.drv_name()),
                CacheMissReason::UncachedLeaf,
                "metadata unavailable; uncached root derivation".to_owned(),
                None,
            ),
        };

        let entry = breakdown_map.entry(reason).or_insert((0, 0));
        entry.0 += 1;
        entry.1 += downstream;

        root_causes.push(CacheMissRoot {
            drv_path: drv.clone(),
            pkg_key: key,
            reason,
            detail,
            downstream_rebuild_count: downstream,
            out_path,
            substituter_hit: None,
        });
    }

    root_causes.sort_by(|a, b| {
        b.downstream_rebuild_count
            .cmp(&a.downstream_rebuild_count)
            .then_with(|| a.pkg_key.cmp(&b.pkg_key))
            .then_with(|| a.drv_path.cmp(&b.drv_path))
    });

    let mut reason_breakdown: Vec<CacheMissReasonCount> = breakdown_map
        .into_iter()
        .map(
            |(reason, (count, downstream_rebuilds))| CacheMissReasonCount {
                reason,
                count,
                downstream_rebuilds,
            },
        )
        .collect();
    reason_breakdown.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then_with(|| b.downstream_rebuilds.cmp(&a.downstream_rebuilds))
            .then_with(|| a.reason.cmp(&b.reason))
    });

    CacheMissSummary {
        total_to_build: n,
        root_miss_count: root_causes.len(),
        transitive_rebuild_count: n.saturating_sub(root_causes.len()),
        reason_breakdown,
        root_causes,
        probe: None,
    }
}

fn classify_leaf_reason(meta: &DrvMeta) -> (CacheMissReason, String) {
    let prefer_local = meta
        .env
        .get("preferLocalBuild")
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let allow_subs_false = meta.env.get("allowSubstitutes").is_some_and(|v| {
        let t = v.trim();
        t.is_empty() || t == "0" || t.eq_ignore_ascii_case("false")
    });
    if prefer_local || allow_subs_false {
        let detail = match (prefer_local, allow_subs_false) {
            (true, true) => "preferLocalBuild=1, allowSubstitutes=false",
            (true, false) => "preferLocalBuild=1",
            (false, true) => "allowSubstitutes=false",
            (false, false) => unreachable!(),
        };
        return (
            CacheMissReason::PreferLocalOrNoSubstitute,
            detail.to_owned(),
        );
    }

    if detect_fod(meta) || meta.builder.starts_with("builtin:fetch") {
        return (
            CacheMissReason::FixedOutput,
            "fixed-output derivation (outputHash / builtin:fetch)".to_owned(),
        );
    }

    let mut matched_env: Vec<&str> = OVERRIDE_ENV_KEYS
        .iter()
        .copied()
        .filter(|k| meta.env.get(*k).is_some_and(|v| !v.trim().is_empty()))
        .collect();
    for flag_key in FLAG_TUNING_KEYS {
        if let Some(val) = meta.env.get(flag_key)
            && (val.contains("-march=") || val.contains("-mtune=") || val.contains("-mcpu="))
        {
            matched_env.push(flag_key);
        }
    }
    let custom_stdenv = meta.env.get("stdenv").is_some_and(|s| {
        let lower = s.to_ascii_lowercase();
        lower.contains("custom")
            || lower.contains("ccache")
            || lower.contains("mold")
            || lower.contains("override")
            || lower.contains("clang")
    });
    if !matched_env.is_empty() || custom_stdenv {
        let mut parts = Vec::new();
        if !matched_env.is_empty() {
            parts.push(format!("env: {}", matched_env.join(", ")));
        }
        if custom_stdenv {
            parts.push("custom stdenv".to_owned());
        }
        return (CacheMissReason::CompilerOrEnvOverride, parts.join("; "));
    }

    if is_local_source_or_impure(meta) {
        return (
            CacheMissReason::LocalSource,
            "local flake/path source input or impure derivation".to_owned(),
        );
    }

    if is_custom_builder(meta) {
        let builder_name = meta
            .builder
            .rsplit('/')
            .next()
            .unwrap_or(meta.builder.as_str());
        return (
            CacheMissReason::CustomBuilder,
            format!("custom builder `{builder_name}`"),
        );
    }

    (
        CacheMissReason::UncachedLeaf,
        "not present in configured substituters".to_owned(),
    )
}

fn is_local_source_or_impure(meta: &DrvMeta) -> bool {
    if meta
        .env
        .get("__impure")
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        || meta
            .env
            .get("impureEnvVars")
            .is_some_and(|v| !v.trim().is_empty())
    {
        return true;
    }

    let has_local_src_env = meta.env.get("src").is_some_and(|src| {
        src.starts_with("/nix/store/")
            && meta
                .input_srcs
                .iter()
                .any(|p| p.as_str() == src || is_local_source_path(p.as_str()))
            && meta.input_drvs.is_empty()
    });
    if has_local_src_env {
        return true;
    }

    meta.input_srcs
        .iter()
        .any(|p| is_local_source_path(p.as_str()))
        && meta.input_drvs.is_empty()
}

fn is_local_source_path(path: &str) -> bool {
    let entry = path
        .strip_prefix("/nix/store/")
        .and_then(|rest| rest.split('/').next())
        .unwrap_or(path);
    let name = match entry.split_once('-') {
        Some((hash, rest)) if hash.len() == 32 => rest,
        _ => entry,
    };
    name == "source" || name.ends_with("-source") || name.contains("dirty")
}

fn is_custom_builder(meta: &DrvMeta) -> bool {
    if meta.builder.starts_with("builtin:") && !meta.builder.starts_with("builtin:fetch") {
        return true;
    }
    if meta.builder.is_empty() {
        return false;
    }
    let uses_default_sh = meta.builder.ends_with("/default-builder.sh")
        || ((meta.builder == "bash" || meta.builder.ends_with("/bash"))
            && (meta.builder_args.iter().any(|a| {
                a.ends_with("/default-builder.sh") || a.ends_with("-default-builder.sh")
            }) || meta.env.contains_key("stdenv")));
    !uses_default_sh
}

/// Safely probes configured substituters via read-only `nix path-info` when `--check-cache` is
/// explicitly requested. Never fails `nix-pacer plan` on offline/timeout/error conditions.
pub async fn probe_leaf_cache_status(
    nix_bin: &Path,
    summary: &mut CacheMissSummary,
    cancel: BuildCancel,
) {
    let mut probe = CacheProbeSummary {
        enabled: true,
        ..Default::default()
    };

    let probe_paths: Vec<String> = summary
        .root_causes
        .iter()
        .filter_map(|r| r.out_path.as_ref().map(|p| p.as_str().to_owned()))
        .take(MAX_PROBE_PATHS)
        .collect();
    probe.checked_paths = probe_paths.len();

    if probe_paths.is_empty() {
        probe.fallback_note = Some("no leaf derivation output paths available to probe".to_owned());
        summary.probe = Some(probe);
        return;
    }

    let substituters = match query_configured_substituters(nix_bin, cancel.clone()).await {
        Ok(list) => list,
        Err(note) => {
            probe.fallback_note = Some(note);
            summary.probe = Some(probe);
            return;
        }
    };
    probe.substituters = substituters;

    if probe.substituters.is_empty() {
        probe.fallback_note = Some("no binary substituters configured".to_owned());
        summary.probe = Some(probe);
        return;
    }

    let mut hit_paths: BTreeSet<String> = BTreeSet::new();
    let mut errors = Vec::new();
    for sub in probe.substituters.iter().take(MAX_PROBE_SUBSTITUTERS) {
        match query_substituter_path_info(nix_bin, sub, &probe_paths, cancel.clone()).await {
            Ok(found) => hit_paths.extend(found),
            Err(err) => errors.push(format!("{sub}: {err}")),
        }
    }

    for root in summary.root_causes.iter_mut().take(MAX_PROBE_PATHS) {
        if let Some(out) = &root.out_path {
            let hit = hit_paths.contains(out.as_str());
            root.substituter_hit = Some(hit);
            if hit {
                probe.hits_in_substituter += 1;
            } else if errors.is_empty() {
                probe.misses_confirmed += 1;
            }
        }
    }

    if !errors.is_empty() {
        probe.fallback_note = Some(format!("substituter probe fallback: {}", errors.join("; ")));
    }
    summary.probe = Some(probe);
}

async fn query_configured_substituters(
    nix_bin: &Path,
    cancel: BuildCancel,
) -> std::result::Result<Vec<String>, String> {
    let mut cmd = Command::new(nix_bin);
    apply_env_sanitized_nix_config(&mut cmd);
    cmd.args([
        "--extra-experimental-features",
        "nix-command",
        "config",
        "show",
        "--json",
    ]);

    let run_res = tokio::time::timeout(
        PROBE_TIMEOUT,
        run_piped_command(&mut cmd, cancel, DEFAULT_GRACE_PERIOD, |_| {
            std::future::ready(())
        }),
    )
    .await;

    let res = match run_res {
        Ok(Ok(r)) => r,
        Ok(Err(err)) => return Err(format!("nix config show failed: {err}")),
        Err(_) => return Err("nix config show timed out".to_owned()),
    };

    if res.termination != TerminationKind::Exited || res.exit_code != 0 {
        return Err(format!(
            "nix config show exited with code {}",
            res.exit_code
        ));
    }

    let val: serde_json::Value =
        serde_json::from_str(&res.stdout).map_err(|e| format!("invalid nix config JSON: {e}"))?;
    let Some(sub_val) = val.get("substituters").and_then(|s| s.get("value")) else {
        return Ok(Vec::new());
    };

    let subs = match sub_val {
        serde_json::Value::Array(arr) => arr
            .iter()
            .filter_map(|v| v.as_str().map(str::trim))
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
        serde_json::Value::String(s) => s
            .split_whitespace()
            .filter(|tok| !tok.is_empty())
            .map(str::to_owned)
            .collect(),
        _ => Vec::new(),
    };
    Ok(subs)
}

async fn query_substituter_path_info(
    nix_bin: &Path,
    substituter: &str,
    paths: &[String],
    cancel: BuildCancel,
) -> std::result::Result<BTreeSet<String>, String> {
    let mut cmd = Command::new(nix_bin);
    apply_env_sanitized_nix_config(&mut cmd);
    cmd.args([
        "--extra-experimental-features",
        "nix-command",
        "path-info",
        "--store",
        substituter,
        "--json",
    ]);
    cmd.args(paths);

    let run_res = tokio::time::timeout(
        PROBE_TIMEOUT,
        run_piped_command(&mut cmd, cancel, DEFAULT_GRACE_PERIOD, |_| {
            std::future::ready(())
        }),
    )
    .await;

    let res = match run_res {
        Ok(Ok(r)) => r,
        Ok(Err(err)) => return Err(format!("spawn failed: {err}")),
        Err(_) => return Err("timed out".to_owned()),
    };

    if res.termination != TerminationKind::Exited {
        return Err("cancelled".to_owned());
    }

    // `nix path-info` exits non-zero when one or more paths are absent; stdout may still contain
    // partial JSON, or stderr reports absence cleanly.
    if res.stdout.trim().is_empty() {
        if res.exit_code == 0 {
            return Ok(BTreeSet::new());
        }
        return Err(format!("exit {}", res.exit_code));
    }

    parse_path_info_hits(&res.stdout).map_err(|e| format!("JSON parse error: {e}"))
}

pub fn parse_path_info_hits(
    raw_json: &str,
) -> std::result::Result<BTreeSet<String>, serde_json::Error> {
    let val: serde_json::Value = serde_json::from_str(raw_json)?;
    let mut hits = BTreeSet::new();
    match val {
        serde_json::Value::Object(map) => {
            for (path, info) in map {
                if !info.is_null() {
                    hits.insert(path);
                }
            }
        }
        serde_json::Value::Array(arr) => {
            for item in arr {
                if let Some(path) = item.get("path").and_then(|p| p.as_str()) {
                    hits.insert(path.to_owned());
                }
            }
        }
        _ => {}
    }
    Ok(hits)
}

pub fn format_cache_miss_summary_human(summary: &CacheMissSummary) -> String {
    if summary.total_to_build == 0 {
        return String::new();
    }

    let mut out = String::new();
    let _ = writeln!(
        out,
        "Cache-miss  : {} root cause(s) -> {} transitive rebuild(s) ({} total to build)",
        summary.root_miss_count, summary.transitive_rebuild_count, summary.total_to_build
    );

    if !summary.reason_breakdown.is_empty() {
        let parts: Vec<String> = summary
            .reason_breakdown
            .iter()
            .map(|r| {
                format!(
                    "{}={} (+{} trans)",
                    r.reason, r.count, r.downstream_rebuilds
                )
            })
            .collect();
        let _ = writeln!(out, "  reasons   : {}", parts.join(", "));
    }

    if let Some(probe) = &summary.probe {
        let mut status = format!(
            "checked={} hits={} misses={}",
            probe.checked_paths, probe.hits_in_substituter, probe.misses_confirmed
        );
        if let Some(note) = &probe.fallback_note {
            let _ = write!(status, " ({note})");
        }
        let _ = writeln!(out, "  cache-chk : {status}");
    }

    if !summary.root_causes.is_empty() {
        let _ = writeln!(out, "  top roots :");
        for root in summary.root_causes.iter().take(HUMAN_MAX_ROOT_CAUSES) {
            let hit_badge = match root.substituter_hit {
                Some(true) => " [in-cache]",
                Some(false) => " [miss]",
                None => "",
            };
            let _ = writeln!(
                out,
                "    - {:<26}  +{:<4} trans  [{}] {}{}",
                truncate_chars(root.pkg_key.as_str(), 26),
                root.downstream_rebuild_count,
                root.reason,
                root.detail,
                hit_badge,
            );
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Accelerator;

    fn drv(id: &str) -> DrvPath {
        DrvPath::from(format!(
            "/nix/store/0123456789abcdef0123456789abcdef-{id}.drv"
        ))
    }

    fn base_meta(id: &str, deps: Vec<DrvPath>) -> DrvMeta {
        DrvMeta {
            drv_path: drv(id),
            name: format!("{id}-1.0"),
            pname: id.to_owned(),
            version: "1.0".to_owned(),
            system: "x86_64-linux".to_owned(),
            builder: "/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash/bin/bash".to_owned(),
            builder_args: vec![
                "-e".to_owned(),
                "/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh".to_owned(),
            ],
            outputs: BTreeMap::from([(
                "out".to_owned(),
                StorePath::from(format!(
                    "/nix/store/11111111111111111111111111111111-{id}-1.0"
                )),
            )]),
            input_drvs: deps
                .into_iter()
                .map(|d| (d, vec!["out".to_owned()]))
                .collect(),
            input_srcs: Vec::new(),
            env: BTreeMap::new(),
            is_fod: false,
            required_system_features: Vec::new(),
            accelerator: Accelerator::None,
            has_pgo_markers: false,
        }
    }

    #[test]
    fn attributes_leaf_root_causes_and_transitive_diamond_counts_without_double_counting() {
        let leaf_cflags = drv("glibc-tuned");
        let leaf_fod = drv("src-tarball");
        let leaf_local = drv("nixos-etc");
        let mid_a = drv("gcc");
        let mid_b = drv("binutils");
        let top = drv("firefox");

        let mut m_cflags = base_meta("glibc-tuned", vec![]);
        m_cflags
            .env
            .insert("NIX_CFLAGS_COMPILE".to_owned(), "-march=znver3".to_owned());

        let mut m_fod = base_meta("src-tarball", vec![]);
        m_fod.is_fod = true;

        let mut m_local = base_meta("nixos-etc", vec![]);
        m_local
            .env
            .insert("preferLocalBuild".to_owned(), "1".to_owned());
        m_local
            .env
            .insert("allowSubstitutes".to_owned(), "0".to_owned());

        // Diamond: glibc-tuned -> gcc, binutils -> firefox (plus leaf_fod -> gcc).
        let m_mid_a = base_meta("gcc", vec![leaf_cflags.clone(), leaf_fod.clone()]);
        let m_mid_b = base_meta("binutils", vec![leaf_cflags.clone()]);
        let m_top = base_meta(
            "firefox",
            vec![mid_a.clone(), mid_b.clone(), leaf_local.clone()],
        );

        let dry_run = DryRunPlan {
            to_build: vec![
                leaf_cflags.clone(),
                leaf_fod.clone(),
                leaf_local.clone(),
                mid_a,
                mid_b,
                top,
            ],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let metas = BTreeMap::from([
            (leaf_cflags.clone(), m_cflags),
            (leaf_fod.clone(), m_fod),
            (leaf_local.clone(), m_local),
            (drv("gcc"), m_mid_a),
            (drv("binutils"), m_mid_b),
            (drv("firefox"), m_top),
        ]);

        let summary = attribute_cache_misses(&dry_run, &metas);
        assert_eq!(summary.total_to_build, 6);
        assert_eq!(summary.root_miss_count, 3);
        assert_eq!(summary.transitive_rebuild_count, 3);

        let by_drv: BTreeMap<&DrvPath, &CacheMissRoot> = summary
            .root_causes
            .iter()
            .map(|r| (&r.drv_path, r))
            .collect();
        assert_eq!(
            by_drv[&leaf_cflags].reason,
            CacheMissReason::CompilerOrEnvOverride
        );
        // Diamond descendants: gcc, binutils, firefox = 3 (counted once, not 4!).
        assert_eq!(by_drv[&leaf_cflags].downstream_rebuild_count, 3);
        assert_eq!(by_drv[&leaf_fod].reason, CacheMissReason::FixedOutput);
        assert_eq!(by_drv[&leaf_fod].downstream_rebuild_count, 2);
        assert_eq!(
            by_drv[&leaf_local].reason,
            CacheMissReason::PreferLocalOrNoSubstitute
        );
        assert_eq!(by_drv[&leaf_local].downstream_rebuild_count, 1);

        let rendered = format_cache_miss_summary_human(&summary);
        assert!(rendered.contains("3 root cause(s) -> 3 transitive rebuild(s)"));
        assert!(rendered.contains("compiler/env-override"));
        assert!(rendered.contains("fixed-output"));
    }

    #[test]
    fn classifies_local_source_and_custom_builder_and_parses_path_info_formats() {
        let local_drv = drv("my-flake-app");
        let mut m_local = base_meta("my-flake-app", vec![]);
        m_local.input_srcs.push(StorePath::from(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-source",
        ));
        m_local.env.insert(
            "src".to_owned(),
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-source".to_owned(),
        );

        let custom_drv = drv("env-tree");
        let mut m_custom = base_meta("env-tree", vec![]);
        m_custom.builder = "builtin:buildenv".to_owned();

        let summary = attribute_cache_misses(
            &DryRunPlan {
                to_build: vec![local_drv.clone(), custom_drv.clone()],
                to_fetch: Vec::new(),
                required_outputs: BTreeMap::new(),
            },
            &BTreeMap::from([(local_drv.clone(), m_local), (custom_drv.clone(), m_custom)]),
        );

        let reasons: BTreeMap<&DrvPath, CacheMissReason> = summary
            .root_causes
            .iter()
            .map(|r| (&r.drv_path, r.reason))
            .collect();
        assert_eq!(reasons[&local_drv], CacheMissReason::LocalSource);
        assert_eq!(reasons[&custom_drv], CacheMissReason::CustomBuilder);

        let map_hits = parse_path_info_hits(
            r#"{"/nix/store/aaa-foo":{"narSize":123},"/nix/store/bbb-bar":null}"#,
        )
        .unwrap();
        assert!(map_hits.contains("/nix/store/aaa-foo"));
        assert!(!map_hits.contains("/nix/store/bbb-bar"));

        let arr_hits = parse_path_info_hits(r#"[{"path":"/nix/store/ccc-baz"}]"#).unwrap();
        assert!(arr_hits.contains("/nix/store/ccc-baz"));
    }

    #[tokio::test]
    async fn check_cache_probe_falls_back_gracefully_when_nix_binary_missing() {
        let leaf = drv("uncached");
        let mut summary = attribute_cache_misses(
            &DryRunPlan {
                to_build: vec![leaf.clone()],
                to_fetch: Vec::new(),
                required_outputs: BTreeMap::new(),
            },
            &BTreeMap::from([(leaf, base_meta("uncached", vec![]))]),
        );

        probe_leaf_cache_status(
            Path::new("/nonexistent/nix-binary-for-test"),
            &mut summary,
            BuildCancel::new(),
        )
        .await;

        let probe = summary.probe.as_ref().unwrap();
        assert!(probe.enabled);
        assert_eq!(probe.checked_paths, 1);
        assert!(probe.fallback_note.is_some());
    }
}
