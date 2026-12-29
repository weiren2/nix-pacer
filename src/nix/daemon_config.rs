use std::collections::HashSet;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde_json::Value;

use crate::types::{DaemonConfig, TrustStatus};

const DEFAULT_BUILD_USERS_GROUP: &str = "nixbld";
const DEFAULT_NIX_CONF_PATH: &str = "/etc/nix/nix.conf";
const DEFAULT_DAEMON_SOCKET_PATH: &str = "/nix/var/nix/daemon-socket/socket";
const MAX_NIX_CONF_INCLUDE_DEPTH: usize = 8;

/// Parses `nix store info --json` or `nix store ping --json` output polymorphically across
/// Nix 2.33–2.36+ (`"trusted": true | false | 1 | 0`). Returns `Ok(None)` when `"trusted"`
/// is absent or `null`.
pub fn parse_store_trust_json(
    raw_json: &str,
    user: &str,
) -> std::result::Result<Option<TrustStatus>, serde_json::Error> {
    let root: Value = serde_json::from_str(raw_json)?;
    let Some(trusted) = root.get("trusted") else {
        return Ok(None);
    };

    match trusted {
        Value::Null => Ok(None),
        Value::Bool(true) => Ok(Some(TrustStatus::Trusted)),
        Value::Bool(false) => Ok(Some(TrustStatus::Untrusted {
            user: user.to_owned(),
            detail: "nix store reported trusted=false for current user".to_owned(),
        })),
        Value::Number(n) if n.as_u64() == Some(1) => Ok(Some(TrustStatus::Trusted)),
        Value::Number(n) if n.as_u64() == Some(0) => Ok(Some(TrustStatus::Untrusted {
            user: user.to_owned(),
            detail: "nix store reported trusted=0 for current user".to_owned(),
        })),
        other => Ok(Some(TrustStatus::Unknown(format!(
            "unexpected 'trusted' value in nix store JSON: {other}"
        )))),
    }
}

/// Parses `nix config show --json` into `DaemonConfig` and resolves `static_build_users`
/// from `/etc/group` + `/etc/passwd` when `!auto_allocate_uids` and `build-users-group` is set.
pub fn parse_daemon_config_json(raw_json: &str) -> Result<DaemonConfig> {
    let mut cfg = parse_daemon_config_json_only(raw_json)?;
    if !cfg.auto_allocate_uids
        && let Some(ref group) = cfg.build_users_group
        && !group.is_empty()
    {
        cfg.static_build_users = count_unix_group_members(group);
    }
    Ok(cfg)
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum StoreConnectionMode {
    Daemon,
    Local,
    Auto,
}

fn classify_store_uri(uri: &str) -> StoreConnectionMode {
    let trimmed = uri.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("auto") {
        return StoreConnectionMode::Auto;
    }
    if trimmed.eq_ignore_ascii_case("daemon") || trimmed.starts_with("unix://") {
        return StoreConnectionMode::Daemon;
    }
    StoreConnectionMode::Local
}

fn resolve_store_connection_mode(
    store_setting: Option<&str>,
    nix_remote_env: Option<&str>,
) -> StoreConnectionMode {
    if let Some(store) = store_setting {
        let mode = classify_store_uri(store);
        if mode != StoreConnectionMode::Auto {
            return mode;
        }
    }
    if let Some(remote) = nix_remote_env {
        let mode = classify_store_uri(remote);
        if mode != StoreConnectionMode::Auto {
            return mode;
        }
    }
    StoreConnectionMode::Auto
}

/// Determines whether Nix is operating against a multi-user `nix-daemon` rather than a local
/// single-user store.
pub fn is_nix_daemon_active(
    store_setting: Option<&str>,
    nix_remote_env: Option<&str>,
    daemon_socket_exists: bool,
) -> bool {
    match resolve_store_connection_mode(store_setting, nix_remote_env) {
        StoreConnectionMode::Daemon => true,
        StoreConnectionMode::Local => false,
        StoreConnectionMode::Auto => daemon_socket_exists,
    }
}

/// Extracts the last `build-users-group` setting from raw `nix.conf` contents.
///
/// Returns `None` when omitted, `Some("")` when explicitly cleared (`build-users-group =`),
/// or `Some("<group>")` when set to a group name.
pub fn parse_nix_conf_build_users_group(contents: &str) -> Option<String> {
    let mut resolved = None;
    for line in logical_nix_conf_lines(contents) {
        if let Some((key, value)) = line.split_once('=')
            && key.trim() == "build-users-group"
        {
            resolved = Some(value.trim().to_owned());
        }
    }
    resolved
}

fn read_nix_conf_build_users_group(path: &Path) -> Option<String> {
    let mut visited = HashSet::new();
    let mut resolved = None;
    collect_nix_conf_build_users_group(path, 0, &mut visited, &mut resolved);
    resolved
}

fn collect_nix_conf_build_users_group(
    path: &Path,
    depth: usize,
    visited: &mut HashSet<PathBuf>,
    resolved: &mut Option<String>,
) {
    if depth > MAX_NIX_CONF_INCLUDE_DEPTH {
        return;
    }
    let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if !visited.insert(canonical) {
        return;
    }
    let Ok(contents) = std::fs::read_to_string(path) else {
        return;
    };

    for line in logical_nix_conf_lines(&contents) {
        if let Some(include_target) = parse_nix_conf_include_path(&line) {
            let include_path = if Path::new(include_target).is_absolute() {
                PathBuf::from(include_target)
            } else {
                path.parent()
                    .unwrap_or_else(|| Path::new("."))
                    .join(include_target)
            };
            collect_nix_conf_build_users_group(&include_path, depth + 1, visited, resolved);
            continue;
        }
        if let Some((key, value)) = line.split_once('=')
            && key.trim() == "build-users-group"
        {
            *resolved = Some(value.trim().to_owned());
        }
    }
}

fn parse_nix_conf_include_path(line: &str) -> Option<&str> {
    let rest = line
        .strip_prefix("include")
        .or_else(|| line.strip_prefix("!include"))?;
    if !rest.starts_with(char::is_whitespace) {
        return None;
    }
    let target = rest.trim();
    if target.is_empty() {
        None
    } else {
        Some(target)
    }
}

fn logical_nix_conf_lines(contents: &str) -> Vec<String> {
    let mut lines = Vec::new();
    let mut current = String::new();
    let mut continuing = false;

    for raw_line in contents.lines() {
        let without_comment = match raw_line.split_once('#') {
            Some((before, _)) => before,
            None => raw_line,
        };
        let trimmed_end = without_comment.trim_end();

        if !continuing && trimmed_end.trim().is_empty() {
            continue;
        }

        let has_continuation = trimmed_end.ends_with('\\');
        let piece = if has_continuation {
            trimmed_end.strip_suffix('\\').unwrap_or(trimmed_end).trim()
        } else {
            trimmed_end.trim()
        };

        if !piece.is_empty() {
            if !current.is_empty() {
                current.push(' ');
            }
            current.push_str(piece);
        }

        if has_continuation {
            continuing = true;
        } else {
            continuing = false;
            if !current.is_empty() {
                lines.push(std::mem::take(&mut current));
            }
        }
    }

    if !current.is_empty() {
        lines.push(current);
    }
    lines
}

/// Resolves static build users on multi-user `nix-daemon` hosts when unprivileged
/// `nix config show --json` reports an empty `build-users-group` (Nix defaults
/// `build-users-group` to `"nixbld"` only when running as root, and `""` otherwise).
pub fn resolve_multi_user_build_users_fallback(
    cfg: &mut DaemonConfig,
    daemon_active: bool,
    nix_conf_build_users_group: Option<&str>,
    etc_group: Option<&str>,
    etc_passwd: Option<&str>,
) {
    if cfg.auto_allocate_uids || !daemon_active {
        return;
    }

    let already_has_group = cfg
        .build_users_group
        .as_deref()
        .is_some_and(|group| !group.trim().is_empty());
    if already_has_group {
        return;
    }

    let candidate_group = match nix_conf_build_users_group {
        // Explicit `build-users-group =` in nix.conf intentionally disables build users.
        Some(explicit) if explicit.trim().is_empty() => return,
        Some(explicit) => explicit.trim(),
        // Omitted in nix.conf -> root nix-daemon uses its built-in default `"nixbld"`.
        None => DEFAULT_BUILD_USERS_GROUP,
    };

    cfg.build_users_group = Some(candidate_group.to_owned());

    if let Some(group_contents) = etc_group
        && let Some(count) =
            count_group_members_from_contents(candidate_group, group_contents, etc_passwd)
    {
        cfg.static_build_users = Some(count);
    }
}

pub(crate) fn parse_store_setting_from_json(raw_json: &str) -> Option<String> {
    let root: Value = serde_json::from_str(raw_json).ok()?;
    extract_setting(&root, "store")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_owned())
}

pub(crate) fn apply_host_multi_user_build_users_fallback(
    cfg: &mut DaemonConfig,
    store_setting: Option<&str>,
) {
    if cfg.auto_allocate_uids
        || cfg
            .build_users_group
            .as_deref()
            .is_some_and(|group| !group.trim().is_empty())
    {
        return;
    }

    let nix_remote = std::env::var("NIX_REMOTE").ok();
    let daemon_active = match resolve_store_connection_mode(store_setting, nix_remote.as_deref()) {
        StoreConnectionMode::Daemon => true,
        StoreConnectionMode::Local => false,
        StoreConnectionMode::Auto => default_daemon_socket_exists(),
    };
    if !daemon_active {
        return;
    }

    let nix_conf_group = read_nix_conf_build_users_group(&system_nix_conf_path());
    let (etc_group, etc_passwd) = read_unix_group_and_passwd();
    resolve_multi_user_build_users_fallback(
        cfg,
        daemon_active,
        nix_conf_group.as_deref(),
        etc_group.as_deref(),
        etc_passwd.as_deref(),
    );
}

fn system_nix_conf_path() -> PathBuf {
    if let Some(conf_dir) = std::env::var_os("NIX_CONF_DIR")
        && !conf_dir.is_empty()
    {
        return PathBuf::from(conf_dir).join("nix.conf");
    }
    PathBuf::from(DEFAULT_NIX_CONF_PATH)
}

#[cfg(unix)]
fn default_daemon_socket_path() -> PathBuf {
    if let Some(path) = std::env::var_os("NIX_DAEMON_SOCKET_PATH")
        && !path.is_empty()
    {
        return PathBuf::from(path);
    }
    if let Some(state_dir) = std::env::var_os("NIX_STATE_DIR")
        && !state_dir.is_empty()
    {
        return PathBuf::from(state_dir).join("daemon-socket/socket");
    }
    PathBuf::from(DEFAULT_DAEMON_SOCKET_PATH)
}

#[cfg(unix)]
fn default_daemon_socket_exists() -> bool {
    use std::os::unix::fs::FileTypeExt;
    std::fs::metadata(default_daemon_socket_path()).is_ok_and(|meta| meta.file_type().is_socket())
}

#[cfg(not(unix))]
fn default_daemon_socket_exists() -> bool {
    false
}

#[cfg(unix)]
fn read_unix_group_and_passwd() -> (Option<String>, Option<String>) {
    (
        std::fs::read_to_string("/etc/group").ok(),
        std::fs::read_to_string("/etc/passwd").ok(),
    )
}

#[cfg(not(unix))]
fn read_unix_group_and_passwd() -> (Option<String>, Option<String>) {
    (None, None)
}

fn parse_daemon_config_json_only(raw_json: &str) -> Result<DaemonConfig> {
    let root: Value =
        serde_json::from_str(raw_json).context("failed to parse `nix config show --json`")?;
    if !root.is_object() {
        bail!("expected JSON object from `nix config show --json`");
    }

    let use_cgroups = parse_bool_setting(extract_setting(&root, "use-cgroups"));
    let cgroups_experimental_enabled =
        parse_cgroups_experimental_enabled(extract_setting(&root, "experimental-features"));
    let auto_allocate_uids =
        parse_bool_setting(extract_setting(&root, "auto-allocate-uids")).unwrap_or(false);
    // Preserve explicit empty `""` (single-user Nix store) as `Some("")` instead of `None`.
    let build_users_group = extract_setting(&root, "build-users-group")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_owned());
    let cores = parse_u16_setting(extract_setting(&root, "cores")).unwrap_or(0);
    let max_jobs = parse_max_jobs_setting(extract_setting(&root, "max-jobs"));
    let has_remote_builders = has_non_empty_builders(extract_setting(&root, "builders"))
        || has_non_empty_builders(extract_setting(&root, "extra-builders"));

    Ok(DaemonConfig {
        use_cgroups,
        cgroups_experimental_enabled,
        auto_allocate_uids,
        build_users_group,
        static_build_users: None,
        cores,
        max_jobs,
        has_remote_builders,
    })
}

fn parse_cgroups_experimental_enabled(val: Option<&Value>) -> Option<bool> {
    match val? {
        Value::Array(items) => Some(items.iter().any(|item| {
            item.as_str()
                .is_some_and(|s| s.split_whitespace().any(|tok| tok == "cgroups"))
        })),
        Value::String(s) => Some(s.split_whitespace().any(|tok| tok == "cgroups")),
        _ => None,
    }
}

fn extract_setting<'a>(root: &'a Value, key: &str) -> Option<&'a Value> {
    let entry = root.get(key)?;
    if let Some(obj) = entry.as_object() {
        obj.get("value")
    } else {
        Some(entry)
    }
}

fn parse_bool_setting(val: Option<&Value>) -> Option<bool> {
    match val? {
        Value::Bool(b) => Some(*b),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        Value::Number(n) => match n.as_u64() {
            Some(1) => Some(true),
            Some(0) => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn parse_u16_setting(val: Option<&Value>) -> Option<u16> {
    match val? {
        Value::Number(n) => n.as_u64().map(|v| v.min(u64::from(u16::MAX)) as u16),
        Value::String(s) => s.trim().parse::<u16>().ok(),
        _ => None,
    }
}

fn parse_max_jobs_setting(val: Option<&Value>) -> Option<u16> {
    match val? {
        Value::Number(n) => n.as_u64().map(|v| v.min(u64::from(u16::MAX)) as u16),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("auto") {
                None
            } else {
                trimmed.parse::<u16>().ok()
            }
        }
        _ => None,
    }
}

fn has_non_empty_builders(val: Option<&Value>) -> bool {
    match val {
        Some(Value::String(s)) => !s.trim().is_empty(),
        Some(Value::Array(items)) => items
            .iter()
            .any(|item| item.as_str().is_some_and(|s| !s.trim().is_empty())),
        _ => false,
    }
}

/// Counts unique members of `group_name` across `/etc/group` supplementary lists and
/// `/etc/passwd` primary GIDs without shelling out or using `unsafe`.
pub fn count_group_members_from_contents(
    group_name: &str,
    etc_group: &str,
    etc_passwd: Option<&str>,
) -> Option<u16> {
    let target = group_name.trim();
    if target.is_empty() {
        return None;
    }

    let mut found_group = false;
    let mut target_gids: HashSet<u32> = HashSet::new();
    let mut members: HashSet<String> = HashSet::new();

    for line in etc_group.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut fields = trimmed.split(':');
        let (Some(name), Some(_pw), Some(gid_str), Some(member_list)) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if name != target {
            continue;
        }
        found_group = true;
        if let Ok(gid) = gid_str.trim().parse::<u32>() {
            target_gids.insert(gid);
        }
        for member in member_list.split(',') {
            let m = member.trim();
            if !m.is_empty() {
                members.insert(m.to_owned());
            }
        }
    }

    if !found_group {
        return None;
    }

    if let Some(passwd) = etc_passwd
        && !target_gids.is_empty()
    {
        for line in passwd.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let mut fields = trimmed.split(':');
            let (Some(user), Some(_pw), Some(_uid), Some(gid_str)) =
                (fields.next(), fields.next(), fields.next(), fields.next())
            else {
                continue;
            };
            if let Ok(gid) = gid_str.trim().parse::<u32>()
                && target_gids.contains(&gid)
            {
                let u = user.trim();
                if !u.is_empty() {
                    members.insert(u.to_owned());
                }
            }
        }
    }

    if members.is_empty() {
        None
    } else {
        Some(members.len().min(usize::from(u16::MAX)) as u16)
    }
}

#[cfg(unix)]
pub fn count_unix_group_members(group_name: &str) -> Option<u16> {
    let etc_group = std::fs::read_to_string("/etc/group").ok()?;
    let etc_passwd = std::fs::read_to_string("/etc/passwd").ok();
    count_group_members_from_contents(group_name, &etc_group, etc_passwd.as_deref())
}

#[cfg(not(unix))]
pub fn count_unix_group_members(_group_name: &str) -> Option<u16> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::HostCapabilities;

    #[test]
    fn parses_store_trust_json_polymorphically_for_bool_and_int() {
        assert_eq!(
            parse_store_trust_json(r#"{"trusted":1,"url":"daemon"}"#, "alice").unwrap(),
            Some(TrustStatus::Trusted)
        );
        assert_eq!(
            parse_store_trust_json(r#"{"trusted":true,"url":"daemon"}"#, "alice").unwrap(),
            Some(TrustStatus::Trusted)
        );
        assert!(matches!(
            parse_store_trust_json(r#"{"trusted":0}"#, "bob").unwrap(),
            Some(TrustStatus::Untrusted { ref user, .. }) if user == "bob"
        ));
        assert!(matches!(
            parse_store_trust_json(r#"{"trusted":false}"#, "bob").unwrap(),
            Some(TrustStatus::Untrusted { ref user, .. }) if user == "bob"
        ));
        assert_eq!(
            parse_store_trust_json(r#"{"trusted":null}"#, "bob").unwrap(),
            None
        );
        assert_eq!(
            parse_store_trust_json(r#"{"url":"local"}"#, "bob").unwrap(),
            None
        );
        assert!(matches!(
            parse_store_trust_json(r#"{"trusted":2}"#, "bob").unwrap(),
            Some(TrustStatus::Unknown(_))
        ));
        assert!(parse_store_trust_json("not json", "bob").is_err());
    }

    #[test]
    fn parses_daemon_config_json_including_auto_max_jobs_experimental_and_single_user_store() {
        let local_json = r#"{
            "use-cgroups": { "value": true },
            "experimental-features": { "value": ["nix-command", "flakes", "cgroups"] },
            "auto-allocate-uids": { "value": false },
            "build-users-group": { "value": "nixbld" },
            "cores": { "value": 0 },
            "max-jobs": { "value": "auto" },
            "builders": { "value": "   " },
            "extra-builders": { "value": "" }
        }"#;
        let local = parse_daemon_config_json_only(local_json).unwrap();
        assert_eq!(local.use_cgroups, Some(true));
        assert_eq!(local.cgroups_experimental_enabled, Some(true));
        assert_eq!(local.effective_use_cgroups(), Some(true));
        assert!(!local.auto_allocate_uids);
        assert_eq!(local.build_users_group.as_deref(), Some("nixbld"));
        assert_eq!(local.cores, 0);
        assert_eq!(local.max_jobs, None);
        assert!(!local.has_remote_builders);

        // `use-cgroups = true` without `"cgroups"` in `experimental-features` must report inert.
        let inert_cgroups_json = r#"{
            "use-cgroups": { "value": true },
            "experimental-features": { "value": "nix-command flakes" },
            "build-users-group": { "value": "" }
        }"#;
        let inert = parse_daemon_config_json(inert_cgroups_json).unwrap();
        assert_eq!(inert.use_cgroups, Some(true));
        assert_eq!(inert.cgroups_experimental_enabled, Some(false));
        assert_eq!(inert.effective_use_cgroups(), Some(false));
        assert_eq!(inert.build_users_group.as_deref(), Some(""));
        assert_eq!(inert.static_build_users, None);

        let remote_json = r#"{
            "use-cgroups": { "value": false },
            "auto-allocate-uids": { "value": true },
            "build-users-group": { "value": "nixbld" },
            "cores": { "value": 14 },
            "max-jobs": { "value": 0 },
            "builders": { "value": "" },
            "extra-builders": { "value": "ssh-ng://builder x86_64-linux" }
        }"#;
        let remote = parse_daemon_config_json(remote_json).unwrap();
        assert_eq!(remote.use_cgroups, Some(false));
        assert_eq!(remote.cgroups_experimental_enabled, None);
        assert_eq!(remote.effective_use_cgroups(), Some(false));
        assert!(remote.auto_allocate_uids);
        assert_eq!(remote.static_build_users, None);
        assert_eq!(remote.cores, 14);
        assert_eq!(remote.max_jobs, Some(0));
        assert!(remote.has_remote_builders);

        let minimal = parse_daemon_config_json("{}").unwrap();
        assert_eq!(minimal.use_cgroups, None);
        assert_eq!(minimal.cgroups_experimental_enabled, None);
        assert_eq!(minimal.effective_use_cgroups(), None);
        assert_eq!(minimal.build_users_group, None);
    }

    #[test]
    fn counts_unix_group_members_across_etc_group_and_etc_passwd_deduplicated() {
        let etc_group = "\
# system groups
root:x:0:
nixbld:x:30000:nixbld1,nixbld2,nixbld3
emptygrp:x:30001:
splitgrp:x:30002:u1,u2
splitgrp:x:30002:u2,u3
";
        let etc_passwd = "\
root:x:0:0:System administrator:/root:/bin/sh
nixbld1:x:30001:30000:Nix build user 1:/var/empty:/sbin/nologin
nixbld4:x:30004:30000:Nix build user 4:/var/empty:/sbin/nologin
nixbld5:x:30005:30000:Nix build user 5:/var/empty:/sbin/nologin
other:x:1000:100:User:/home/other:/bin/bash
";
        assert_eq!(
            count_group_members_from_contents("nixbld", etc_group, Some(etc_passwd)),
            Some(5)
        );
        assert_eq!(
            count_group_members_from_contents("nixbld", etc_group, None),
            Some(3)
        );
        assert_eq!(
            count_group_members_from_contents("splitgrp", etc_group, Some(etc_passwd)),
            Some(3)
        );
        assert_eq!(
            count_group_members_from_contents("emptygrp", etc_group, Some(etc_passwd)),
            None
        );
        assert_eq!(
            count_group_members_from_contents("missing", etc_group, Some(etc_passwd)),
            None
        );
    }

    #[test]
    fn parses_nix_conf_build_users_group_with_comments_continuations_and_overrides() {
        assert_eq!(
            parse_nix_conf_build_users_group("experimental-features = nix-command flakes\n"),
            None
        );
        assert_eq!(
            parse_nix_conf_build_users_group("# build-users-group = nixbld\ncores = 0\n"),
            None
        );
        assert_eq!(
            parse_nix_conf_build_users_group("build-users-group = nixbld # default\n"),
            Some("nixbld".to_owned())
        );
        assert_eq!(
            parse_nix_conf_build_users_group("build-users-group =   # explicitly empty\n"),
            Some(String::new())
        );
        assert_eq!(
            parse_nix_conf_build_users_group(
                "build-users-group = nixbld\nbuild-users-group = custombld\n"
            ),
            Some("custombld".to_owned())
        );
        assert_eq!(
            parse_nix_conf_build_users_group("build-users-group = nixbld\nbuild-users-group =\n"),
            Some(String::new())
        );
        assert_eq!(
            parse_nix_conf_build_users_group(
                "builders = \\\n  build-users-group = ignored\nbuild-users-group = \\\n  continued-grp\n"
            ),
            Some("continued-grp".to_owned())
        );
    }

    #[test]
    fn reads_nix_conf_includes_and_guards_against_cycles() {
        let dir = tempfile::TempDir::new().unwrap();
        let main_conf = dir.path().join("nix.conf");
        let custom_conf = dir.path().join("nix.custom.conf");
        let cycle_conf = dir.path().join("cycle.conf");

        std::fs::write(
            &main_conf,
            "build-users-group = nixbld\n!include nix.custom.conf\ninclude cycle.conf\n",
        )
        .unwrap();
        std::fs::write(&custom_conf, "build-users-group = custombld\n").unwrap();
        std::fs::write(&cycle_conf, "include nix.conf\n").unwrap();

        assert_eq!(
            read_nix_conf_build_users_group(&main_conf).as_deref(),
            Some("custombld")
        );
    }

    #[test]
    fn classifies_nix_daemon_active_state() {
        assert!(is_nix_daemon_active(Some("daemon"), None, false));
        assert!(is_nix_daemon_active(
            Some("unix:///nix/var/nix/daemon-socket/socket"),
            None,
            false
        ));
        assert!(!is_nix_daemon_active(Some("local"), None, true));
        assert!(!is_nix_daemon_active(
            Some("local?root=/tmp/store"),
            None,
            true
        ));
        assert!(!is_nix_daemon_active(Some("/tmp/store"), None, true));
        assert!(!is_nix_daemon_active(
            Some("ssh-ng://remote-host"),
            None,
            true
        ));
        assert!(is_nix_daemon_active(Some("auto"), Some("daemon"), false));
        assert!(!is_nix_daemon_active(Some("auto"), Some("local"), true));
        assert!(is_nix_daemon_active(Some("auto"), None, true));
        assert!(!is_nix_daemon_active(Some("auto"), None, false));
        assert!(is_nix_daemon_active(None, None, true));
        assert!(!is_nix_daemon_active(None, None, false));
    }

    #[test]
    fn multi_user_fallback_recovers_nixbld_and_preserves_single_user_and_explicit_empty() {
        let etc_group = "nixbld:x:30000:nixbld1,nixbld2\ncustombld:x:30001:cb1,cb2,cb3\n";
        let etc_passwd = "\
nixbld1:x:30001:30000:Nix build user 1:/var/empty:/sbin/nologin
nixbld3:x:30003:30000:Nix build user 3:/var/empty:/sbin/nologin
nixbld4:x:30004:30000:Nix build user 4:/var/empty:/sbin/nologin
";

        // 1. Multi-user daemon active, client reported empty build-users-group, nix.conf omitted
        //    the key (relying on root daemon's default `nixbld`).
        let mut cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut cfg,
            true,
            None,
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(cfg.build_users_group.as_deref(), Some("nixbld"));
        assert_eq!(cfg.static_build_users, Some(4));
        let caps = HostCapabilities::default().with_daemon(cfg);
        assert_eq!(caps.effective_uid_cap(), Some(4));

        // 2. Multi-user daemon active, nix.conf specifies a custom build-users-group.
        let mut custom_cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut custom_cfg,
            true,
            Some("custombld"),
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(custom_cfg.build_users_group.as_deref(), Some("custombld"));
        assert_eq!(custom_cfg.static_build_users, Some(3));

        // 3. Multi-user daemon active, but nix.conf explicitly sets `build-users-group =` (empty).
        let mut explicit_empty_cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut explicit_empty_cfg,
            true,
            Some(""),
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(explicit_empty_cfg.build_users_group.as_deref(), Some(""));
        assert_eq!(explicit_empty_cfg.static_build_users, None);
        assert_eq!(
            HostCapabilities::default()
                .with_daemon(explicit_empty_cfg)
                .effective_uid_cap(),
            None
        );

        // 4. Single-user store (`daemon_active = false`) must NOT fall back even if /etc/group has nixbld.
        let mut single_user_cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut single_user_cfg,
            false,
            None,
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(single_user_cfg.build_users_group.as_deref(), Some(""));
        assert_eq!(single_user_cfg.static_build_users, None);

        // 5. `auto-allocate-uids = true` must never populate a static UID cap.
        let mut auto_uid_cfg = DaemonConfig {
            auto_allocate_uids: true,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut auto_uid_cfg,
            true,
            None,
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(auto_uid_cfg.build_users_group.as_deref(), Some(""));
        assert_eq!(auto_uid_cfg.static_build_users, None);

        // 6. Missing `build-users-group` (`None`) on active daemon also falls back to `nixbld`.
        let mut missing_key_cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: None,
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut missing_key_cfg,
            true,
            None,
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(missing_key_cfg.build_users_group.as_deref(), Some("nixbld"));
        assert_eq!(missing_key_cfg.static_build_users, Some(4));

        // 7. Active daemon with NSS/SSSD users not present in `/etc/group` still records
        //    `build_users_group = Some("nixbld")` with `static_build_users = None` so `doctor`
        //    warns instead of falsely reporting a single-user store.
        let mut nss_cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut nss_cfg,
            true,
            None,
            Some("root:x:0:\n"),
            None,
        );
        assert_eq!(nss_cfg.build_users_group.as_deref(), Some("nixbld"));
        assert_eq!(nss_cfg.static_build_users, None);
    }
}
