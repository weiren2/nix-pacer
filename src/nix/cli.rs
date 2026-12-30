use tokio::process::Command;

use crate::types::NixPassthroughArgs;

/// `NIX_CONFIG` setting keys (including legacy Nix aliases) owned by `nix-pacer` and stripped
/// from managed child environments while preserving all user settings.
pub const MANAGED_NIX_CONFIG_KEYS: &[&str] = &[
    "max-jobs",
    "build-max-jobs",
    "cores",
    "build-cores",
    "builders",
    "extra-builders",
    "keep-going",
    "build-keep-going",
    "max-silent-time",
    "build-max-silent-time",
    "timeout",
    "build-timeout",
    "log-format",
    "use-cgroups",
];

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NixError {
    #[error("nix passthrough flag `{flag}` is managed by nix-pacer: {hint}")]
    ManagedFlagRejected { flag: String, hint: &'static str },
    #[error("nix passthrough `--option {key}` is managed by nix-pacer: {hint}")]
    ManagedOptionRejected { key: String, hint: &'static str },
    #[error("nix passthrough flag `{flag}` requires {expected} argument(s), got {actual}")]
    MissingFlagValue {
        flag: String,
        expected: usize,
        actual: usize,
    },
    #[error("unexpected positional argument `{arg}` after `--`; pass flake refs before `--`")]
    UnexpectedPositional { arg: String },
}

pub fn is_managed_nix_config_key(key: &str) -> bool {
    let trimmed = key.trim();
    MANAGED_NIX_CONFIG_KEYS
        .iter()
        .any(|managed| trimmed.eq_ignore_ascii_case(managed))
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum ContinuationState {
    None,
    Dropping,
    Keeping,
}

fn ends_with_line_continuation(line: &str) -> bool {
    line.trim_end().ends_with('\\')
}

/// Surgically removes nix-pacer-managed keys from a `NIX_CONFIG` value while keeping user settings
/// such as `experimental-features`, `extra-substituters`, `access-tokens`, and public keys.
/// Multiline `\` continuations are stripped or preserved atomically so continuation boundaries
/// are never broken. Returns `None` when no settings remain so callers can `env_remove("NIX_CONFIG")`.
pub fn sanitize_nix_config(raw: &str) -> Option<String> {
    let mut kept: Vec<&str> = Vec::new();
    let mut state = ContinuationState::None;

    for line in raw.lines() {
        let continues = ends_with_line_continuation(line);
        match state {
            ContinuationState::Dropping => {
                if !continues {
                    state = ContinuationState::None;
                }
            }
            ContinuationState::Keeping => {
                kept.push(line);
                if !continues {
                    state = ContinuationState::None;
                }
            }
            ContinuationState::None => {
                let trimmed = line.trim();
                if trimmed.is_empty() || trimmed.starts_with('#') {
                    continue;
                }
                if let Some((key, _val)) = trimmed.split_once('=')
                    && is_managed_nix_config_key(key)
                {
                    if continues {
                        state = ContinuationState::Dropping;
                    }
                    continue;
                }
                kept.push(if continues { line } else { trimmed });
                if continues {
                    state = ContinuationState::Keeping;
                }
            }
        }
    }

    if kept.is_empty() {
        None
    } else {
        Some(kept.join("\n"))
    }
}

pub fn apply_sanitized_nix_config(cmd: &mut Command, raw_nix_config: Option<&str>) {
    match raw_nix_config.and_then(sanitize_nix_config) {
        Some(sanitized) => {
            cmd.env("NIX_CONFIG", sanitized);
        }
        None => {
            cmd.env_remove("NIX_CONFIG");
        }
    }
}

pub fn apply_env_sanitized_nix_config(cmd: &mut Command) {
    let env_val = std::env::var_os("NIX_CONFIG").map(|v| v.to_string_lossy().into_owned());
    apply_sanitized_nix_config(cmd, env_val.as_deref());
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum ArgRoute {
    EvalOnly,
    Shared,
    BuildOnly,
}

/// Parses and validates raw trailing Nix arguments passed after `--`, rejecting flags/options
/// managed by `nix-pacer` (or suppressing build logs) and routing eval-only, shared, and build-only
/// flags cleanly.
pub fn parse_nix_passthrough_args(raw: &[String]) -> Result<NixPassthroughArgs, NixError> {
    let mut out = NixPassthroughArgs::default();
    let mut i = 0usize;

    while i < raw.len() {
        let arg = &raw[i];
        if arg == "--" || arg == "-" || !arg.starts_with('-') {
            return Err(NixError::UnexpectedPositional { arg: arg.clone() });
        }

        if let Some(rest) = arg.strip_prefix("--") {
            let (flag_name, inline_val) = match rest.split_once('=') {
                Some((name, val)) => (format!("--{name}"), Some(val)),
                None => (arg.clone(), None),
            };

            if let Some(hint) = rejected_long_flag_hint(&flag_name) {
                return Err(NixError::ManagedFlagRejected {
                    flag: flag_name,
                    hint,
                });
            }

            if flag_name == "--option" {
                let (key, val, step) = match inline_val {
                    Some(inline_key) => {
                        let Some(val) = raw.get(i + 1) else {
                            return Err(NixError::MissingFlagValue {
                                flag: arg.clone(),
                                expected: 1,
                                actual: 0,
                            });
                        };
                        (inline_key, val.as_str(), 2usize)
                    }
                    None => {
                        let avail = raw.len().saturating_sub(i + 1);
                        if avail < 2 {
                            return Err(NixError::MissingFlagValue {
                                flag: flag_name,
                                expected: 2,
                                actual: avail,
                            });
                        }
                        (raw[i + 1].as_str(), raw[i + 2].as_str(), 3usize)
                    }
                };

                if is_managed_nix_config_key(key) {
                    return Err(NixError::ManagedOptionRejected {
                        key: key.to_owned(),
                        hint: managed_option_hint(key),
                    });
                }

                push_routed(
                    &mut out,
                    ArgRoute::Shared,
                    &["--option".to_owned(), key.to_owned(), val.to_owned()],
                );
                i += step;
                continue;
            }

            if let Some((route, arity)) = classify_known_flag(&flag_name) {
                let extra_needed = if inline_val.is_some() {
                    arity.saturating_sub(1)
                } else {
                    arity
                };
                let avail = raw.len().saturating_sub(i + 1);
                if avail < extra_needed {
                    return Err(NixError::MissingFlagValue {
                        flag: arg.clone(),
                        expected: extra_needed,
                        actual: avail,
                    });
                }
                push_routed(&mut out, route, &raw[i..=i + extra_needed]);
                i += 1 + extra_needed;
                continue;
            }

            // Unknown `--flag`: forward to `build_args`, pairing one following non-flag value if present.
            if inline_val.is_none()
                && raw
                    .get(i + 1)
                    .is_some_and(|next| !next.starts_with('-') && next != "-")
            {
                push_routed(&mut out, ArgRoute::BuildOnly, &raw[i..=i + 1]);
                i += 2;
            } else {
                push_routed(&mut out, ArgRoute::BuildOnly, std::slice::from_ref(arg));
                i += 1;
            }
            continue;
        }

        // Short flag (`-x`, `-xVAL`, or bundled short flags like `-vk`).
        let short_body = &arg[1..];
        if short_body.starts_with('I') {
            if short_body.len() > 1 {
                push_routed(&mut out, ArgRoute::EvalOnly, std::slice::from_ref(arg));
                i += 1;
            } else {
                let Some(_) = raw.get(i + 1) else {
                    return Err(NixError::MissingFlagValue {
                        flag: arg.clone(),
                        expected: 1,
                        actual: 0,
                    });
                };
                push_routed(&mut out, ArgRoute::EvalOnly, &raw[i..=i + 1]);
                i += 2;
            }
            continue;
        }

        if let Some((rejected, hint)) = rejected_short_flag(short_body) {
            return Err(NixError::ManagedFlagRejected {
                flag: rejected.to_owned(),
                hint,
            });
        }

        if let Some((route, arity)) = classify_known_flag(arg) {
            let avail = raw.len().saturating_sub(i + 1);
            if avail < arity {
                return Err(NixError::MissingFlagValue {
                    flag: arg.clone(),
                    expected: arity,
                    actual: avail,
                });
            }
            push_routed(&mut out, route, &raw[i..=i + arity]);
            i += 1 + arity;
            continue;
        }

        // Unknown short flag or safe verbosity bundle (e.g. `-vv`).
        if short_body.chars().all(|c| c == 'v') {
            push_routed(&mut out, ArgRoute::Shared, std::slice::from_ref(arg));
        } else {
            push_routed(&mut out, ArgRoute::BuildOnly, std::slice::from_ref(arg));
        }
        i += 1;
    }

    Ok(out)
}

/// Drops build-execution-only flags that fail or conflict on substitute-only `--max-jobs 0` fetches.
pub(crate) fn filter_build_args_for_prefetch(build_args: &[String]) -> Vec<String> {
    filter_build_args(build_args, |flag, option_key| {
        if matches!(
            flag,
            "--check"
                | "--rebuild"
                | "--fallback"
                | "--no-fallback"
                | "--build-fallback"
                | "--no-build-fallback"
                | "--keep-failed"
                | "-K"
        ) {
            return false;
        }
        if let Some(key) = option_key
            && (key.eq_ignore_ascii_case("fallback") || key.eq_ignore_ascii_case("build-fallback"))
        {
            return false;
        }
        true
    })
}

/// Drops rebuild/repair/substitution toggles when pinning an already-realized output path.
pub(crate) fn filter_build_args_for_resolve(build_args: &[String]) -> Vec<String> {
    filter_build_args(build_args, |flag, option_key| {
        if matches!(
            flag,
            "--check"
                | "--rebuild"
                | "--repair"
                | "--fallback"
                | "--no-fallback"
                | "--build-fallback"
                | "--no-build-fallback"
                | "--keep-failed"
                | "-K"
                | "--substitute"
                | "--no-substitute"
                | "--use-substitutes"
        ) {
            return false;
        }
        if let Some(key) = option_key
            && (key.eq_ignore_ascii_case("fallback") || key.eq_ignore_ascii_case("build-fallback"))
        {
            return false;
        }
        true
    })
}

fn filter_build_args(
    build_args: &[String],
    mut keep_flag: impl FnMut(&str, Option<&str>) -> bool,
) -> Vec<String> {
    let mut filtered = Vec::with_capacity(build_args.len());
    let mut i = 0usize;

    while i < build_args.len() {
        let tok = &build_args[i];
        let (flag_name, inline_val) = match tok.strip_prefix("--") {
            Some(rest) => match rest.split_once('=') {
                Some((name, val)) => (format!("--{name}"), Some(val)),
                None => (tok.clone(), None),
            },
            None => (tok.clone(), None),
        };

        let arity = if flag_name == "--option" {
            2
        } else {
            classify_known_flag(&flag_name).map_or(0, |(_, a)| a)
        };
        let extra = if inline_val.is_some() {
            arity.saturating_sub(1)
        } else {
            arity
        };
        let end = (i + 1 + extra).min(build_args.len());

        let option_key = if flag_name == "--option" {
            inline_val.or_else(|| build_args.get(i + 1).map(String::as_str))
        } else {
            None
        };

        if keep_flag(&flag_name, option_key) {
            filtered.extend_from_slice(&build_args[i..end]);
        }
        i = end;
    }

    filtered
}

fn push_routed(out: &mut NixPassthroughArgs, route: ArgRoute, tokens: &[String]) {
    match route {
        ArgRoute::EvalOnly => out.eval_args.extend_from_slice(tokens),
        ArgRoute::BuildOnly => out.build_args.extend_from_slice(tokens),
        ArgRoute::Shared => {
            out.eval_args.extend_from_slice(tokens);
            out.build_args.extend_from_slice(tokens);
        }
    }
}

fn rejected_long_flag_hint(flag: &str) -> Option<&'static str> {
    match flag {
        "--max-jobs" | "--build-max-jobs" => {
            Some("use nix-pacer's `--max-jobs` or `budgets.maxConcurrentJobs` instead")
        }
        "--cores" | "--build-cores" => {
            Some("use nix-pacer's `--cores`, `--solo-cores`, or `budgets.cores` instead")
        }
        "--builders" | "--extra-builders" => {
            Some("nix-pacer isolates local worker builds and clears remote builders")
        }
        "--keep-going" | "--no-keep-going" | "--build-keep-going" | "--no-build-keep-going" => {
            Some("nix-pacer manages DAG continuation and permanent failure pruning directly")
        }
        "--log-format" | "--quiet" | "--no-build-output" | "--no-print-build-logs" => Some(
            "nix-pacer requires verbose `--log-format internal-json -v -L` streams for phase and log parsing",
        ),
        "--out-link" | "--no-link" => {
            Some("nix-pacer manages output GC root symlinks automatically")
        }
        "--dry-run" => Some("use `nix-pacer plan` for dry-run inspection instead"),
        "--use-cgroups" | "--no-use-cgroups" => {
            Some("cgroup attribution settings are discovered from nix-daemon config")
        }
        "--timeout" | "--build-timeout" | "--max-silent-time" | "--build-max-silent-time" => {
            Some("build timeout settings are managed by nix-pacer's worker supervision")
        }
        _ => None,
    }
}

fn rejected_short_flag(short_body: &str) -> Option<(&'static str, &'static str)> {
    let prefix = short_body
        .split_once('=')
        .map_or(short_body, |(lhs, _)| lhs);
    if prefix.starts_with('j') {
        return Some((
            "-j",
            "use nix-pacer's `--max-jobs` or `budgets.maxConcurrentJobs` instead",
        ));
    }
    if prefix.starts_with('o') {
        return Some((
            "-o",
            "nix-pacer manages output GC root symlinks automatically",
        ));
    }
    for ch in prefix.chars() {
        match ch {
            'j' => {
                return Some((
                    "-j",
                    "use nix-pacer's `--max-jobs` or `budgets.maxConcurrentJobs` instead",
                ));
            }
            'k' => {
                return Some((
                    "-k",
                    "nix-pacer manages DAG continuation and permanent failure pruning directly",
                ));
            }
            'o' => {
                return Some((
                    "-o",
                    "nix-pacer manages output GC root symlinks automatically",
                ));
            }
            'Q' => {
                return Some((
                    "-Q",
                    "nix-pacer requires build log output for phase and failure classification",
                ));
            }
            _ => {}
        }
    }
    None
}

fn managed_option_hint(key: &str) -> &'static str {
    let lower = key.trim().to_ascii_lowercase();
    match lower.as_str() {
        "max-jobs" | "build-max-jobs" => {
            "use nix-pacer's `--max-jobs` or `budgets.maxConcurrentJobs` instead"
        }
        "cores" | "build-cores" => {
            "use nix-pacer's `--cores`, `--solo-cores`, or `budgets.cores` instead"
        }
        "builders" | "extra-builders" => {
            "nix-pacer isolates local worker builds and clears remote builders"
        }
        "keep-going" | "build-keep-going" => {
            "nix-pacer manages DAG continuation and permanent failure pruning directly"
        }
        "log-format" => {
            "nix-pacer requires `--log-format internal-json` for phase and log streaming"
        }
        "max-silent-time" | "build-max-silent-time" | "timeout" | "build-timeout" => {
            "build timeout settings are managed by nix-pacer's worker supervision"
        }
        "use-cgroups" => "cgroup attribution settings are discovered from nix-daemon config",
        _ => "this setting is managed by nix-pacer",
    }
}

fn classify_known_flag(flag: &str) -> Option<(ArgRoute, usize)> {
    match flag {
        // Eval-only flags (0 args)
        "--impure"
        | "--recreate-lock-file"
        | "--no-write-lock-file"
        | "--no-update-lock-file"
        | "--commit-lock-file"
        | "--no-eval-cache"
        | "--eval-cache"
        | "--pure-eval"
        | "--no-pure-eval"
        | "--restrict-eval"
        | "--no-restrict-eval"
        | "--allow-import-from-derivation"
        | "--no-allow-import-from-derivation"
        | "--debugger"
        | "--ignore-try" => Some((ArgRoute::EvalOnly, 0)),

        // Eval-only flags (1 arg)
        "--update-input"
        | "--reference-lock-file"
        | "--output-lock-file"
        | "--inputs-from"
        | "--eval-store"
        | "--tarball-ttl"
        | "--arg-from-stdin"
        | "--include"
        | "-I" => Some((ArgRoute::EvalOnly, 1)),

        // Eval-only flags (2 args)
        "--arg" | "--argstr" | "--arg-from-file" | "--override-input" | "--override-flake" => {
            Some((ArgRoute::EvalOnly, 2))
        }

        // Shared flags (0 args)
        "--show-trace"
        | "--accept-flake-config"
        | "--no-accept-flake-config"
        | "--refresh"
        | "--offline"
        | "--no-net"
        | "--use-registries"
        | "--no-use-registries"
        | "--warn-dirty"
        | "--no-warn-dirty"
        | "--allow-dirty"
        | "--no-allow-dirty"
        | "--verbose"
        | "-v"
        | "--debug" => Some((ArgRoute::Shared, 0)),

        // Shared flags (1 arg)
        "--store"
        | "--experimental-features"
        | "--extra-experimental-features"
        | "--substituters"
        | "--extra-substituters"
        | "--trusted-public-keys"
        | "--extra-trusted-public-keys"
        | "--netrc-file"
        | "--access-tokens"
        | "--extra-access-tokens"
        | "--flake-registry"
        | "--connect-timeout"
        | "--stalled-download-timeout"
        | "--download-attempts" => Some((ArgRoute::Shared, 1)),

        // Build-only flags (0 args)
        "--fallback"
        | "--no-fallback"
        | "--build-fallback"
        | "--no-build-fallback"
        | "--check"
        | "--repair"
        | "--rebuild"
        | "--substitute"
        | "--no-substitute"
        | "--use-substitutes"
        | "--builders-use-substitutes"
        | "--no-builders-use-substitutes"
        | "--keep-failed"
        | "-K"
        | "--sandbox"
        | "--no-sandbox"
        | "--relaxed-sandbox"
        | "-L"
        | "--print-build-logs" => Some((ArgRoute::BuildOnly, 0)),

        // Build-only flags (1 arg)
        "--sandbox-paths" | "--extra-sandbox-paths" | "--system" | "--repeat" => {
            Some((ArgRoute::BuildOnly, 1))
        }

        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|v| (*v).to_owned()).collect()
    }

    #[test]
    fn sanitize_nix_config_strips_only_managed_keys_and_preserves_user_keys() {
        let raw = "\
# comment line
experimental-features = nix-command flakes
max-jobs = 8
cores = 16
build-cores = 14
build-max-jobs = 2
builders = ssh://builder x86_64-linux
extra-builders = ssh://extra x86_64-linux
keep-going = true
max-silent-time = 3600
timeout = 7200
log-format = bar-with-logs
fallback = true
use-cgroups = false
extra-substituters = https://nix-community.cachix.org
access-tokens = github.com=ghp_secret
extra-trusted-public-keys = nix-community.cachix.org-1:mB9FSh9qf2dCimDSUo8Zy7bkq5CX+/rkCWyvRCYg3Fs=
";
        let cleaned = sanitize_nix_config(raw).expect("user keys must survive");
        assert_eq!(
            cleaned,
            "\
experimental-features = nix-command flakes
fallback = true
extra-substituters = https://nix-community.cachix.org
access-tokens = github.com=ghp_secret
extra-trusted-public-keys = nix-community.cachix.org-1:mB9FSh9qf2dCimDSUo8Zy7bkq5CX+/rkCWyvRCYg3Fs="
        );

        let managed_only = "\
# only managed keys
max-jobs = 4
cores = 8
builders =
extra-builders = ssh://foo
timeout = 600
";
        assert_eq!(sanitize_nix_config(managed_only), None);
        assert_eq!(sanitize_nix_config("   \n# empty\n"), None);
    }

    #[test]
    fn sanitize_nix_config_handles_multiline_continuations_atomically() {
        let raw = "\
builders = \\
  ssh-ng://builder1 x86_64-linux - 8 1 ; \\
  ssh-ng://builder2 aarch64-linux - 4 1
extra-substituters = \\
  https://cache1.example.org \\
  https://cache2.example.org
extra-builders = \\
  ssh-ng://extra x86_64-linux
access-tokens = github.com=secret
";
        let cleaned = sanitize_nix_config(raw).expect("kept multiline and user settings survive");
        assert_eq!(
            cleaned,
            "\
extra-substituters = \\
  https://cache1.example.org \\
  https://cache2.example.org
access-tokens = github.com=secret"
        );

        // Blank line terminating a kept continuation must stay in place so the next key is not
        // merged onto the continuation line.
        let kept_blank_terminator = "\
extra-substituters = \\
  https://cache1.example.org \\

access-tokens = github.com=secret
";
        assert_eq!(
            sanitize_nix_config(kept_blank_terminator).as_deref(),
            Some(
                "\
extra-substituters = \\
  https://cache1.example.org \\

access-tokens = github.com=secret"
            )
        );

        let managed_multiline_only = "\
builders = \\
  ssh-ng://builder1 x86_64-linux ; \\
  ssh-ng://builder2 aarch64-linux
";
        assert_eq!(sanitize_nix_config(managed_multiline_only), None);
    }

    #[test]
    fn routes_eval_only_shared_and_build_only_passthrough_args() {
        let parsed = parse_nix_passthrough_args(&s(&[
            "--impure",
            "--arg",
            "withCuda",
            "true",
            "--argstr",
            "host",
            "workstation",
            "--override-input",
            "nixpkgs",
            "/tmp/nixpkgs",
            "--override-flake",
            "nixpkgs",
            "github:NixOS/nixpkgs/nixos-unstable",
            "--update-input",
            "home-manager",
            "--recreate-lock-file",
            "--no-write-lock-file",
            "--no-update-lock-file",
            "--commit-lock-file",
            "--reference-lock-file",
            "/tmp/flake.lock",
            "--inputs-from",
            ".",
            "--eval-store=local",
            "--no-eval-cache",
            "--tarball-ttl",
            "0",
            "--show-trace",
            "--accept-flake-config",
            "--refresh",
            "--offline",
            "--no-net",
            "--option",
            "extra-substituters",
            "https://cache.example.org",
            "--option",
            "fallback",
            "true",
            "--fallback",
            "--build-fallback",
            "--check",
            "--repair",
            "--rebuild",
        ]))
        .unwrap();

        assert_eq!(
            parsed.eval_args,
            s(&[
                "--impure",
                "--arg",
                "withCuda",
                "true",
                "--argstr",
                "host",
                "workstation",
                "--override-input",
                "nixpkgs",
                "/tmp/nixpkgs",
                "--override-flake",
                "nixpkgs",
                "github:NixOS/nixpkgs/nixos-unstable",
                "--update-input",
                "home-manager",
                "--recreate-lock-file",
                "--no-write-lock-file",
                "--no-update-lock-file",
                "--commit-lock-file",
                "--reference-lock-file",
                "/tmp/flake.lock",
                "--inputs-from",
                ".",
                "--eval-store=local",
                "--no-eval-cache",
                "--tarball-ttl",
                "0",
                "--show-trace",
                "--accept-flake-config",
                "--refresh",
                "--offline",
                "--no-net",
                "--option",
                "extra-substituters",
                "https://cache.example.org",
                "--option",
                "fallback",
                "true",
            ])
        );

        assert_eq!(
            parsed.build_args,
            s(&[
                "--show-trace",
                "--accept-flake-config",
                "--refresh",
                "--offline",
                "--no-net",
                "--option",
                "extra-substituters",
                "https://cache.example.org",
                "--option",
                "fallback",
                "true",
                "--fallback",
                "--build-fallback",
                "--check",
                "--repair",
                "--rebuild",
            ])
        );
    }

    #[test]
    fn rejects_all_managed_and_log_suppressing_flags_and_options() {
        let managed_flag_cases: &[&[&str]] = &[
            &["-j", "4"],
            &["-j4"],
            &["-j=4"],
            &["--max-jobs", "4"],
            &["--max-jobs=4"],
            &["--build-max-jobs", "4"],
            &["--cores", "8"],
            &["--cores=8"],
            &["--build-cores=8"],
            &["--builders", "ssh://b"],
            &["--builders="],
            &["--extra-builders", "ssh://b"],
            &["--extra-builders=ssh://b"],
            &["-k"],
            &["-vk"],
            &["--keep-going"],
            &["--no-keep-going"],
            &["--build-keep-going"],
            &["--no-build-keep-going"],
            &["--log-format", "raw"],
            &["--log-format=bar"],
            &["-o", "result"],
            &["-oresult"],
            &["--out-link", "result"],
            &["--out-link=result"],
            &["--no-link"],
            &["--dry-run"],
            &["--use-cgroups"],
            &["--no-use-cgroups"],
            &["--use-cgroups=false"],
            &["--timeout", "600"],
            &["--timeout=600"],
            &["--build-timeout", "600"],
            &["--build-timeout=600"],
            &["--max-silent-time", "300"],
            &["--max-silent-time=300"],
            &["--build-max-silent-time", "300"],
            &["--build-max-silent-time=300"],
            &["--quiet"],
            &["-Q"],
            &["-vQ"],
            &["--no-build-output"],
            &["--no-print-build-logs"],
        ];
        for case in managed_flag_cases {
            let err = parse_nix_passthrough_args(&s(case)).unwrap_err();
            assert!(
                matches!(err, NixError::ManagedFlagRejected { .. }),
                "expected ManagedFlagRejected for {case:?}, got {err:?}"
            );
        }

        for key in MANAGED_NIX_CONFIG_KEYS {
            let sep = parse_nix_passthrough_args(&s(&["--option", key, "1"])).unwrap_err();
            assert!(
                matches!(sep, NixError::ManagedOptionRejected { .. }),
                "expected ManagedOptionRejected for `--option {key} 1`, got {sep:?}"
            );

            let eq_flag = format!("--option={key}");
            let eq = parse_nix_passthrough_args(&s(&[&eq_flag, "1"])).unwrap_err();
            assert!(
                matches!(eq, NixError::ManagedOptionRejected { .. }),
                "expected ManagedOptionRejected for `{eq_flag} 1`, got {eq:?}"
            );
        }
    }

    #[test]
    fn rejects_missing_flag_values_and_unexpected_positionals() {
        assert!(matches!(
            parse_nix_passthrough_args(&s(&["--override-input", "nixpkgs"])),
            Err(NixError::MissingFlagValue {
                expected: 2,
                actual: 1,
                ..
            })
        ));
        assert!(matches!(
            parse_nix_passthrough_args(&s(&["--option", "substituters"])),
            Err(NixError::MissingFlagValue {
                expected: 2,
                actual: 1,
                ..
            })
        ));
        assert!(matches!(
            parse_nix_passthrough_args(&s(&["--tarball-ttl"])),
            Err(NixError::MissingFlagValue {
                expected: 1,
                actual: 0,
                ..
            })
        ));
        assert!(matches!(
            parse_nix_passthrough_args(&s(&["--impure", ".#other"])),
            Err(NixError::UnexpectedPositional { .. })
        ));
        assert!(matches!(
            parse_nix_passthrough_args(&s(&["--"])),
            Err(NixError::UnexpectedPositional { .. })
        ));
    }

    #[test]
    fn filters_prefetch_and_resolve_args_without_corrupting_option_values() {
        let args = s(&[
            "--show-trace",
            "--offline",
            "--option",
            "extra-substituters",
            "--check",
            "--option",
            "fallback",
            "true",
            "--option",
            "build-fallback",
            "true",
            "--check",
            "--rebuild",
            "--fallback",
            "--build-fallback",
            "--no-build-fallback",
            "--repair",
        ]);
        assert_eq!(
            filter_build_args_for_prefetch(&args),
            s(&[
                "--show-trace",
                "--offline",
                "--option",
                "extra-substituters",
                "--check",
                "--repair",
            ])
        );
        assert_eq!(
            filter_build_args_for_resolve(&args),
            s(&[
                "--show-trace",
                "--offline",
                "--option",
                "extra-substituters",
                "--check",
            ])
        );
    }
}
