pub mod activate;
pub mod aterm;
pub mod backend;
pub mod cli;
pub mod daemon_config;
pub mod gcroot;
pub mod log_stream;

pub use activate::{
    ActivationBins, ActivationError, ActivationPlan, CommandStep, SYSTEM_PROFILE_PATH,
    activate_with_gcroot, activate_with_gcroot_cancellable,
};
pub use aterm::{AtermError, parse_drv_bytes, parse_drv_file, parse_drv_str};
pub use backend::{
    DEFAULT_PREFETCH_BATCH_SIZE, RealNixBackend, format_build_target, parse_dry_run_output,
    resolve_toplevel_eval_ref,
};
pub use cli::{
    MANAGED_NIX_CONFIG_KEYS, NixError, apply_env_sanitized_nix_config, apply_sanitized_nix_config,
    is_managed_nix_config_key, parse_nix_passthrough_args, sanitize_nix_config,
};
pub use daemon_config::{
    count_group_members_from_contents, count_unix_group_members, is_nix_daemon_active,
    parse_daemon_config_json, parse_nix_conf_build_users_group, parse_store_trust_json,
    resolve_multi_user_build_users_fallback,
};
pub use gcroot::{
    GcRootError, GcRootGuard, allocate_link_path, default_gcroot_dir, legacy_runtime_gcroot_dir,
    read_out_link_outputs, sweep_stale_gcroots,
};
pub use log_stream::{
    ACT_BUILD, LOG_RING_MAX_BYTES, LogRingBuffer, LogStreamParser, LogStreamSummary,
    RES_BUILD_LOG_LINE, RES_SET_PHASE,
};

/// Validates a realized `/nix/store/...` output path (non-empty store entry, not a `.drv`,
/// free of whitespace/control chars, and without `..` path traversal segments).
pub(crate) fn is_valid_nix_store_path(path: &str) -> bool {
    path.starts_with("/nix/store/")
        && path.len() > "/nix/store/".len()
        && !path.ends_with(".drv")
        && !path.chars().any(|c| c.is_whitespace() || c.is_control())
        && !path.split('/').any(|seg| seg == "..")
}

/// Validates a `/nix/store/<entry>.drv` derivation path (direct child of `/nix/store/` ending
/// in `.drv`, free of whitespace/control chars and nested path separators).
pub(crate) fn is_valid_nix_drv_path(path: &str) -> bool {
    let Some(entry) = path.strip_prefix("/nix/store/") else {
        return false;
    };
    entry.len() > ".drv".len()
        && entry.ends_with(".drv")
        && !entry.contains('/')
        && !entry.chars().any(|c| c.is_whitespace() || c.is_control())
}
