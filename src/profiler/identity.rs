use std::sync::LazyLock;

use regex::Regex;

use crate::config::matcher::{detect_accelerator, detect_fod};
use crate::types::{DrvMeta, PkgKey};

/// Non-kernel `linux-*` packages that must never be collapsed by the Linux kernel normalizer.
const EXCLUDED_LINUX_PREFIXES: [&str; 4] = [
    "linux-headers",
    "linux-firmware",
    "linux-pam",
    "linux-api-headers",
];

/// Structural Nixpkgs post-version sub-derivation suffixes (AppImage extractors, FHS sandboxes,
/// desktop items, and wrappers) preserved even when `pname` matches the parent package so fast
/// wrapper sub-derivations do not collide with the real package build profile.
const STRUCTURAL_SUBDRV_SUFFIXES: [&str; 9] = [
    "extracted",
    "fhs",
    "fhsenv",
    "rootfs",
    "bwrap",
    "init",
    "desktop",
    "wrapper",
    "wrapped",
];

struct IdentityPatterns {
    python: Regex,
    perl: Regex,
    lua: Regex,
    ruby: Regex,
    php: Regex,
    name_interp_prefix: Regex,
    kernel_prefixed: Regex,
    kernel_post_variant: Regex,
    kernel_plain: Regex,
    toolchain: Regex,
    toolchain_sub: Regex,
    trailing_ver_semantic: Regex,
    unstable_or_git: Regex,
    date_suffix: Regex,
    rc_suffix: Regex,
    trailing_numeric_ver: Regex,
}

static PATTERNS: LazyLock<IdentityPatterns> = LazyLock::new(|| {
    IdentityPatterns {
        python: Regex::new(r"^python3\.[0-9]+-(.+)$").unwrap(),
        perl: Regex::new(r"^perl5\.[0-9]+(?:\.[0-9]+)?-(.+)$").unwrap(),
        lua: Regex::new(r"^lua5\.[0-9]+-(.+)$").unwrap(),
        ruby: Regex::new(r"^ruby[0-9]+\.[0-9]+-(.+)$").unwrap(),
        php: Regex::new(r"^php[0-9]+\.[0-9]+-(.+)$").unwrap(),
        name_interp_prefix: Regex::new(
            r"^(python3\.[0-9]+|perl5\.[0-9]+(?:\.[0-9]+)?|lua5\.[0-9]+|ruby[0-9]+\.[0-9]+|php[0-9]+\.[0-9]+)-",
        )
        .unwrap(),
        // Matches `linux-<flavor>-<ver>(-<suboutput>)?` across NixOS kernel families
        // (cachyos, zen, xanmod, lqx, hardened, rt, lts, libre) while preserving sub-outputs.
        kernel_prefixed: Regex::new(
            r"^linux-((?:cachyos|zen|xanmod|lqx|hardened|rt|lts|libre)(?:-[a-z0-9_-]+?)?)-[0-9]+\.[0-9]+(?:\.[0-9]+)*(?:-[0-9]+)?(?:-rc[0-9]+)?(?:-([a-z][a-z0-9-]*))?$",
        )
        .unwrap(),
        // Matches Nixpkgs post-version kernel flavor tags such as `linux-6.12.10-zen1` or
        // `linux-6.12.10-hardened1-modules-shrunk`.
        kernel_post_variant: Regex::new(
            r"^linux-[0-9]+\.[0-9]+(?:\.[0-9]+)*(?:-[0-9]+)?(?:-rc[0-9]+)?-(cachyos|zen|xanmod|lqx|hardened|rt|lts|libre)[0-9]*(?:-([a-z][a-z0-9-]*))?$",
        )
        .unwrap(),
        // Matches vanilla `linux-<ver>` and its sub-derivations (`-modules`, `-modules-shrunk`, `-dev`).
        kernel_plain: Regex::new(
            r"^linux-[0-9]+\.[0-9]+(?:\.[0-9]+)*(?:-[0-9]+)?(?:-rc[0-9]+)?(?:-([a-z][a-z0-9-]*))?$",
        )
        .unwrap(),
        toolchain: Regex::new(
            r"^(llvm|clang|lld|gcc|rustc|ghc|openjdk|dotnet-sdk)-[0-9]+(?:\.[0-9]+)*$",
        )
        .unwrap(),
        toolchain_sub: Regex::new(
            r"^(llvm|clang|lld|gcc|rustc|ghc|openjdk|dotnet-sdk)-[0-9]+(?:\.[0-9]+)*-([a-z][a-z0-9-]*)$",
        )
        .unwrap(),
        trailing_ver_semantic: Regex::new(
            r"^(.+)-[0-9]+(?:\.[0-9]+)*-((?:unwrapped|lto|static|debug|minimal|bin|docs|extracted|fhs|fhsenv|rootfs|bwrap|init|desktop|wrapper|wrapped)(?:-(?:extracted|fhs|fhsenv|rootfs|bwrap|init|desktop|wrapper|wrapped))*)$",
        )
        .unwrap(),
        // Require a commit/date tail so real package names like `python3.13-git` or `nix-prefetch-git`
        // are never mangled.
        unstable_or_git: Regex::new(r"-(?:unstable|git)-[0-9a-fA-F-]{6,}$").unwrap(),
        date_suffix: Regex::new(r"-20[0-9]{6}$").unwrap(),
        rc_suffix: Regex::new(r"-rc[0-9]+$").unwrap(),
        // Pure numeric version segments only so sub-outputs like `-lib` or `-modules-shrunk` never
        // collapse into the parent compiler/kernel key.
        trailing_numeric_ver: Regex::new(r"-[0-9]+\.[0-9]+(?:\.[0-9]+)*(?:-[0-9]+)?$").unwrap(),
    }
});

/// Splits a derivation name using Nixpkgs' `builtins.parseDrvName` convention: at the first
/// `-` immediately followed by an ASCII digit.
pub fn parse_drv_name(name: &str) -> (&str, &str) {
    let bytes = name.as_bytes();
    for i in 0..bytes.len().saturating_sub(1) {
        if bytes[i] == b'-' && bytes[i + 1].is_ascii_digit() {
            return (&name[..i], &name[i + 1..]);
        }
    }
    (name, "")
}

/// Computes the canonical `PkgKey` for a derivation so profiles survive version bumps and
/// interpreter/kernel slot upgrades while keeping distinct build variants and GPU targets separate.
pub fn pkg_key(meta: &DrvMeta) -> PkgKey {
    let raw_base = extract_raw_base(meta);
    let normalized = normalize_pkg_name(&raw_base);

    if detect_fod(meta) {
        return PkgKey::from(format!("fod:{normalized}"));
    }

    if let Some(suffix) = detect_accelerator(meta).pkg_key_suffix()
        && !normalized.ends_with(suffix)
    {
        PkgKey::from(format!("{normalized}{suffix}"))
    } else {
        PkgKey::from(normalized)
    }
}

fn extract_raw_base(meta: &DrvMeta) -> String {
    let pname_opt = if !meta.pname.trim().is_empty() {
        Some(meta.pname.trim())
    } else {
        meta.env
            .get("pname")
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };

    let full_name = if !meta.name.trim().is_empty() {
        meta.name.trim()
    } else {
        meta.drv_path.drv_name()
    };

    // Nixpkgs kernel sub-derivations (`linux-6.12.25-modules-shrunk`, `linux-6.12.10-zen1`)
    // often omit `pname` or share `pname = "linux"`, so inspect `full_name` whenever it matches
    // a non-excluded Linux kernel pattern to preserve flavor and sub-output suffixes.
    if is_linux_kernel_name(full_name) {
        return full_name.to_owned();
    }

    let base = match pname_opt {
        None => parse_drv_name(full_name).0.to_owned(),
        Some(pname) => {
            // Nixpkgs language builders (e.g. `buildPythonPackage`) keep `pname = "torch"` or
            // `"python-dateutil"` while prefixing `name = "python3.13-..."`. Re-attach the
            // versioned interpreter prefix unless `pname` already carries an interpreter namespace.
            if let Some(cap) = PATTERNS.name_interp_prefix.captures(full_name)
                && let Some(prefix) = cap.get(1)
                && !has_interpreter_namespace(pname)
            {
                format!("{}-{pname}", prefix.as_str())
            } else {
                pname.to_owned()
            }
        }
    };

    let explicit_version = meta
        .env
        .get("version")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(suffix) = extract_structural_subdrv_suffix(full_name, pname_opt, explicit_version) {
        let dashed_suffix = format!("-{suffix}");
        if !base.ends_with(&dashed_suffix) {
            return format!("{base}{dashed_suffix}");
        }
    }

    base
}

fn is_structural_subdrv_segment(seg: &str) -> bool {
    STRUCTURAL_SUBDRV_SUFFIXES.contains(&seg)
}

fn is_structural_suffix_chain(tail: &str) -> bool {
    !tail.is_empty() && tail.split('-').all(is_structural_subdrv_segment)
}

/// Extracts a trailing structural Nixpkgs sub-derivation suffix (`-extracted`, `-fhs`,
/// `-fhsenv`, `-rootfs`, `-bwrap`, `-init`, `-desktop`, `-wrapper`, `-wrapped`, or chains such as
/// `-fhsenv-rootfs`) from `full_name` when it appears after the version (or after `pname` when
/// `full_name` omits the version).
fn extract_structural_subdrv_suffix<'a>(
    full_name: &'a str,
    pname: Option<&str>,
    explicit_version: Option<&str>,
) -> Option<&'a str> {
    let (_, ver_and_tail) = parse_drv_name(full_name);

    if !ver_and_tail.is_empty() {
        // Walk backward across trailing `-<segment>` suffixes while every consumed segment is a
        // known structural sub-derivation tag and a non-empty version prefix remains before it.
        let mut split_at: Option<usize> = None;
        let mut cursor = ver_and_tail.len();
        while let Some(dash) = ver_and_tail[..cursor].rfind('-') {
            let seg = &ver_and_tail[dash + 1..cursor];
            if dash > 0 && is_structural_subdrv_segment(seg) {
                split_at = Some(dash + 1);
                cursor = dash;
            } else {
                break;
            }
        }
        let suffix = split_at.map(|idx| &ver_and_tail[idx..])?;
        // If `env["version"]` explicitly accounts for the entire post-pname portion of
        // `full_name`, suppress ambiguous version tags (e.g. `1.0-init`), while still keeping
        // unambiguous Nixpkgs packaging wrapper suffixes (`wrapped`, `wrapper`).
        if explicit_version.is_some_and(|v| ver_and_tail == v)
            && !matches!(suffix, "wrapped" | "wrapper")
        {
            return None;
        }
        return Some(suffix);
    }

    // No numeric version in `full_name` (e.g., `pname = "slack"`, `name = "slack-wrapper"`).
    if let Some(pname) = pname
        && let Some(tail) = full_name
            .strip_prefix(pname)
            .and_then(|rest| rest.strip_prefix('-'))
        && is_structural_suffix_chain(tail)
    {
        return Some(tail);
    }

    None
}

fn has_interpreter_namespace(pname: &str) -> bool {
    PATTERNS.name_interp_prefix.is_match(pname)
        || pname.starts_with("python3-")
        || pname.starts_with("perl5-")
        || pname.starts_with("lua5-")
}

fn is_excluded_linux_pkg(s: &str) -> bool {
    EXCLUDED_LINUX_PREFIXES.iter().any(|prefix| {
        s == *prefix
            || s.strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('-'))
    })
}

fn is_linux_kernel_name(s: &str) -> bool {
    if is_excluded_linux_pkg(s) {
        return false;
    }
    PATTERNS.kernel_prefixed.is_match(s)
        || PATTERNS.kernel_post_variant.is_match(s)
        || PATTERNS.kernel_plain.is_match(s)
}

pub fn normalize_pkg_name(raw_name: &str) -> String {
    let mut s = raw_name.trim().to_owned();
    if s.is_empty() {
        return "unknown".to_owned();
    }

    s = normalize_interpreter_prefix(&s);
    s = strip_volatile_tails(&s);

    let mut detached_variant: Option<String> = None;
    if !is_linux_kernel_name(&s)
        && let Some(cap) = PATTERNS.trailing_ver_semantic.captures(&s)
    {
        let stem = cap[1].to_owned();
        let variant = cap[2].to_owned();
        if !stem.is_empty() {
            s = stem;
            detached_variant = Some(variant);
        }
    }

    s = normalize_kernel_toolchain_or_version(&s);
    s = strip_volatile_tails(&s);

    if let Some(variant) = detached_variant
        && !s.ends_with(&format!("-{variant}"))
    {
        s.push('-');
        s.push_str(&variant);
    }

    s
}

fn normalize_interpreter_prefix(s: &str) -> String {
    if let Some(cap) = PATTERNS.python.captures(s) {
        format!("python3-{}", &cap[1])
    } else if let Some(cap) = PATTERNS.perl.captures(s) {
        format!("perl5-{}", &cap[1])
    } else if let Some(cap) = PATTERNS.lua.captures(s) {
        format!("lua5-{}", &cap[1])
    } else if let Some(cap) = PATTERNS.ruby.captures(s) {
        format!("ruby-{}", &cap[1])
    } else if let Some(cap) = PATTERNS.php.captures(s) {
        format!("php-{}", &cap[1])
    } else {
        s.to_owned()
    }
}

fn normalize_kernel_toolchain_or_version(s: &str) -> String {
    if !is_excluded_linux_pkg(s) {
        if let Some(cap) = PATTERNS.kernel_prefixed.captures(s) {
            return match cap.get(2) {
                Some(sub) => format!("linux-{}-{}", &cap[1], sub.as_str()),
                None => format!("linux-{}", &cap[1]),
            };
        }
        if let Some(cap) = PATTERNS.kernel_post_variant.captures(s) {
            return match cap.get(2) {
                Some(sub) => format!("linux-{}-{}", &cap[1], sub.as_str()),
                None => format!("linux-{}", &cap[1]),
            };
        }
        if let Some(cap) = PATTERNS.kernel_plain.captures(s) {
            return match cap.get(1) {
                Some(sub) => format!("linux-{}", sub.as_str()),
                None => "linux".to_owned(),
            };
        }
    }

    if let Some(cap) = PATTERNS.toolchain.captures(s) {
        return cap[1].to_owned();
    }
    if let Some(cap) = PATTERNS.toolchain_sub.captures(s) {
        return format!("{}-{}", &cap[1], &cap[2]);
    }

    let mut cur = s.to_owned();
    loop {
        let replaced = PATTERNS.trailing_numeric_ver.replace(&cur, "");
        if replaced.is_empty() || replaced.len() == cur.len() {
            break;
        }
        cur = replaced.into_owned();
    }
    cur
}

fn strip_volatile_tails(s: &str) -> String {
    let mut cur = s.to_owned();
    loop {
        let next = strip_one_volatile_tail(&cur);
        if next.len() == cur.len() {
            return cur;
        }
        cur = next;
    }
}

fn strip_one_volatile_tail(s: &str) -> String {
    for re in [
        &PATTERNS.unstable_or_git,
        &PATTERNS.date_suffix,
        &PATTERNS.rc_suffix,
    ] {
        let next = re.replace(s, "");
        if !next.is_empty() && next.len() < s.len() {
            return next.into_owned();
        }
    }
    s.to_owned()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::types::{Accelerator, DrvPath};

    fn meta(pname: &str, name: &str) -> DrvMeta {
        DrvMeta {
            drv_path: DrvPath::from(format!(
                "/nix/store/0123456789abcdef0123456789abcdef-{name}.drv"
            )),
            name: name.to_owned(),
            pname: pname.to_owned(),
            version: String::new(),
            system: "x86_64-linux".to_owned(),
            builder: String::new(),
            builder_args: Vec::new(),
            outputs: BTreeMap::new(),
            input_drvs: BTreeMap::new(),
            input_srcs: Vec::new(),
            env: BTreeMap::new(),
            is_fod: false,
            required_system_features: Vec::new(),
            accelerator: Accelerator::None,
            has_pgo_markers: false,
        }
    }

    #[test]
    fn normalizes_interpreter_prefixes_without_dropping_family_named_pkgs() {
        assert_eq!(
            pkg_key(&meta("python3.13-torch", "python3.13-torch-2.6.0")).as_str(),
            "python3-torch"
        );
        assert_eq!(
            pkg_key(&meta("torch", "python3.13-torch-2.6.0")).as_str(),
            "python3-torch"
        );
        assert_eq!(
            pkg_key(&meta("python-dateutil", "python3.13-python-dateutil-2.9.0")).as_str(),
            "python3-python-dateutil"
        );
        assert_eq!(
            pkg_key(&meta("python-dotenv", "python3.13-python-dotenv-1.0.1")).as_str(),
            "python3-python-dotenv"
        );
        assert_eq!(
            pkg_key(&meta("ruby-lsp", "ruby3.3-ruby-lsp-0.23.0")).as_str(),
            "ruby-ruby-lsp"
        );
        assert_eq!(
            pkg_key(&meta(
                "lua-language-server",
                "lua5.4-lua-language-server-3.13"
            ))
            .as_str(),
            "lua5-lua-language-server"
        );
        assert_eq!(
            pkg_key(&meta("perl5.40-URI", "perl5.40-URI-5.21")).as_str(),
            "perl5-URI"
        );
        assert_eq!(
            pkg_key(&meta("perl5.40.0-DBI", "perl5.40.0-DBI-1.643")).as_str(),
            "perl5-DBI"
        );
        assert_eq!(
            pkg_key(&meta("lua5.4-luafilesystem", "lua5.4-luafilesystem-1.8.0")).as_str(),
            "lua5-luafilesystem"
        );
        assert_eq!(
            pkg_key(&meta("ruby3.3-bundler", "ruby3.3-bundler-2.5.11")).as_str(),
            "ruby-bundler"
        );
        assert_eq!(
            pkg_key(&meta("php8.3-imagick", "php8.3-imagick-3.7.0")).as_str(),
            "php-imagick"
        );
    }

    #[test]
    fn normalizes_all_nixos_kernels_and_excludes_non_kernel_linux_packages() {
        // Vanilla / mainline kernels & sub-derivations
        assert_eq!(pkg_key(&meta("linux", "linux-7.3.5")).as_str(), "linux");
        assert_eq!(
            pkg_key(&meta("linux", "linux-6.12.25-modules-shrunk")).as_str(),
            "linux-modules-shrunk"
        );
        assert_eq!(
            pkg_key(&meta("", "linux-6.12.25-modules")).as_str(),
            "linux-modules"
        );
        assert_eq!(
            pkg_key(&meta("linux", "linux-6.12.25-dev")).as_str(),
            "linux-dev"
        );
        assert_eq!(
            pkg_key(&meta("linux", "linux-6.19.0-rc2-modules-shrunk")).as_str(),
            "linux-modules-shrunk"
        );

        // Prefixed NixOS kernel flavors
        assert_eq!(
            pkg_key(&meta(
                "linux-cachyos-lts-lto-6.18.68",
                "linux-cachyos-lts-lto-6.18.68"
            ))
            .as_str(),
            "linux-cachyos-lts-lto"
        );
        assert_eq!(
            pkg_key(&meta(
                "linux-cachyos-lts-lto-6.18.68-modules-shrunk",
                "linux-cachyos-lts-lto-6.18.68-modules-shrunk"
            ))
            .as_str(),
            "linux-cachyos-lts-lto-modules-shrunk"
        );
        assert_eq!(
            pkg_key(&meta(
                "linux-cachyos-bore-6.18.68",
                "linux-cachyos-bore-6.18.68"
            ))
            .as_str(),
            "linux-cachyos-bore"
        );
        assert_eq!(
            pkg_key(&meta(
                "linux-cachyos-latest-lto-x86_64-v3-6.18.68",
                "linux-cachyos-latest-lto-x86_64-v3-6.18.68"
            ))
            .as_str(),
            "linux-cachyos-latest-lto-x86_64-v3"
        );
        assert_eq!(
            pkg_key(&meta(
                "linux-cachyos-latest-lto-x86_64-v3-6.18.68-modules-shrunk",
                "linux-cachyos-latest-lto-x86_64-v3-6.18.68-modules-shrunk"
            ))
            .as_str(),
            "linux-cachyos-latest-lto-x86_64-v3-modules-shrunk"
        );
        assert_eq!(
            pkg_key(&meta("linux-zen", "linux-zen-6.12.10")).as_str(),
            "linux-zen"
        );
        assert_eq!(
            pkg_key(&meta("linux-zen", "linux-zen-6.12.10-modules-shrunk")).as_str(),
            "linux-zen-modules-shrunk"
        );
        assert_eq!(
            pkg_key(&meta("linux-xanmod", "linux-xanmod-6.12.10")).as_str(),
            "linux-xanmod"
        );
        assert_eq!(
            pkg_key(&meta("linux-lqx", "linux-lqx-6.12.10")).as_str(),
            "linux-lqx"
        );
        assert_eq!(
            pkg_key(&meta("linux-hardened", "linux-hardened-6.12.10-dev")).as_str(),
            "linux-hardened-dev"
        );
        assert_eq!(
            pkg_key(&meta("linux-rt", "linux-rt-6.12.10")).as_str(),
            "linux-rt"
        );
        assert_eq!(
            pkg_key(&meta("linux-lts", "linux-lts-6.12.10")).as_str(),
            "linux-lts"
        );
        assert_eq!(
            pkg_key(&meta("linux-libre", "linux-libre-6.12.10")).as_str(),
            "linux-libre"
        );

        // Post-version Nixpkgs kernel tags
        assert_eq!(
            pkg_key(&meta("linux", "linux-6.12.10-zen1")).as_str(),
            "linux-zen"
        );
        assert_eq!(
            pkg_key(&meta("linux", "linux-6.12.10-zen1-modules-shrunk")).as_str(),
            "linux-zen-modules-shrunk"
        );
        assert_eq!(
            pkg_key(&meta("linux", "linux-6.12.10-hardened1")).as_str(),
            "linux-hardened"
        );
        assert_eq!(
            pkg_key(&meta("linux", "linux-6.12.10-xanmod1-modules")).as_str(),
            "linux-xanmod-modules"
        );
        assert_eq!(
            pkg_key(&meta("linux", "linux-6.12.10-rt12")).as_str(),
            "linux-rt"
        );

        // Excluded non-kernel `linux-*` packages must keep their distinct keys.
        assert_eq!(
            pkg_key(&meta("linux-headers", "linux-headers-6.12.25")).as_str(),
            "linux-headers"
        );
        assert_eq!(
            pkg_key(&meta("linux-firmware", "linux-firmware-20250109")).as_str(),
            "linux-firmware"
        );
        assert_eq!(
            pkg_key(&meta("linux-pam", "linux-pam-1.6.1")).as_str(),
            "linux-pam"
        );
        assert_eq!(
            pkg_key(&meta("linux-api-headers", "linux-api-headers-6.12")).as_str(),
            "linux-api-headers"
        );
    }

    #[test]
    fn normalizes_toolchains_and_kernel_modules() {
        assert_eq!(
            pkg_key(&meta("llvm-19.1.7", "llvm-19.1.7")).as_str(),
            "llvm"
        );
        assert_eq!(pkg_key(&meta("gcc-16.2.0", "gcc-16.2.0")).as_str(), "gcc");
        assert_eq!(
            pkg_key(&meta("gcc-14.2.0-lib", "gcc-14.2.0-lib")).as_str(),
            "gcc-lib"
        );
        assert_eq!(
            pkg_key(&meta("rustc-1.100.1", "rustc-1.100.1")).as_str(),
            "rustc"
        );
        assert_eq!(
            pkg_key(&meta("dotnet-sdk-9.0.100", "dotnet-sdk-9.0.100")).as_str(),
            "dotnet-sdk"
        );
        assert_eq!(
            pkg_key(&meta(
                "zfs-kernel-2.4.5-6.18.68",
                "zfs-kernel-2.4.5-6.18.68"
            ))
            .as_str(),
            "zfs-kernel"
        );
        assert_eq!(
            pkg_key(&meta(
                "nvidia-x11-570.124-6.18.68",
                "nvidia-x11-570.124-6.18.68"
            ))
            .as_str(),
            "nvidia-x11"
        );
        assert_eq!(
            pkg_key(&meta(
                "v4l2loopback-0.13.2-6.18.68",
                "v4l2loopback-0.13.2-6.18.68"
            ))
            .as_str(),
            "v4l2loopback"
        );
    }

    #[test]
    fn preserves_semantic_variants_and_protects_git_named_packages() {
        assert_eq!(
            pkg_key(&meta("python3.13-git", "python3.13-git-3.1.44")).as_str(),
            "python3-git"
        );
        assert_eq!(
            pkg_key(&meta("nix-prefetch-git", "nix-prefetch-git-0.0.1")).as_str(),
            "nix-prefetch-git"
        );
        assert_eq!(
            pkg_key(&meta("firefox-unwrapped", "firefox-unwrapped-135.0")).as_str(),
            "firefox-unwrapped"
        );
        assert_eq!(
            pkg_key(&meta("firefox", "firefox-135.0")).as_str(),
            "firefox"
        );
        assert_eq!(
            pkg_key(&meta("gcc-16.2.0-unwrapped", "gcc-16.2.0-unwrapped")).as_str(),
            "gcc-unwrapped"
        );
        assert_eq!(
            pkg_key(&meta("glibc-static", "glibc-static-2.40")).as_str(),
            "glibc-static"
        );
        assert_eq!(
            pkg_key(&meta("llvm-debug", "llvm-debug-19.1")).as_str(),
            "llvm-debug"
        );
        assert_eq!(
            pkg_key(&meta("vim-minimal", "vim-minimal-9.1")).as_str(),
            "vim-minimal"
        );
        assert_eq!(
            pkg_key(&meta("firefox-bin", "firefox-bin-135.0")).as_str(),
            "firefox-bin"
        );
        assert_eq!(
            pkg_key(&meta("rustc-docs", "rustc-docs-1.100.1")).as_str(),
            "rustc-docs"
        );

        assert_eq!(
            pkg_key(&meta("hyprland-git-a1b2c3d4", "hyprland-git-a1b2c3d4")).as_str(),
            "hyprland"
        );
        assert_eq!(
            pkg_key(&meta(
                "wlroots-unstable-2026-01-15",
                "wlroots-unstable-2026-01-15"
            ))
            .as_str(),
            "wlroots"
        );
        assert_eq!(
            pkg_key(&meta("mesa-25.0.0-rc2", "mesa-25.0.0-rc2")).as_str(),
            "mesa"
        );
        assert_eq!(
            pkg_key(&meta("ffmpeg-20260115", "ffmpeg-20260115")).as_str(),
            "ffmpeg"
        );
    }

    #[test]
    fn tags_cuda_rocm_and_fod_derivations() {
        let mut torch_cuda = meta("python3.13-torch", "python3.13-torch-2.6.0");
        torch_cuda.accelerator = Accelerator::Cuda;
        assert_eq!(pkg_key(&torch_cuda).as_str(), "python3-torch+cuda");

        let mut torch_rocm = meta("python3.13-torch", "python3.13-torch-2.6.0");
        torch_rocm.accelerator = Accelerator::Rocm;
        assert_eq!(pkg_key(&torch_rocm).as_str(), "python3-torch+rocm");

        let mut fod = meta("source", "source-1.2.3");
        fod.is_fod = true;
        fod.accelerator = Accelerator::Cuda;
        assert_eq!(pkg_key(&fod).as_str(), "fod:source");

        assert_eq!(
            pkg_key(&meta("", "chromium-unwrapped-134.0.6998.88")).as_str(),
            "chromium-unwrapped"
        );
    }

    #[test]
    fn preserves_structural_subderivation_suffixes_without_breaking_normal_keys() {
        // Real build vs. AppImage/FHS/desktop/wrapper sub-derivations that share `pname`.
        assert_eq!(
            pkg_key(&meta("obsidian", "obsidian-1.7.7")).as_str(),
            "obsidian"
        );
        assert_eq!(
            pkg_key(&meta("obsidian", "obsidian-1.7.7-extracted")).as_str(),
            "obsidian-extracted"
        );
        assert_eq!(
            pkg_key(&meta("plexamp", "plexamp-4.11.2-fhs")).as_str(),
            "plexamp-fhs"
        );
        assert_eq!(
            pkg_key(&meta("plexamp", "plexamp-4.11.2-fhsenv")).as_str(),
            "plexamp-fhsenv"
        );
        assert_eq!(
            pkg_key(&meta("plexamp", "plexamp-4.11.2-rootfs")).as_str(),
            "plexamp-rootfs"
        );
        assert_eq!(
            pkg_key(&meta("plexamp", "plexamp-4.11.2-fhsenv-rootfs")).as_str(),
            "plexamp-fhsenv-rootfs"
        );
        assert_eq!(
            pkg_key(&meta("slack", "slack-4.41.97-bwrap")).as_str(),
            "slack-bwrap"
        );
        assert_eq!(
            pkg_key(&meta("slack", "slack-4.41.97-init")).as_str(),
            "slack-init"
        );
        assert_eq!(
            pkg_key(&meta("spotify", "spotify-1.2.50-desktop")).as_str(),
            "spotify-desktop"
        );
        assert_eq!(
            pkg_key(&meta("firefox", "firefox-135.0-wrapper")).as_str(),
            "firefox-wrapper"
        );
        assert_eq!(
            pkg_key(&meta("ranger-fm", "python3.13-ranger-fm-1.9.4-wrapped")).as_str(),
            "python3-ranger-fm-wrapped"
        );

        // Also preserved when `pname` is absent (e.g. `appimageTools.extract` / `runCommand`).
        assert_eq!(
            pkg_key(&meta("", "obsidian-1.7.7-extracted")).as_str(),
            "obsidian-extracted"
        );
        assert_eq!(
            pkg_key(&meta("", "slack-4.41.97-fhsenv-rootfs")).as_str(),
            "slack-fhsenv-rootfs"
        );

        // Versionless wrapper derivation sharing `pname` with the real package.
        assert_eq!(
            pkg_key(&meta("slack", "slack-wrapper")).as_str(),
            "slack-wrapper"
        );

        // Already-suffixed `pname` must not duplicate the suffix.
        assert_eq!(
            pkg_key(&meta("foo-wrapper", "foo-wrapper-1.0")).as_str(),
            "foo-wrapper"
        );
        assert_eq!(
            pkg_key(&meta("foo-wrapper", "foo-wrapper-1.0-wrapper")).as_str(),
            "foo-wrapper"
        );

        // Explicit `env["version"]` matching the entire post-pname suffix stays clean.
        let mut with_ver = meta("tool", "tool-1.0-init");
        with_ver.env.insert("version".into(), "1.0-init".into());
        assert_eq!(pkg_key(&with_ver).as_str(), "tool");

        // Explicit `env["version"] = "1.0"` with extra `-init` suffix preserves `-init`.
        let mut with_extra = meta("tool", "tool-1.0-init");
        with_extra.env.insert("version".into(), "1.0".into());
        assert_eq!(pkg_key(&with_extra).as_str(), "tool-init");

        // Unambiguous Nixpkgs wrapper tags stay separated even when `env["version"]` includes them.
        let mut wrapped_ver = meta("libreoffice", "libreoffice-26.8.3.1-wrapped");
        wrapped_ver
            .env
            .insert("version".into(), "26.8.3.1-wrapped".into());
        assert_eq!(pkg_key(&wrapped_ver).as_str(), "libreoffice-wrapped");

        let mut wrapper_ver = meta("firefox", "firefox-135.0-wrapper");
        wrapper_ver
            .env
            .insert("version".into(), "135.0-wrapper".into());
        assert_eq!(pkg_key(&wrapper_ver).as_str(), "firefox-wrapper");

        // Packages whose own name is a structural word stay untouched.
        assert_eq!(pkg_key(&meta("bwrap", "bwrap-0.10.0")).as_str(), "bwrap");
        assert_eq!(
            pkg_key(&meta("desktop-file-utils", "desktop-file-utils-0.27")).as_str(),
            "desktop-file-utils"
        );
    }
}
