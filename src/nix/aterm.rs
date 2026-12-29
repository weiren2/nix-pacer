use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::config::matcher::{
    detect_accelerator_inputs_and_env, detect_fod_env, detect_pgo_env,
    parse_required_system_features,
};
use crate::profiler::identity::parse_drv_name;
use crate::types::{DrvMeta, DrvPath, StorePath};

#[derive(Debug, thiserror::Error)]
pub enum AtermError {
    #[error("failed to read derivation file {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid ATerm in {drv_path} at byte {offset}: {message}")]
    Syntax {
        drv_path: String,
        offset: usize,
        message: String,
    },
}

pub fn parse_drv_file(drv_path: &DrvPath) -> Result<DrvMeta, AtermError> {
    let path = Path::new(drv_path.as_str());
    let bytes = std::fs::read(path).map_err(|source| AtermError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    parse_drv_bytes(drv_path.clone(), &bytes)
}

pub fn parse_drv_str(drv_path: DrvPath, input: &str) -> Result<DrvMeta, AtermError> {
    parse_drv_bytes(drv_path, input.as_bytes())
}

/// Parses a Nix `.drv` ATerm directly from bytes, supporting both classic `Derive(...)` and
/// dynamic `DrvWithVersion("<ver>", ...)` envelopes. Reading `.drv` files directly avoids
/// `nix derivation show` v1-v4 schema drift and `ARG_MAX`.
pub fn parse_drv_bytes(drv_path: DrvPath, bytes: &[u8]) -> Result<DrvMeta, AtermError> {
    let mut parser = Parser::new(drv_path.as_str(), bytes);
    parser.skip_ws();

    if parser.consume_bytes(b"Derive(") {
        // Classic input-addressed / CA derivation envelope.
    } else if parser.consume_bytes(b"DrvWithVersion(") {
        let _version_tag = parser.parse_string()?;
        parser.expect_byte(b',')?;
    } else {
        return Err(parser.err("expected \"Derive(\" or \"DrvWithVersion(\""));
    }

    let mut outputs = BTreeMap::new();
    let mut has_output_hash = false;
    parser.parse_list(|p| {
        p.expect_byte(b'(')?;
        let out_name = p.parse_string()?;
        p.expect_byte(b',')?;
        let out_path = p.parse_string()?;
        p.expect_byte(b',')?;
        let hash_algo = p.parse_string()?;
        p.expect_byte(b',')?;
        let hash = p.parse_string()?;
        p.expect_byte(b')')?;

        // Floating CA derivations emit non-empty `hash_algo` with an empty `hash`; true FODs
        // always carry both algorithm and digest.
        if !hash_algo.is_empty() && !hash.is_empty() {
            has_output_hash = true;
        }
        outputs.insert(out_name, StorePath(out_path));
        Ok(())
    })?;

    parser.expect_byte(b',')?;

    let mut input_drvs: BTreeMap<DrvPath, Vec<String>> = BTreeMap::new();
    parser.parse_list(|p| {
        p.expect_byte(b'(')?;
        let dep_drv = DrvPath(p.parse_string()?);
        p.expect_byte(b',')?;
        let req_outs = p.parse_input_drv_outputs()?;
        p.expect_byte(b')')?;

        let entry = input_drvs.entry(dep_drv).or_default();
        for out in req_outs {
            if !entry.contains(&out) {
                entry.push(out);
            }
        }
        Ok(())
    })?;

    parser.expect_byte(b',')?;

    let mut input_srcs = Vec::new();
    parser.parse_list(|p| {
        input_srcs.push(StorePath(p.parse_string()?));
        Ok(())
    })?;

    parser.expect_byte(b',')?;
    let system = parser.parse_string()?;

    parser.expect_byte(b',')?;
    let builder = parser.parse_string()?;

    parser.expect_byte(b',')?;
    let mut builder_args = Vec::new();
    parser.parse_list(|p| {
        builder_args.push(p.parse_string()?);
        Ok(())
    })?;

    parser.expect_byte(b',')?;
    let mut env = BTreeMap::new();
    parser.parse_list(|p| {
        p.expect_byte(b'(')?;
        let key = p.parse_string()?;
        p.expect_byte(b',')?;
        let val = p.parse_string()?;
        p.expect_byte(b')')?;
        env.insert(key, val);
        Ok(())
    })?;

    parser.expect_byte(b')')?;
    parser.skip_ws();
    if !parser.is_eof() {
        return Err(parser.err("unexpected trailing input after derivation ATerm"));
    }

    unpack_structured_attrs(&mut env);

    let name = env
        .get("name")
        .filter(|s| !s.is_empty())
        .cloned()
        .unwrap_or_else(|| drv_path.drv_name().to_owned());

    let (fallback_pname, fallback_version) = parse_drv_name(&name);
    let pname = env
        .get("pname")
        .filter(|s| !s.is_empty())
        .cloned()
        .unwrap_or_else(|| fallback_pname.to_owned());

    let version = env
        .get("version")
        .filter(|s| !s.is_empty())
        .cloned()
        .unwrap_or_else(|| {
            name.strip_prefix(&pname)
                .and_then(|rest| rest.strip_prefix('-'))
                .unwrap_or(fallback_version)
                .to_owned()
        });

    let is_fod = has_output_hash || detect_fod_env(&env);
    let required_system_features = parse_required_system_features(&env);
    let accelerator = detect_accelerator_inputs_and_env(&input_drvs, &env);
    let has_pgo_markers = detect_pgo_env(&env);

    Ok(DrvMeta {
        drv_path,
        name,
        pname,
        version,
        system,
        builder,
        builder_args,
        outputs,
        input_drvs,
        input_srcs,
        env,
        is_fod,
        required_system_features,
        accelerator,
        has_pgo_markers,
    })
}

/// Unpacks Nix `__structuredAttrs = true` attributes from `env["__json"]` into `env` so
/// metadata extraction and policy detectors operate on a uniform view. Fails soft when
/// `__json` is malformed or not a JSON object so `.drv` parsing never aborts.
fn unpack_structured_attrs(env: &mut BTreeMap<String, String>) {
    let Some(raw_json) = env.get("__json").filter(|s| !s.trim().is_empty()) else {
        return;
    };
    let Ok(serde_json::Value::Object(attrs)) = serde_json::from_str::<serde_json::Value>(raw_json)
    else {
        return;
    };

    for (key, value) in attrs {
        if key == "__json" {
            continue;
        }
        // Preserve non-empty top-level ATerm env entries (`out`, `builder`, `name`, `system`,
        // `outputs`, etc.) so JSON objects/arrays never clobber canonical ATerm values.
        if env.get(&key).is_some_and(|existing| !existing.is_empty()) {
            continue;
        }
        if let Some(projected) = project_structured_value(value) {
            env.insert(key, projected);
        }
    }
}

fn project_structured_value(value: serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(s) => Some(s),
        serde_json::Value::Bool(true) => Some("1".to_owned()),
        serde_json::Value::Bool(false) => Some(String::new()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Array(items) => {
            let mut parts = Vec::new();
            flatten_structured_array(items, &mut parts);
            Some(parts.join(" "))
        }
        serde_json::Value::Null | serde_json::Value::Object(_) => None,
    }
}

fn flatten_structured_array(items: Vec<serde_json::Value>, out: &mut Vec<String>) {
    for item in items {
        match item {
            serde_json::Value::String(s) => {
                if !s.is_empty() {
                    out.push(s);
                }
            }
            serde_json::Value::Bool(true) => out.push("1".to_owned()),
            serde_json::Value::Bool(false)
            | serde_json::Value::Null
            | serde_json::Value::Object(_) => {}
            serde_json::Value::Number(n) => out.push(n.to_string()),
            serde_json::Value::Array(nested) => flatten_structured_array(nested, out),
        }
    }
}

struct Parser<'a> {
    drv_path: &'a str,
    input: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn new(drv_path: &'a str, input: &'a [u8]) -> Self {
        Self {
            drv_path,
            input,
            pos: 0,
        }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.input.len()
    }

    fn peek(&self) -> Option<u8> {
        self.input.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if b.is_ascii_whitespace() {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn err(&self, message: impl Into<String>) -> AtermError {
        AtermError::Syntax {
            drv_path: self.drv_path.to_owned(),
            offset: self.pos,
            message: message.into(),
        }
    }

    fn consume_bytes(&mut self, expected: &[u8]) -> bool {
        self.skip_ws();
        if self.input[self.pos..].starts_with(expected) {
            self.pos += expected.len();
            true
        } else {
            false
        }
    }

    fn expect_byte(&mut self, expected: u8) -> Result<(), AtermError> {
        self.skip_ws();
        match self.peek() {
            Some(b) if b == expected => {
                self.pos += 1;
                Ok(())
            }
            Some(found) => Err(self.err(format!(
                "expected '{}', found '{}'",
                expected as char, found as char
            ))),
            None => Err(self.err(format!("expected '{}', found EOF", expected as char))),
        }
    }

    fn parse_input_drv_outputs(&mut self) -> Result<Vec<String>, AtermError> {
        self.skip_ws();
        match self.peek() {
            Some(b'[') => {
                let mut outs = Vec::new();
                self.parse_list(|p| {
                    outs.push(p.parse_string()?);
                    Ok(())
                })?;
                Ok(outs)
            }
            // `DrvWithVersion("xp-dyn-drv", ...)` encodes input outputs as recursive
            // `([outputs], [(nested_out, ChildNode), ...])` tuples.
            Some(b'(') => self.parse_dynamic_child_node(),
            Some(found) => Err(self.err(format!(
                "expected '[' or '(' for inputDrvs outputs, found '{}'",
                found as char
            ))),
            None => Err(self.err("unexpected EOF in inputDrvs outputs")),
        }
    }

    fn parse_dynamic_child_node(&mut self) -> Result<Vec<String>, AtermError> {
        self.expect_byte(b'(')?;
        let mut outs = Vec::new();
        self.parse_list(|p| {
            outs.push(p.parse_string()?);
            Ok(())
        })?;
        self.expect_byte(b',')?;
        self.parse_list(|p| {
            p.expect_byte(b'(')?;
            let nested_out = p.parse_string()?;
            if !outs.contains(&nested_out) {
                outs.push(nested_out);
            }
            p.expect_byte(b',')?;
            let _nested = p.parse_dynamic_child_node()?;
            p.expect_byte(b')')?;
            Ok(())
        })?;
        self.expect_byte(b')')?;
        Ok(outs)
    }

    fn parse_list<F>(&mut self, mut parse_elem: F) -> Result<(), AtermError>
    where
        F: FnMut(&mut Self) -> Result<(), AtermError>,
    {
        self.expect_byte(b'[')?;
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(());
        }
        loop {
            parse_elem(self)?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    return Ok(());
                }
                Some(found) => {
                    return Err(self.err(format!(
                        "expected ',' or ']' in list, found '{}'",
                        found as char
                    )));
                }
                None => return Err(self.err("unterminated list")),
            }
        }
    }

    fn parse_string(&mut self) -> Result<String, AtermError> {
        self.expect_byte(b'"')?;
        let mut out = Vec::new();
        while let Some(b) = self.peek() {
            self.pos += 1;
            match b {
                b'"' => {
                    return Ok(String::from_utf8(out)
                        .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned()));
                }
                b'\\' => {
                    let esc = self
                        .peek()
                        .ok_or_else(|| self.err("unterminated escape sequence in string"))?;
                    self.pos += 1;
                    match esc {
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'"' => out.push(b'"'),
                        b'\\' => out.push(b'\\'),
                        other => out.push(other),
                    }
                }
                other => out.push(other),
            }
        }
        Err(self.err("unterminated quoted string"))
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::config::matcher::{PolicyMatcher, detect_big_parallel};
    use crate::config::policy::PolicyConfig;
    use crate::profiler::identity::pkg_key;
    use crate::types::{Accelerator, BuildKind, ModeSource, ScheduleMode};

    fn aterm_escape(s: &str) -> String {
        let mut out = String::with_capacity(s.len());
        for ch in s.chars() {
            match ch {
                '\\' => out.push_str(r"\\"),
                '"' => out.push_str(r#"\""#),
                '\n' => out.push_str(r"\n"),
                '\r' => out.push_str(r"\r"),
                '\t' => out.push_str(r"\t"),
                other => out.push(other),
            }
        }
        out
    }

    fn build_aterm(outputs: &[(&str, &str, &str, &str)], env_pairs: &[(&str, &str)]) -> String {
        let outs = outputs
            .iter()
            .map(|(n, p, a, h)| {
                format!(
                    r#"("{}","{}","{}","{}")"#,
                    aterm_escape(n),
                    aterm_escape(p),
                    aterm_escape(a),
                    aterm_escape(h)
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let envs = env_pairs
            .iter()
            .map(|(k, v)| format!(r#"("{}","{}")"#, aterm_escape(k), aterm_escape(v)))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            r#"Derive([{outs}],[],[],"x86_64-linux","/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash-5.2/bin/bash",["-e","/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh"],[{envs}])"#
        )
    }

    #[test]
    fn parses_multi_output_derivation_and_exact_input_outputs() {
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-openssl-3.4.0.drv");
        let raw = r#"Derive([("bin","/nix/store/11111111111111111111111111111111-openssl-3.4.0-bin","",""),("dev","/nix/store/22222222222222222222222222222222-openssl-3.4.0-dev","",""),("out","/nix/store/33333333333333333333333333333333-openssl-3.4.0","","")],[("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-glibc-2.40.drv",["dev","out"]),("/nix/store/cccccccccccccccccccccccccccccccc-perl-5.40.drv",["out"])],["/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh"],"x86_64-linux","/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash-5.2/bin/bash",["-e","/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh"],[("name","openssl-3.4.0"),("outputs","bin dev out"),("pname","openssl"),("requiredSystemFeatures","big-parallel kvm"),("system","x86_64-linux"),("version","3.4.0")])"#;

        let meta = parse_drv_str(drv.clone(), raw).unwrap();
        assert_eq!(meta.drv_path, drv);
        assert_eq!(meta.name, "openssl-3.4.0");
        assert_eq!(meta.pname, "openssl");
        assert_eq!(meta.version, "3.4.0");
        assert_eq!(meta.system, "x86_64-linux");
        assert_eq!(
            meta.builder,
            "/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash-5.2/bin/bash"
        );
        assert_eq!(
            meta.builder_args,
            vec![
                "-e".to_owned(),
                "/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh".to_owned(),
            ]
        );
        assert!(!meta.is_fod);
        assert_eq!(meta.accelerator, Accelerator::None);
        assert!(!meta.has_pgo_markers);
        assert_eq!(meta.outputs.len(), 3);
        assert_eq!(
            meta.outputs.get("dev").unwrap().as_str(),
            "/nix/store/22222222222222222222222222222222-openssl-3.4.0-dev"
        );
        assert_eq!(
            meta.input_drvs
                .get(&DrvPath::from(
                    "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-glibc-2.40.drv"
                ))
                .unwrap(),
            &vec!["dev".to_owned(), "out".to_owned()]
        );
        assert_eq!(
            meta.input_srcs,
            vec![StorePath::from(
                "/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh"
            )]
        );
        assert_eq!(
            meta.required_system_features,
            vec!["big-parallel".to_owned(), "kvm".to_owned()]
        );
    }

    #[test]
    fn distinguishes_fod_from_floating_ca_derivations() {
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-source.tar.gz.drv");
        let raw_tuple_fod = r#"Derive([("out","/nix/store/11111111111111111111111111111111-source.tar.gz","r:sha256","0123456789abcdef")],[],[],"x86_64-linux","/bin/sh",["-c","curl"],[("name","source.tar.gz")])"#;
        let meta = parse_drv_str(drv.clone(), raw_tuple_fod).unwrap();
        assert!(meta.is_fod);

        let raw_env_fod = r#"Derive([("out","/nix/store/11111111111111111111111111111111-source.tar.gz","","")],[],[],"x86_64-linux","/bin/sh",[],[("name","source-1.2"),("outputHash","sha256-deadbeef")])"#;
        let meta_env = parse_drv_str(drv, raw_env_fod).unwrap();
        assert!(meta_env.is_fod);
        assert_eq!(meta_env.pname, "source");
        assert_eq!(meta_env.version, "1.2");

        // Floating CA derivation has `hash_algo = "r:sha256"` and empty `hash` + empty `out_path`.
        let ca_drv = DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-hello-2.12.drv");
        let raw_ca = r#"Derive([("out","","r:sha256","")],[],[],"x86_64-linux","/bin/sh",[],[("name","hello-2.12"),("pname","hello"),("version","")])"#;
        let ca_meta = parse_drv_str(ca_drv, raw_ca).unwrap();
        assert!(!ca_meta.is_fod);
        assert_eq!(ca_meta.outputs["out"], StorePath::from(""));
        assert_eq!(ca_meta.version, "2.12");
    }

    #[test]
    fn parses_drv_with_version_dynamic_derivation() {
        let drv = DrvPath::from("/nix/store/cccccccccccccccccccccccccccccccc-dyn-pkg-1.0.drv");
        let raw = r#"DrvWithVersion("xp-dyn-drv",[("out","","r:sha256","")],[("/nix/store/dddddddddddddddddddddddddddddddd-gen.drv",(["out"],[("drv",(["out"],[]))]))],[],"x86_64-linux","/bin/sh",[],[("name","dyn-pkg-1.0"),("pname","dyn-pkg"),("version","1.0")])"#;

        let meta = parse_drv_str(drv, raw).unwrap();
        assert!(!meta.is_fod);
        assert_eq!(meta.pname, "dyn-pkg");
        assert_eq!(meta.version, "1.0");
        assert_eq!(
            meta.input_drvs[&DrvPath::from("/nix/store/dddddddddddddddddddddddddddddddd-gen.drv")],
            vec!["out".to_owned(), "drv".to_owned()]
        );
    }

    #[test]
    fn detects_pgo_firefox_cuda_and_rocm_derivations() {
        let ff_drv = DrvPath::from(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-firefox-unwrapped-135.0.drv",
        );
        let ff_raw = r#"Derive([("out","/nix/store/11111111111111111111111111111111-firefox-unwrapped-135.0","","")],[],[],"x86_64-linux","/bin/sh",[],[("name","firefox-unwrapped-135.0"),("pname","firefox-unwrapped"),("preConfigurePhases","checkDeps profilingPhase"),("profilingPhase","xvfb-run python3 profileserver.py"),("version","135.0")])"#;
        let ff = parse_drv_str(ff_drv, ff_raw).unwrap();
        assert!(ff.has_pgo_markers);
        assert_eq!(ff.accelerator, Accelerator::None);

        let cuda_drv =
            DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-python3.13-torch-2.6.0.drv");
        let cuda_raw = r#"Derive([("out","/nix/store/22222222222222222222222222222222-python3.13-torch-2.6.0","","")],[("/nix/store/cccccccccccccccccccccccccccccccc-cuda_nvcc-12.8.drv",["out"])],[],"x86_64-linux","/bin/sh",[],[("cudaCapabilities","8.6"),("name","python3.13-torch-2.6.0")])"#;
        let cuda = parse_drv_str(cuda_drv, cuda_raw).unwrap();
        assert_eq!(cuda.accelerator, Accelerator::Cuda);
        assert!(!cuda.has_pgo_markers);
        assert_eq!(cuda.pname, "python3.13-torch");
        assert_eq!(cuda.version, "2.6.0");

        let rocm_drv =
            DrvPath::from("/nix/store/dddddddddddddddddddddddddddddddd-python3.13-torch-2.6.0.drv");
        let rocm_raw = r#"Derive([("out","/nix/store/33333333333333333333333333333333-python3.13-torch-2.6.0","","")],[("/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-clr-6.3.2.drv",["out"])],[],"x86_64-linux","/bin/sh",[],[("name","python3.13-torch-2.6.0"),("rocmTargets","gfx1100")])"#;
        let rocm = parse_drv_str(rocm_drv, rocm_raw).unwrap();
        assert_eq!(rocm.accelerator, Accelerator::Rocm);
        assert!(!rocm.has_pgo_markers);

        let dotnet_drv =
            DrvPath::from("/nix/store/ffffffffffffffffffffffffffffffff-dotnet-app-1.0.drv");
        let dotnet_raw = r#"Derive([("out","/nix/store/44444444444444444444444444444444-dotnet-app-1.0","","")],[("/nix/store/55555555555555555555555555555555-dotnet-coreclr-9.0.drv",["out"])],[],"x86_64-linux","/bin/sh",[],[("name","dotnet-app-1.0")])"#;
        let dotnet = parse_drv_str(dotnet_drv, dotnet_raw).unwrap();
        assert_eq!(dotnet.accelerator, Accelerator::None);
    }

    #[test]
    fn unescapes_aterm_strings_and_reads_from_disk() {
        let dir = TempDir::new().unwrap();
        let path = dir
            .path()
            .join("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-escaped-1.0.drv");
        let drv = DrvPath::from(path.to_string_lossy().into_owned());
        let raw = r#"Derive([("out","/nix/store/11111111111111111111111111111111-escaped-1.0","","")],[],[],"aarch64-darwin","/bin/sh",["-c","echo \"hi\""],[("buildPhase","line1\n\t\"quoted\" \\ slash\r\nline2"),("pname","escaped"),("version","1.0")])"#;
        std::fs::write(&path, raw).unwrap();

        let meta = parse_drv_file(&drv).unwrap();
        assert_eq!(meta.name, "escaped-1.0");
        assert_eq!(meta.pname, "escaped");
        assert_eq!(meta.version, "1.0");
        assert_eq!(meta.builder, "/bin/sh");
        assert_eq!(
            meta.builder_args,
            vec!["-c".to_owned(), r#"echo "hi""#.to_owned()]
        );
        assert_eq!(
            meta.env.get("buildPhase").unwrap(),
            "line1\n\t\"quoted\" \\ slash\r\nline2"
        );

        let builtin_drv =
            DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-fetch-src.drv");
        let builtin_raw = r#"Derive([("out","/nix/store/22222222222222222222222222222222-fetch-src","sha256","0123456789abcdef")],[],[],"builtin","builtin:fetchurl",[],[("name","fetch-src")])"#;
        let builtin_meta = parse_drv_str(builtin_drv, builtin_raw).unwrap();
        assert_eq!(builtin_meta.builder, "builtin:fetchurl");
        assert!(builtin_meta.builder_args.is_empty());
        assert!(builtin_meta.is_fod);
    }

    #[test]
    fn rejects_malformed_aterm() {
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bad.drv");
        assert!(matches!(
            parse_drv_str(drv.clone(), "NotDerive()"),
            Err(AtermError::Syntax { .. })
        ));
        assert!(matches!(
            parse_drv_str(drv.clone(), r#"Derive([("out","unterminated"#),
            Err(AtermError::Syntax { .. })
        ));
        assert!(matches!(
            parse_drv_str(
                drv,
                r#"Derive([],[],[],"x86_64-linux","/bin/sh",[],[]) trailing"#
            ),
            Err(AtermError::Syntax { .. })
        ));
    }

    #[test]
    fn parses_structured_attrs_firefox_unwrapped_pgo_and_classifies_exclusive() {
        let drv = DrvPath::from(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-firefox-unwrapped-162.0.2.drv",
        );
        let out_path = "/nix/store/11111111111111111111111111111111-firefox-unwrapped-162.0.2";
        let builder = "/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash-5.2/bin/bash";
        let json = serde_json::json!({
            "__structuredAttrs": true,
            "builder": builder,
            "name": "firefox-unwrapped-162.0.2",
            "outputs": { "out": out_path },
            "pname": "firefox-unwrapped",
            "version": "162.0.2",
            "preConfigurePhases": ["configurePhase", "buildPhase", "profilingPhase"],
            "profilingPhase": "xvfb-run -s \"-screen 0 1920x1080x24\"\npython3 build/pgo/profileserver.py",
            "requiredSystemFeatures": ["big-parallel", "gccarch-x86-64-v3"],
            "system": "x86_64-linux"
        })
        .to_string();

        let raw = build_aterm(
            &[("out", out_path, "", "")],
            &[
                ("__json", &json),
                ("builder", builder),
                ("name", "firefox-unwrapped-162.0.2"),
                ("out", out_path),
                ("system", "x86_64-linux"),
            ],
        );

        let meta = parse_drv_str(drv, &raw).unwrap();
        assert_eq!(meta.name, "firefox-unwrapped-162.0.2");
        assert_eq!(meta.pname, "firefox-unwrapped");
        assert_eq!(meta.version, "162.0.2");
        assert!(meta.has_pgo_markers);
        assert!(!meta.is_fod);
        assert_eq!(meta.accelerator, Accelerator::None);
        assert_eq!(
            meta.required_system_features,
            vec!["big-parallel".to_owned(), "gccarch-x86-64-v3".to_owned()]
        );
        assert!(detect_big_parallel(&meta));
        assert_eq!(pkg_key(&meta).as_str(), "firefox-unwrapped");

        let matcher = PolicyMatcher::new(&PolicyConfig::default()).unwrap();
        let resolved = matcher.resolve(&pkg_key(&meta), &meta, None, 32).unwrap();
        assert_eq!(resolved.mode, ScheduleMode::Exclusive);
        assert_eq!(resolved.mode_source, ModeSource::Heuristic);
        assert!(resolved.quiet_host);
        assert_eq!(resolved.build_kind, BuildKind::ExclusivePgo);

        // Also verify preConfigurePhases alone (without profilingPhase body) triggers PGO.
        let phase_only_json = serde_json::json!({
            "pname": "firefox-unwrapped",
            "version": "162.0.2",
            "preConfigurePhases": ["configurePhase", "buildPhase", "profilingPhase"],
            "requiredSystemFeatures": ["big-parallel"]
        })
        .to_string();
        let phase_only_raw = build_aterm(
            &[("out", out_path, "", "")],
            &[
                ("__json", &phase_only_json),
                ("builder", builder),
                ("name", "firefox-unwrapped-162.0.2"),
                ("out", out_path),
                ("system", "x86_64-linux"),
            ],
        );
        let phase_only_meta = parse_drv_str(
            DrvPath::from(
                "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-firefox-unwrapped-162.0.2.drv",
            ),
            &phase_only_raw,
        )
        .unwrap();
        assert!(phase_only_meta.has_pgo_markers);
        let phase_only_resolved = matcher
            .resolve(&pkg_key(&phase_only_meta), &phase_only_meta, None, 32)
            .unwrap();
        assert_eq!(phase_only_resolved.mode, ScheduleMode::Exclusive);
        assert!(phase_only_resolved.quiet_host);
    }

    #[test]
    fn parses_structured_attrs_cuda_and_rocm_input_arrays() {
        let cuda_json = serde_json::json!({
            "name": "python3.13-torch-2.6.0",
            "pname": "torch",
            "version": "2.6.0",
            "nativeBuildInputs": [
                "/nix/store/11111111111111111111111111111111-cmake-3.31.5",
                ["/nix/store/22222222222222222222222222222222-cuda_nvcc-12.8.93", null]
            ],
            "buildInputs": [
                "/nix/store/33333333333333333333333333333333-cuda_cudart-12.8.90"
            ]
        })
        .to_string();
        let cuda_raw = build_aterm(
            &[(
                "out",
                "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-python3.13-torch-2.6.0",
                "",
                "",
            )],
            &[("__json", &cuda_json)],
        );
        let cuda = parse_drv_str(
            DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-python3.13-torch-2.6.0.drv"),
            &cuda_raw,
        )
        .unwrap();
        assert_eq!(cuda.pname, "torch");
        assert_eq!(cuda.version, "2.6.0");
        assert_eq!(cuda.accelerator, Accelerator::Cuda);
        assert_eq!(pkg_key(&cuda).as_str(), "python3-torch+cuda");

        let rocm_json = serde_json::json!({
            "name": "python3.13-torch-2.6.0",
            "pname": "torch",
            "version": "2.6.0",
            "nativeBuildInputs": [
                "/nix/store/11111111111111111111111111111111-cmake-3.31.5"
            ],
            "buildInputs": [
                "/nix/store/44444444444444444444444444444444-clr-6.3.2"
            ]
        })
        .to_string();
        let rocm_raw = build_aterm(
            &[(
                "out",
                "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-python3.13-torch-2.6.0",
                "",
                "",
            )],
            &[("__json", &rocm_json)],
        );
        let rocm = parse_drv_str(
            DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-python3.13-torch-2.6.0.drv"),
            &rocm_raw,
        )
        .unwrap();
        assert_eq!(rocm.accelerator, Accelerator::Rocm);
        assert_eq!(pkg_key(&rocm).as_str(), "python3-torch+rocm");

        // `.NET coreclr` and empty GPU arrays/false flags must never false-match.
        let dotnet_json = serde_json::json!({
            "name": "dotnet-app-1.0",
            "pname": "dotnet-app",
            "version": "1.0",
            "cudaCapabilities": [],
            "rocmTargets": [],
            "cudaSupport": false,
            "rocmSupport": false,
            "buildInputs": [
                "/nix/store/55555555555555555555555555555555-dotnet-coreclr-9.0"
            ]
        })
        .to_string();
        let dotnet_raw = build_aterm(
            &[(
                "out",
                "/nix/store/cccccccccccccccccccccccccccccccc-dotnet-app-1.0",
                "",
                "",
            )],
            &[("__json", &dotnet_json)],
        );
        let dotnet = parse_drv_str(
            DrvPath::from("/nix/store/cccccccccccccccccccccccccccccccc-dotnet-app-1.0.drv"),
            &dotnet_raw,
        )
        .unwrap();
        assert_eq!(dotnet.accelerator, Accelerator::None);
    }

    #[test]
    fn parses_structured_attrs_fod_and_distinguishes_floating_ca() {
        let fod_json = serde_json::json!({
            "name": "vendor-tarball-1.4.0",
            "pname": "vendor-tarball",
            "version": "1.4.0",
            "outputHash": "sha256-deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdead=",
            "outputHashAlgo": "sha256",
            "outputHashMode": "recursive"
        })
        .to_string();
        let fod_tuple_raw = build_aterm(
            &[(
                "out",
                "/nix/store/11111111111111111111111111111111-vendor-tarball-1.4.0",
                "r:sha256",
                "0123456789abcdef",
            )],
            &[("__json", &fod_json)],
        );
        let fod_tuple = parse_drv_str(
            DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-vendor-tarball-1.4.0.drv"),
            &fod_tuple_raw,
        )
        .unwrap();
        assert!(fod_tuple.is_fod);
        assert_eq!(fod_tuple.pname, "vendor-tarball");
        assert_eq!(fod_tuple.version, "1.4.0");
        assert_eq!(pkg_key(&fod_tuple).as_str(), "fod:vendor-tarball");

        // Unpacked `outputHash` detects FOD even when ATerm output tuple omits hash fields.
        let fod_env_only_raw = build_aterm(
            &[(
                "out",
                "/nix/store/11111111111111111111111111111111-vendor-tarball-1.4.0",
                "",
                "",
            )],
            &[("__json", &fod_json)],
        );
        let fod_env_only = parse_drv_str(
            DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-vendor-tarball-1.4.0.drv"),
            &fod_env_only_raw,
        )
        .unwrap();
        assert!(fod_env_only.is_fod);

        let matcher = PolicyMatcher::new(&PolicyConfig::default()).unwrap();
        let resolved = matcher
            .resolve(&pkg_key(&fod_env_only), &fod_env_only, None, 32)
            .unwrap();
        assert_eq!(resolved.mode, ScheduleMode::Fetch);

        // Structured-attrs floating CA sets `__contentAddressed` + `outputHashAlgo` without `outputHash`.
        let ca_json = serde_json::json!({
            "__contentAddressed": true,
            "name": "hello-2.12",
            "pname": "hello",
            "version": "2.12",
            "outputHashAlgo": "sha256",
            "outputHashMode": "recursive"
        })
        .to_string();
        let ca_raw = build_aterm(&[("out", "", "r:sha256", "")], &[("__json", &ca_json)]);
        let ca_meta = parse_drv_str(
            DrvPath::from("/nix/store/cccccccccccccccccccccccccccccccc-hello-2.12.drv"),
            &ca_raw,
        )
        .unwrap();
        assert!(!ca_meta.is_fod);
        assert_eq!(ca_meta.pname, "hello");
        assert_eq!(ca_meta.version, "2.12");
    }

    #[test]
    fn malformed_and_non_object_structured_attrs_fail_soft() {
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-sample-1.2.3.drv");
        for bad_json in [
            "{not valid json",
            "[1, 2, 3]",
            "\"plain string\"",
            "42",
            "null",
            "true",
            "",
        ] {
            let raw = build_aterm(
                &[(
                    "out",
                    "/nix/store/11111111111111111111111111111111-sample-1.2.3",
                    "",
                    "",
                )],
                &[("__json", bad_json), ("name", "sample-1.2.3")],
            );
            let meta = parse_drv_str(drv.clone(), &raw).unwrap();
            assert_eq!(meta.name, "sample-1.2.3");
            assert_eq!(meta.pname, "sample");
            assert_eq!(meta.version, "1.2.3");
            assert!(!meta.is_fod);
            assert!(!meta.has_pgo_markers);
        }

        // Nested `__json` inside `__json` must never recurse or clobber the top-level entry.
        let nested_json = serde_json::json!({
            "__json": "{\"pname\":\"injected\"}",
            "pname": "outer-pkg",
            "version": "2.0"
        })
        .to_string();
        let raw = build_aterm(
            &[(
                "out",
                "/nix/store/11111111111111111111111111111111-outer-pkg-2.0",
                "",
                "",
            )],
            &[("__json", &nested_json), ("name", "outer-pkg-2.0")],
        );
        let meta = parse_drv_str(drv, &raw).unwrap();
        assert_eq!(meta.pname, "outer-pkg");
        assert_eq!(meta.version, "2.0");
        assert_eq!(meta.env.get("__json").unwrap(), &nested_json);
    }

    #[test]
    fn preserves_top_level_env_keys_and_projects_structured_values() {
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-demo-3.1.drv");
        let out_path = "/nix/store/11111111111111111111111111111111-demo-3.1";
        let builder = "/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash-5.2/bin/bash";
        let json = serde_json::json!({
            "builder": "/wrong/builder",
            "name": "wrong-name-0.0",
            "out": { "path": "/wrong/out" },
            "outputs": { "out": out_path, "dev": "/nix/store/22222222222222222222222222222222-demo-3.1-dev" },
            "system": "aarch64-linux",
            "pname": "demo",
            "version": "3.1",
            "flagTrue": true,
            "flagFalse": false,
            "jobs": 8,
            "nested": ["a", ["b", 3, true, false, null, { "ignored": true }], "", "c"],
            "nullAttr": null,
            "objAttr": { "k": "v" }
        })
        .to_string();

        let raw = build_aterm(
            &[("out", out_path, "", "")],
            &[
                ("__json", &json),
                ("builder", builder),
                ("name", "demo-3.1"),
                ("out", out_path),
                ("outputs", "out dev"),
                ("pname", ""),
                ("system", "x86_64-linux"),
            ],
        );
        let meta = parse_drv_str(drv.clone(), &raw).unwrap();

        assert_eq!(meta.env.get("builder").unwrap(), builder);
        assert_eq!(meta.env.get("name").unwrap(), "demo-3.1");
        assert_eq!(meta.env.get("out").unwrap(), out_path);
        assert_eq!(meta.env.get("outputs").unwrap(), "out dev");
        assert_eq!(meta.env.get("system").unwrap(), "x86_64-linux");
        // Empty top-level `pname` is populated from `__json`.
        assert_eq!(meta.pname, "demo");
        assert_eq!(meta.version, "3.1");
        assert_eq!(meta.env.get("flagTrue").unwrap(), "1");
        assert_eq!(meta.env.get("flagFalse").unwrap(), "");
        assert_eq!(meta.env.get("jobs").unwrap(), "8");
        assert_eq!(meta.env.get("nested").unwrap(), "a b 3 1 c");
        assert!(!meta.env.contains_key("nullAttr"));
        assert!(!meta.env.contains_key("objAttr"));

        // When top-level `env` omits `outputs`, an object-valued `__json.outputs` is ignored cleanly.
        let raw_no_top_outputs = build_aterm(
            &[("out", out_path, "", "")],
            &[("__json", &json), ("out", out_path)],
        );
        let meta_no_top = parse_drv_str(drv, &raw_no_top_outputs).unwrap();
        assert_eq!(meta_no_top.env.get("out").unwrap(), out_path);
        assert!(!meta_no_top.env.contains_key("outputs"));
    }

    #[test]
    fn parses_drv_with_version_and_structured_attrs() {
        let drv = DrvPath::from("/nix/store/cccccccccccccccccccccccccccccccc-dyn-pgo-2.4.drv");
        let json = serde_json::json!({
            "__structuredAttrs": true,
            "name": "dyn-pgo-2.4",
            "pname": "dyn-pgo",
            "version": "2.4",
            "preConfigurePhases": ["configurePhase", "profilingPhase"],
            "requiredSystemFeatures": ["big-parallel"]
        })
        .to_string();
        let raw = format!(
            r#"DrvWithVersion("xp-dyn-drv",[("out","","r:sha256","")],[("/nix/store/dddddddddddddddddddddddddddddddd-gen.drv",(["out"],[("drv",(["out"],[]))]))],[],"x86_64-linux","/bin/sh",[],[("__json","{}")])"#,
            aterm_escape(&json)
        );

        let meta = parse_drv_str(drv, &raw).unwrap();
        assert!(!meta.is_fod);
        assert_eq!(meta.name, "dyn-pgo-2.4");
        assert_eq!(meta.pname, "dyn-pgo");
        assert_eq!(meta.version, "2.4");
        assert!(meta.has_pgo_markers);
        assert_eq!(
            meta.required_system_features,
            vec!["big-parallel".to_owned()]
        );
        assert_eq!(
            meta.input_drvs[&DrvPath::from("/nix/store/dddddddddddddddddddddddddddddddd-gen.drv")],
            vec!["out".to_owned(), "drv".to_owned()]
        );
    }

    #[test]
    fn structured_attrs_wrapped_derivation_preserves_wrapped_pkg_key() {
        let drv = DrvPath::from(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-libreoffice-26.8.3.1-wrapped.drv",
        );
        let out_path = "/nix/store/11111111111111111111111111111111-libreoffice-26.8.3.1-wrapped";

        for version in ["26.8.3.1", "26.8.3.1-wrapped"] {
            let json = serde_json::json!({
                "__structuredAttrs": true,
                "name": "libreoffice-26.8.3.1-wrapped",
                "pname": "libreoffice",
                "version": version,
                "outputs": { "out": out_path }
            })
            .to_string();
            let raw = build_aterm(
                &[("out", out_path, "", "")],
                &[
                    ("__json", &json),
                    ("name", "libreoffice-26.8.3.1-wrapped"),
                    ("out", out_path),
                ],
            );
            let meta = parse_drv_str(drv.clone(), &raw).unwrap();
            assert_eq!(meta.pname, "libreoffice");
            assert_eq!(meta.version, version);
            assert_eq!(
                pkg_key(&meta).as_str(),
                "libreoffice-wrapped",
                "expected libreoffice-wrapped for structuredAttrs version={version:?}"
            );
        }
    }
}
