//! Guards against Cargo.lock drifting from workspace `Cargo.toml` / train pins
//! (which breaks `cargo build --workspace --locked`), regressing `siwx-oidc-auth`
//! back to a sibling `path` dependency, or resolving duplicate `aqua-auth` copies.

use std::path::{Path, PathBuf};

const EXPECTED_AQUA_AUTH_SOURCE: &str =
    "git+https://github.com/inblockio/aqua-auth?tag=v0.9.1#a5c4205b2242ddf157c4c47cadb15cf38da9e508";
const EXPECTED_SIWX_OIDC_SOURCE: &str =
    "git+https://github.com/inblockio/siwx-oidc?rev=a6008d94d269e39cd80b5adb64d88e59a113ee4a#a6008d94d269e39cd80b5adb64d88e59a113ee4a";

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("crates/aqua-matrix-agent must sit two directories below the workspace root")
        .to_path_buf()
}

fn is_40_hex(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn check_aqua_auth_manifest_dep(
    manifest_label: &str,
    dep: &toml::Value,
    locked_source: &str,
) -> Result<(), String> {
    let table = dep
        .as_table()
        .ok_or_else(|| format!("{manifest_label}: aqua-auth dependency must be a table"))?;
    let git = table
        .get("git")
        .and_then(toml::Value::as_str)
        .ok_or_else(|| format!("{manifest_label}: aqua-auth dependency is missing `git`"))?;
    let tag = table
        .get("tag")
        .and_then(toml::Value::as_str)
        .ok_or_else(|| format!("{manifest_label}: aqua-auth dependency is missing `tag`"))?;

    let expected_prefix = format!("git+{git}?tag={tag}#");
    if !locked_source.starts_with(&expected_prefix) {
        return Err(format!(
            "{manifest_label} expects `{expected_prefix}<40-hex>`, but Cargo.lock pins `{locked_source}`"
        ));
    }
    let commit = &locked_source[expected_prefix.len()..];
    if !is_40_hex(commit) {
        return Err(format!(
            "Cargo.lock aqua-auth source `{locked_source}` does not end with a 40-hex commit hash"
        ));
    }
    Ok(())
}

fn check_siwx_oidc_manifest_dep(
    manifest_label: &str,
    dep: &toml::Value,
    locked_source: &str,
) -> Result<(), String> {
    let table = dep
        .as_table()
        .ok_or_else(|| format!("{manifest_label}: siwx-oidc-auth dependency must be a table"))?;
    if table.contains_key("path") {
        return Err(format!(
            "{manifest_label}: siwx-oidc-auth must be a git pin, not a sibling path dependency"
        ));
    }
    let git = table
        .get("git")
        .and_then(toml::Value::as_str)
        .ok_or_else(|| format!("{manifest_label}: siwx-oidc-auth dependency is missing `git`"))?;
    if !git.starts_with("https://") {
        return Err(format!(
            "{manifest_label}: siwx-oidc-auth `git` URL `{git}` must use `https://`"
        ));
    }
    let rev = table
        .get("rev")
        .and_then(toml::Value::as_str)
        .ok_or_else(|| format!("{manifest_label}: siwx-oidc-auth dependency is missing `rev`"))?;
    if !is_40_hex(rev) {
        return Err(format!(
            "{manifest_label}: siwx-oidc-auth `rev` `{rev}` must be a full 40-hex commit hash"
        ));
    }

    let expected_source = format!("git+{git}?rev={rev}#{rev}");
    if locked_source != expected_source {
        return Err(format!(
            "{manifest_label} expects `{expected_source}`, but Cargo.lock pins `{locked_source}`"
        ));
    }
    Ok(())
}

fn verify_lock_pin_consistency(
    lock_toml: &str,
    workspace_cargo_toml: &str,
    expected_aqua_auth_source: &str,
    expected_siwx_oidc_source: &str,
) -> Result<(), String> {
    let lock: toml::Value =
        toml::from_str(lock_toml).map_err(|e| format!("failed to parse Cargo.lock: {e}"))?;
    let packages = lock
        .get("package")
        .and_then(toml::Value::as_array)
        .ok_or_else(|| "Cargo.lock missing [[package]] array".to_string())?;

    let aqua_auth_pkgs: Vec<&toml::Value> = packages
        .iter()
        .filter(|pkg| pkg.get("name").and_then(toml::Value::as_str) == Some("aqua-auth"))
        .collect();
    if aqua_auth_pkgs.len() != 1 {
        return Err(format!(
            "expected exactly 1 aqua-auth entry in Cargo.lock, found {}",
            aqua_auth_pkgs.len()
        ));
    }

    let aqua_auth_source = aqua_auth_pkgs[0]
        .get("source")
        .and_then(toml::Value::as_str)
        .ok_or_else(|| "Cargo.lock aqua-auth entry is missing `source`".to_string())?;
    if aqua_auth_source != expected_aqua_auth_source {
        return Err(format!(
            "Cargo.lock aqua-auth source `{aqua_auth_source}` does not match expected `{expected_aqua_auth_source}`"
        ));
    }

    let root_manifest: toml::Value = toml::from_str(workspace_cargo_toml)
        .map_err(|e| format!("failed to parse workspace Cargo.toml: {e}"))?;
    let ws_deps = root_manifest
        .get("workspace")
        .and_then(|w| w.get("dependencies"));

    if let Some(ws_dep) = ws_deps.and_then(|d| d.get("aqua-auth")) {
        check_aqua_auth_manifest_dep(
            "workspace Cargo.toml [workspace.dependencies]",
            ws_dep,
            aqua_auth_source,
        )?;
    }

    let siwx_ws_dep = ws_deps
        .and_then(|d| d.get("siwx-oidc-auth"))
        .ok_or_else(|| {
            "workspace Cargo.toml missing [workspace.dependencies].siwx-oidc-auth".to_string()
        })?;

    let siwx_pkgs: Vec<&toml::Value> = packages
        .iter()
        .filter(|pkg| pkg.get("name").and_then(toml::Value::as_str) == Some("siwx-oidc-auth"))
        .collect();
    if siwx_pkgs.len() != 1 {
        return Err(format!(
            "expected exactly 1 siwx-oidc-auth entry in Cargo.lock, found {}",
            siwx_pkgs.len()
        ));
    }

    let siwx_source = siwx_pkgs[0]
        .get("source")
        .and_then(toml::Value::as_str)
        .ok_or_else(|| "Cargo.lock siwx-oidc-auth entry is missing `source`".to_string())?;
    if siwx_source != expected_siwx_oidc_source {
        return Err(format!(
            "Cargo.lock siwx-oidc-auth source `{siwx_source}` does not match expected `{expected_siwx_oidc_source}`"
        ));
    }

    check_siwx_oidc_manifest_dep(
        "workspace Cargo.toml [workspace.dependencies]",
        siwx_ws_dep,
        siwx_source,
    )?;

    let siwx_deps = siwx_pkgs[0]
        .get("dependencies")
        .and_then(toml::Value::as_array)
        .ok_or_else(|| "Cargo.lock siwx-oidc-auth missing dependencies".to_string())?;
    let has_plain_aqua_auth = siwx_deps
        .iter()
        .any(|d| d.as_str() == Some("aqua-auth"));
    if !has_plain_aqua_auth {
        return Err(
            "Cargo.lock siwx-oidc-auth should depend on unambiguous `aqua-auth`".to_string(),
        );
    }

    Ok(())
}

#[test]
fn workspace_cargo_lock_matches_train_and_siwx_oidc_git_pin() {
    let root = workspace_root();
    let workspace_toml_text = std::fs::read_to_string(root.join("Cargo.toml"))
        .expect("read workspace Cargo.toml");
    let lock_text = std::fs::read_to_string(root.join("Cargo.lock"))
        .expect("read workspace Cargo.lock");

    verify_lock_pin_consistency(
        &lock_text,
        &workspace_toml_text,
        EXPECTED_AQUA_AUTH_SOURCE,
        EXPECTED_SIWX_OIDC_SOURCE,
    )
    .expect("Cargo.lock aqua-auth and siwx-oidc-auth pins must be unique and consistent with workspace Cargo.toml");
}

#[test]
fn validator_rejects_duplicate_aqua_auth_entries() {
    let dup_lock = r#"
[[package]]
name = "aqua-auth"
version = "0.9.0"
source = "git+https://github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111"

[[package]]
name = "aqua-auth"
version = "0.9.0"
source = "git+ssh://git@github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111"

[[package]]
name = "siwx-oidc-auth"
version = "0.2.0"
source = "git+https://github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222"
dependencies = ["aqua-auth"]
"#;
    let manifest = r#"
[workspace.dependencies]
siwx-oidc-auth = { git = "https://github.com/inblockio/siwx-oidc", rev = "2222222222222222222222222222222222222222" }
"#;
    let err = verify_lock_pin_consistency(
        dup_lock,
        manifest,
        "git+https://github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111",
        "git+https://github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222",
    )
    .unwrap_err();
    assert!(err.contains("expected exactly 1 aqua-auth entry"), "{err}");
}

#[test]
fn validator_rejects_siwx_oidc_path_dependency() {
    let lock = r#"
[[package]]
name = "aqua-auth"
version = "0.9.0"
source = "git+https://github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111"

[[package]]
name = "siwx-oidc-auth"
version = "0.2.0"
source = "git+https://github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222"
dependencies = ["aqua-auth"]
"#;
    let path_manifest = r#"
[workspace.dependencies]
siwx-oidc-auth = { path = "../siwx-oidc/siwx-oidc-auth" }
"#;
    let err = verify_lock_pin_consistency(
        lock,
        path_manifest,
        "git+https://github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111",
        "git+https://github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222",
    )
    .unwrap_err();
    assert!(err.contains("not a sibling path dependency"), "{err}");
}

#[test]
fn validator_rejects_siwx_oidc_rev_drift_between_lock_and_manifest() {
    let stale_lock = r#"
[[package]]
name = "aqua-auth"
version = "0.9.0"
source = "git+https://github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111"

[[package]]
name = "siwx-oidc-auth"
version = "0.2.0"
source = "git+https://github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222"
dependencies = ["aqua-auth"]
"#;
    let bumped_manifest = r#"
[workspace.dependencies]
siwx-oidc-auth = { git = "https://github.com/inblockio/siwx-oidc", rev = "3333333333333333333333333333333333333333" }
"#;
    let err = verify_lock_pin_consistency(
        stale_lock,
        bumped_manifest,
        "git+https://github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111",
        "git+https://github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222",
    )
    .unwrap_err();
    assert!(
        err.contains("expects `git+https://github.com/inblockio/siwx-oidc?rev=3333333333333333333333333333333333333333#"),
        "{err}"
    );
}

#[test]
fn validator_rejects_aqua_auth_tag_drift_in_workspace_manifest() {
    let stale_lock = r#"
[[package]]
name = "aqua-auth"
version = "0.9.0"
source = "git+https://github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111"

[[package]]
name = "siwx-oidc-auth"
version = "0.2.0"
source = "git+https://github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222"
dependencies = ["aqua-auth"]
"#;
    let bumped_manifest = r#"
[workspace.dependencies]
aqua-auth = { git = "https://github.com/inblockio/aqua-auth", tag = "v0.0.2" }
siwx-oidc-auth = { git = "https://github.com/inblockio/siwx-oidc", rev = "2222222222222222222222222222222222222222" }
"#;
    let err = verify_lock_pin_consistency(
        stale_lock,
        bumped_manifest,
        "git+https://github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111",
        "git+https://github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222",
    )
    .unwrap_err();
    assert!(
        err.contains("expects `git+https://github.com/inblockio/aqua-auth?tag=v0.0.2#"),
        "{err}"
    );
}

#[test]
fn validator_rejects_git_url_scheme_mismatch() {
    let ssh_lock = r#"
[[package]]
name = "aqua-auth"
version = "0.9.0"
source = "git+ssh://git@github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111"

[[package]]
name = "siwx-oidc-auth"
version = "0.2.0"
source = "git+https://github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222"
dependencies = ["aqua-auth"]
"#;
    let manifest = r#"
[workspace.dependencies]
aqua-auth = { git = "https://github.com/inblockio/aqua-auth", tag = "v0.0.1" }
siwx-oidc-auth = { git = "https://github.com/inblockio/siwx-oidc", rev = "2222222222222222222222222222222222222222" }
"#;
    let err = verify_lock_pin_consistency(
        ssh_lock,
        manifest,
        "git+ssh://git@github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111",
        "git+https://github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222",
    )
    .unwrap_err();
    assert!(err.contains("expects `git+https://"), "{err}");

    let ssh_siwx_lock = r#"
[[package]]
name = "aqua-auth"
version = "0.9.0"
source = "git+https://github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111"

[[package]]
name = "siwx-oidc-auth"
version = "0.2.0"
source = "git+ssh://git@github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222"
dependencies = ["aqua-auth"]
"#;
    let ssh_siwx_manifest = r#"
[workspace.dependencies]
siwx-oidc-auth = { git = "ssh://git@github.com/inblockio/siwx-oidc", rev = "2222222222222222222222222222222222222222" }
"#;
    let err = verify_lock_pin_consistency(
        ssh_siwx_lock,
        ssh_siwx_manifest,
        "git+https://github.com/inblockio/aqua-auth?tag=v0.0.1#1111111111111111111111111111111111111111",
        "git+ssh://git@github.com/inblockio/siwx-oidc?rev=2222222222222222222222222222222222222222#2222222222222222222222222222222222222222",
    )
    .unwrap_err();
    assert!(err.contains("must use `https://`"), "{err}");
}
