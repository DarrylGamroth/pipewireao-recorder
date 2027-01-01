use std::process::Command;

fn recorder() -> Command {
    Command::new(env!("CARGO_BIN_EXE_record-stream"))
}

#[test]
fn discovery_needs_no_server() {
    let help = recorder().arg("--help").output().unwrap();
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("stdin"));
    let version = recorder().arg("--version").output().unwrap();
    assert!(version.status.success());
    assert_eq!(
        String::from_utf8(version.stdout).unwrap().trim(),
        concat!("record-stream ", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn preflight_validates_without_creating_a_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profile.json");
    let data = include_str!("../examples/two-feeds.json");
    std::fs::write(&path, data).unwrap();
    let check = || recorder().arg("--check").arg(&path).output().unwrap();
    let valid = check();
    assert!(valid.status.success(), "{valid:?}");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    for invalid in [
        data.replace("trace", "grid"),
        data.replace("max_input_bytes", "unknown"),
        " ".repeat(1024 * 1024 + 1),
    ] {
        std::fs::write(&path, invalid).unwrap();
        assert!(!check().status.success());
    }
}

#[test]
fn invalid_duration_leaves_no_directory() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("capture");
    let result = recorder()
        .arg("examples/two-feeds.json")
        .arg(&root)
        .args(["recorder-test", "0"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(!root.exists());
}
