use assert_cmd::Command;
use serde_json::Value;
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::PathBuf;
use tempfile::TempDir;

#[cfg(unix)]
mod dir_permissions;
#[cfg(unix)]
mod loopback;

fn unique_temp_dir(label: &str) -> (PathBuf, TempDir) {
    let dir = tempfile::Builder::new()
        .prefix(&format!("hooklinesinker-cli-{label}-"))
        .tempdir()
        .unwrap();
    (dir.path().join("root"), dir)
}

fn hooklinesinker_isolated(temp: &std::path::Path) -> Command {
    let mut cmd = Command::cargo_bin("hooklinesinker").unwrap();
    cmd.env("XDG_STATE_HOME", temp);
    cmd.env("HOME", temp.join("home"));
    cmd.env("XDG_DATA_HOME", temp.join("data"));
    cmd.env_remove("CLAUDE_CONFIG_DIR");
    cmd.env_remove("XDG_CONFIG_HOME");
    cmd.env_remove("OPENCODE_CONFIG_DIR");
    cmd.env_remove("KILO_CONFIG_DIR");
    cmd.env_remove("PI_CODING_AGENT_DIR");
    cmd.env_remove("QWEN_HOME");
    cmd.env_remove("KIMI_CODE_HOME");
    cmd.env_remove("GOOSE_PATH_ROOT");
    cmd.env_remove("COPILOT_HOME");
    cmd
}

fn install_isolated(temp: &std::path::Path) {
    let output = hooklinesinker_isolated(temp)
        .args(["install", "--consumer", "test"])
        .output()
        .unwrap();
    assert!(output.status.success());
}

#[test]
fn version_reports_protocol_one() {
    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .args(["version", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["protocol"], 1);
    assert!(value["version"].as_str().is_some());
}

#[test]
fn standard_version_flag_reports_the_package_version() {
    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .arg("--version")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("hooklinesinker {}\n", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn command_help_describes_the_primary_actions() {
    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .arg("--help")
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    for text in [
        "Own agent status hooks and serve normalized session state",
        "List running sessions, refresh tmux terminals, retain one, or delete every session record",
        "Register a consumer and activate this binary",
        "Install, inspect, or remove agent hooks",
    ] {
        assert!(stdout.contains(text), "help omitted {text:?}");
    }
}

#[test]
fn invalid_agent_is_rejected_by_clap() {
    Command::cargo_bin("hooklinesinker")
        .unwrap()
        .args(["ingest", "--agent", "other", "--event", "start"])
        .assert()
        .failure();
}

#[test]
fn plain_version_prints_human_readable_line() {
    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .args(["version"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        stdout,
        format!(
            "hooklinesinker {} (protocol 1)\n",
            env!("CARGO_PKG_VERSION")
        )
    );
}

#[test]
fn plain_sessions_and_consumers_report_empty_state() {
    let (temp, _temp_dir) = unique_temp_dir("plain-empty");
    let sessions = hooklinesinker_isolated(&temp)
        .args(["sessions"])
        .output()
        .unwrap();
    assert!(sessions.status.success());
    assert_eq!(
        String::from_utf8(sessions.stdout).unwrap(),
        "no running sessions\n"
    );

    let consumers = hooklinesinker_isolated(&temp)
        .args(["consumers"])
        .output()
        .unwrap();
    assert!(consumers.status.success());
    assert_eq!(
        String::from_utf8(consumers.stdout).unwrap(),
        "no registered consumers\n"
    );
}

#[test]
fn hooks_status_reports_missing_before_install() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-status-missing");
    let output = hooklinesinker_isolated(&temp)
        .args(["hooks", "status", "--agent", "codex", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["protocol"], 1);
    assert_eq!(value["agent"], "codex");
    assert_eq!(value["state"], "missing");
    assert_eq!(value["entries"], serde_json::json!([]));
}

#[test]
fn hooks_install_writes_claude_settings_with_the_stable_binary_path() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-install-claude");
    install_isolated(&temp);
    let output = hooklinesinker_isolated(&temp)
        .env("PATH", &temp)
        .args(["hooks", "install", "--agent", "claude"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let settings_path = temp.join("home/.claude/settings.json");
    let settings: Value =
        serde_json::from_str(&std::fs::read_to_string(&settings_path).unwrap()).unwrap();
    let command = settings["hooks"]["SessionStart"][0]["hooks"][0]["command"]
        .as_str()
        .unwrap();
    assert!(command.contains("hooklinesinker"));
    assert!(command.ends_with("ingest --agent claude --event SessionStart"));

    let status_output = hooklinesinker_isolated(&temp)
        .env("PATH", &temp)
        .args(["hooks", "status", "--agent", "claude", "--json"])
        .output()
        .unwrap();
    assert!(status_output.status.success());
    let status: Value = serde_json::from_slice(&status_output.stdout).unwrap();
    assert_eq!(status["state"], "installed");
    assert_eq!(status["entries"].as_array().unwrap().len(), 12);
}

#[cfg(unix)]
#[test]
fn claude_interrupt_registration_tracks_the_native_version() {
    let (temp, _temp_dir) = unique_temp_dir("claude-interrupt-version");
    install_isolated(&temp);
    let claude = temp.join("claude");
    let empty_path = temp.join("empty-bin");
    std::fs::create_dir(&empty_path).unwrap();

    let command = |path: &std::path::Path, args: &[&str]| {
        hooklinesinker_isolated(&temp)
            .env("PATH", path)
            .args(args)
            .assert()
            .success()
            .get_output()
            .stdout
            .clone()
    };
    let write_version = |version| {
        std::fs::write(
            &claude,
            format!("#!/bin/sh\nprintf '%s\\n' '{version} (Claude Code)'\n"),
        )
        .unwrap();
        std::fs::set_permissions(&claude, std::fs::Permissions::from_mode(0o700)).unwrap();
    };
    let status = |path: &std::path::Path| -> Value {
        let bytes = command(path, &["hooks", "status", "--agent", "claude", "--json"]);
        serde_json::from_slice(&bytes).unwrap()
    };
    let hook_config = || -> Value {
        let bytes = std::fs::read(temp.join("home/.claude/settings.json")).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    };

    write_version("2.1.335");
    command(&temp, &["hooks", "install", "--agent", "claude"]);
    let interrupt = &hook_config()["hooks"]["Interrupt"][0]["hooks"][0]["command"];
    assert!(interrupt.as_str().unwrap().ends_with("--event Interrupt"));
    assert_eq!(status(&temp)["state"], "installed");

    command(&empty_path, &["hooks", "install", "--agent", "claude"]);
    assert_eq!(
        &hook_config()["hooks"]["Interrupt"][0]["hooks"][0]["command"],
        interrupt
    );
    assert_eq!(status(&empty_path)["state"], "installed");

    write_version("2.1.334");
    assert_eq!(status(&temp)["state"], "drifted");
    command(&temp, &["hooks", "install", "--agent", "claude"]);
    let config = hook_config();
    assert!(config["hooks"]["SessionStart"].is_array());
    assert!(config["hooks"].get("Interrupt").is_none());
    assert_eq!(status(&temp)["state"], "installed");
}

#[test]
fn hooks_install_writes_droid_hooks_json_with_no_hooks_wrapper() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-install-droid");
    install_isolated(&temp);
    let output = hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "droid"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let hooks_path = temp.join("home/.factory/hooks.json");
    let value: Value =
        serde_json::from_str(&std::fs::read_to_string(&hooks_path).unwrap()).unwrap();
    let command = value["SessionStart"][0]["hooks"][0]["command"]
        .as_str()
        .unwrap();
    assert!(command.ends_with("ingest --agent droid --event SessionStart"));
    assert!(value.get("hooks").is_none());
}

#[test]
fn hooks_install_honors_qwen_home_override() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-install-qwen-home");
    install_isolated(&temp);
    let qwen_home = temp.join("custom-qwen-home");
    let output = hooklinesinker_isolated(&temp)
        .env("QWEN_HOME", &qwen_home)
        .args(["hooks", "install", "--agent", "qwen"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let settings_path = qwen_home.join("settings.json");
    let settings: Value =
        serde_json::from_str(&std::fs::read_to_string(&settings_path).unwrap()).unwrap();
    let command = settings["hooks"]["SessionStart"][0]["hooks"][0]["command"]
        .as_str()
        .unwrap();
    assert!(command.ends_with("ingest --agent qwen --event SessionStart"));
}

#[test]
fn hooks_accept_home_relative_configs_under_the_callers_home() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-home-relative");
    let home = temp.join("home");
    let run = |args: &[&str]| {
        let output = hooklinesinker_isolated(&temp)
            .env_remove("XDG_DATA_HOME")
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        output
    };
    run(&["install", "--consumer", "test"]);
    run(&["hooks", "install", "--agent", "claude"]);

    let binary = home.join(".local/share/hooklinesinker/bin/hooklinesinker");
    let settings_path = home.join(".claude/settings.json");
    let settings = std::fs::read_to_string(&settings_path).unwrap().replace(
        binary.to_str().unwrap(),
        "~/.local/share/hooklinesinker/bin/hooklinesinker",
    );
    std::fs::write(&settings_path, &settings).unwrap();

    for agent in ["opencode", "kilo"] {
        run(&["hooks", "install", "--agent", agent]);
        let path = home.join(format!(".config/{agent}/plugins/hooklinesinker-{agent}.ts"));
        let plugin = std::fs::read_to_string(&path).unwrap()
            .replace(&serde_json::to_string(&binary).unwrap(), "join(homedir(), \".local/share/hooklinesinker/bin/hooklinesinker\")")
            .replace("import { spawn } from \"node:child_process\";", "import { spawn } from \"node:child_process\";\nimport { homedir } from \"node:os\";\nimport { join } from \"node:path\";");
        std::fs::write(&path, &plugin).unwrap();
        let status = run(&["hooks", "status", "--agent", agent, "--json"]);
        let value: Value = serde_json::from_slice(&status.stdout).unwrap();
        assert_eq!(value["state"], "installed", "{agent}");
        run(&["hooks", "install", "--agent", agent]);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), plugin);
    }
    let status = run(&["hooks", "status", "--agent", "claude", "--json"]);
    let value: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(value["state"], "installed");
    run(&["hooks", "install", "--agent", "claude"]);
    assert_eq!(std::fs::read_to_string(&settings_path).unwrap(), settings);
}

#[test]
fn hooks_install_writes_the_opencode_plugin_and_reports_it() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-install-opencode");
    install_isolated(&temp);
    let config_dir = temp.join("custom-opencode");
    let output = hooklinesinker_isolated(&temp)
        .env("OPENCODE_CONFIG_DIR", &config_dir)
        .args(["hooks", "install", "--agent", "opencode"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let plugin = config_dir.join("plugins/hooklinesinker-opencode.ts");
    let text = std::fs::read_to_string(&plugin).unwrap();
    assert!(text.contains("--agent"), "{text}");
    assert!(
        !text.contains("__HOOKLINESINKER_BIN__"),
        "placeholder survived"
    );

    let status = hooklinesinker_isolated(&temp)
        .env("OPENCODE_CONFIG_DIR", &config_dir)
        .args(["hooks", "status", "--agent", "opencode", "--json"])
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(value["state"], "installed");
    assert_eq!(value["path"], plugin.to_str().unwrap());
}

#[test]
fn opencode_config_dir_falls_back_to_xdg_config_home() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-install-opencode-xdg");
    install_isolated(&temp);
    let xdg_config = temp.join("xdg-config");
    let output = hooklinesinker_isolated(&temp)
        .env("XDG_CONFIG_HOME", &xdg_config)
        .args(["hooks", "install", "--agent", "opencode"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(
        xdg_config
            .join("opencode/plugins/hooklinesinker-opencode.ts")
            .exists(),
        "OPENCODE_CONFIG_DIR must fall back to XDG_CONFIG_HOME/opencode"
    );
}

#[test]
fn hooks_install_writes_the_kilo_plugin_and_reports_it() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-install-kilo");
    install_isolated(&temp);
    let config_dir = temp.join("custom-kilo");
    let output = hooklinesinker_isolated(&temp)
        .env("KILO_CONFIG_DIR", &config_dir)
        .args(["hooks", "install", "--agent", "kilo"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let plugin = config_dir.join("plugins/hooklinesinker-kilo.ts");
    let text = std::fs::read_to_string(&plugin).unwrap();
    assert!(text.contains("--agent"), "{text}");
    assert!(
        !text.contains("__HOOKLINESINKER_BIN__"),
        "placeholder survived"
    );

    let status = hooklinesinker_isolated(&temp)
        .env("KILO_CONFIG_DIR", &config_dir)
        .args(["hooks", "status", "--agent", "kilo", "--json"])
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(value["state"], "installed");
    assert_eq!(value["path"], plugin.to_str().unwrap());
}

#[test]
fn kilo_config_dir_falls_back_to_xdg_config_home() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-install-kilo-xdg");
    install_isolated(&temp);
    let xdg_config = temp.join("xdg-config");
    let output = hooklinesinker_isolated(&temp)
        .env("XDG_CONFIG_HOME", &xdg_config)
        .args(["hooks", "install", "--agent", "kilo"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(
        xdg_config
            .join("kilo/plugins/hooklinesinker-kilo.ts")
            .exists(),
        "KILO_CONFIG_DIR must fall back to XDG_CONFIG_HOME/kilo"
    );
}

#[test]
fn hooks_install_writes_the_pi_extension_and_reports_it() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-install-pi");
    install_isolated(&temp);
    let agent_dir = temp.join("custom-pi");
    let output = hooklinesinker_isolated(&temp)
        .env("PI_CODING_AGENT_DIR", &agent_dir)
        .args(["hooks", "install", "--agent", "pi"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let extension = agent_dir.join("extensions/hooklinesinker-pi.ts");
    let text = std::fs::read_to_string(&extension).unwrap();
    assert!(text.contains("--agent"), "{text}");
    assert!(
        !text.contains("__HOOKLINESINKER_BIN__"),
        "placeholder survived"
    );

    let status = hooklinesinker_isolated(&temp)
        .env("PI_CODING_AGENT_DIR", &agent_dir)
        .args(["hooks", "status", "--agent", "pi", "--json"])
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(value["state"], "installed");

    let uninstall = hooklinesinker_isolated(&temp)
        .env("PI_CODING_AGENT_DIR", &agent_dir)
        .args(["hooks", "uninstall", "--agent", "pi"])
        .output()
        .unwrap();
    assert!(uninstall.status.success());
    assert!(!extension.exists(), "uninstall left the extension behind");
}

#[test]
fn hooks_install_honors_kimi_code_home_override() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-install-kimi-home");
    install_isolated(&temp);
    let kimi_home = temp.join("custom-kimi-home");
    let output = hooklinesinker_isolated(&temp)
        .env("KIMI_CODE_HOME", &kimi_home)
        .args(["hooks", "install", "--agent", "kimi"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let config_path = kimi_home.join("config.toml");
    let text = std::fs::read_to_string(&config_path).unwrap();
    assert!(text.contains("ingest --agent kimi --event SessionStart"));
}

#[test]
fn claude_config_dir_overrides_install_status_doctor_and_uninstall() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-claude-config-dir");
    install_isolated(&temp);

    let home_claude = temp.join("home/.claude");
    let alt_claude = temp.join("alt-claude");
    std::fs::create_dir_all(&home_claude).unwrap();
    std::fs::create_dir_all(&alt_claude).unwrap();

    let home_settings_path = home_claude.join("settings.json");
    let alt_settings_path = alt_claude.join("settings.json");
    let home_original = r#"{"theme":"home-only"}"#;
    let alt_original = r#"{"theme":"alt-only"}"#;
    std::fs::write(&home_settings_path, home_original).unwrap();
    std::fs::write(&alt_settings_path, alt_original).unwrap();

    let install = hooklinesinker_isolated(&temp)
        .env("CLAUDE_CONFIG_DIR", &alt_claude)
        .args(["hooks", "install", "--agent", "claude"])
        .output()
        .unwrap();
    assert!(install.status.success());
    assert_eq!(
        std::fs::read_to_string(&home_settings_path).unwrap(),
        home_original
    );
    let alt_installed: Value =
        serde_json::from_slice(&std::fs::read(&alt_settings_path).unwrap()).unwrap();
    assert_eq!(alt_installed["theme"], "alt-only");
    assert!(alt_installed["hooks"]["SessionStart"].is_array());

    let status = hooklinesinker_isolated(&temp)
        .env("CLAUDE_CONFIG_DIR", &alt_claude)
        .args(["hooks", "status", "--agent", "claude", "--json"])
        .output()
        .unwrap();
    assert!(status.status.success());
    let status_json: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status_json["state"], "installed");
    assert_eq!(status_json["path"].as_str(), alt_settings_path.to_str());

    let doctor = hooklinesinker_isolated(&temp)
        .env("CLAUDE_CONFIG_DIR", &alt_claude)
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    assert!(doctor.status.success());
    let doctor_json: Value = serde_json::from_slice(&doctor.stdout).unwrap();
    let hook_check = doctor_json["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "hook_status")
        .unwrap();
    assert_eq!(hook_check["ok"], true);
    assert!(
        hook_check["detail"]
            .as_str()
            .unwrap()
            .contains("claude=installed")
    );

    let default_status = hooklinesinker_isolated(&temp)
        .args(["hooks", "status", "--agent", "claude", "--json"])
        .output()
        .unwrap();
    assert!(default_status.status.success());
    let default_status_json: Value = serde_json::from_slice(&default_status.stdout).unwrap();
    assert_eq!(default_status_json["state"], "missing");
    assert_eq!(
        default_status_json["path"].as_str(),
        home_settings_path.to_str()
    );

    let uninstall = hooklinesinker_isolated(&temp)
        .env("CLAUDE_CONFIG_DIR", &alt_claude)
        .args(["hooks", "uninstall", "--agent", "claude"])
        .output()
        .unwrap();
    assert!(uninstall.status.success());
    assert_eq!(
        std::fs::read_to_string(&home_settings_path).unwrap(),
        home_original
    );
    let alt_after: Value =
        serde_json::from_slice(&std::fs::read(&alt_settings_path).unwrap()).unwrap();
    assert_eq!(alt_after["theme"], "alt-only");
    assert_eq!(alt_after["hooks"], serde_json::json!({}));

    let default_install = hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "claude"])
        .output()
        .unwrap();
    assert!(default_install.status.success());
    let home_installed: Value =
        serde_json::from_slice(&std::fs::read(&home_settings_path).unwrap()).unwrap();
    assert_eq!(home_installed["theme"], "home-only");
    assert!(home_installed["hooks"]["SessionStart"].is_array());
    let alt_still_intact: Value =
        serde_json::from_slice(&std::fs::read(&alt_settings_path).unwrap()).unwrap();
    assert_eq!(alt_still_intact, alt_after);
}

#[test]
fn claude_config_dir_rejects_relative_path() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-claude-config-dir-relative");
    install_isolated(&temp);

    let output = hooklinesinker_isolated(&temp)
        .env("CLAUDE_CONFIG_DIR", "relative/claude")
        .args(["hooks", "status", "--agent", "claude"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("CLAUDE_CONFIG_DIR must be an absolute path"),
        "stderr: {stderr}"
    );
}

#[test]
fn relative_configuration_roots_are_rejected() {
    let (temp, _temp_dir) = unique_temp_dir("relative-roots");
    let sessions = hooklinesinker_isolated(&temp)
        .env("XDG_STATE_HOME", "relative-state")
        .args(["sessions"])
        .output()
        .unwrap();
    assert!(!sessions.status.success());
    assert!(
        String::from_utf8(sessions.stderr)
            .unwrap()
            .contains("XDG_STATE_HOME must be an absolute path")
    );

    let hooks = hooklinesinker_isolated(&temp)
        .env("QWEN_HOME", "relative-qwen")
        .args(["hooks", "status", "--agent", "qwen"])
        .output()
        .unwrap();
    assert!(!hooks.status.success());
    assert!(
        String::from_utf8(hooks.stderr)
            .unwrap()
            .contains("QWEN_HOME must be an absolute path")
    );
}

#[test]
fn hooks_uninstall_removes_what_hooks_install_wrote() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-uninstall");
    install_isolated(&temp);
    hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "codex"])
        .output()
        .unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["hooks", "uninstall", "--agent", "codex"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let status_output = hooklinesinker_isolated(&temp)
        .args(["hooks", "status", "--agent", "codex", "--json"])
        .output()
        .unwrap();
    let status: Value = serde_json::from_slice(&status_output.stdout).unwrap();
    assert_eq!(status["state"], "missing");
}

#[test]
fn install_accepts_optional_sink() {
    let (temp, _temp_dir) = unique_temp_dir("install-sink");
    let output = hooklinesinker_isolated(&temp)
        .args([
            "install",
            "--consumer",
            "juggler",
            "--sink",
            "http://127.0.0.1:7483/hook",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());

    let consumer_files: Vec<_> = std::fs::read_dir(temp.join("hooklinesinker/consumers"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(consumer_files.len(), 1);
    let record: Value =
        serde_json::from_slice(&std::fs::read(&consumer_files[0]).unwrap()).unwrap();
    assert_eq!(record["name"], "juggler");
    assert_eq!(record["capabilities"], serde_json::json!(["status"]));
    assert_eq!(record["sink"], "http://127.0.0.1:7483/hook");
}

#[test]
fn install_activates_a_versioned_binary_behind_a_stable_symlink() {
    let (temp, _temp_dir) = unique_temp_dir("install-activates");
    let output = hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "juggler"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let bin_path = temp.join("data/hooklinesinker/bin/hooklinesinker");
    let metadata = std::fs::symlink_metadata(&bin_path).unwrap();
    assert!(metadata.file_type().is_symlink());
    let target = std::fs::read_link(&bin_path).unwrap();
    assert!(!target.is_absolute());

    let expected_version = env!("CARGO_PKG_VERSION");
    let version_binary = temp
        .join("data/hooklinesinker/versions")
        .join(expected_version)
        .join("hooklinesinker");
    assert!(version_binary.exists());

    let (_, checks) = doctor_checks(&temp);
    assert_eq!(
        check_detail(&checks, "active_version_target"),
        format!("v{expected_version} (protocol 1)")
    );
}

fn deployed_copy(temp: &std::path::Path) -> PathBuf {
    deployed_copy_named(temp, "hooklinesinker")
}

fn deployed_copy_named(temp: &std::path::Path, name: &str) -> PathBuf {
    let deployed = temp.join("opt/bin").join(name);
    std::fs::create_dir_all(deployed.parent().unwrap()).unwrap();
    std::fs::copy(assert_cmd::cargo::cargo_bin("hooklinesinker"), &deployed).unwrap();
    deployed
}

fn doctor_checks(temp: &std::path::Path) -> (i64, Vec<Value>) {
    let output = hooklinesinker_isolated(temp)
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    (
        value["exitCode"].as_i64().unwrap(),
        value["checks"].as_array().unwrap().clone(),
    )
}

fn check_detail(checks: &[Value], name: &str) -> String {
    checks.iter().find(|c| c["name"] == name).unwrap()["detail"]
        .as_str()
        .unwrap()
        .to_string()
}

#[cfg(unix)]
#[test]
fn install_declares_a_deployed_executable_that_hooks_and_doctor_accept() {
    let (temp, _temp_dir) = unique_temp_dir("install-executable");
    let deployed = deployed_copy(&temp);
    let install = hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "rollout", "--executable"])
        .arg(&deployed)
        .output()
        .unwrap();
    assert!(install.status.success(), "{install:?}");
    let uid = std::fs::metadata(&deployed).unwrap().uid();
    let install_output = String::from_utf8(install.stdout).unwrap();
    assert!(install_output.contains("declared executable owner "));
    assert!(install_output.contains(&format!("UID {uid}")));
    let declaration: Value = serde_json::from_slice(
        &std::fs::read(temp.join("hooklinesinker/executable.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(declaration["owner_uid"], uid);
    let hooks = hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "claude"])
        .output()
        .unwrap();
    assert!(hooks.status.success(), "{hooks:?}");

    let settings: Value = serde_json::from_str(
        &std::fs::read_to_string(temp.join("home/.claude/settings.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        settings["hooks"]["Stop"][0]["hooks"][0]["command"],
        format!("{} ingest --agent claude --event Stop", deployed.display())
    );
    let status = hooklinesinker_isolated(&temp)
        .args(["hooks", "status", "--agent", "claude", "--json"])
        .output()
        .unwrap();
    let status: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status["state"], "installed");

    let (exit_code, checks) = doctor_checks(&temp);
    assert_eq!(exit_code, 0, "{checks:?}");
    let detail = check_detail(&checks, "active_executable");
    assert!(detail.starts_with(&format!(
        "{} (declared with install --executable, owner ",
        deployed.display()
    )));
    assert!(detail.contains(&format!("UID {uid}")));
    assert_eq!(
        check_detail(&checks, "active_version_target"),
        format!("v{} (protocol 1)", env!("CARGO_PKG_VERSION"))
    );
    assert!(
        std::fs::symlink_metadata(temp.join("data/hooklinesinker/bin/hooklinesinker")).is_err(),
        "declaring an executable must not create a private copy"
    );
}

#[test]
fn a_consumer_installing_after_a_declaration_keeps_the_deployed_executable() {
    let (temp, _temp_dir) = unique_temp_dir("install-keeps-executable");
    let deployed = deployed_copy(&temp);
    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "rollout", "--executable"])
        .arg(&deployed)
        .assert()
        .success();

    let output = hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "ringleader"])
        .output()
        .unwrap();

    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8(output.stdout)
            .unwrap()
            .contains(&format!("executable {}", deployed.display()))
    );
    let (_, checks) = doctor_checks(&temp);
    assert!(
        check_detail(&checks, "active_executable").starts_with(&deployed.display().to_string())
    );
}

#[test]
fn hooks_from_the_private_copy_drift_once_an_executable_is_declared() {
    let (temp, _temp_dir) = unique_temp_dir("install-executable-drift");
    install_isolated(&temp);
    hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "claude"])
        .assert()
        .success();
    let deployed = deployed_copy(&temp);
    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "test", "--executable"])
        .arg(&deployed)
        .assert()
        .success();

    let (exit_code, checks) = doctor_checks(&temp);

    assert_eq!(exit_code, 1);
    assert!(check_detail(&checks, "hook_status").contains("claude hooks are drifted"));
}

#[test]
fn no_executable_returns_to_the_private_copy() {
    let (temp, _temp_dir) = unique_temp_dir("install-no-executable");
    let deployed = deployed_copy(&temp);
    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "test", "--executable"])
        .arg(&deployed)
        .assert()
        .success();

    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "test", "--no-executable"])
        .assert()
        .success();

    let private = temp.join("data/hooklinesinker/bin/hooklinesinker");
    let (_, checks) = doctor_checks(&temp);
    assert_eq!(
        check_detail(&checks, "active_executable"),
        format!(
            "{} (private copy; no executable declared)",
            private.display()
        )
    );
    assert!(private.exists());
}

#[test]
fn switching_declared_executables_with_different_basenames_replaces_claude_hooks_and_keeps_foreign_entries()
 {
    let (temp, _temp_dir) = unique_temp_dir("install-executable-switch-basename");
    let first = deployed_copy_named(&temp, "hls-alpha");
    let second = deployed_copy_named(&temp, "hls-beta");
    let settings_path = temp.join("home/.claude/settings.json");
    std::fs::create_dir_all(settings_path.parent().unwrap()).unwrap();
    let foreign_keep = serde_json::json!({
        "hooks": [{"type": "command", "command": "echo keep", "timeout": 5}]
    });
    let foreign_same_basename = serde_json::json!({
        "hooks": [{
            "type": "command",
            "command": "/elsewhere/hls-alpha ingest --agent claude --event Stop",
            "timeout": 5
        }]
    });
    std::fs::write(
        &settings_path,
        serde_json::json!({
            "permissions": {"allow": ["Bash(ls:*)"]},
            "hooks": {
                "Stop": [foreign_keep, foreign_same_basename]
            }
        })
        .to_string(),
    )
    .unwrap();

    let claude_state = || -> String {
        let output = hooklinesinker_isolated(&temp)
            .args(["hooks", "status", "--agent", "claude", "--json"])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone();
        let value: Value = serde_json::from_slice(&output).unwrap();
        value["state"].as_str().unwrap().to_string()
    };
    let install_claude = || {
        hooklinesinker_isolated(&temp)
            .args(["hooks", "install", "--agent", "claude"])
            .assert()
            .success();
    };

    install_isolated(&temp);
    install_claude();
    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "test", "--executable"])
        .arg(&first)
        .assert()
        .success();
    assert_eq!(claude_state(), "drifted");
    install_claude();

    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "test", "--executable"])
        .arg(&second)
        .assert()
        .success();
    std::fs::remove_file(&first).unwrap();
    assert_eq!(claude_state(), "drifted");
    install_claude();

    let settings: Value =
        serde_json::from_str(&std::fs::read_to_string(&settings_path).unwrap()).unwrap();
    assert_eq!(settings["permissions"]["allow"][0], "Bash(ls:*)");
    let stop = settings["hooks"]["Stop"].as_array().unwrap();
    assert_eq!(stop.len(), 3);
    assert_eq!(stop[0], foreign_keep);
    assert_eq!(stop[1], foreign_same_basename);
    assert_eq!(
        stop[2]["hooks"][0]["command"],
        format!("{} ingest --agent claude --event Stop", second.display())
    );

    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "test", "--no-executable"])
        .assert()
        .success();
    assert!(!temp.join("hooklinesinker/executable.json").exists());
    assert_eq!(claude_state(), "drifted");

    hooklinesinker_isolated(&temp)
        .args(["uninstall", "--consumer", "test"])
        .assert()
        .success();
    let settings_after: Value =
        serde_json::from_str(&std::fs::read_to_string(&settings_path).unwrap()).unwrap();
    assert_eq!(settings_after["permissions"]["allow"][0], "Bash(ls:*)");
    assert_eq!(
        settings_after["hooks"]["Stop"],
        serde_json::json!([foreign_keep, foreign_same_basename])
    );
    assert!(!temp.join("hooklinesinker/executable.json").exists());
    assert!(!temp.join("hooklinesinker/executable-history.json").exists());
}

#[test]
fn a_relative_executable_is_declared_by_its_absolute_path() {
    let (temp, _temp_dir) = unique_temp_dir("install-relative-executable");
    deployed_copy(&temp);
    let expected = std::fs::canonicalize(&temp)
        .unwrap()
        .join("opt/bin/hooklinesinker");
    hooklinesinker_isolated(&temp)
        .current_dir(&temp)
        .args([
            "install",
            "--consumer",
            "test",
            "--executable",
            "opt/bin/hooklinesinker",
        ])
        .assert()
        .success();

    let (exit_code, checks) = doctor_checks(&temp);
    assert_eq!(exit_code, 0, "{checks:?}");
    assert!(
        check_detail(&checks, "active_executable").starts_with(&format!(
            "{} (declared with install --executable",
            expected.display()
        ))
    );
}

#[test]
fn a_refused_executable_registers_no_consumer() {
    let (temp, _temp_dir) = unique_temp_dir("install-missing-executable");
    let output = hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "test", "--executable"])
        .arg(temp.join("missing/hooklinesinker"))
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("not usable")
    );
    let consumers = hooklinesinker_isolated(&temp)
        .args(["consumers", "--json"])
        .output()
        .unwrap();
    let consumers: Value = serde_json::from_slice(&consumers.stdout).unwrap();
    assert_eq!(consumers["consumers"], serde_json::json!([]));
}

#[test]
fn doctor_fails_when_the_declared_executable_is_gone() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-declared-gone");
    let deployed = deployed_copy(&temp);
    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "test", "--executable"])
        .arg(&deployed)
        .assert()
        .success();
    std::fs::remove_file(&deployed).unwrap();

    let (exit_code, checks) = doctor_checks(&temp);

    assert_eq!(exit_code, 1);
    assert_eq!(
        check_detail(&checks, "active_executable"),
        format!(
            "{} (declared with install --executable, but missing or not an executable file)",
            deployed.display()
        )
    );
    assert!(check_detail(&checks, "active_version_target").contains("not usable"));
}

#[cfg(unix)]
fn write_fake_cli_binary(path: &std::path::Path, version: &str, protocol: u16) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(
        path,
        format!("#!/bin/sh\necho '{{\"protocol\":{protocol},\"version\":\"{version}\"}}'\n"),
    )
    .unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[cfg(unix)]
#[test]
fn a_failed_consumer_write_reports_the_saved_declaration() {
    let (temp, _temp_dir) = unique_temp_dir("partial-executable-registration");
    let deployed = temp.join("opt/bin/hooklinesinker");
    write_fake_cli_binary(&deployed, "1.8.0", 1);
    std::fs::create_dir_all(temp.join("hooklinesinker/consumers/rollout.json")).unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args([
            "install",
            "--consumer",
            "rollout",
            "--no-sink",
            "--executable",
        ])
        .arg(&deployed)
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    let declaration: Value = serde_json::from_slice(
        &std::fs::read(temp.join("hooklinesinker/executable.json")).unwrap(),
    )
    .unwrap();
    let uid = std::fs::metadata(&deployed).unwrap().uid();
    assert_eq!(declaration["owner_uid"], uid);
    assert!(
        stderr.contains(&format!(
            "{} was declared with owner UID {uid}",
            deployed.display()
        )),
        "{stderr}"
    );
}

#[cfg(unix)]
#[test]
fn a_legacy_declaration_records_the_owner_on_explicit_registration() {
    let (temp, _temp_dir) = unique_temp_dir("legacy-executable-owner");
    let deployed = temp.join("opt/bin/hooklinesinker");
    write_fake_cli_binary(&deployed, "1.8.0", 1);
    let declaration = temp.join("hooklinesinker/executable.json");
    std::fs::create_dir_all(declaration.parent().unwrap()).unwrap();
    let legacy = serde_json::json!({"executable": deployed}).to_string();
    std::fs::write(&declaration, &legacy).unwrap();

    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "rollout"])
        .assert()
        .success();
    assert_eq!(std::fs::read_to_string(&declaration).unwrap(), legacy);

    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "rollout", "--executable"])
        .arg(&deployed)
        .assert()
        .success();
    let saved: Value = serde_json::from_slice(&std::fs::read(&declaration).unwrap()).unwrap();
    assert_eq!(
        saved["owner_uid"],
        std::fs::metadata(&deployed).unwrap().uid()
    );
}

#[cfg(unix)]
#[test]
fn a_changed_executable_owner_is_refused_before_probing() {
    let (temp, _temp_dir) = unique_temp_dir("changed-executable-owner");
    let deployed = temp.join("opt/bin/hooklinesinker");
    write_fake_cli_binary(&deployed, "1.8.0", 1);
    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "rollout", "--executable"])
        .arg(&deployed)
        .assert()
        .success();

    let current_uid = std::fs::metadata(&deployed).unwrap().uid();
    let prior_uid = current_uid.wrapping_add(1);
    let declaration = temp.join("hooklinesinker/executable.json");
    let before = serde_json::json!({"executable": deployed, "owner_uid": prior_uid}).to_string();
    std::fs::write(&declaration, &before).unwrap();
    std::fs::write(
        &deployed,
        "#!/bin/sh\n: > \"$0.probed\"\necho '{\"protocol\":1,\"version\":\"1.8.0\"}'\n",
    )
    .unwrap();

    let reason = format!("executable owner changed from UID {prior_uid} to UID {current_uid}");
    for args in [
        vec!["install", "--consumer", "juggler"],
        vec![
            "install",
            "--consumer",
            "rollout",
            "--executable",
            deployed.to_str().unwrap(),
        ],
        vec!["hooks", "install", "--agent", "claude"],
    ] {
        let output = hooklinesinker_isolated(&temp).args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(&reason), "{args:?}: {stderr}");
    }
    let (exit_code, checks) = doctor_checks(&temp);
    assert_eq!(exit_code, 1);
    for name in ["active_executable", "active_version_target"] {
        assert!(check_detail(&checks, name).contains(&reason), "{checks:?}");
    }
    assert_eq!(std::fs::read_to_string(&declaration).unwrap(), before);
    assert!(!deployed.with_extension("probed").exists());
}

#[cfg(unix)]
#[test]
fn doctor_and_hooks_install_fail_after_declared_executable_drifts_to_protocol_2() {
    let (temp, _temp_dir) = unique_temp_dir("declared-drift-proto2");
    let deployed = temp.join("opt/bin/hooklinesinker");
    write_fake_cli_binary(&deployed, "1.8.0", 1);
    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "rollout", "--executable"])
        .arg(&deployed)
        .assert()
        .success();
    hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "claude"])
        .assert()
        .success();

    let claude_settings = temp.join("home/.claude/settings.json");
    let original_hooks = std::fs::read_to_string(&claude_settings).unwrap();

    write_fake_cli_binary(&deployed, "2.0.0", 2);

    let (exit_code, checks) = doctor_checks(&temp);
    assert_eq!(exit_code, 1, "{checks:?}");
    let version_check = checks
        .iter()
        .find(|c| c["name"] == "active_version_target")
        .unwrap();
    assert_eq!(version_check["ok"], false, "{version_check:?}");
    let detail = version_check["detail"].as_str().unwrap();
    assert!(
        detail.contains("protocol 2") && detail.contains("incompatible with protocol 1"),
        "{detail}"
    );

    let hooks_install = hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "claude"])
        .output()
        .unwrap();
    assert_eq!(hooks_install.status.code(), Some(1), "{hooks_install:?}");
    let stderr = String::from_utf8(hooks_install.stderr).unwrap();
    assert!(
        stderr.contains("protocol 2") && stderr.contains("incompatible with protocol 1"),
        "{stderr}"
    );
    assert_eq!(
        std::fs::read_to_string(&claude_settings).unwrap(),
        original_hooks,
        "refused hooks install must leave existing hook configuration unchanged"
    );

    let replacement = temp.join("opt/bin/hooklinesinker-v1");
    write_fake_cli_binary(&replacement, "1.8.0", 1);
    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "rollout", "--executable"])
        .arg(&replacement)
        .assert()
        .success();
    hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "claude"])
        .assert()
        .success();
    let (repaired_exit, repaired_checks) = doctor_checks(&temp);
    assert_eq!(repaired_exit, 0, "{repaired_checks:?}");
}

#[cfg(unix)]
#[test]
fn install_executable_refuses_existing_protocol_2_private_installation() {
    use std::os::unix::fs::PermissionsExt;
    let (temp, _temp_dir) = unique_temp_dir("proto2-private-refuses-declare");
    let data_root = temp.join("data/hooklinesinker");
    let state_root = temp.join("hooklinesinker");
    let version_dir = data_root.join("versions/2.0.0");
    let bin_dir = data_root.join("bin");
    let consumers_dir = state_root.join("consumers");
    std::fs::create_dir_all(&version_dir).unwrap();
    std::fs::create_dir_all(&bin_dir).unwrap();
    std::fs::create_dir_all(&consumers_dir).unwrap();
    std::fs::set_permissions(&data_root, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&state_root, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&consumers_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

    let private_target = version_dir.join("hooklinesinker");
    write_fake_cli_binary(&private_target, "2.0.0", 2);
    std::fs::write(version_dir.join("protocol"), "2").unwrap();
    let private_link = bin_dir.join("hooklinesinker");
    let link_target = PathBuf::from("../versions/2.0.0/hooklinesinker");
    std::os::unix::fs::symlink(&link_target, &private_link).unwrap();

    let proto2_consumer = consumers_dir.join("proto2.json");
    let proto2_json = r#"{"name":"proto2","protocol":2,"capabilities":["status"]}"#;
    std::fs::write(&proto2_consumer, proto2_json).unwrap();
    std::fs::set_permissions(&proto2_consumer, std::fs::Permissions::from_mode(0o600)).unwrap();

    let proto1_candidate = temp.join("opt/bin/hooklinesinker-p1");
    write_fake_cli_binary(&proto1_candidate, "1.8.0", 1);

    let declare = hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "proto1", "--executable"])
        .arg(&proto1_candidate)
        .output()
        .unwrap();
    assert_eq!(declare.status.code(), Some(1), "{declare:?}");
    let stderr = String::from_utf8(declare.stderr).unwrap();
    assert!(
        stderr.contains("candidate protocol 1 is incompatible with active protocol 2"),
        "{stderr}"
    );

    assert_eq!(
        std::fs::read_to_string(&proto2_consumer).unwrap(),
        proto2_json
    );
    assert!(!consumers_dir.join("proto1.json").exists());
    assert!(!state_root.join("executable.json").exists());
    assert_eq!(std::fs::read_link(&private_link).unwrap(), link_target);
    let active_probe = std::process::Command::new(&private_link)
        .args(["version", "--json"])
        .output()
        .unwrap();
    assert!(active_probe.status.success(), "{active_probe:?}");
    let probed: Value = serde_json::from_slice(&active_probe.stdout).unwrap();
    assert_eq!(probed["protocol"], 2);
}

#[cfg(unix)]
#[test]
fn install_executable_and_no_executable_refuse_existing_protocol_2_declaration() {
    use std::os::unix::fs::PermissionsExt;
    let (temp, _temp_dir) = unique_temp_dir("proto2-declaration-refuses-p1");
    let state_root = temp.join("hooklinesinker");
    let consumers_dir = state_root.join("consumers");
    std::fs::create_dir_all(&consumers_dir).unwrap();
    std::fs::set_permissions(&state_root, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&consumers_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

    let proto2_bin = temp.join("opt/bin/hooklinesinker-p2");
    write_fake_cli_binary(&proto2_bin, "2.0.0", 2);
    let declaration_path = state_root.join("executable.json");
    let declaration_json = serde_json::json!({ "executable": proto2_bin }).to_string();
    std::fs::write(&declaration_path, &declaration_json).unwrap();
    std::fs::set_permissions(&declaration_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let proto2_consumer = consumers_dir.join("proto2.json");
    let proto2_json = r#"{"name":"proto2","protocol":2,"capabilities":["status"]}"#;
    std::fs::write(&proto2_consumer, proto2_json).unwrap();
    std::fs::set_permissions(&proto2_consumer, std::fs::Permissions::from_mode(0o600)).unwrap();

    let proto1_bin = temp.join("opt/bin/hooklinesinker-p1");
    write_fake_cli_binary(&proto1_bin, "1.8.0", 1);

    for args in [
        vec![
            "install",
            "--consumer",
            "proto1",
            "--executable",
            proto1_bin.to_str().unwrap(),
        ],
        vec!["install", "--consumer", "proto1", "--no-executable"],
    ] {
        let output = hooklinesinker_isolated(&temp).args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains("candidate protocol 1 is incompatible with active protocol 2"),
            "{args:?}: {stderr}"
        );
    }

    assert_eq!(
        std::fs::read_to_string(&declaration_path).unwrap(),
        declaration_json
    );
    assert_eq!(
        std::fs::read_to_string(&proto2_consumer).unwrap(),
        proto2_json
    );
    assert!(!consumers_dir.join("proto1.json").exists());
    assert!(!state_root.join("executable-history.json").exists());
    assert!(
        std::fs::symlink_metadata(temp.join("data/hooklinesinker/bin/hooklinesinker")).is_err()
    );
}

#[cfg(unix)]
#[test]
fn install_executable_refuses_surviving_protocol_2_consumer_even_with_protocol_1_private_install() {
    use std::os::unix::fs::PermissionsExt;
    let (temp, _temp_dir) = unique_temp_dir("proto1-private-surviving-proto2-consumer");
    install_isolated(&temp);

    let state_root = temp.join("hooklinesinker");
    let consumers_dir = state_root.join("consumers");
    let proto2_consumer = consumers_dir.join("proto2.json");
    let proto2_json = r#"{"name":"proto2","protocol":2,"capabilities":["status"]}"#;
    std::fs::write(&proto2_consumer, proto2_json).unwrap();
    std::fs::set_permissions(&proto2_consumer, std::fs::Permissions::from_mode(0o600)).unwrap();

    let private_link = temp.join("data/hooklinesinker/bin/hooklinesinker");
    let original_link_target = std::fs::read_link(&private_link).unwrap();
    let proto1_bin = temp.join("opt/bin/hooklinesinker-p1");
    write_fake_cli_binary(&proto1_bin, "1.8.0", 1);

    for args in [
        vec![
            "install",
            "--consumer",
            "another",
            "--executable",
            proto1_bin.to_str().unwrap(),
        ],
        vec!["install", "--consumer", "another", "--no-executable"],
    ] {
        let output = hooklinesinker_isolated(&temp).args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains("candidate protocol 1 is incompatible with active protocol 2"),
            "{args:?}: {stderr}"
        );
    }

    assert!(!state_root.join("executable.json").exists());
    assert!(!consumers_dir.join("another.json").exists());
    assert_eq!(
        std::fs::read_to_string(&proto2_consumer).unwrap(),
        proto2_json
    );
    assert!(consumers_dir.join("test.json").exists());
    assert_eq!(
        std::fs::read_link(&private_link).unwrap(),
        original_link_target
    );
}

#[test]
fn install_without_a_sink_registers_a_pull_only_consumer() {
    let (temp, _temp_dir) = unique_temp_dir("install-no-sink");
    let output = hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "ringleader"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let consumer_files: Vec<_> = std::fs::read_dir(temp.join("hooklinesinker/consumers"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(consumer_files.len(), 1);
    let record: Value =
        serde_json::from_slice(&std::fs::read(&consumer_files[0]).unwrap()).unwrap();
    assert_eq!(record["sink"], serde_json::Value::Null);
}

#[test]
fn install_rejects_an_invalid_consumer_name() {
    let (temp, _temp_dir) = unique_temp_dir("install-invalid-name");
    let output = hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "Not Valid"])
        .output()
        .unwrap();
    // Exit 1 is the application rejecting the name; clap's own usage errors are exit 2.
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        std::fs::read_dir(temp.join("hooklinesinker/consumers"))
            .map_or(0, std::iter::Iterator::count),
        0
    );
}

#[test]
fn uninstall_removes_a_registered_consumer() {
    let (temp, _temp_dir) = unique_temp_dir("uninstall");
    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "juggler"])
        .output()
        .unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["uninstall", "--consumer", "juggler"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let consumer_files: Vec<_> = std::fs::read_dir(temp.join("hooklinesinker/consumers"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(consumer_files, [] as [std::path::PathBuf; 0]);
}

#[test]
fn uninstalling_the_last_consumer_removes_the_active_symlink_but_keeps_the_version_directory() {
    let (temp, _temp_dir) = unique_temp_dir("uninstall-last-consumer");
    hooklinesinker_isolated(&temp)
        .args(["install", "--consumer", "juggler"])
        .output()
        .unwrap();
    let bin_path = temp.join("data/hooklinesinker/bin/hooklinesinker");
    assert!(bin_path.exists());
    let expected_version = env!("CARGO_PKG_VERSION");
    let version_binary = temp
        .join("data/hooklinesinker/versions")
        .join(expected_version)
        .join("hooklinesinker");

    let output = hooklinesinker_isolated(&temp)
        .args(["uninstall", "--consumer", "juggler"])
        .output()
        .unwrap();
    assert!(output.status.success());

    assert!(!bin_path.exists());
    assert!(
        version_binary.exists(),
        "version directories must survive last-consumer cleanup"
    );
}

#[test]
fn uninstall_of_a_never_registered_consumer_fails_without_teardown() {
    let (temp, _temp_dir) = unique_temp_dir("uninstall-missing");
    let output = hooklinesinker_isolated(&temp)
        .args(["uninstall", "--consumer", "never-registered"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("is not registered")
    );
}

#[test]
fn consumers_json_reports_registered_consumers() {
    let (temp, _temp_dir) = unique_temp_dir("consumers-json");
    hooklinesinker_isolated(&temp)
        .args([
            "install",
            "--consumer",
            "juggler",
            "--sink",
            "http://127.0.0.1:7483/hook",
        ])
        .output()
        .unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["consumers", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["protocol"], 1);
    let consumers = value["consumers"].as_array().unwrap();
    assert_eq!(consumers.len(), 1);
    assert_eq!(consumers[0]["name"], "juggler");
}

#[test]
fn consumers_json_reports_an_empty_envelope_for_a_fresh_state_dir() {
    let (temp, _temp_dir) = unique_temp_dir("consumers-empty");
    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .env("XDG_STATE_HOME", &temp)
        .args(["consumers", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["protocol"], 1);
    assert_eq!(value["consumers"], serde_json::json!([]));
}

#[test]
fn doctor_json_reports_ok_for_a_fresh_state_dir() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-fresh");
    let output = hooklinesinker_isolated(&temp)
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["protocol"], 1);
    assert_eq!(value["exitCode"], 0);
    let checks = value["checks"].as_array().unwrap();
    let names: Vec<_> = checks.iter().map(|c| c["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        [
            "version",
            "permissions",
            "active_executable",
            "active_version_target",
            "consumer_parse_problems",
            "hook_status",
            "status_parse_problems",
            "dead_records",
            "last_sink_error",
            "sink_state",
            "ingest_problems",
        ]
    );
    assert!(checks.iter().all(|c| c["ok"] == true));
    assert_eq!(
        check_detail(checks, "active_version_target"),
        "not installed"
    );
    assert_eq!(check_detail(checks, "sink_state"), "no failing sinks");
    assert!(check_detail(checks, "hook_status").contains("claude=missing"));
}

#[test]
fn doctor_human_output_has_one_line_per_check() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-human");
    let output = hooklinesinker_isolated(&temp)
        .args(["doctor"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<_> = stdout.lines().collect();
    assert_eq!(lines.len(), 11);
    assert!(lines.iter().all(|line| line.starts_with('[')));
}

#[test]
fn doctor_does_not_fail_on_a_stale_sink_error() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-sink-error");
    let state_dir = private_state_dir(&temp);
    std::fs::write(
        state_dir.join("health.json"),
        serde_json::json!([
            {
                "observedAt": "2026-09-04T00:00:00Z",
                "message": "sink juggler failed: connection refused",
                "kind": {"type": "sink", "consumer": "juggler"},
            }
        ])
        .to_string(),
    )
    .unwrap();

    let last_sink_error = doctor_last_sink_error(&temp);
    assert!(last_sink_error.contains("sink juggler failed"));
}

#[test]
fn consumer_store_open_failure_is_a_sink_diagnostic_for_ingest() {
    check_consumer_store_open_failure("ingest");
}

#[test]
fn consumer_store_open_failure_is_a_sink_diagnostic_for_reset() {
    check_consumer_store_open_failure("reset");
}

fn check_consumer_store_open_failure(action: &str) {
    let (temp, _temp_dir) = unique_temp_dir(action);
    let consumers = private_state_dir(&temp).join("consumers");
    std::fs::write(&consumers, "not a directory").unwrap();
    let mut command = hooklinesinker_isolated(&temp);
    if action == "ingest" {
        command
            .args(["ingest", "--agent", "codex", "--event", "SessionStart"])
            .write_stdin(r#"{"session_id":"cli-session"}"#);
    } else {
        command.args(["sessions", "reset", "--json"]);
    }
    let output = command.output().unwrap();
    assert!(output.status.success(), "{action}: {output:?}");
    if action == "reset" {
        let reset: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(reset["problems"], serde_json::json!([]));
    }

    let sessions = hooklinesinker_isolated(&temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(sessions.status.success());
    let envelope: Value = serde_json::from_slice(&sessions.stdout).unwrap();
    assert_eq!(envelope["problems"], serde_json::json!([]), "{action}");

    let (exit_code, checks) = doctor_checks(&temp);
    assert_eq!(exit_code, 1);
    assert!(
        check_detail(&checks, "consumer_parse_problems").contains("failed to open consumer store")
    );
    assert!(check_detail(&checks, "last_sink_error").contains("failed to open consumer store"));
}

#[test]
fn consumer_lock_timeout_is_a_sink_diagnostic() {
    let (temp, _temp_dir) = unique_temp_dir("sink-consumer-lock-timeout");
    let lock_path = private_state_dir(&temp).join("consumers.lock");
    let lock = std::fs::File::create(&lock_path).unwrap();
    lock.lock().unwrap();
    let ingest = hooklinesinker_isolated(&temp)
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .write_stdin(r#"{"session_id":"cli-session"}"#)
        .output()
        .unwrap();
    assert!(ingest.status.success());
    drop(lock);

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let envelope: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(envelope["problems"], serde_json::json!([]));
    assert_eq!(
        doctor_last_sink_error(&temp),
        format!(
            "sink consumer lookup failed: timed out waiting for {}",
            lock_path.display()
        )
    );
}

// Records written before `kind` existed still parse; they classify as `other`, so doctor
// reports no sink error rather than guessing from the message text.
#[test]
fn doctor_reads_a_health_record_that_predates_the_problem_kind() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-legacy-health");
    let state_dir = private_state_dir(&temp);
    std::fs::write(
        state_dir.join("health.json"),
        serde_json::json!([
            {"observedAt": "2026-09-04T00:00:00Z", "message": "sink juggler failed: refused"}
        ])
        .to_string(),
    )
    .unwrap();

    assert_eq!(doctor_last_sink_error(&temp), "none");
}

fn doctor_last_sink_error(temp: &std::path::Path) -> String {
    let (exit_code, checks) = doctor_checks(temp);
    assert_eq!(exit_code, 0);
    check_detail(&checks, "last_sink_error")
}

#[cfg(unix)]
fn install_loopback_sink(temp: &std::path::Path) -> std::net::TcpListener {
    let listener = loopback::listen();
    hooklinesinker_isolated(temp)
        .args(["install", "--consumer", "juggler", "--sink"])
        .arg(format!("http://{}/hook", listener.local_addr().unwrap()))
        .assert()
        .success();
    listener
}

#[cfg(target_os = "macos")]
fn ingest_sink_session(temp: &std::path::Path, session: &str) {
    let output = hooklinesinker_isolated(temp)
        .current_dir(temp)
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .write_stdin(serde_json::json!({"session_id": session}).to_string())
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{error}");
    assert!(
        error.contains("sink juggler failed: sink responded with status 503"),
        "{error}"
    );
}

#[cfg(target_os = "macos")]
#[test]
fn retry_state_write_failure_is_a_sink_diagnostic() {
    struct ImmutableFile(PathBuf);

    impl Drop for ImmutableFile {
        fn drop(&mut self) {
            assert!(
                std::process::Command::new("/usr/bin/chflags")
                    .arg("nouchg")
                    .arg(&self.0)
                    .status()
                    .unwrap()
                    .success()
            );
        }
    }

    let (temp, _temp_dir) = unique_temp_dir("sink-retry-write-failure");
    let listener = install_loopback_sink(&temp);
    let state_dir = private_state_dir(&temp);
    let path = state_dir.join("sinks.json");
    std::fs::write(&path, "{}").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        std::process::Command::new("/usr/bin/chflags")
            .arg("uchg")
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    let immutable = ImmutableFile(path);

    std::thread::scope(|scope| {
        let ingest = scope.spawn(|| ingest_sink_session(&temp, "write-failure"));
        let (request, event) = loopback::accept_sink_request(&listener);
        loopback::reject_sink_request(request);
        assert_eq!(event["session"]["id"], "write-failure");
        ingest.join().unwrap();
    });

    assert!(doctor_last_sink_error(&temp).starts_with("failed to record sink states: "));
    assert_eq!(std::fs::read_to_string(&immutable.0).unwrap(), "{}");
    let health: Value =
        serde_json::from_slice(&std::fs::read(state_dir.join("health.json")).unwrap()).unwrap();
    assert!(health.as_array().unwrap().iter().any(|problem| {
        problem["message"] == "sink juggler failed: sink responded with status 503"
    }));
    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let envelope: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(envelope["problems"], serde_json::json!([]));

    drop(immutable);
}

fn write_sink_state(temp: &std::path::Path, consumer: &str, sink: &str) {
    let state_dir = private_state_dir(temp);
    let registration: Value = serde_json::from_slice(
        &std::fs::read(state_dir.join("consumers").join(format!("{consumer}.json"))).unwrap(),
    )
    .unwrap();
    std::fs::write(
        state_dir.join("sinks.json"),
        serde_json::json!({
            consumer: {
                "sink": sink,
                "registrationId": registration["registrationId"],
                "failures": 2,
                "failingSince": "2026-12-11T00:00:00Z",
                "retryAfter": "2026-12-11T00:00:30Z",
                "lastError": "timeout: receive response",
                "lastFailureAt": "2026-12-11T00:00:10Z",
            }
        })
        .to_string(),
    )
    .unwrap();
}

#[test]
fn doctor_reports_an_unreachable_legacy_registration_without_failing() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-sink-state");
    let state_dir = private_state_dir(&temp);
    let consumers_dir = state_dir.join("consumers");
    std::fs::create_dir(&consumers_dir).unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&consumers_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(
        consumers_dir.join("juggler.json"),
        r#"{"name":"juggler","protocol":1,"capabilities":["status"],"sink":"http://127.0.0.1:7483/hook"}"#,
    )
    .unwrap();
    std::fs::write(
        state_dir.join("sinks.json"),
        r#"{"juggler":{"sink":"http://127.0.0.1:7483/hook","failures":2,"failingSince":"2026-12-11T00:00:00Z","retryAfter":"2026-12-11T00:00:30Z","lastError":"timeout: receive response","lastFailureAt":"2026-12-11T00:00:10Z"}}"#,
    )
    .unwrap();

    let (exit_code, checks) = doctor_checks(&temp);

    assert_eq!(exit_code, 0);
    assert_eq!(
        check_detail(&checks, "sink_state"),
        "juggler unreachable since 2026-12-11T00:00:00Z (2 failed attempts, next attempt after 2026-12-11T00:00:30Z): timeout: receive response"
    );
}

#[test]
fn doctor_lists_no_sink_that_is_no_longer_registered_at_that_url() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-sink-moved");
    hooklinesinker_isolated(&temp)
        .args([
            "install",
            "--consumer",
            "juggler",
            "--sink",
            "http://127.0.0.1:7483/hook",
        ])
        .assert()
        .success();
    write_sink_state(&temp, "juggler", "http://127.0.0.1:9999/old");

    let (_, checks) = doctor_checks(&temp);

    assert_eq!(check_detail(&checks, "sink_state"), "no failing sinks");
}

#[test]
fn reinstalling_a_consumer_clears_its_sink_backoff() {
    let (temp, _temp_dir) = unique_temp_dir("install-clears-sink-state");
    let install = || {
        hooklinesinker_isolated(&temp)
            .args([
                "install",
                "--consumer",
                "juggler",
                "--sink",
                "http://127.0.0.1:7483/hook",
            ])
            .assert()
            .success();
    };
    install();
    write_sink_state(&temp, "juggler", "http://127.0.0.1:7483/hook");

    install();

    let sinks: Value = serde_json::from_str(
        &std::fs::read_to_string(temp.join("hooklinesinker/sinks.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(sinks, serde_json::json!({}));
}

#[test]
fn a_corrupt_sink_state_file_fails_doctor() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-sink-corrupt");
    std::fs::write(private_state_dir(&temp).join("sinks.json"), "{").unwrap();

    let (exit_code, checks) = doctor_checks(&temp);

    assert_eq!(exit_code, 1);
    assert!(check_detail(&checks, "sink_state").starts_with("failed to read sink states"));
}

fn private_state_dir(temp: &std::path::Path) -> PathBuf {
    let state_dir = temp.join("hooklinesinker");
    std::fs::create_dir_all(&state_dir).unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    state_dir
}

#[test]
fn doctor_fails_when_a_status_record_is_unparseable() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-corrupt-status");
    let status_dir = private_state_dir(&temp).join("status");
    std::fs::create_dir_all(&status_dir).unwrap();
    std::fs::write(status_dir.join("broken.json"), b"not json").unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_ne!(value["exitCode"], 0);
    assert_eq!(
        output.status.code(),
        value["exitCode"]
            .as_i64()
            .map(|c| i32::try_from(c).unwrap())
    );
    let checks = value["checks"].as_array().unwrap();
    let status_check = checks
        .iter()
        .find(|c| c["name"] == "status_parse_problems")
        .unwrap();
    assert_eq!(status_check["ok"], false);
}

#[test]
fn doctor_reports_an_unparseable_revision_clock() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-corrupt-revisions");
    std::fs::write(private_state_dir(&temp).join("revisions.json"), "{").unwrap();

    let (exit_code, checks) = doctor_checks(&temp);

    assert_eq!(exit_code, 1);
    let detail = check_detail(&checks, "status_parse_problems");
    assert!(
        detail.starts_with("failed to parse status revision clock "),
        "{detail}"
    );
    assert!(detail.contains("revisions.json"), "{detail}");
    assert!(detail.contains("EOF"), "{detail}");
}

#[test]
fn doctor_rejects_an_oversized_clock_or_a_directory_in_its_place() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-invalid-clock-file");
    let path = private_state_dir(&temp).join("revisions.json");
    let check = || {
        let (exit_code, checks) = doctor_checks(&temp);
        assert_eq!(exit_code, 1);
        let detail = check_detail(&checks, "status_parse_problems");
        assert!(detail.contains("revisions.json"), "{detail}");
        assert!(detail.contains("expected a small regular file"), "{detail}");
    };
    std::fs::create_dir(&path).unwrap();
    check();
    std::fs::remove_dir(&path).unwrap();
    std::fs::write(&path, " ".repeat(4_096)).unwrap();
    check();
}

#[test]
fn doctor_fails_when_the_health_log_is_unparseable() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-corrupt-health");
    let state_dir = private_state_dir(&temp);
    std::fs::write(state_dir.join("health.json"), b"not json").unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_ne!(value["exitCode"], 0);
    let health_check = value["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "last_sink_error")
        .unwrap();
    assert_eq!(health_check["ok"], false);
    assert!(
        health_check["detail"]
            .as_str()
            .unwrap()
            .contains("failed to read health problems")
    );
}

#[cfg(unix)]
#[test]
fn doctor_reports_insecure_state_permissions_before_repairing_them() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-permissions");
    let state_dir = temp.join("hooklinesinker");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_ne!(value["exitCode"], 0);
    let permissions_check = value["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "permissions")
        .unwrap();
    assert_eq!(permissions_check["ok"], false);
    assert!(
        permissions_check["detail"]
            .as_str()
            .unwrap()
            .contains("755")
    );
    assert_eq!(
        std::fs::metadata(state_dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
}

#[cfg(unix)]
#[test]
fn doctor_fails_when_state_root_is_a_symlink_or_regular_file() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-permissions-symlink");
    let target = temp.join("real-target");
    std::fs::create_dir_all(&target).unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::os::unix::fs::symlink(&target, temp.join("hooklinesinker")).unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    let check = value["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "permissions")
        .unwrap();
    assert_eq!(check["ok"], false);
    assert!(check["detail"].as_str().unwrap().contains("symlink"));

    let (temp_file, _temp_file_dir) = unique_temp_dir("doctor-permissions-file");
    std::fs::create_dir_all(&temp_file).unwrap();
    let state_file = temp_file.join("hooklinesinker");
    std::fs::write(&state_file, b"not a dir").unwrap();
    std::fs::set_permissions(&state_file, std::fs::Permissions::from_mode(0o700)).unwrap();

    let output = hooklinesinker_isolated(&temp_file)
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    let check = value["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "permissions")
        .unwrap();
    assert_eq!(check["ok"], false);
    assert!(
        check["detail"]
            .as_str()
            .unwrap()
            .contains("not a directory")
    );
}

#[cfg(unix)]
#[test]
fn doctor_reports_insecure_data_root_permissions_before_repairing_them() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-data-permissions");
    let data_dir = temp.join("data/hooklinesinker");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::set_permissions(&data_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

    let (exit_code, checks) = doctor_checks(&temp);
    assert_eq!(exit_code, 1);
    let check = checks
        .iter()
        .find(|check| check["name"] == "permissions")
        .unwrap();
    assert_eq!(check["ok"], false);
    let detail = check["detail"].as_str().unwrap();
    assert!(detail.contains("755"), "{detail}");
    assert!(detail.contains(&data_dir.display().to_string()), "{detail}");
    assert_eq!(
        std::fs::metadata(&data_dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
}

fn current_utc_rfc3339() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let days = secs / 86_400;
    let time = secs % 86_400;
    let hour = time / 3600;
    let minute = (time % 3600) / 60;
    let second = time % 60;
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    if month <= 2 {
        year += 1;
    }
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

#[test]
fn doctor_reports_recent_sweep_and_other_problems_while_isolating_sink_failures() {
    let now = current_utc_rfc3339();

    let (sink_temp, _sink_temp_dir) = unique_temp_dir("doctor-sink-isolated");
    let sink_state = private_state_dir(&sink_temp);
    std::fs::write(
        sink_state.join("health.json"),
        serde_json::json!([
            {
                "observedAt": now,
                "message": "sink juggler failed: connection refused",
                "kind": {"type": "sink", "consumer": "juggler"}
            },
            {
                "observedAt": now,
                "message": "sink fanout exceeded budget",
                "kind": {"type": "sinkFanout"}
            }
        ])
        .to_string(),
    )
    .unwrap();
    let (exit_code, checks) = doctor_checks(&sink_temp);
    assert_eq!(exit_code, 0, "{checks:?}");
    let ingest_check = checks
        .iter()
        .find(|c| c["name"] == "ingest_problems")
        .unwrap();
    assert_eq!(ingest_check["ok"], true);
    assert_eq!(ingest_check["detail"], "none");

    for (label, kind, msg) in [
        (
            "sweep",
            serde_json::json!({"type": "sweep"}),
            "failed to remove dead record",
        ),
        (
            "other",
            serde_json::json!({"type": "other"}),
            "unexpected state store error",
        ),
    ] {
        let (temp, _temp_dir) = unique_temp_dir(&format!("doctor-recent-{label}"));
        let state_dir = private_state_dir(&temp);
        std::fs::write(
            state_dir.join("health.json"),
            serde_json::json!([
                {
                    "observedAt": now,
                    "message": msg,
                    "kind": kind,
                }
            ])
            .to_string(),
        )
        .unwrap();
        let (exit_code, checks) = doctor_checks(&temp);
        assert_eq!(exit_code, 1, "{checks:?}");
        let ingest_check = checks
            .iter()
            .find(|c| c["name"] == "ingest_problems")
            .unwrap();
        assert_eq!(ingest_check["ok"], false);
        assert!(
            ingest_check["detail"].as_str().unwrap().contains(msg),
            "{ingest_check:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn doctor_fails_active_executable_on_broken_private_symlink_and_unsafe_declared_path() {
    let (broken_temp, _broken_temp_dir) = unique_temp_dir("doctor-broken-private-symlink");
    install_isolated(&broken_temp);
    let version_bin = broken_temp
        .join("data/hooklinesinker/versions")
        .join(env!("CARGO_PKG_VERSION"))
        .join("hooklinesinker");
    std::fs::remove_file(&version_bin).unwrap();

    let (exit_code, checks) = doctor_checks(&broken_temp);
    assert_eq!(exit_code, 1);
    let exec_check = checks
        .iter()
        .find(|c| c["name"] == "active_executable")
        .unwrap();
    assert_eq!(exec_check["ok"], false, "{exec_check:?}");
    assert!(
        exec_check["detail"]
            .as_str()
            .unwrap()
            .contains("missing or not executable"),
        "{exec_check:?}"
    );

    let (unsafe_temp, _unsafe_temp_dir) = unique_temp_dir("doctor-unsafe-declared");
    let deployed = deployed_copy(&unsafe_temp);
    hooklinesinker_isolated(&unsafe_temp)
        .args(["install", "--consumer", "test", "--executable"])
        .arg(&deployed)
        .assert()
        .success();
    std::fs::set_permissions(&deployed, std::fs::Permissions::from_mode(0o777)).unwrap();

    let (exit_code, checks) = doctor_checks(&unsafe_temp);
    assert_eq!(exit_code, 1);
    let exec_check = checks
        .iter()
        .find(|c| c["name"] == "active_executable")
        .unwrap();
    assert_eq!(exec_check["ok"], false, "{exec_check:?}");
    assert!(
        exec_check["detail"]
            .as_str()
            .unwrap()
            .contains("writable by other users"),
        "{exec_check:?}"
    );
}

#[test]
fn ingest_reports_early_return_problems_on_stderr_while_exiting_zero() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-early-stderr");
    let invalid_root = hooklinesinker_isolated(&temp)
        .env("XDG_STATE_HOME", "relative/state")
        .args(["ingest", "--agent", "claude", "--event", "Stop"])
        .write_stdin("{}")
        .output()
        .unwrap();
    assert_eq!(invalid_root.status.code(), Some(0));
    let stderr = String::from_utf8(invalid_root.stderr).unwrap();
    assert!(
        stderr.contains("ingest problem:") && stderr.contains("invalid state root"),
        "{stderr}"
    );

    std::fs::create_dir_all(&temp).unwrap();
    std::fs::write(temp.join("hooklinesinker"), b"not a dir").unwrap();
    let bad_store = hooklinesinker_isolated(&temp)
        .args(["ingest", "--agent", "claude", "--event", "Stop"])
        .write_stdin("{}")
        .output()
        .unwrap();
    assert_eq!(bad_store.status.code(), Some(0));
    let stderr = String::from_utf8(bad_store.stderr).unwrap();
    assert!(
        stderr.contains("ingest problem:") && stderr.contains("failed to open state store"),
        "{stderr}"
    );

    let (big_temp, _big_temp_dir) = unique_temp_dir("ingest-oversized-stderr");
    let oversized = vec![b'x'; 1_048_577];
    let too_big = hooklinesinker_isolated(&big_temp)
        .args(["ingest", "--agent", "claude", "--event", "Stop"])
        .write_stdin(oversized)
        .output()
        .unwrap();
    assert_eq!(too_big.status.code(), Some(0));
    let stderr = String::from_utf8(too_big.stderr).unwrap();
    assert!(
        stderr.contains("ingest problem:") && stderr.contains("stdin read failed"),
        "{stderr}"
    );
}

#[test]
fn install_help_shows_url_value_name_for_sink() {
    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .args(["install", "--help"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("--sink <URL>"), "{stdout}");
}

#[test]
fn doctor_dead_records_fails_when_state_store_is_unavailable() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-dead-records-err");
    let output = hooklinesinker_isolated(&temp)
        .env("XDG_STATE_HOME", "relative/state")
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    let dead_check = value["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "dead_records")
        .unwrap();
    assert_eq!(dead_check["ok"], false, "{dead_check:?}");
    assert!(
        dead_check["detail"]
            .as_str()
            .unwrap()
            .contains("state store unavailable"),
        "{dead_check:?}"
    );
}

fn dead_ledger_record(session_id: &str) -> String {
    serde_json::json!({
        "protocol": 1,
        "bindingId": session_id,
        "agent": "claude",
        "event": "SessionStart",
        "phase": "idle",
        "running": true,
        "observedAt": "2026-09-04T00:00:00Z",
        "session": {"id": session_id, "cwd": "/tmp", "transcriptPath": null},
        "process": {"pid": u32::MAX, "startedAt": "1970-01-01T00:00:00Z", "host": "test-host"},
        "terminal": null,
        "tmux": null,
        "git": null,
        "remoteHost": null,
    })
    .to_string()
}

#[test]
fn doctor_counts_a_dead_record_without_removing_it() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-dead-record");
    let record_path = status_dir_with_records(&temp, &["dead-session"]).join("dead-session.json");

    let output = hooklinesinker_isolated(&temp)
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["exitCode"], 0);
    let checks = value["checks"].as_array().unwrap();
    let dead_records = checks.iter().find(|c| c["name"] == "dead_records").unwrap();
    assert_eq!(dead_records["ok"], true);
    assert_eq!(dead_records["detail"], "1");
    assert!(
        record_path.exists(),
        "doctor must leave the dead record for ingest to sweep and fan out"
    );
}

#[test]
fn sessions_json_omits_a_dead_record_without_removing_it() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-dead-record");
    let record_path = status_dir_with_records(&temp, &["dead-session"]).join("dead-session.json");

    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .env("XDG_STATE_HOME", &temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["sessions"], serde_json::json!([]));
    assert!(record_path.exists());
}

#[test]
fn ingest_without_a_session_id_writes_no_ledger_record() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-empty-session-id");
    let ingest = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .env("XDG_STATE_HOME", &temp)
        .args([
            "ingest",
            "--agent",
            "opencode",
            "--event",
            "session.created",
        ])
        .write_stdin("{}")
        .output()
        .unwrap();
    assert!(ingest.status.success());

    let ledger_files =
        std::fs::read_dir(temp.join("hooklinesinker/status")).map_or(0, std::iter::Iterator::count);
    assert_eq!(ledger_files, 0);

    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .env("XDG_STATE_HOME", &temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["sessions"], serde_json::json!([]));
}

#[test]
fn sessions_json_reports_an_empty_envelope_for_a_fresh_state_dir() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-empty");
    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .env("XDG_STATE_HOME", &temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["protocol"], 1);
    assert_eq!(value["sessions"], serde_json::json!([]));
    assert_eq!(value["problems"], serde_json::json!([]));
}

#[test]
fn ingest_writes_a_ledger_record_that_sessions_json_can_read() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-roundtrip");
    let ingest = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .env("XDG_STATE_HOME", &temp)
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .write_stdin(r#"{"session_id":"cli-session"}"#)
        .output()
        .unwrap();
    assert!(ingest.status.success());
    assert_eq!(ingest.stderr, [] as [u8; 0]);

    let ledger_files: Vec<_> = std::fs::read_dir(temp.join("hooklinesinker/status"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(ledger_files.len(), 1);
    let record: Value = serde_json::from_slice(&std::fs::read(&ledger_files[0]).unwrap()).unwrap();
    assert_eq!(record["session"]["id"], "cli-session");
    assert_eq!(record["phase"], "idle");
    assert_eq!(record["running"], true);

    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .env("XDG_STATE_HOME", &temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["protocol"], 1);
    // Whether this record appears here depends on whether the test binary
    // happens to have a real "claude" process ancestor in this environment;
    // the ledger-file assertions above already pin what ingest itself wrote.
    assert!(value["sessions"].is_array());
    assert!(value["problems"].is_array());
}

#[test]
fn ingest_captures_terminal_and_remote_host_from_the_process_environment() {
    let (temp, _temp_dir) = unique_temp_dir("env-capture");
    let ingest = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .env("XDG_STATE_HOME", &temp)
        .env("KITTY_WINDOW_ID", "42")
        .env_remove("KITTY_LISTEN_ON")
        .env_remove("KITTY_PID")
        .env_remove("ITERM_SESSION_ID")
        .env_remove("WEZTERM_PANE")
        .env_remove("TMUX_PANE")
        .env("SSH_CONNECTION", "203.0.113.5 1234 203.0.113.9 22")
        .env("USER", "alice")
        .env("HOSTNAME", "build-host.example.com")
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .write_stdin(r#"{"session_id":"env-session"}"#)
        .output()
        .unwrap();
    assert!(ingest.status.success());
    assert_eq!(ingest.stderr, [] as [u8; 0]);

    let ledger_files: Vec<_> = std::fs::read_dir(temp.join("hooklinesinker/status"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(ledger_files.len(), 1);
    let record: Value = serde_json::from_slice(&std::fs::read(&ledger_files[0]).unwrap()).unwrap();
    assert_eq!(record["terminal"]["sessionId"], "42");
    assert_eq!(record["terminal"]["terminalType"], "kitty");
    assert_eq!(record["remoteHost"], "alice@build-host");
}

#[test]
fn sessions_json_reports_a_problem_when_the_state_store_cannot_be_opened() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-open-failure");
    std::fs::create_dir_all(&temp).unwrap();
    // Occupy the exact path hooklinesinker needs as a directory with a plain
    // file, so StatusStore::open's create_dir_all fails deterministically.
    std::fs::write(temp.join("hooklinesinker"), b"not a directory").unwrap();

    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .env("XDG_STATE_HOME", &temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["protocol"], 1);
    assert_eq!(value["sessions"], serde_json::json!([]));
    let problems = value["problems"].as_array().unwrap();
    assert_eq!(problems.len(), 1);
    let message = problems[0]["message"].as_str().unwrap();
    assert!(message.contains("failed to open state store"), "{message}");
}

#[test]
fn plain_sessions_and_consumers_exit_nonzero_without_empty_banners_on_open_failure() {
    let (temp, _temp_dir) = unique_temp_dir("plain-open-failure");
    std::fs::create_dir_all(&temp).unwrap();
    std::fs::write(temp.join("hooklinesinker"), b"not a directory").unwrap();

    let sessions = hooklinesinker_isolated(&temp)
        .args(["sessions"])
        .output()
        .unwrap();
    assert_eq!(sessions.status.code(), Some(1));
    assert_eq!(String::from_utf8(sessions.stdout).unwrap(), "");
    let stderr = String::from_utf8(sessions.stderr).unwrap();
    assert!(stderr.contains("failed to open state store"), "{stderr}");

    let consumers = hooklinesinker_isolated(&temp)
        .args(["consumers"])
        .output()
        .unwrap();
    assert_eq!(consumers.status.code(), Some(1));
    assert_eq!(String::from_utf8(consumers.stdout).unwrap(), "");
    let stderr = String::from_utf8(consumers.stderr).unwrap();
    assert!(stderr.contains("failed to open consumer store"), "{stderr}");
}

#[test]
fn plain_sessions_and_consumers_exit_nonzero_without_empty_banners_on_read_failure() {
    let (temp, _temp_dir) = unique_temp_dir("plain-read-failure");
    let state_dir = temp.join("hooklinesinker");
    std::fs::create_dir_all(state_dir.join("status.lock")).unwrap();
    std::fs::create_dir_all(state_dir.join("consumers.lock")).unwrap();

    let sessions = hooklinesinker_isolated(&temp)
        .args(["sessions"])
        .output()
        .unwrap();
    assert_eq!(sessions.status.code(), Some(1));
    assert_eq!(String::from_utf8(sessions.stdout).unwrap(), "");
    let stderr = String::from_utf8(sessions.stderr).unwrap();
    assert!(
        stderr.contains("failed to read running sessions"),
        "{stderr}"
    );

    let sessions_json = hooklinesinker_isolated(&temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(sessions_json.status.success());
    let value: Value = serde_json::from_slice(&sessions_json.stdout).unwrap();
    assert_eq!(value["sessions"], serde_json::json!([]));
    let problems = value["problems"].as_array().unwrap();
    assert_eq!(problems.len(), 1);
    let message = problems[0]["message"].as_str().unwrap();
    assert!(
        message.contains("failed to read running sessions"),
        "{message}"
    );

    let consumers = hooklinesinker_isolated(&temp)
        .args(["consumers"])
        .output()
        .unwrap();
    assert_eq!(consumers.status.code(), Some(1));
    assert_eq!(String::from_utf8(consumers.stdout).unwrap(), "");
    let stderr = String::from_utf8(consumers.stderr).unwrap();
    assert!(stderr.contains("failed to list consumers"), "{stderr}");

    let consumers_json = hooklinesinker_isolated(&temp)
        .args(["consumers", "--json"])
        .output()
        .unwrap();
    assert!(consumers_json.status.success());
    let value: Value = serde_json::from_slice(&consumers_json.stdout).unwrap();
    assert_eq!(value["consumers"], serde_json::json!([]));
    let problems = value["problems"].as_array().unwrap();
    assert_eq!(problems.len(), 1);
    let message = problems[0].as_str().unwrap();
    assert!(message.contains("failed to list consumers"), "{message}");
}

#[test]
fn missing_required_flag_is_a_clap_usage_error_not_unimplemented() {
    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .args(["ingest", "--agent", "claude"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("--event"), "{stderr}");
    assert!(stderr.contains("Usage:"), "{stderr}");
}

#[test]
fn json_envelopes_report_corrupt_store_files() {
    for command in ["sessions", "consumers"] {
        let (root, _root_dir) = unique_temp_dir("corrupt-envelope");
        let dir = root.join("hooklinesinker").join(if command == "sessions" {
            "status"
        } else {
            "consumers"
        });
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("broken.json"), "{").unwrap();
        let output = hooklinesinker_isolated(&root)
            .args([command, "--json"])
            .output()
            .unwrap();
        assert!(output.status.success());
        let value: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["protocol"], 1);
        let problems = value["problems"].as_array().unwrap();
        assert_eq!(problems.len(), 1);
        assert!(problems[0].to_string().contains("broken.json"));
    }
}

// Ingest must exit zero because agent hosts treat nonzero hooks as broken.
#[test]
fn malformed_ingest_stdin_exits_zero_and_records_health() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-malformed-stdin");
    let output = hooklinesinker_isolated(&temp)
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .write_stdin("{not json")
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("invalid native event JSON"), "{stderr}");

    let health: Value =
        serde_json::from_slice(&std::fs::read(temp.join("hooklinesinker/health.json")).unwrap())
            .unwrap();
    let problems = health.as_array().unwrap();
    assert_eq!(problems.len(), 1);
    assert_eq!(problems[0]["kind"]["type"], "ingest");
    assert!(
        problems[0]["message"]
            .as_str()
            .unwrap()
            .contains("invalid native event JSON")
    );
    assert_eq!(
        std::fs::read_dir(temp.join("hooklinesinker/status"))
            .unwrap()
            .count(),
        0
    );
}

#[test]
fn oversized_ingest_stdin_exits_zero_and_records_identified_health() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-oversized-stdin");
    let marker = "HOOKLINE9-SYNTHETIC-PAYLOAD";
    let payload = format!("{marker}{}", "a".repeat(1_048_577));
    let output = hooklinesinker_isolated(&temp)
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .write_stdin(payload.as_bytes())
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("ingest problem: claude SessionStart: stdin read failed"),
        "{stderr}"
    );

    let health: Value =
        serde_json::from_slice(&std::fs::read(temp.join("hooklinesinker/health.json")).unwrap())
            .unwrap();
    let problems = health.as_array().unwrap();
    assert_eq!(problems.len(), 1);
    assert_eq!(problems[0]["kind"]["type"], "ingest");
    assert_eq!(problems[0]["kind"]["agent"], "claude");
    assert_eq!(problems[0]["kind"]["event"], "SessionStart");
    assert!(
        problems[0]["message"]
            .as_str()
            .unwrap()
            .contains("stdin exceeded the 1048576-byte cap"),
        "message: {}",
        problems[0]["message"]
    );

    let sessions_run = hooklinesinker_isolated(&temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(sessions_run.status.success());
    let sessions: Value = serde_json::from_slice(&sessions_run.stdout).unwrap();
    let shown = &sessions["problems"].as_array().unwrap()[0];
    assert_eq!(shown["kind"]["agent"], "claude");
    assert_eq!(shown["kind"]["event"], "SessionStart");

    // The hook payload is caller data and never reaches a diagnostic.
    let sessions_json = String::from_utf8(sessions_run.stdout).unwrap();
    for text in [
        stderr,
        String::from_utf8_lossy(&output.stdout).into_owned(),
        sessions_json,
        std::fs::read_to_string(temp.join("hooklinesinker/health.json")).unwrap(),
    ] {
        assert!(!text.contains(marker), "the payload marker leaked: {text}");
    }
}

#[test]
fn oversized_stdin_with_an_unknown_event_identifies_only_the_harness() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-oversized-unknown-event");
    let output = hooklinesinker_isolated(&temp)
        .args([
            "ingest",
            "--agent",
            "claude",
            "--event",
            "HOOKLINE9-unknown event",
        ])
        .write_stdin("a".repeat(1_048_577))
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("ingest problem: claude: stdin read failed"),
        "{stderr}"
    );

    let health: Value =
        serde_json::from_slice(&std::fs::read(temp.join("hooklinesinker/health.json")).unwrap())
            .unwrap();
    let problem = &health.as_array().unwrap()[0];
    assert_eq!(problem["kind"]["agent"], "claude");
    assert!(problem["kind"].get("event").is_none(), "{problem}");
    let health_json = std::fs::read_to_string(temp.join("hooklinesinker/health.json")).unwrap();
    assert!(!stderr.contains("HOOKLINE9"), "{stderr}");
    assert!(!health_json.contains("HOOKLINE9"), "{health_json}");
}

#[test]
fn oversized_stdin_from_the_pi_adapter_keeps_adapter_event_provenance() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-oversized-pi");
    let output = hooklinesinker_isolated(&temp)
        .args(["ingest", "--agent", "pi", "--event", "agent_settled"])
        .write_stdin("a".repeat(1_048_577))
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0));
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("ingest problem: pi agent_settled: stdin read failed")
    );
    let health: Value =
        serde_json::from_slice(&std::fs::read(temp.join("hooklinesinker/health.json")).unwrap())
            .unwrap();
    let problem = &health.as_array().unwrap()[0];
    assert_eq!(problem["kind"]["agent"], "pi");
    assert_eq!(problem["kind"]["event"], "agent_settled");
}

// A known event without an EventSpec (an unmapped native hook) keeps provenance too.
#[test]
fn oversized_stdin_identifies_a_known_event_without_an_event_spec() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-oversized-unmapped-spec");
    let output = hooklinesinker_isolated(&temp)
        .args([
            "ingest",
            "--agent",
            "copilot",
            "--event",
            "PermissionRequest",
        ])
        .write_stdin("a".repeat(1_048_577))
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0));
    let health: Value =
        serde_json::from_slice(&std::fs::read(temp.join("hooklinesinker/health.json")).unwrap())
            .unwrap();
    let problem = &health.as_array().unwrap()[0];
    assert_eq!(problem["kind"]["agent"], "copilot");
    assert_eq!(problem["kind"]["event"], "PermissionRequest");
}

// The native neutral response is independent of the failed telemetry read.
#[test]
fn oversized_stdin_still_returns_the_native_neutral_response() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-oversized-neutral-response");
    let output = hooklinesinker_isolated(&temp)
        .args(["ingest", "--agent", "cursor", "--event", "sessionStart"])
        .write_stdin("a".repeat(1_048_577))
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0));
    assert_eq!(String::from_utf8(output.stdout).unwrap(), "{}\n");
    let health: Value =
        serde_json::from_slice(&std::fs::read(temp.join("hooklinesinker/health.json")).unwrap())
            .unwrap();
    let problem = &health.as_array().unwrap()[0];
    assert_eq!(problem["kind"]["agent"], "cursor");
    assert_eq!(problem["kind"]["event"], "sessionStart");
}

// Input at exactly the cap is read and recorded, so the cap binds only above it.
#[test]
fn stdin_at_exactly_the_cap_is_not_a_read_failure() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-cap-boundary");
    let prefix = r#"{"session_id":"cap-boundary","cwd":"/tmp","pad":""#;
    let payload = format!("{prefix}{}\"}}", "a".repeat(1_048_576 - prefix.len() - 2));
    assert_eq!(payload.len(), 1_048_576);
    let output = hooklinesinker_isolated(&temp)
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .write_stdin(payload)
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("ingest problem"));
    assert!(
        !temp.join("hooklinesinker/health.json").exists(),
        "a payload at exactly the cap must not record a health problem"
    );
    let status_dir = temp.join("hooklinesinker/status");
    assert_eq!(
        json_file_count(&status_dir),
        1,
        "the at-cap payload was not recorded"
    );
}

#[test]
fn legacy_ingest_health_records_still_read_back_as_identified_problems() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-legacy-health-record");
    hooklinesinker_isolated(&temp)
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .write_stdin("a".repeat(1_048_577))
        .output()
        .unwrap();
    let health_path = temp.join("hooklinesinker/health.json");
    let mut health: Vec<Value> =
        serde_json::from_slice(&std::fs::read(&health_path).unwrap()).unwrap();
    // Re-record it in the protocol shape written before the provenance fields existed.
    health[0]["kind"] = serde_json::json!({ "type": "ingest" });
    std::fs::write(&health_path, serde_json::to_vec(&health).unwrap()).unwrap();

    let sessions = hooklinesinker_isolated(&temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(sessions.status.success());
    let sessions: Value = serde_json::from_slice(&sessions.stdout).unwrap();
    let problem = &sessions["problems"].as_array().unwrap()[0];
    assert_eq!(problem["kind"]["type"], "ingest");
    assert!(problem["kind"].get("agent").is_none());
    assert!(
        problem["message"]
            .as_str()
            .unwrap()
            .contains("stdin exceeded the 1048576-byte cap")
    );
}

fn status_dir_with_records(temp: &std::path::Path, session_ids: &[&str]) -> PathBuf {
    let status_dir = private_state_dir(temp).join("status");
    std::fs::create_dir_all(&status_dir).unwrap();
    for session_id in session_ids {
        std::fs::write(
            status_dir.join(format!("{session_id}.json")),
            dead_ledger_record(session_id),
        )
        .unwrap();
    }
    status_dir
}

fn json_file_count(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.path().extension().is_some_and(|e| e == "json"))
        .count()
}

#[test]
fn sessions_reset_removes_ledger_records_and_reports_the_count() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-reset");
    let status_dir = status_dir_with_records(&temp, &["first", "second"]);

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "reset"])
        .output()
        .unwrap();

    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "removed 2 session records\n"
    );
    assert_eq!(json_file_count(&status_dir), 0);
}

#[test]
fn sessions_reset_json_reports_the_versioned_envelope() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-reset-json");
    status_dir_with_records(&temp, &["only"]);

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "reset", "--json"])
        .output()
        .unwrap();

    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value,
        serde_json::json!({"protocol": 1, "removed": 1, "problems": []})
    );
}

#[test]
fn sessions_reset_keeps_consumer_registrations_and_the_active_binary() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-reset-keeps");
    install_isolated(&temp);
    status_dir_with_records(&temp, &["kept-around"]);

    let reset = hooklinesinker_isolated(&temp)
        .args(["sessions", "reset"])
        .output()
        .unwrap();
    assert!(reset.status.success());

    let output = hooklinesinker_isolated(&temp)
        .args(["consumers", "--json"])
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["consumers"][0]["name"], "test");
    assert!(temp.join("data/hooklinesinker/bin/hooklinesinker").exists());
}

#[test]
fn sessions_reset_on_a_fresh_state_dir_reports_zero() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-reset-fresh");

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "reset", "--json"])
        .output()
        .unwrap();

    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["removed"], 0);
}

#[test]
fn sessions_reset_fails_when_a_record_cannot_be_removed() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-reset-stuck");
    let status_dir = status_dir_with_records(&temp, &["removable"]);
    std::fs::create_dir(status_dir.join("stuck.json")).unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "reset", "--json"])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["removed"], 1);
    assert!(
        value["problems"][0]
            .as_str()
            .unwrap()
            .contains("failed to remove status record")
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("problem: failed to remove status record"),
        "{stderr}"
    );
}

#[test]
fn sessions_reset_reports_a_single_record_in_the_singular() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-reset-one");
    status_dir_with_records(&temp, &["only"]);

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "reset"])
        .output()
        .unwrap();

    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "removed 1 session record\n"
    );
}

#[test]
fn sessions_reset_fails_when_the_state_store_cannot_be_opened() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-reset-unopenable");
    std::fs::create_dir_all(&temp).unwrap();
    std::fs::write(temp.join("hooklinesinker"), "not a directory").unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "reset", "--json"])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["removed"], 0);
    let expected = format!(
        "failed to open state store {}:",
        temp.join("hooklinesinker").display()
    );
    assert!(
        value["problems"][0]
            .as_str()
            .unwrap()
            .starts_with(&expected),
        "{value}"
    );
}

#[test]
fn sessions_reset_prints_no_count_when_the_state_store_cannot_be_opened() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-reset-unopenable-plain");
    std::fs::create_dir_all(&temp).unwrap();
    std::fs::write(temp.join("hooklinesinker"), "not a directory").unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "reset"])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    assert_eq!(String::from_utf8(output.stdout).unwrap(), "");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.starts_with("problem: failed to open state store"),
        "{stderr}"
    );
}

#[test]
fn sessions_reset_plain_fails_when_a_record_cannot_be_removed() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-reset-stuck-plain");
    let status_dir = status_dir_with_records(&temp, &["removable"]);
    std::fs::create_dir(status_dir.join("stuck.json")).unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "reset"])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "removed 1 session record\n"
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("problem: failed to remove status record"),
        "{stderr}"
    );
}

#[test]
fn sessions_json_before_reset_emits_the_envelope() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-json-reset");
    let status_dir = status_dir_with_records(&temp, &["only"]);

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "--json", "reset"])
        .output()
        .unwrap();

    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value,
        serde_json::json!({"protocol": 1, "removed": 1, "problems": []})
    );
    assert_eq!(json_file_count(&status_dir), 0);
}

#[test]
fn sessions_help_lists_the_reset_subcommand() {
    let output = Command::cargo_bin("hooklinesinker")
        .unwrap()
        .args(["sessions", "--help"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.contains("reset") && stdout.contains("delete every session record"),
        "{stdout}"
    );
}

#[test]
fn devin_installed_command_records_with_project_root_and_preserves_native_policy() {
    let (temp, _temp_dir) = unique_temp_dir("devin quoted ' path");
    install_isolated(&temp);
    hooklinesinker_isolated(&temp)
        .env("XDG_CONFIG_HOME", temp.join("different-config"))
        .args(["hooks", "install", "--agent", "devin"])
        .assert()
        .success();
    let config: Value = serde_json::from_slice(
        &std::fs::read(temp.join("home/.config/devin/config.json")).unwrap(),
    )
    .unwrap();
    let command = config["hooks"]["PreToolUse"][0]["hooks"][0]["command"]
        .as_str()
        .unwrap();
    let project = temp.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let output = Command::new("sh")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", temp.join("home"))
        .env("XDG_STATE_HOME", &temp)
        .env("XDG_DATA_HOME", temp.join("data"))
        .env("DEVIN_PROJECT_DIR", &project)
        .current_dir(temp.join("home"))
        .args(["-c", command])
        .write_stdin(include_str!("fixtures/devin-pretool.json"))
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"");
    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["sessions"], serde_json::json!([]));
    let records: Vec<_> = std::fs::read_dir(temp.join("hooklinesinker/status"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(records.len(), 1);
    let record: Value = serde_json::from_slice(&std::fs::read(&records[0]).unwrap()).unwrap();
    assert_eq!(record["agent"], "devin");
    assert_eq!(record["phase"], "working");
    assert_eq!(record["session"]["cwd"], project.to_str().unwrap());
    assert_eq!(record["process"], Value::Null);
    hooklinesinker_isolated(&temp)
        .args(["hooks", "status", "--agent", "devin", "--json"])
        .assert()
        .success();
    hooklinesinker_isolated(&temp)
        .args(["hooks", "uninstall", "--agent", "devin"])
        .assert()
        .success();
    let output = hooklinesinker_isolated(&temp)
        .args(["hooks", "status", "--agent", "devin", "--json"])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["state"],
        "missing"
    );
}

#[test]
fn goose_installed_commands_honor_native_root_and_directory() {
    let (temp, _temp_dir) = unique_temp_dir("goose quoted ' path");
    install_isolated(&temp);
    let root = temp.join("goose-root");
    hooklinesinker_isolated(&temp)
        .env("GOOSE_PATH_ROOT", &root)
        .args(["hooks", "install", "--agent", "goose"])
        .assert()
        .success();
    let path = root.join(".agents/plugins/hooklinesinker/hooks/hooks.json");
    let config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(config["hooks"].as_object().unwrap().len(), 7);
    assert_eq!(config["hooks"]["PreToolUse"][0]["matcher"], ".*");
    for (event, phase) in [
        ("UserPromptSubmit", "working"),
        ("PostToolUseFailure", "working"),
        ("Stop", "idle"),
    ] {
        let command = config["hooks"][event][0]["hooks"][0]["command"]
            .as_str()
            .unwrap();
        Command::new("sh")
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", temp.join("home"))
            .env("XDG_STATE_HOME", &temp)
            .env("XDG_DATA_HOME", temp.join("data"))
            .args(["-c", command])
            .write_stdin(include_str!("fixtures/goose-tool.json"))
            .assert()
            .success()
            .stdout("");
        let records: Vec<_> = std::fs::read_dir(temp.join("hooklinesinker/status"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(records.len(), 1);
        let record: Value = serde_json::from_slice(&std::fs::read(&records[0]).unwrap()).unwrap();
        assert_eq!(record["agent"], "goose");
        assert_eq!(record["phase"], phase);
        assert_eq!(record["session"]["cwd"], "/work/goose-project");
        assert_eq!(record["activity"]["turns"], 1);
    }
    for action in ["status", "uninstall"] {
        hooklinesinker_isolated(&temp)
            .env("GOOSE_PATH_ROOT", &root)
            .args(["hooks", action, "--agent", "goose"])
            .assert()
            .success();
    }
    let remaining: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(remaining["hooks"], serde_json::json!({}));
}

#[test]
fn goose_relative_path_root_falls_back_to_home() {
    let (temp, _temp_dir) = unique_temp_dir("goose-relative-root");
    install_isolated(&temp);
    hooklinesinker_isolated(&temp)
        .env("GOOSE_PATH_ROOT", "relative")
        .args(["hooks", "install", "--agent", "goose"])
        .assert()
        .success();
    assert!(
        temp.join("home/.agents/plugins/hooklinesinker/hooks/hooks.json")
            .is_file()
    );
}

#[test]
fn copilot_generated_commands_are_silent_and_telemetry_errors_exit_zero() {
    let (temp, _temp_dir) = unique_temp_dir("copilot quoted ' path");
    install_isolated(&temp);
    std::fs::create_dir_all(temp.join("home")).unwrap();
    let copilot_home = temp.join("copilot-home");
    hooklinesinker_isolated(&temp)
        .env("COPILOT_HOME", &copilot_home)
        .args(["hooks", "install", "--agent", "copilot"])
        .assert()
        .success();
    let path = copilot_home.join("hooks/hooklinesinker.json");
    let config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(config["version"], 1);
    let command = config["hooks"]["PreToolUse"][0]["command"]
        .as_str()
        .unwrap();
    for input in [
        include_str!("fixtures/copilot-pretool.json"),
        "invalid-json",
    ] {
        let output = Command::new("sh")
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", temp.join("home"))
            .env("XDG_STATE_HOME", &temp)
            .env("XDG_DATA_HOME", temp.join("data"))
            .current_dir(temp.join("home"))
            .args(["-c", command])
            .write_stdin(input)
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"");
    }
    let records: Vec<_> = std::fs::read_dir(temp.join("hooklinesinker/status"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(records.len(), 1);
    let record: Value = serde_json::from_slice(&std::fs::read(&records[0]).unwrap()).unwrap();
    assert_eq!(record["agent"], "copilot");
    assert_eq!(record["phase"], "working");
    assert_eq!(record["session"]["cwd"], "/work/copilot-project");
    let blocked = temp.join("state-file");
    std::fs::write(&blocked, "not a directory").unwrap();
    hooklinesinker_isolated(&temp)
        .env("XDG_STATE_HOME", &blocked)
        .args(["ingest", "--agent", "copilot", "--event", "PreToolUse"])
        .write_stdin(include_str!("fixtures/copilot-pretool.json"))
        .assert()
        .success()
        .stdout("");
    for action in ["status", "uninstall"] {
        hooklinesinker_isolated(&temp)
            .env("COPILOT_HOME", &copilot_home)
            .args(["hooks", action, "--agent", "copilot"])
            .assert()
            .success();
    }
    let output = hooklinesinker_isolated(&temp)
        .env("COPILOT_HOME", &copilot_home)
        .args(["hooks", "status", "--agent", "copilot", "--json"])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["state"],
        "missing"
    );
}

#[test]
fn antigravity_controlled_exits_return_neutral_json() {
    let (temp, _temp_dir) = unique_temp_dir("antigravity-neutral");
    for (event, expected) in [
        ("Stop", "{\"decision\":\"allow\"}\n"),
        ("SessionStart", "{}\n"),
        ("PreInvocation", "{}\n"),
        ("PostToolUse", "{}\n"),
    ] {
        let output = hooklinesinker_isolated(&temp)
            .args(["ingest", "--agent", "antigravity", "--event", event])
            .write_stdin(include_str!("fixtures/antigravity-stop.json"))
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(String::from_utf8(output.stdout).unwrap(), expected);
    }
    for invalid in [vec![0xff], vec![b'x'; 1_048_577]] {
        let output = hooklinesinker_isolated(&temp)
            .args(["ingest", "--agent", "antigravity", "--event", "Stop"])
            .write_stdin(invalid)
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"{\"decision\":\"allow\"}\n");
    }
    let blocked = temp.join("blocked");
    std::fs::write(&blocked, "not a directory").unwrap();
    let output = hooklinesinker_isolated(&temp)
        .env("XDG_STATE_HOME", &blocked)
        .args(["ingest", "--agent", "antigravity", "--event", "Stop"])
        .write_stdin("{}")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"{\"decision\":\"allow\"}\n");
    let output = hooklinesinker_isolated(&temp)
        .env("XDG_STATE_HOME", "relative")
        .args(["ingest", "--agent", "antigravity", "--event", "Stop"])
        .write_stdin("{}")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"{\"decision\":\"allow\"}\n");
}

#[test]
fn cursor_generated_commands_and_handled_failures_return_neutral_json() {
    let (temp, _temp_dir) = unique_temp_dir("cursor quoted ' path");
    install_isolated(&temp);
    hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "cursor"])
        .assert()
        .success();
    let path = temp.join("home/.cursor/hooks.json");
    let config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let hooks = config["hooks"].as_object().unwrap();
    assert_eq!(hooks.len(), 8);
    for handlers in hooks.values() {
        let command = handlers[0]["command"].as_str().unwrap();
        let output = Command::new("sh")
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", temp.join("home"))
            .env("XDG_STATE_HOME", &temp)
            .env("XDG_DATA_HOME", temp.join("data"))
            .args(["-c", command])
            .write_stdin(r#"{"conversation_id":"chat"}"#)
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"{}\n");
    }
    for invalid in [b"invalid-json".to_vec(), vec![0xff], vec![b'x'; 1_048_577]] {
        hooklinesinker_isolated(&temp)
            .args(["ingest", "--agent", "cursor", "--event", "preToolUse"])
            .write_stdin(invalid)
            .assert()
            .success()
            .stdout("{}\n");
    }
    let blocked = temp.join("state-file");
    std::fs::write(&blocked, "not a directory").unwrap();
    for state in [blocked.as_os_str(), std::ffi::OsStr::new("relative")] {
        hooklinesinker_isolated(&temp)
            .env("XDG_STATE_HOME", state)
            .args(["ingest", "--agent", "cursor", "--event", "preToolUse"])
            .write_stdin("{}")
            .assert()
            .success()
            .stdout("{}\n");
    }
    hooklinesinker_isolated(&temp)
        .args(["hooks", "uninstall", "--agent", "cursor"])
        .assert()
        .success();
    let remaining: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(remaining, serde_json::json!({"version":1,"hooks":{}}));
}

fn cursor_owner_output(temp: &std::path::Path, script_body: &str) -> Value {
    let script = temp.join("cursor-agent/versions/test/index.js");
    std::fs::create_dir_all(script.parent().unwrap()).unwrap();
    std::fs::create_dir_all(temp.join("home")).unwrap();
    std::fs::create_dir_all(temp.join("project")).unwrap();
    std::fs::write(&script, script_body).unwrap();
    let output = Command::new("node")
        .arg(&script)
        .arg("-pf")
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("HOME", temp.join("home"))
        .env("XDG_STATE_HOME", temp)
        .env("XDG_DATA_HOME", temp.join("data"))
        .env("CURSOR_PROJECT_DIR", temp.join("project"))
        .current_dir(temp.join("home"))
        .timeout(std::time::Duration::from_secs(30))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn cursor_generated_command_records_the_live_owner_and_reports_malformed_json() {
    let (temp, _temp_dir) = unique_temp_dir("cursor owner ' path");
    install_isolated(&temp);
    hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "cursor"])
        .assert()
        .success();
    let config: Value =
        serde_json::from_slice(&std::fs::read(temp.join("home/.cursor/hooks.json")).unwrap())
            .unwrap();
    let command = &config["hooks"]["beforeSubmitPrompt"][0]["command"];
    let project = temp.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let binary = serde_json::json!(env!("CARGO_BIN_EXE_hooklinesinker"));
    let result = cursor_owner_output(
        &temp,
        &format!(
            r#"
const {{ spawnSync }} = require("node:child_process");
const invoke = (input) => spawnSync("sh", ["-c", {command}], {{input, encoding:"utf8", timeout:4000}});
const valid = invoke(JSON.stringify({{conversation_id:"chat",workspace_roots:["/workspace"]}}));
const malformed = invoke("invalid-json");
const poll = spawnSync({binary}, ["sessions", "--json"], {{encoding:"utf8", timeout:4000}});
console.log(JSON.stringify({{pid:process.pid, valid, malformed, sessions:JSON.parse(poll.stdout)}}));
"#
        ),
    );
    assert_eq!(result["valid"]["status"], 0);
    assert_eq!(result["valid"]["stdout"], "{}\n");
    assert_eq!(result["malformed"]["status"], 0);
    assert_eq!(result["malformed"]["stdout"], "{}\n");
    let sessions = result["sessions"]["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 1, "{result}");
    assert_eq!(sessions[0]["agent"], "cursor");
    assert_eq!(sessions[0]["phase"], "working");
    assert_eq!(sessions[0]["process"]["pid"], result["pid"]);
    assert_eq!(sessions[0]["session"]["id"], "chat");
    assert_eq!(sessions[0]["session"]["cwd"], project.to_str().unwrap());
    assert!(
        result["malformed"]["stderr"]
            .as_str()
            .unwrap()
            .contains("invalid native event JSON")
    );
    assert!(
        result["sessions"]["problems"]
            .as_array()
            .unwrap()
            .iter()
            .any(|problem| problem["message"]
                .as_str()
                .unwrap()
                .contains("invalid native event JSON"))
    );
}

#[test]
fn cursor_held_status_lock_keeps_valid_and_invalid_input_responses_within_the_host_timeout() {
    let (temp, _temp_dir) = unique_temp_dir("cursor-lock-deadline");
    install_isolated(&temp);
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(temp.join("hooklinesinker/status.lock"))
        .unwrap();
    lock.lock().unwrap();
    let binary = serde_json::json!(env!("CARGO_BIN_EXE_hooklinesinker"));
    let result = cursor_owner_output(
        &temp,
        &format!(
            r#"
const {{ spawnSync }} = require("node:child_process");
const started = Date.now();
const result = spawnSync({binary}, ["ingest", "--agent", "cursor", "--event", "beforeSubmitPrompt"], {{
    input:JSON.stringify({{conversation_id:"chat"}}), encoding:"utf8", timeout:4000
}});
console.log(JSON.stringify({{...result, elapsed:Date.now()-started}}));
"#
        ),
    );
    assert_eq!(result["status"], 0, "{result}");
    assert_eq!(result["stdout"], "{}\n");
    assert!(result["stderr"].as_str().unwrap().contains("status.lock"));
    assert!(result["elapsed"].as_u64().unwrap() < 4000, "{result}");
    for (agent, event, response) in [
        ("cursor", "preToolUse", "{}\n"),
        ("antigravity", "Stop", "{\"decision\":\"allow\"}\n"),
    ] {
        hooklinesinker_isolated(&temp)
            .args(["ingest", "--agent", agent, "--event", event])
            .timeout(std::time::Duration::from_secs(4))
            .write_stdin(vec![0xff])
            .assert()
            .success()
            .stdout(response);
    }
    drop(lock);
}

fn pi_ingest(temp: &std::path::Path, event: &str, attempt: Option<&str>) -> std::process::Output {
    let mut command = hooklinesinker_isolated(temp);
    command.args(["ingest", "--agent", "pi", "--event", event]);
    if let Some(attempt) = attempt {
        command.env("HOOKLINESINKER_INGEST_ATTEMPT", attempt);
    }
    let output = command
        .write_stdin(r#"{"session_id":"pi-private-id"}"#)
        .output()
        .unwrap();
    assert!(output.status.success());
    output
}

fn session_problems(temp: &std::path::Path) -> Vec<Value> {
    let output = hooklinesinker_isolated(temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    let response: Value = serde_json::from_slice(&output.stdout).unwrap();
    response["problems"].as_array().unwrap().clone()
}

#[test]
fn a_reported_attempt_that_commits_prints_an_accepted_receipt() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-attempt-accepted");
    let output = pi_ingest(&temp, "agent_settled", Some("1/4"));
    assert_eq!(output.stdout, b"{\"ledger\":\"accepted\"}\n");
}

#[test]
fn a_ledger_error_other_than_a_held_lock_is_reported_once_as_an_error() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-attempt-failed");
    let state = temp.join("hooklinesinker");
    pi_ingest(&temp, "session_start", None);
    std::fs::write(state.join("revisions.json"), "{").unwrap();

    let output = pi_ingest(&temp, "agent_settled", Some("1/4"));

    assert_eq!(output.stdout, b"{\"ledger\":\"error\"}\n");
    let problems = session_problems(&temp);
    let ingest: Vec<&Value> = problems
        .iter()
        .filter(|problem| problem["kind"]["type"] == "ingest")
        .collect();
    assert_eq!(ingest.len(), 1, "{problems:?}");
    assert_eq!(ingest[0]["kind"]["failure"]["cause"], "error");
}

#[test]
fn an_inherited_attempt_number_prints_nothing_for_other_events() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-attempt-inherited");
    assert_eq!(pi_ingest(&temp, "agent_start", Some("1/4")).stdout, b"");
    hooklinesinker_isolated(&temp)
        .args(["ingest", "--agent", "droid", "--event", "Stop"])
        .env("HOOKLINESINKER_INGEST_ATTEMPT", "1/4")
        .write_stdin(r#"{"session_id":"s"}"#)
        .assert()
        .success()
        .stdout("");
}

fn write_ingest_failure(temp: &std::path::Path, cause: &str, attempt: u8) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let failures = serde_json::json!([{
        "observedAt": rfc3339(now),
        "message": "missed",
        "kind": {
            "type": "ingest", "agent": "pi", "event": "agent_settled",
            "failure": {"cause": cause, "attempt": attempt, "maxAttempts": 4}
        }
    }]);
    std::fs::write(
        private_state_dir(temp).join("ingest-failures.json"),
        failures.to_string(),
    )
    .unwrap();
}

fn ingest_problems_check(temp: &std::path::Path) -> Value {
    let output = hooklinesinker_isolated(temp)
        .args(["doctor", "--json"])
        .output()
        .unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "ingest_problems")
        .unwrap()
        .clone()
}

#[test]
fn doctor_passes_a_missed_attempt_that_another_one_follows() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-retried-attempt");
    write_ingest_failure(&temp, "busy", 3);
    assert_eq!(ingest_problems_check(&temp)["ok"], true);
}

#[test]
fn doctor_fails_on_a_ledger_error_at_any_attempt() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-ledger-error");
    write_ingest_failure(&temp, "error", 1);
    assert_eq!(ingest_problems_check(&temp)["ok"], false);
}

#[test]
fn doctor_fails_on_the_last_missed_attempt() {
    let (temp, _temp_dir) = unique_temp_dir("doctor-last-attempt");
    write_ingest_failure(&temp, "busy", 4);
    assert_eq!(ingest_problems_check(&temp)["ok"], false);
}

#[test]
fn a_corrupt_ingest_failures_file_keeps_the_health_log_readable() {
    let (temp, _temp_dir) = unique_temp_dir("corrupt-ingest-failures");
    hooklinesinker_isolated(&temp)
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .write_stdin("{not json")
        .assert()
        .success();
    std::fs::write(private_state_dir(&temp).join("ingest-failures.json"), "{").unwrap();

    let messages: Vec<String> = session_problems(&temp)
        .iter()
        .map(|problem| problem["message"].as_str().unwrap().to_string())
        .collect();

    for expected in [
        "invalid native event JSON",
        "failed to read ingest failures",
    ] {
        assert!(
            messages.iter().any(|message| message.contains(expected)),
            "{messages:?}"
        );
    }
}

#[test]
fn a_held_ledger_lock_leaves_fixed_field_evidence_of_a_reported_attempt() {
    let (temp, _temp_dir) = unique_temp_dir("ingest-attempt-busy");
    let state = temp.join("hooklinesinker");
    pi_ingest(&temp, "session_start", None);
    let lock = std::fs::File::open(state.join("status.lock")).unwrap();
    lock.lock().unwrap();
    let attempted = std::thread::scope(|scope| {
        let silent = scope.spawn(|| pi_ingest(&temp, "agent_settled", None));
        let attempted = pi_ingest(&temp, "agent_settled", Some("4/4"));
        assert_eq!(silent.join().unwrap().stdout, b"");
        attempted
    });
    assert_eq!(attempted.stdout, b"{\"ledger\":\"busy\"}\n");
    lock.unlock().unwrap();

    let stored = std::fs::read(state.join("ingest-failures.json")).unwrap();
    let mut recorded: Value = serde_json::from_slice(&stored).unwrap();
    assert!(recorded[0]["observedAt"].take().is_string());
    assert_eq!(
        recorded,
        serde_json::json!([{
            "observedAt": null,
            "message": "pi agent_settled: status ledger stayed locked (attempt 4 of at most 4)",
            "kind": {
                "type": "ingest", "agent": "pi", "event": "agent_settled",
                "failure": {"cause": "busy", "attempt": 4, "maxAttempts": 4}
            }
        }])
    );
    assert!(
        session_problems(&temp)
            .iter()
            .any(|problem| problem["kind"]["failure"]["cause"] == "busy")
    );
}

fn rfc3339(epoch_seconds: u64) -> String {
    let output = std::process::Command::new("python3")
        .args([
            "-I",
            "-c",
            "import datetime, sys; print(datetime.datetime.fromtimestamp(int(sys.argv[1]), datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'))",
            &epoch_seconds.to_string(),
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

struct Sleeper(std::process::Child);

impl Sleeper {
    fn start() -> Self {
        Self(
            std::process::Command::new("sleep")
                .arg("600")
                .spawn()
                .unwrap(),
        )
    }

    fn identity(&self) -> Value {
        let pid = sysinfo::Pid::from_u32(self.0.id());
        let mut system = sysinfo::System::new().unwrap();
        system.refresh_processes_specifics(
            sysinfo::ProcessesToUpdate::Some(&[pid]),
            true,
            sysinfo::ProcessRefreshKind::nothing(),
        );
        let started = system.process(pid).unwrap().start_time();
        serde_json::json!({
            "pid": self.0.id(),
            "startedAt": rfc3339(started),
            "host": "test-host",
        })
    }
}

impl Drop for Sleeper {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn write_parallel_record(
    status_dir: &std::path::Path,
    binding_id: &str,
    agent: &str,
    session_id: &str,
    process: &Value,
    observed_at: &str,
) {
    let record = serde_json::json!({
        "protocol": 1,
        "bindingId": binding_id,
        "agent": agent,
        "event": "PreToolUse",
        "phase": "working",
        "running": true,
        "observedAt": observed_at,
        "session": {"id": session_id, "cwd": "/tmp", "transcriptPath": null},
        "process": process,
        "terminal": null,
        "tmux": null,
        "git": null,
        "remoteHost": null,
        "parallel": true,
    });
    std::fs::write(
        status_dir.join(format!("{binding_id}.json")),
        record.to_string(),
    )
    .unwrap();
}

fn session_ids(temp: &std::path::Path) -> Vec<String> {
    let output = hooklinesinker_isolated(temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    value["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|session| session["session"]["id"].as_str().unwrap().to_string())
        .collect()
}

fn sweep_ledger(temp: &std::path::Path) {
    hooklinesinker_isolated(temp)
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .write_stdin(r#"{"session_id":"sweeper"}"#)
        .assert()
        .success();
}

#[test]
fn sessions_retain_keeps_live_roots_past_the_sweep_until_their_processes_exit() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-retain-sweep");
    let status_dir = private_state_dir(&temp).join("status");
    std::fs::create_dir_all(&status_dir).unwrap();
    let kept_codex = Sleeper::start();
    let kept_antigravity = Sleeper::start();
    let lapsed_codex = Sleeper::start();
    let kept_codex_id = format!("{:064x}", 1);
    let kept_antigravity_id = format!("{:064x}", 2);
    let lapsed_id = format!("{:064x}", 3);
    let aged = "2020-01-01T00:00:00Z";
    write_parallel_record(
        &status_dir,
        &kept_codex_id,
        "codex",
        "kept-codex",
        &kept_codex.identity(),
        aged,
    );
    write_parallel_record(
        &status_dir,
        &kept_antigravity_id,
        "antigravity",
        "kept-antigravity",
        &kept_antigravity.identity(),
        aged,
    );
    write_parallel_record(
        &status_dir,
        &lapsed_id,
        "codex",
        "lapsed",
        &lapsed_codex.identity(),
        aged,
    );

    for binding_id in [&kept_codex_id, &kept_antigravity_id] {
        let retained = hooklinesinker_isolated(&temp)
            .args(["sessions", "retain", binding_id, "--json"])
            .output()
            .unwrap();
        assert!(retained.status.success());
        let value: Value = serde_json::from_slice(&retained.stdout).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"protocol": 1, "bindingId": binding_id, "retained": true, "problems": []})
        );
    }

    sweep_ledger(&temp);
    let listed = session_ids(&temp);
    assert!(listed.contains(&"kept-codex".to_string()), "{listed:?}");
    assert!(
        listed.contains(&"kept-antigravity".to_string()),
        "{listed:?}"
    );
    assert!(!listed.contains(&"lapsed".to_string()), "{listed:?}");

    drop(kept_codex);
    sweep_ledger(&temp);
    let listed = session_ids(&temp);
    assert!(!listed.contains(&"kept-codex".to_string()), "{listed:?}");
    assert!(
        listed.contains(&"kept-antigravity".to_string()),
        "{listed:?}"
    );
    assert!(!status_dir.join(format!("{kept_codex_id}.json")).exists());
}

#[test]
fn sessions_retain_reports_a_refusal_in_the_json_envelope_and_exits_nonzero() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-retain-missing");
    let binding_id = format!("{:064x}", 9);

    let output = hooklinesinker_isolated(&temp)
        .args(["sessions", "retain", &binding_id, "--json"])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["bindingId"], binding_id);
    assert_eq!(value["retained"], false);
    assert!(
        value["problems"][0]
            .as_str()
            .unwrap()
            .contains("no status record")
    );
}

fn setup_fake_tmux(temp: &std::path::Path) -> String {
    use std::os::unix::fs::PermissionsExt;

    let bin_dir = temp.join("fake-bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let fake_tmux = bin_dir.join("tmux");
    std::fs::write(
        &fake_tmux,
        "#!/bin/sh\nif [ \"$1\" = \"-S\" ] && [ \"$2\" = \"$FAKE_TMUX_SOCKET\" ]; then\n  printf '%%0,0,,$0,s1\\n'\n  exit 0\nfi\nexit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_tmux, std::fs::Permissions::from_mode(0o755)).unwrap();
    format!(
        "{}:{}",
        bin_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    )
}

fn seed_tmux_record(status_dir: &std::path::Path, sleeper: &Sleeper, socket_str: &str) {
    let binding_id = format!("{:064x}", 0x11);
    std::fs::write(
        status_dir.join(format!("{binding_id}.json")),
        serde_json::to_vec(&serde_json::json!({
            "protocol": 1, "bindingId": binding_id, "agent": "codex", "event": "Stop",
            "phase": "idle", "running": true, "observedAt": "2026-12-26T10:00:00Z",
            "session": { "id": "s1", "cwd": "/tmp/project", "transcriptPath": null },
            "process": sleeper.identity(), "terminal": null,
            "tmux": { "pane": "%0", "sessionName": "s1", "socket": socket_str },
            "git": null, "remoteHost": null
        }))
        .unwrap(),
    )
    .unwrap();
}

#[test]
fn sessions_refresh_tmux_cli_contract_and_error_handling() {
    let (temp, _temp_dir) = unique_temp_dir("sessions-refresh-tmux-cli");
    let state_dir = private_state_dir(&temp);
    let status_dir = state_dir.join("status");
    std::fs::create_dir_all(&status_dir).unwrap();

    let sleeper = Sleeper::start();
    let socket = temp.join("tmux socket with spaces").join("main");
    let socket_str = socket.to_str().unwrap().to_string();
    seed_tmux_record(&status_dir, &sleeper, &socket_str);
    let path_env = setup_fake_tmux(&temp);

    let run = |fake_socket: &str, args: &[&str]| {
        hooklinesinker_isolated(&temp)
            .env("PATH", &path_env)
            .env("FAKE_TMUX_SOCKET", fake_socket)
            .args(args)
            .output()
            .unwrap()
    };

    let refreshed = run(
        &socket_str,
        &[
            "sessions",
            "refresh-tmux",
            "--socket",
            &socket_str,
            "--json",
        ],
    );
    assert!(refreshed.status.success());
    let value: Value = serde_json::from_slice(&refreshed.stdout).unwrap();
    assert_eq!(
        value,
        serde_json::json!({"protocol": 1, "socket": socket_str, "refreshed": 0, "problems": []})
    );

    let plain = run(
        &socket_str,
        &["sessions", "refresh-tmux", "--socket", &socket_str],
    );
    assert!(plain.status.success());
    assert_eq!(
        String::from_utf8_lossy(&plain.stdout).trim(),
        "refreshed 0 sessions"
    );

    let failed = run(
        "/wrong/socket",
        &[
            "sessions",
            "refresh-tmux",
            "--socket",
            &socket_str,
            "--json",
        ],
    );
    assert_eq!(failed.status.code(), Some(1));
    let failed_json: Value = serde_json::from_slice(&failed.stdout).unwrap();
    assert_eq!(failed_json["refreshed"], 0);
    assert!(
        failed_json["problems"][0]
            .as_str()
            .unwrap()
            .contains("tmux lookup failed")
    );

    let empty = run(&socket_str, &["sessions", "refresh-tmux", "--socket", ""]);
    assert_eq!(empty.status.code(), Some(1));
    assert_eq!(empty.stdout, [] as [u8; 0]);
    assert!(String::from_utf8_lossy(&empty.stderr).contains("tmux socket path is empty"));

    let consumers_dir = state_dir.join("consumers");
    std::fs::remove_dir_all(&consumers_dir).unwrap();
    std::fs::write(&consumers_dir, "not a directory").unwrap();
    let consumer_err = run(
        &socket_str,
        &[
            "sessions",
            "refresh-tmux",
            "--socket",
            &socket_str,
            "--json",
        ],
    );
    assert!(consumer_err.status.success());
    let err_json: Value = serde_json::from_slice(&consumer_err.stdout).unwrap();
    assert!(
        err_json["problems"][0]
            .as_str()
            .unwrap()
            .contains("failed to open consumer store")
    );
    let doctor: Value =
        serde_json::from_slice(&run(&socket_str, &["doctor", "--json"]).stdout).unwrap();
    assert!(doctor["checks"].as_array().unwrap().iter().any(|c| {
        c["name"] == "last_sink_error"
            && c["detail"]
                .as_str()
                .unwrap()
                .contains("failed to open consumer store")
    }));
    let sessions: Value =
        serde_json::from_slice(&run(&socket_str, &["sessions", "--json"]).stdout).unwrap();
    assert_eq!(sessions["problems"], serde_json::json!([]));

    drop(sleeper);
}

#[test]
fn ingest_and_reset_isolate_consumer_store_open_failures_as_sink_fanout() {
    for mode in ["ingest", "reset"] {
        let (temp, _temp_dir) = unique_temp_dir(&format!("consumer-store-open-{mode}"));
        let state_dir = temp.join("hooklinesinker");
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::write(state_dir.join("consumers"), "not a directory").unwrap();

        match mode {
            "ingest" => {
                let output = hooklinesinker_isolated(&temp)
                    .args(["ingest", "--agent", "claude", "--event", "Stop"])
                    .write_stdin(r#"{"session_id":"s1","cwd":"/tmp"}"#)
                    .output()
                    .unwrap();
                assert!(output.status.success());
            }
            "reset" => {
                let output = hooklinesinker_isolated(&temp)
                    .args(["sessions", "reset", "--json"])
                    .output()
                    .unwrap();
                assert!(output.status.success());
            }
            _ => unreachable!(),
        }

        let sessions: Value = serde_json::from_slice(
            &hooklinesinker_isolated(&temp)
                .args(["sessions", "--json"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap();
        assert_eq!(
            sessions["problems"],
            serde_json::json!([]),
            "{mode}: consumer store error leaked into sessions problems"
        );

        let doctor: Value = serde_json::from_slice(
            &hooklinesinker_isolated(&temp)
                .args(["doctor", "--json"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap();
        let checks = doctor["checks"].as_array().unwrap();
        assert!(
            checks.iter().any(|c| {
                c["name"] == "last_sink_error"
                    && c["detail"]
                        .as_str()
                        .unwrap()
                        .contains("failed to open consumer store")
            }),
            "{mode}: missing consumer store error in last_sink_error: {checks:?}"
        );
        assert!(
            checks
                .iter()
                .any(|c| c["name"] == "ingest_problems" && c["ok"] == true),
            "{mode}: ingest_problems should stay ok: {checks:?}"
        );
    }
}

#[test]
fn uninstall_non_last_consumer_ignores_corrupt_declaration_and_invalid_agent_env() {
    let (temp, _temp_dir) = unique_temp_dir("uninstall-non-last-corrupt-decl");
    for consumer in ["alpha", "beta"] {
        let output = hooklinesinker_isolated(&temp)
            .args(["install", "--consumer", consumer])
            .output()
            .unwrap();
        assert!(output.status.success());
    }

    let declaration = temp.join("hooklinesinker/executable.json");
    std::fs::write(&declaration, "{not-json").unwrap();

    let output = hooklinesinker_isolated(&temp)
        .env("OPENCODE_CONFIG_DIR", "relative/opencode")
        .args(["uninstall", "--consumer", "alpha"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("removed consumer alpha"));
    assert!(!stdout.contains("last consumer"));
    assert!(declaration.exists());

    let consumers: Value = serde_json::from_slice(
        &hooklinesinker_isolated(&temp)
            .args(["consumers", "--json"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    let names: Vec<&str> = consumers["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["beta"]);
}

#[test]
fn uninstall_last_consumer_recovers_from_corrupt_declaration() {
    let (temp, _temp_dir) = unique_temp_dir("uninstall-last-corrupt-decl");
    install_isolated(&temp);
    let install_hooks = hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "claude"])
        .output()
        .unwrap();
    assert!(install_hooks.status.success());

    let declaration = temp.join("hooklinesinker/executable.json");
    std::fs::write(&declaration, "{not-json").unwrap();

    let output = hooklinesinker_isolated(&temp)
        .args(["uninstall", "--consumer", "test"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout)
            .contains("last consumer; hooks and active binary removed")
    );
    assert!(!declaration.exists());

    let hook_status: Value = serde_json::from_slice(
        &hooklinesinker_isolated(&temp)
            .args(["hooks", "status", "--agent", "claude", "--json"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert_eq!(hook_status["state"], "missing");
}

#[test]
fn hooks_install_uninstall_and_last_consumer_uninstall_include_unsupported_reason() {
    let (temp, _temp_dir) = unique_temp_dir("hooks-unsupported-reason");
    install_isolated(&temp);

    let plugin = temp.join("home/.config/opencode/plugins/hooklinesinker-opencode.ts");
    std::fs::create_dir_all(plugin.parent().unwrap()).unwrap();
    std::fs::write(&plugin, "// unrelated user plugin\n").unwrap();

    let install_err = hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "opencode"])
        .output()
        .unwrap();
    assert!(!install_err.status.success());
    let install_stderr = String::from_utf8_lossy(&install_err.stderr);
    assert!(
        install_stderr.contains("unsupported (the file is not one this tool generated)"),
        "stderr: {install_stderr}"
    );

    let uninstall_err = hooklinesinker_isolated(&temp)
        .args(["hooks", "uninstall", "--agent", "opencode"])
        .output()
        .unwrap();
    assert!(!uninstall_err.status.success());
    let uninstall_stderr = String::from_utf8_lossy(&uninstall_err.stderr);
    assert!(
        uninstall_stderr.contains("unsupported (the file is not one this tool generated)"),
        "stderr: {uninstall_stderr}"
    );

    let consumer_uninstall = hooklinesinker_isolated(&temp)
        .args(["uninstall", "--consumer", "test"])
        .output()
        .unwrap();
    assert!(consumer_uninstall.status.success());
    let leftover_stderr = String::from_utf8_lossy(&consumer_uninstall.stderr);
    assert!(
        leftover_stderr.contains(
            "opencode hooks remain unsupported (the file is not one this tool generated)"
        ),
        "stderr: {leftover_stderr}"
    );
}

#[cfg(unix)]
#[test]
fn cli_symlinked_configs_accept_matching_readonly_install_and_refuse_dangling() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let (temp, _temp_dir) = unique_temp_dir("hooks-symlinks-readonly");
    install_isolated(&temp);

    for agent in ["claude", "pi"] {
        assert!(
            hooklinesinker_isolated(&temp)
                .args(["hooks", "install", "--agent", agent])
                .output()
                .unwrap()
                .status
                .success()
        );
    }

    let managed_dir = temp.join("managed");
    std::fs::create_dir_all(&managed_dir).unwrap();

    let claude_path = temp.join("home/.claude/settings.json");
    let claude_source = managed_dir.join("claude-settings.json");
    std::fs::copy(&claude_path, &claude_source).unwrap();
    std::fs::remove_file(&claude_path).unwrap();
    symlink(&claude_source, &claude_path).unwrap();

    let pi_path = temp.join("home/.pi/agent/extensions/hooklinesinker-pi.ts");
    let pi_source = managed_dir.join("hooklinesinker-pi.ts");
    std::fs::copy(&pi_path, &pi_source).unwrap();
    std::fs::remove_file(&pi_path).unwrap();
    symlink(&pi_source, &pi_path).unwrap();

    for file in [&claude_source, &pi_source] {
        std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o444)).unwrap();
    }
    let _readonly = [claude_path.parent().unwrap(), pi_path.parent().unwrap()]
        .map(|dir| dir_permissions::DirectoryPermissions::set_mode(dir, 0o500));

    for (agent, source) in [("claude", &claude_source), ("pi", &pi_source)] {
        let status = hooklinesinker_isolated(&temp)
            .args(["hooks", "status", "--agent", agent, "--json"])
            .output()
            .unwrap();
        assert!(status.status.success());
        let json: Value = serde_json::from_slice(&status.stdout).unwrap();
        assert_eq!(json["state"], "installed");

        let install = hooklinesinker_isolated(&temp)
            .args(["hooks", "install", "--agent", agent])
            .output()
            .unwrap();
        assert!(
            install.status.success(),
            "matching {agent} symlink install failed: {}",
            String::from_utf8_lossy(&install.stderr)
        );

        let uninstall = hooklinesinker_isolated(&temp)
            .args(["hooks", "uninstall", "--agent", agent])
            .output()
            .unwrap();
        assert!(!uninstall.status.success());
        let stderr = String::from_utf8_lossy(&uninstall.stderr);
        assert!(
            stderr.contains(&source.display().to_string()),
            "{agent} stderr: {stderr}"
        );
    }

    let kimi_path = temp.join("home/.kimi-code/config.toml");
    let kimi_missing = managed_dir.join("missing-kimi.toml");
    std::fs::create_dir_all(kimi_path.parent().unwrap()).unwrap();
    symlink(&kimi_missing, &kimi_path).unwrap();

    let kimi_status = hooklinesinker_isolated(&temp)
        .args(["hooks", "status", "--agent", "kimi", "--json"])
        .output()
        .unwrap();
    assert!(kimi_status.status.success());
    let kimi_json: Value = serde_json::from_slice(&kimi_status.stdout).unwrap();
    assert_eq!(kimi_json["state"], "missing");

    let kimi_install = hooklinesinker_isolated(&temp)
        .args(["hooks", "install", "--agent", "kimi"])
        .output()
        .unwrap();
    assert!(!kimi_install.status.success());
    assert!(
        String::from_utf8_lossy(&kimi_install.stderr).contains(&kimi_missing.display().to_string())
    );
    assert!(
        std::fs::symlink_metadata(&kimi_path)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(!kimi_missing.exists());
}

#[cfg(unix)]
#[test]
fn cli_last_consumer_uninstall_reports_remaining_symlinked_hooks_and_cleans_regular_files() {
    use std::os::unix::fs::symlink;

    let (temp, _temp_dir) = unique_temp_dir("hooks-symlinks-last-consumer");
    install_isolated(&temp);

    for agent in ["claude", "pi"] {
        assert!(
            hooklinesinker_isolated(&temp)
                .args(["hooks", "install", "--agent", agent])
                .output()
                .unwrap()
                .status
                .success()
        );
    }

    let managed_dir = temp.join("managed");
    std::fs::create_dir_all(&managed_dir).unwrap();

    let claude_path = temp.join("home/.claude/settings.json");
    let claude_source = managed_dir.join("claude-settings.json");
    let claude_canonical = std::fs::read_to_string(&claude_path).unwrap();
    std::fs::write(&claude_source, &claude_canonical).unwrap();
    std::fs::remove_file(&claude_path).unwrap();
    symlink(&claude_source, &claude_path).unwrap();

    let pi_path = temp.join("home/.pi/agent/extensions/hooklinesinker-pi.ts");
    let pi_source = managed_dir.join("hooklinesinker-pi.ts");
    let pi_canonical = std::fs::read_to_string(&pi_path).unwrap();
    std::fs::write(&pi_source, &pi_canonical).unwrap();
    std::fs::remove_file(&pi_path).unwrap();
    symlink(&pi_source, &pi_path).unwrap();

    // Hook-free live symlink (Droid) and dangling symlink (Kimi) must stay untouched with no errors.
    let droid_path = temp.join("home/.factory/hooks.json");
    let droid_source = managed_dir.join("droid-hooks.json");
    std::fs::write(&droid_source, r#"{"custom":"keep"}"#).unwrap();
    std::fs::create_dir_all(droid_path.parent().unwrap()).unwrap();
    symlink(&droid_source, &droid_path).unwrap();

    let kimi_path = temp.join("home/.kimi-code/config.toml");
    std::fs::create_dir_all(kimi_path.parent().unwrap()).unwrap();
    symlink(managed_dir.join("missing-kimi.toml"), &kimi_path).unwrap();

    // Regular Codex config with unrelated settings installs and uninstalls normally.
    let codex_path = temp.join("home/.codex/hooks.json");
    std::fs::create_dir_all(codex_path.parent().unwrap()).unwrap();
    std::fs::write(&codex_path, r#"{"unrelated":true}"#).unwrap();
    assert!(
        hooklinesinker_isolated(&temp)
            .args(["hooks", "install", "--agent", "codex"])
            .output()
            .unwrap()
            .status
            .success()
    );

    let consumer_uninstall = hooklinesinker_isolated(&temp)
        .args(["uninstall", "--consumer", "test"])
        .output()
        .unwrap();
    assert!(
        consumer_uninstall.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&consumer_uninstall.stderr)
    );
    let stderr = String::from_utf8_lossy(&consumer_uninstall.stderr);
    assert!(
        stderr.contains("problem: claude hooks could not be removed:")
            && stderr.contains(&claude_source.display().to_string()),
        "stderr: {stderr}"
    );
    assert!(
        stderr.contains("problem: pi hooks could not be removed:")
            && stderr.contains(&pi_source.display().to_string()),
        "stderr: {stderr}"
    );
    assert!(!stderr.contains("droid hooks"), "stderr: {stderr}");
    assert!(!stderr.contains("kimi hooks"), "stderr: {stderr}");

    for link in [&claude_path, &pi_path, &droid_path, &kimi_path] {
        assert!(
            std::fs::symlink_metadata(link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }
    assert_eq!(
        std::fs::read_to_string(&claude_source).unwrap(),
        claude_canonical
    );
    assert_eq!(std::fs::read_to_string(&pi_source).unwrap(), pi_canonical);
    let codex_after: Value = serde_json::from_slice(&std::fs::read(&codex_path).unwrap()).unwrap();
    assert_eq!(codex_after["unrelated"], Value::Bool(true));
    assert_eq!(codex_after["hooks"], serde_json::json!({}));
}

#[cfg(unix)]
struct FakeProbeEnv {
    path_env: String,
    git_log: PathBuf,
    tmux_log: PathBuf,
}

#[cfg(unix)]
fn setup_slow_probes(temp: &std::path::Path, sleep_secs: &str) -> FakeProbeEnv {
    let bin_dir = temp.join("slow-bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let git_log = temp.join("git-calls.log");
    let tmux_log = temp.join("tmux-calls.log");
    for (name, log) in [("git", &git_log), ("tmux", &tmux_log)] {
        let script = bin_dir.join(name);
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\nprintf '{name}\\n' >> \"{}\"\nsleep {sleep_secs}\nexit 0\n",
                log.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path_env = format!(
        "{}:{}",
        bin_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    FakeProbeEnv {
        path_env,
        git_log,
        tmux_log,
    }
}

#[cfg(unix)]
fn probe_call_count(path: &std::path::Path) -> usize {
    std::fs::read_to_string(path).map_or(0, |text| text.lines().count())
}

#[cfg(unix)]
fn assert_clean_ingest_health(temp: &std::path::Path) {
    let doctor: Value = serde_json::from_slice(
        &hooklinesinker_isolated(temp)
            .args(["doctor", "--json"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    let checks = doctor["checks"].as_array().unwrap();
    for name in ["ingest_problems", "last_sink_error"] {
        assert!(
            checks.iter().any(|c| c["name"] == name && c["ok"] == true),
            "expected {name} ok in {checks:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn slow_git_and_tmux_probes_still_commit_and_deliver_within_ingest_budget() {
    let (temp, _temp_dir) = unique_temp_dir("slow-probes-loopback");
    let listener = install_loopback_sink(&temp);
    let probes = setup_slow_probes(&temp, "0.3");
    let work_dir = temp.join("repo");
    std::fs::create_dir_all(&work_dir).unwrap();

    let started = std::time::Instant::now();
    let (output, delivered) = std::thread::scope(|scope| {
        let ingest = scope.spawn(|| {
            hooklinesinker_isolated(&temp)
                .current_dir(&work_dir)
                .env("PATH", &probes.path_env)
                .env("TMUX_PANE", "%0")
                .env("TMUX", "/tmp/fake-tmux,123,0")
                .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
                .write_stdin(r#"{"session_id":"slow-probe-session"}"#)
                .output()
                .unwrap()
        });
        let (stream, event) = loopback::accept_sink_request(&listener);
        loopback::accept_sink_ok(stream);
        (ingest.join().unwrap(), event)
    });
    let elapsed = started.elapsed();

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stderr.is_empty(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        elapsed < std::time::Duration::from_millis(1_500),
        "ingest took {elapsed:?}, exceeding 1.5s budget"
    );
    assert_eq!(delivered["session"]["id"], "slow-probe-session");
    assert_eq!(delivered["tmux"]["pane"], "%0");
    assert!(probe_call_count(&probes.git_log) >= 1);
    assert!(probe_call_count(&probes.tmux_log) >= 1);

    let records: Vec<_> = std::fs::read_dir(temp.join("hooklinesinker/status"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(records.len(), 1);
    let record: Value = serde_json::from_slice(&std::fs::read(&records[0]).unwrap()).unwrap();
    assert_eq!(record["agent"], "claude");
    assert_eq!(record["session"]["id"], "slow-probe-session");
    assert_eq!(record["tmux"]["pane"], "%0");
    assert_clean_ingest_health(&temp);
}

#[cfg(unix)]
#[test]
fn ignored_hooks_skip_all_git_and_tmux_probes_and_preserve_neutral_responses() {
    let (temp, _temp_dir) = unique_temp_dir("ignored-zero-probes");
    install_isolated(&temp);
    let probes = setup_slow_probes(&temp, "0.3");
    let work_dir = temp.join("repo");
    std::fs::create_dir_all(&work_dir).unwrap();

    // 1. Copilot-child Claude hook (spawned under a `node .../copilot` parent process)
    let fake_copilot = temp.join("copilot");
    std::fs::write(
        &fake_copilot,
        "const { spawnSync } = require('child_process');\n\
         const res = spawnSync(process.argv[2], process.argv.slice(3), { stdio: 'inherit' });\n\
         process.exit(res.status ?? 1);\n",
    )
    .unwrap();
    let mut copilot_child = std::process::Command::new("node");
    copilot_child
        .arg(&fake_copilot)
        .arg(assert_cmd::cargo::cargo_bin("hooklinesinker"))
        .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
        .current_dir(&work_dir)
        .env("XDG_STATE_HOME", &temp)
        .env("HOME", temp.join("home"))
        .env("XDG_DATA_HOME", temp.join("data"))
        .env("PATH", &probes.path_env)
        .env("TMUX_PANE", "%0")
        .env("TMUX", "/tmp/fake-tmux,123,0")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = copilot_child.spawn().unwrap();
    {
        use std::io::Write;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(br#"{"session_id":"copilot-child-claude"}"#)
            .unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    assert_eq!(String::from_utf8_lossy(&output.stderr), "");

    // 2. Ignored Copilot subagent (parentAgentId and agentType)
    for payload in [
        r#"{"sessionId":"sub-1","parentAgentId":"root-1","toolName":"Bash"}"#,
        r#"{"sessionId":"sub-2","agentType":"explore","toolName":"Bash"}"#,
    ] {
        let output = hooklinesinker_isolated(&temp)
            .current_dir(&work_dir)
            .env("PATH", &probes.path_env)
            .env("TMUX_PANE", "%0")
            .env("TMUX", "/tmp/fake-tmux,123,0")
            .args(["ingest", "--agent", "copilot", "--event", "PreToolUse"])
            .write_stdin(payload)
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(String::from_utf8_lossy(&output.stdout), "");
        assert_eq!(String::from_utf8_lossy(&output.stderr), "");
    }

    // 3. Ignored Antigravity subagent — preserves neutral allow JSON
    let ag_subagent = include_str!("fixtures/antigravity-stop.json").replace(
        r#""rootConversationId": "antigravity-conversation""#,
        r#""rootConversationId": "parent-conversation""#,
    );
    let ag_output = hooklinesinker_isolated(&temp)
        .current_dir(&work_dir)
        .env("PATH", &probes.path_env)
        .env("TMUX_PANE", "%0")
        .env("TMUX", "/tmp/fake-tmux,123,0")
        .args(["ingest", "--agent", "antigravity", "--event", "Stop"])
        .write_stdin(ag_subagent)
        .output()
        .unwrap();
    assert!(ag_output.status.success());
    assert_eq!(
        String::from_utf8(ag_output.stdout).unwrap(),
        "{\"decision\":\"allow\"}\n"
    );
    assert_eq!(String::from_utf8_lossy(&ag_output.stderr), "");

    assert_eq!(probe_call_count(&probes.git_log), 0);
    assert_eq!(probe_call_count(&probes.tmux_log), 0);

    let status_dir = temp.join("hooklinesinker/status");
    let record_count = std::fs::read_dir(&status_dir).map_or(0, Iterator::count);
    assert_eq!(record_count, 0);
    assert_clean_ingest_health(&temp);
}

#[cfg(unix)]
#[test]
fn delayed_stdin_past_probe_reserve_skips_probes_and_still_delivers_within_budget() {
    let (temp, _temp_dir) = unique_temp_dir("delayed-stdin-skip-probes");
    let listener = install_loopback_sink(&temp);
    let probes = setup_slow_probes(&temp, "0.3");
    let work_dir = temp.join("repo");
    std::fs::create_dir_all(&work_dir).unwrap();

    let started = std::time::Instant::now();
    let (output, delivered) = std::thread::scope(|scope| {
        let mut child = std::process::Command::new(assert_cmd::cargo::cargo_bin("hooklinesinker"))
            .current_dir(&work_dir)
            .env("XDG_STATE_HOME", &temp)
            .env("HOME", temp.join("home"))
            .env("XDG_DATA_HOME", temp.join("data"))
            .env("PATH", &probes.path_env)
            .env("TMUX_PANE", "%0")
            .env("TMUX", "/tmp/fake-tmux,123,0")
            .args(["ingest", "--agent", "claude", "--event", "SessionStart"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let writer = scope.spawn(move || {
            use std::io::Write;
            std::thread::sleep(std::time::Duration::from_millis(650));
            stdin
                .write_all(br#"{"session_id":"delayed-stdin-session"}"#)
                .unwrap();
        });
        let (stream, event) = loopback::accept_sink_request(&listener);
        loopback::accept_sink_ok(stream);
        writer.join().unwrap();
        (child.wait_with_output().unwrap(), event)
    });
    let elapsed = started.elapsed();

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stderr.is_empty(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        elapsed < std::time::Duration::from_millis(1_500),
        "ingest took {elapsed:?}, exceeding 1.5s budget"
    );
    assert_eq!(delivered["session"]["id"], "delayed-stdin-session");
    assert_eq!(delivered["tmux"]["pane"], "%0");
    assert_eq!(probe_call_count(&probes.git_log), 0);
    assert_eq!(probe_call_count(&probes.tmux_log), 0);

    let records: Vec<_> = std::fs::read_dir(temp.join("hooklinesinker/status"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(records.len(), 1);
    let record: Value = serde_json::from_slice(&std::fs::read(&records[0]).unwrap()).unwrap();
    assert_eq!(record["agent"], "claude");
    assert_eq!(record["session"]["id"], "delayed-stdin-session");
    assert_eq!(record["tmux"]["pane"], "%0");
    assert_clean_ingest_health(&temp);
}

#[cfg(unix)]
struct FakeCodexHost {
    child: std::process::Child,
    stdin: Option<std::process::ChildStdin>,
    stdout: std::io::BufReader<std::process::ChildStdout>,
}

#[cfg(unix)]
impl FakeCodexHost {
    fn start(temp: &std::path::Path) -> Self {
        let fake_codex = temp.join("codex");
        std::fs::write(
            &fake_codex,
            "const { spawnSync } = require('child_process');\n\
             const readline = require('readline');\n\
             const bin = process.argv[2];\n\
             const rl = readline.createInterface({ input: process.stdin });\n\
             rl.on('line', (line) => {\n\
               const tab = line.indexOf('\\t');\n\
               const event = line.slice(0, tab);\n\
               const payload = line.slice(tab + 1);\n\
               const res = spawnSync(bin, ['ingest', '--agent', 'codex', '--event', event], {\n\
                 input: payload,\n\
                 stdio: ['pipe', 'ignore', 'inherit'],\n\
               });\n\
               process.stdout.write((res.status ?? 1) + '\\n');\n\
             });\n",
        )
        .unwrap();
        let bin = assert_cmd::cargo::cargo_bin("hooklinesinker");
        let mut child = std::process::Command::new("node")
            .arg(&fake_codex)
            .arg(&bin)
            .env("XDG_STATE_HOME", temp)
            .env("HOME", temp.join("home"))
            .env("XDG_DATA_HOME", temp.join("data"))
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::inherit())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take();
        let stdout = std::io::BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            stdin,
            stdout,
        }
    }

    fn ingest(&mut self, event: &str, payload: &str) {
        use std::io::{BufRead, Write};
        let stdin = self.stdin.as_mut().unwrap();
        writeln!(stdin, "{event}\t{payload}").unwrap();
        stdin.flush().unwrap();
        let mut status_line = String::new();
        self.stdout.read_line(&mut status_line).unwrap();
        assert_eq!(
            status_line.trim(),
            "0",
            "fake codex ingest failed for {event}"
        );
    }

    fn stop(mut self) {
        drop(self.stdin.take());
        let _ = self.child.wait();
    }
}

#[cfg(unix)]
impl Drop for FakeCodexHost {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(unix)]
#[test]
fn sessions_json_reports_last_prompt_at_awaiting_user_and_omits_them_for_legacy_records() {
    let (temp, _temp_dir) = unique_temp_dir("prompt-and-awaiting-user");
    install_isolated(&temp);

    let status_dir = temp.join("hooklinesinker/status");
    std::fs::create_dir_all(&status_dir).unwrap();

    let mut host = FakeCodexHost::start(&temp);
    host.ingest("UserPromptSubmit", r#"{"session_id":"cli-codex"}"#);
    host.ingest(
        "PreToolUse",
        r#"{"session_id":"cli-codex","tool_name":"request_user_input","tool_use_id":"call_cli_1"}"#,
    );

    let prompt_times_path = temp.join("hooklinesinker/prompt-times.json");
    assert!(prompt_times_path.is_file());
    assert_eq!(
        std::fs::metadata(&prompt_times_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    let persisted_paths: Vec<_> = std::fs::read_dir(&status_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(persisted_paths.len(), 1);
    let persisted: Value =
        serde_json::from_slice(&std::fs::read(&persisted_paths[0]).unwrap()).unwrap();
    assert_eq!(persisted["agent"], "codex");
    assert_eq!(persisted["phase"], "idle");
    assert_eq!(persisted["awaitingUser"], true);
    let prompt_at = persisted["lastPromptAt"].as_str().unwrap().to_string();
    assert!(prompt_at.ends_with('Z') && prompt_at.len() == 20);

    // Seed a legacy stored record owned by a live sleeper process (no lastPromptAt, no awaitingUser).
    let legacy_sleeper = Sleeper::start();
    let legacy_binding = "a".repeat(64);
    write_parallel_record(
        &status_dir,
        &legacy_binding,
        "claude",
        "legacy-claude",
        &legacy_sleeper.identity(),
        "2026-12-29T12:00:00Z",
    );

    // Poll sessions --json twice: fields stay intact and legacy record omits both.
    for _ in 0..2 {
        let sessions_out = hooklinesinker_isolated(&temp)
            .args(["sessions", "--json"])
            .output()
            .unwrap();
        assert!(sessions_out.status.success());
        let payload: Value = serde_json::from_slice(&sessions_out.stdout).unwrap();
        assert_eq!(payload["protocol"], 1);
        assert_eq!(payload["problems"], serde_json::json!([]));
        let sessions = payload["sessions"].as_array().unwrap();
        let codex = sessions
            .iter()
            .find(|s| s["session"]["id"] == "cli-codex")
            .unwrap();
        assert_eq!(codex["phase"], "idle");
        assert_eq!(codex["lastPromptAt"], prompt_at);
        assert_eq!(codex["awaitingUser"], true);
        assert!(codex.get("awaitingUserToolUseId").is_none());

        let claude_legacy = sessions
            .iter()
            .find(|s| s["session"]["id"] == "legacy-claude")
            .unwrap();
        assert!(claude_legacy.get("lastPromptAt").is_none());
        assert!(claude_legacy.get("awaitingUser").is_none());
    }

    // Resolving the Codex question with matching tool_use_id omits awaitingUser while keeping lastPromptAt.
    host.ingest(
        "PostToolUse",
        r#"{"session_id":"cli-codex","tool_name":"request_user_input","tool_use_id":"call_cli_1"}"#,
    );

    let sessions_after = hooklinesinker_isolated(&temp)
        .args(["sessions", "--json"])
        .output()
        .unwrap();
    assert!(sessions_after.status.success());
    let payload: Value = serde_json::from_slice(&sessions_after.stdout).unwrap();
    let codex = payload["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["session"]["id"] == "cli-codex")
        .unwrap();
    assert_eq!(codex["lastPromptAt"], prompt_at);
    assert!(codex.get("awaitingUser").is_none());

    host.stop();
    drop(legacy_sleeper);

    let reset = hooklinesinker_isolated(&temp)
        .args(["sessions", "reset", "--json"])
        .output()
        .unwrap();
    assert!(reset.status.success());
    assert!(!prompt_times_path.exists());
}
