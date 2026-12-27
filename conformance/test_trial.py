"""실측 모드(trial.py)의 판정 규칙. 데몬을 띄우는 전체 흐름은 `--saba-core`를 줄 때만 돈다 (맨 아래)."""
import importlib.util
import json
import os
import pathlib
import shutil
import subprocess
import sys
import zipfile
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

HERE = pathlib.Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("saba_trial", HERE / "trial.py")
trial = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(trial)


def test_saved_server_registrations_have_a_module_entry(module):
    """설치 파일이 없는 CI에서도 등록된 명령의 누락을 찾는다. 실제 빌드 일치는 실측에서 검사한다."""
    _, known = trial.command_names(module.manifest)
    for versions in trial.registration_records(module.dir).values():
        for registered, _ in versions.values():
            missing = registered - known
            assert not missing, f"모듈에 없는 서버 명령  {', '.join(sorted(missing))}"


def test_console_verbs_come_from_console_commands_and_the_stop_command():
    manifest = {
        "config": {"stop_command": "stop"},
        "commands": {"fields": [
            {"name": "say", "method": "console", "console_template": "say {message}"},
            {"name": "save", "method": "console", "console_template": "/save-all flush"},
            {"name": "players", "method": "rest", "endpoint_template": "/players"},
            {"name": "custom", "method": "module"},
            {"name": "raw", "method": "console", "console_template": "{line}"},
        ]},
    }
    assert trial.console_verbs(manifest) == ["save-all", "say", "stop"]


def test_help_compares_heads_and_not_description_text():
    lines = ["[12:00:00 INFO]: /say <message>", "[12:00:00 INFO]: save-all [flush]", "stopwatch is not stop"]
    assert trial.help_gaps(lines, ["say", "save-all", "stop", "kick", "save"]) == ["stop", "kick", "save"]


def test_help_check_includes_prepared_and_legacy_console_commands():
    manifest = {"commands": {"fields": [
        {"name": "move", "method": "module", "console_heads": ["Move", "move-other"]},
        {"name": "move-self", "method": "in_game"},
        {"name": "old-form", "method": "rcon", "rcon_template": "/show {name}"},
        {"name": "other", "method": "console", "rcon_template": "SHOW all"},
        {"name": "old-hook", "method": "dual", "console_heads": ["give"]},
        {"name": "default-hook", "console_heads": ["remove"]},
    ]}}
    verbs = trial.console_verbs(manifest)
    assert trial.help_gaps(["/move <target>", "show", "give"], verbs) == ["move-other", "remove"]
    assert verbs == ["give", "move", "move-other", "remove", "show"]


def test_help_ignores_examples_chat_prose_and_echoes():
    lines = [
        "help", "Available commands:", "Unknown command: restart", "null",
        "[12:00:10] [Server thread/INFO]: System chat: /open <box>\r\n/close",
        "[INPUT/INFO] freeze", "<player> /freeze now",
        "LOG  : General f:0 st:1> * clear : Use /wipe then stop.",
        "\x1b[32mlook <name>\x1b[0m\tShow a list of users.", "shut-down\tShutdown and save.",
        "move faster, then quit", "game:rescue [name]",
    ]
    assert trial.help_gaps(lines, ["help", "open", "close", "clear", "wipe", "stop", "look", "list",
                                   "shut-down", "save", "freeze", "restart", "move", "game:rescue"]) == [
        "help", "wipe", "stop", "list", "save", "freeze", "restart", "move",
    ]


def test_help_both_directions_cover_native_names_aliases_and_in_game_forms():
    manifest = {
        "commands": {"fields": [
            {"name": "move", "method": "console", "console_template": "/go {x}"},
            {"name": "self", "method": "in_game"},
            {"name": "inspect", "method": "module", "console_heads": ["scan"]},
            {"name": "remote", "method": "rest"},
        ]},
        "aliases": {"commands": {"move": {"aliases": ["warp"]}}},
    }
    lines = ["/go <x>", "warp", "* self : only for players", "scan\tExamine.", "remote", "move", "warp"]
    ok, detail = trial.compare_help(manifest, lines)
    assert not ok and "move" in detail and "remote" in detail and "warp" not in detail and "self" not in detail
    assert trial.compare_help(manifest, lines[:4])[0]
    assert not trial.compare_help(manifest, lines[1:4])[0]  # 별명이 원래 철자를 증명하지 않는다.


def test_single_line_usage_and_repeated_name_only_check_the_command_position():
    manifest = {"commands": {"fields": [
        {"name": name, "method": "console", "console_template": name}
        for name in ["announce", "exit", "list"]
    ]}}
    lines = ["Commands: announce <message>, list, exit"]
    assert trial.compare_help(manifest, lines)[0]
    assert not trial.compare_help(manifest, ["Commands: announce <message>, list, exit-extra"])[0]
    assert not trial.compare_help(manifest, ["announce\tSee exit", "list"])[0]


def test_help_requires_embedded_command_and_allows_an_alternative_log_category():
    manifest = {"commands": {"fields": [
        {"name": "greet", "method": "console", "console_template": "as {name} do greet {text}"},
    ]}}
    lines = ["[08:21:13] [Worker/INFO]: Output stream: /as <name>"]
    ok, detail = trial.compare_help(manifest, lines)
    assert not ok and "greet" in detail
    assert trial.compare_help(manifest, lines + ["/greet <text>"])[0]
    assert not trial.compare_help(manifest, ["/greet <text>"])[0]
    assert trial.help_verbs(["Commands: move <x,y>, close, open"]) == {"move", "close", "open"}


def test_live_help_ignores_input_and_system_messages(tmp_path, monkeypatch):
    current = Mock()
    current.manifest = {"protocols": {"supported": ["stdin"]},
                        "commands": {"fields": [{"name": "ping", "method": "console", "console_template": "ping"}]}}
    current.args.help_command = "?"
    current.module_dir = current.server_dir = tmp_path
    current.daemon.call.return_value = (200, {})
    current.console_since.side_effect = [[], [{"source": "input", "content": "ping"},
                                             {"source": "system", "content": "/ping"}]]
    monkeypatch.setattr(trial.time, "sleep", lambda _: None)
    trial.Trial.help(current)
    assert current.report.add.call_args.args[:2] == ("help", "warn")


def test_help_ignores_diagnostic_log_records_but_accepts_commands_with_the_same_names():
    log = ["ERROR: Translation  f:0 st:1 at Locale.get > ERROR: Missing translation",
           "WARN : Worker f:1 st:2> Missing arguments", "[10:00:01] [Worker/WARN]: /move <item>",
           "* launch : Start a session"]
    assert trial.help_verbs(log) == {"launch"}
    assert trial.help_verbs(["/error <number>", "warn\tNotify."]) == {"error", "warn"}


def test_live_help_uses_the_direct_reply_on_rcon_and_never_counts_a_failed_request(tmp_path):
    current = Mock(instance="local", module_dir=tmp_path, server_dir=tmp_path)
    current.manifest = {"protocols": {"supported": ["rcon"]},
                        "commands": {"fields": [{"name": "ping", "method": "rcon", "rcon_template": "ping"}]}}
    current.args.help_command = "?"
    for success, status in [(True, "ok"), (False, "warn")]:
        current.daemon.call.return_value = (200, {"success": success, "data": {"response": "/ping"}})
        trial.Trial.help(current)
        assert current.report.add.call_args.args[:2] == ("help", status)
        current.daemon.call.assert_called_with("POST", "/api/instance/local/rcon", {"command": "?"})
    current.console_since.assert_not_called()


def test_help_gaps_is_case_insensitive():
    assert trial.help_gaps(["KICK <player>"], ["kick"]) == []


@pytest.mark.parametrize("result, expected", [
    ({"success": False, "error_code": "sandbox_unavailable", "message": "x"}, "sandbox_unavailable"),
    ({"success": False, "error_code": "module_exception", "stderr_tail": ["PermissionError: [WinError 5] Access is denied: 'C:\\x'"]}, "PermissionError"),
    ({"success": False, "message": "msiexec failed with exit code 1601"}, "1601"),
    ({"success": False, "error": "tempfile: [Errno 13] Permission denied"}, "Errno 13"),
    ({"success": False, "error_code": "download_failed", "message": "HTTP 404"}, None),
    ({"success": True, "message": "Access is denied"}, None),
])
def test_sandbox_suspect_flags_isolation_failures_only(result, expected):
    assert trial.sandbox_suspect(result) == expected


def test_snapshot_and_changes(tmp_path):
    (tmp_path / "world").mkdir()
    (tmp_path / "world" / "level.dat").write_text("a")
    (tmp_path / "server.jar").write_text("jar")
    (tmp_path / "backups").mkdir()
    (tmp_path / "backups" / "x.zip").write_text("z")
    (tmp_path / "instance.json").write_text("{}")
    before = trial.snapshot(tmp_path)
    assert set(before) == {"world/level.dat", "server.jar"}
    (tmp_path / "world" / "level.dat").write_text("bb")
    (tmp_path / "world" / "new.dat").write_text("n")
    (tmp_path / "server.jar").unlink()
    after = trial.snapshot(tmp_path)
    assert trial.changed(before, after) == ["world/level.dat", "world/new.dat"]
    assert trial.removed(before, after) == ["server.jar"]


def test_play_data_ignores_logs_and_locks():
    files = ["world/level.dat", "logs/latest.log", "server.log", "world/session.lock", "Saved/Logs/x.txt"]
    assert trial.play_data(files) == ["world/level.dat"]


def test_play_data_distinguishes_the_server_profile_cache_from_saved_data(tmp_path):
    server = tmp_path / "server"
    saved = ["server/ops.json", "server/whitelist.json", "server/plugins/users/usercache.json",
             "server/world/usercache.json", "server/world/playerdata/player.dat"]
    files = ["server/usercache.json", *saved]
    assert trial.play_data(files, instance_dir=tmp_path, server_dir=server) == saved
    external = tmp_path.parent / "outside"
    files = [(external / "usercache.json").as_posix(), *saved]
    assert trial.play_data(files, instance_dir=tmp_path, server_dir=external) == saved


def _backup_zip(path, manifest_name, entries):
    with zipfile.ZipFile(path, "w") as z:
        z.writestr(manifest_name, json.dumps({"version": 2, "paths": entries, "files": []}))


def test_backup_targets_read_both_manifest_versions(tmp_path):
    _backup_zip(tmp_path / "a.zip", "saba-backup-v2.json", [{"entry": "0", "path": str(tmp_path / "world"), "is_file": False}])
    _backup_zip(tmp_path / "b.zip", "saba-backup.json", [{"entry": "0", "path": str(tmp_path / "ops.json"), "is_file": True}])
    assert trial.backup_targets(tmp_path / "a.zip") == [tmp_path / "world"]
    assert trial.backup_targets(tmp_path / "b.zip") == [tmp_path / "ops.json"]
    (tmp_path / "c.zip").write_text("not a zip")
    assert trial.backup_targets(tmp_path / "c.zip") is None


def test_uncovered_lists_play_data_outside_the_backup(tmp_path):
    targets = [tmp_path / "world", tmp_path / "ops.json"]
    files = ["world/level.dat", "ops.json", "banned.json", "world2/x.dat"]
    assert trial.uncovered(tmp_path, files, targets) == ["banned.json", "world2/x.dat"]


def test_trial_supplies_a_temporary_launch_password_without_reporting_it(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(trial.tempfile, "mkdtemp", lambda **kw: str(tmp_path))
    game = trial.Trial(SimpleNamespace(module=HERE / "fixtures" / "trialgame", saba_core=tmp_path / "core",
                                       accept_agreement=[], install_timeout=30))
    game.manifest["settings"] = {"fields": [
        {"name": "udp_port", "port": True},
        {"name": "owner", "type": "password", "arg": "-owner {value}"},
        {"name": "discord_token", "type": "password"},
    ]}
    game.daemon.call = Mock(side_effect=[(200, {"id": "mock"}), (200, {"error": "stop before download"})])
    assert not game.install()
    settings = game.daemon.call.call_args_list[0].args[2]["module_settings"]
    assert set(settings) == {"udp_port", "owner"}
    assert settings["owner"] and settings["owner"] not in game.report.json() + capsys.readouterr().out
    assert str(settings["udp_port"]) in game.report.json()


def test_trial_rechecks_an_unknown_function_list_after_install():
    daemon = Mock()
    daemon.call.return_value = (200, {"modules": [
        {"name": "other", "functions": ["get_installed_version"]},
        {"name": "game", "functions": ["validate"]},
    ]})
    game = SimpleNamespace(name="game", instance="id", functions=None, daemon=daemon,
                           report=trial.Report("game", "Windows", True))
    assert not trial.Trial.implements(game, "installed-version", "get_installed_version")
    assert trial.Trial.implements(game, "validate", "validate")
    assert game.report.counts()["skip"] == 1
    daemon.call.assert_called_once_with("GET", "/api/modules")


def test_trial_still_calls_optional_functions_when_the_list_remains_unknown():
    daemon = Mock()
    daemon.call.return_value = (200, {"modules": [{"name": "game", "functions": None}]})
    game = SimpleNamespace(name="game", instance="id", functions=None, daemon=daemon)
    assert trial.Trial.implements(game, "installed-version", "get_installed_version")


def test_report_counts_and_exit_code():
    report = trial.Report(module="mygame", platform="Windows", isolated=True)
    report.add("boot", "ok", "daemon ready")
    report.add("install", "fail", "download failed", functions=["install_server"], suspect="1601")
    report.add("help", "warn", "missing: kick")
    report.add("reset", "skip", "not started")
    assert report.counts() == {"ok": 1, "fail": 1, "warn": 1, "skip": 1}
    assert report.exit_code() == 1
    text = report.markdown()
    assert "mygame" in text and "install_server" in text and "1601" in text and "AppContainer" in text
    data = json.loads(report.json())
    assert data["steps"][1]["suspect"] == "1601"


def test_report_without_failures_passes():
    report = trial.Report(module="m", platform="Linux", isolated=False)
    report.add("boot", "ok", "")
    report.add("help", "warn", "")
    assert report.exit_code() == 0
    assert "격리 없음" in report.markdown()


# 전체 흐름: 데몬과 러너를 실제로 띄운다

def test_trial_runs_the_fixture_module_through_a_real_daemon(pytestconfig, tmp_path):
    saba_core = pytestconfig.getoption("--saba-core")
    if not saba_core:
        pytest.skip("--saba-core <saba-core 실행 파일>을 주면 데몬으로 실측한다")
    # 데몬이 허용하는 Java 런타임으로 서버를 띄우도록 JDK 17 이상으로 임시 배포판을 만든다.
    module = shutil.copytree(HERE / "fixtures" / "trialgame", tmp_path / "trialgame")
    source = module / "server" / "TrialGame.java"
    jar = source.parent / trial.load_manifest(module)["config"]["server_executable"]
    subprocess.run(["javac", "--release", "17", "-encoding", "UTF-8", "-d", str(tmp_path), str(source)],
                   check=True, timeout=60)
    subprocess.run(["jar", "--create", "--file", str(jar), "--main-class", source.stem,
                    "-C", str(tmp_path), source.with_suffix(".class").name], check=True, timeout=60)
    out = tmp_path / "report"
    proc = subprocess.run(
        [sys.executable, str(HERE / "trial.py"), str(module), "--saba-core", saba_core,
         "--out", str(out), "--install-timeout", "300"],
        capture_output=True, text=True, encoding="utf-8", timeout=900,
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
    )
    report = json.loads((out / "trial-report.json").read_text(encoding="utf-8"))
    steps = {s["name"]: s for s in report["steps"]}
    assert proc.returncode == 0, proc.stdout + proc.stderr + (out / "trial-report.md").read_text(encoding="utf-8")
    for name in ("boot", "install", "settings", "settings-write", "properties", "start", "ready", "stop", "reset"):
        assert steps[name]["status"] == "ok", steps[name]
    # 픽스처 help는 일부러 kick을 빠뜨린다
    assert steps["help"]["status"] == "warn" and "kick" in steps["help"]["detail"]
    # 픽스처는 정지할 때 world/와 함께 백업에 없는 notes.txt도 쓴다
    assert steps["backup"]["status"] == "warn" and "notes.txt" in steps["backup"]["detail"]


def test_port_settings_all_get_free_ports():
    manifest = {"settings": {"fields": [
        {"name": "port", "type": "number", "default": 7777},
        {"name": "rest_port", "type": "number", "default": 8212, "port": True},
        {"name": "udp_port", "type": "number", "default": 16262, "port": True},
        {"name": "max_players", "type": "number", "default": 8},
    ]}}
    picked = iter([40001, 40002, 40003])
    assert trial.port_settings(manifest, lambda: next(picked)) == {"port": 40001, "rest_port": 40002, "udp_port": 40003}


def test_play_data_ignores_program_files_the_server_unpacks():
    files = ["libraries/com/x/y.jar", "bin/native.dll", "world/region/r.0.0.mca", "plugins/a.so"]
    assert trial.play_data(files) == ["world/region/r.0.0.mca"]


def test_live_console_lines_only_come_from_the_running_buffer():
    live = {"lines": [{"id": 4, "content": "a"}, {"id": 5, "content": "b"}], "epoch": 1}
    assert trial.live_lines(live, 5) == (["b"], 6, True)
    # 서버가 끝나 디스크 기록으로 넘어가면 since를 무시하고 앞 줄까지 돌려준다: 쓰지 않는다
    disk = {"lines": [{"id": 0, "content": "[2026-10-25 12:00:00] [stdout/INFO] old"}]}
    assert trial.live_lines(disk, 6) == ([], 6, False)
