import pytest
"""Tests for Minecraft lifecycle module functions."""
import json
import os
import subprocess
import sys
import tempfile
from unittest import mock

MODULE_DIR = os.path.dirname(os.path.abspath(__file__))

# 데몬이 호출하는 lifecycle 함수 전체 (src/supervisor/mod.rs, src/ipc/handlers/*)
DAEMON_FUNCTIONS = {
    "get_launch_command", "stop", "status", "command", "validate", "configure",
    "read_properties", "reset_properties", "reset_server", "reset_preview", "read_lists", "import_settings",
    "diagnose_log", "list_versions",
    "get_version_details", "install_server", "get_installed_version", "instance_commands",
}


def test_property_key_map_coverage():
    """module.toml file_key values should reference valid server.properties keys."""
    from daemon_rcon import setting_file_keys
    for friendly_name, prop_key in setting_file_keys(MODULE_DIR).items():
        # Most mapped keys should exist in DEFAULT_PROPERTIES
        # (some might be saba-chan-specific, so we just check format)
        assert "-" in prop_key or "." in prop_key or prop_key.isalpha(), \
            f"Key map entry '{friendly_name}' -> '{prop_key}' looks invalid"


def test_server_properties_manager_write_and_read():
    """ServerPropertiesManager read/write roundtrip."""
    from minecraft.lifecycle import ServerPropertiesManager
    with tempfile.TemporaryDirectory() as tmpdir:
        mgr = ServerPropertiesManager(tmpdir)
        props = {"server-port": "25565", "gamemode": "creative", "motd": "Test Server"}
        mgr.write(props)
        assert mgr.exists()
        result = mgr.read()
        assert result["server-port"] == "25565"
        assert result["gamemode"] == "creative"
        assert result["motd"] == "Test Server"


def test_server_properties_manager_update():
    """ServerPropertiesManager update merges into existing."""
    from minecraft.lifecycle import ServerPropertiesManager
    with tempfile.TemporaryDirectory() as tmpdir:
        mgr = ServerPropertiesManager(tmpdir)
        mgr.write({"server-port": "25565", "gamemode": "survival"})
        mgr.update({"gamemode": "creative"})
        result = mgr.read()
        assert result["server-port"] == "25565"
        assert result["gamemode"] == "creative"


def test_a_failed_properties_save_keeps_the_old_file(monkeypatch):
    """저장이 중간에 실패해도 server.properties가 비거나 잘리지 않는다 (화이트리스트 등 접속 설정이 기본값으로 돌아가지 않게)"""
    from minecraft.lifecycle import ServerPropertiesManager
    with tempfile.TemporaryDirectory() as tmpdir:
        mgr = ServerPropertiesManager(tmpdir)
        mgr.write({"white-list": "true", "online-mode": "true"})
        before = open(mgr.path, "rb").read()

        def broken_replace(*_):
            raise OSError("disk full")
        # 바꾸는 단계에서 실패시킨다 (Windows는 기존 파일을 os.replace가 아니라 ReplaceFileW로 바꾼다)
        import daemon_rcon
        monkeypatch.setattr(daemon_rcon, "_replace_keeping_access", broken_replace)

        assert mgr.update({"white-list": "false"}) is False
        assert mgr.write({"white-list": "false"}) is False
        assert open(mgr.path, "rb").read() == before
        assert [n for n in os.listdir(tmpdir) if n.endswith(".tmp")] == []


def test_server_properties_manager_update_new_file():
    """ServerPropertiesManager update creates file from defaults if missing."""
    from minecraft.lifecycle import ServerPropertiesManager
    with tempfile.TemporaryDirectory() as tmpdir:
        mgr = ServerPropertiesManager(tmpdir)
        assert not mgr.exists()
        mgr.update({"motd": "Hello World"})
        assert mgr.exists()
        result = mgr.read()
        assert result["motd"] == "Hello World"
        # Defaults should also be present
        assert "server-port" in result


def _make_fake_jar(tmpdir, name="server.jar"):
    """Create a fake server jar for tests. Returns its path."""
    jar_path = os.path.join(tmpdir, name)
    with open(jar_path, "w") as f:
        f.write("fake")
    return jar_path


# get_launch_command tests

def test_build_launch_info_basic():
    """get_launch_command returns program, args, working_dir on valid config."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        result = get_launch_command({
            "server_executable": jar,
            "working_dir": tmpdir,
            "ram": 2,
        })
        assert result["success"] is True
        assert "program" in result
        assert "-Xmx2G" in result["args"]
        assert "-Xms1G" in result["args"]  # 소규모 프로필: 시작 힙은 작게
        assert "-jar" in result["args"]
        assert result["working_dir"] == os.path.abspath(tmpdir)


def test_launch_keeps_the_console_utf8_and_without_color_codes():
    """데몬은 콘솔을 UTF-8 글자로 주고받는다. 로캘이 POSIX인 Linux에서 Paper·Spigot·Forge는 한글 공지를 `???`로 바꿨고,
    Paper 계열은 파이프에도 ANSI 색 코드를 넣어 실패 모양(`No player was found`)·답 모양(`Seed: [..]`)이 맞지 않았다 (클라우드 실측 26.3)"""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        args = get_launch_command({"server_executable": jar, "working_dir": tmpdir, "ram": 2})["args"]
        flags = ["-Dstdin.encoding=UTF-8", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8",
                 # Java 17 이하는 sun.stdout.encoding·file.encoding을 본다
                 "-Dsun.stdout.encoding=UTF-8", "-Dsun.stderr.encoding=UTF-8", "-Dfile.encoding=UTF-8",
                 "-Dterminal.ansi=false"]
        assert all(f in args for f in flags)
        assert max(args.index(f) for f in flags) < args.index("-jar"), "JVM 인자 자리에 둔다"


def test_build_launch_info_missing_jar():
    """get_launch_command returns action_required when jar missing."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        result = get_launch_command({
            "working_dir": tmpdir,
            "ram": 2,
        })
        assert result["success"] is False
        assert result.get("action_required") == "executable_not_found"


def test_build_launch_info_nonexistent_jar():
    """get_launch_command returns action_required when jar file does not exist."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        result = get_launch_command({
            "server_executable": os.path.join(tmpdir, "nonexistent.jar"),
            "working_dir": tmpdir,
            "ram": 2,
        })
        assert result["success"] is False
        assert result.get("action_required") == "executable_not_found"


def test_build_launch_info_fractional_ram():
    """get_launch_command converts fractional GB to MB."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        result = get_launch_command({
            "server_executable": jar,
            "working_dir": tmpdir,
            "ram": 0.5,
        })
        assert result["success"] is True
        assert "-Xmx512M" in result["args"]
        assert "-Xms512M" in result["args"]


def test_memory_size_values_pass_through_and_old_numbers_still_work():
    """ram은 "4G"·"1024M" 형식 그대로, 예전에 저장된 숫자(GB)도 읽는다."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        for ram, want in [("4G", "-Xmx4G"), ("1024M", "-Xmx1024M"), (4, "-Xmx4G")]:
            result = get_launch_command({"server_executable": jar, "working_dir": tmpdir, "ram": ram})
            assert want in result["args"], (ram, result["args"])


def test_saved_settings_still_pass_the_declared_value_rules():
    """예전에 숫자(GB)로 저장된 ram과 꺼짐을 뜻하는 관리 포트 0이 저장 검사에서 막히지 않는다."""
    import re
    fields = {f["name"]: f for f in _module_toml()["settings"]["fields"]}
    ram = fields["ram"]
    assert "format" not in ram
    for ok in ["4G", "1024M", "512k", "4", "0.5"]:
        assert re.fullmatch(ram["pattern"], ok), ok
    for bad in ["4096", "4GB", "-Xmx4G", ""]:
        assert not re.fullmatch(ram["pattern"], bad), bad
    port = fields["management_server_port"]
    assert "format" not in port and port["min"] == 0 and port["default"] == 0


def test_extra_args_go_before_the_jar_and_preview_writes_nothing():
    """사용자 추가 인자는 JVM 자리(-jar 앞)에, 미리보기는 server.properties를 만들지 않는다."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        result = get_launch_command({
            "server_executable": jar,
            "working_dir": tmpdir,
            "ram": "2G",
            "extra_args": ["-XX:+UseZGC"],
            "preview": True,
        })
        assert result["extra_args_placed"] is True
        args = result["args"]
        assert args.index("-XX:+UseZGC") < args.index("-jar")
        assert not os.path.exists(os.path.join(tmpdir, "server.properties"))


def test_build_launch_info_aikar_flags():
    """get_launch_command includes Aikar flags when requested."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        result = get_launch_command({
            "server_executable": jar,
            "working_dir": tmpdir,
            "ram": 2,
            "java_tuning": True,
        })
        assert result["success"] is True
        assert "-XX:+UseG1GC" in result["args"]


def test_build_launch_info_extra_jvm_args_list():
    """get_launch_command appends extra JVM args from list."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        result = get_launch_command({
            "server_executable": jar,
            "working_dir": tmpdir,
            "ram": 2,
            "jvm_args": ["-Dfoo=bar"],
        })
        assert "-Dfoo=bar" in result["args"]


def test_build_launch_info_extra_jvm_args_string():
    """get_launch_command splits extra JVM args from string."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        result = get_launch_command({
            "server_executable": jar,
            "working_dir": tmpdir,
            "ram": 2,
            "jvm_args": "-Dfoo=bar -Dbaz=qux",
        })
        assert "-Dfoo=bar" in result["args"]
        assert "-Dbaz=qux" in result["args"]


def test_eula_is_set_on_launch_without_a_personal_acceptance_record(tmp_path):
    from minecraft.lifecycle import get_launch_command, validate

    config = {"server_executable": _make_fake_jar(tmp_path), "working_dir": str(tmp_path)}
    path = tmp_path / "eula.txt"
    result = validate(config)
    assert "eula_accepted" not in result
    assert "EULA_NOT_ACCEPTED" not in {issue["code"] for issue in result["issues"]}
    assert get_launch_command({**config, "preview": True})["success"]
    assert not path.exists()
    assert get_launch_command(config)["success"]
    assert "eula=true" in path.read_text().splitlines()


@pytest.mark.parametrize("prefix", [b"", b"\xef\xbb\xbf"])
def test_imported_eula_keeps_comments_and_does_not_rewrite_a_ready_file(tmp_path, prefix):
    from minecraft.lifecycle import get_launch_command

    config = {"server_executable": _make_fake_jar(tmp_path), "working_dir": str(tmp_path)}
    path = tmp_path / "eula.txt"
    path.write_bytes(prefix + b"# eula=true\r\nowner=local\r\neula=false\r\n")
    assert get_launch_command(config)["success"]
    assert path.read_bytes() == prefix + b"# eula=true\r\nowner=local\r\neula=true\r\n"
    os.utime(path, (1000000000, 1000000000))
    stamp = path.stat().st_mtime_ns
    assert get_launch_command(config)["success"]
    assert path.stat().st_mtime_ns == stamp


@pytest.mark.parametrize(("source", "expected"), [
    (b"", b"eula=true\n"),
    (b"eula=true\r\n# local\r\n", b"eula=true\r\n# local\r\n"),
    (b"eula=false\r\n# local\r\n", b"eula=true\r\n# local\r\n"),
])
def test_java_can_read_eula_on_first_line_of_bom_file(tmp_path, source, expected):
    from minecraft.lifecycle import get_launch_command

    config = {"server_executable": _make_fake_jar(tmp_path), "working_dir": str(tmp_path)}
    path = tmp_path / "eula.txt"
    path.write_bytes(b"\xef\xbb\xbf" + source)
    assert get_launch_command(config)["success"]
    assert path.read_bytes() == expected


def test_windows_powershell_eula_preserves_comments_in_one_encoding(tmp_path):
    from minecraft.lifecycle import get_launch_command

    config = {"server_executable": _make_fake_jar(tmp_path), "working_dir": str(tmp_path)}
    path = tmp_path / "eula.txt"
    path.write_bytes("# 이전 설정\r\neula=false\r\n".encode("utf-16"))
    assert get_launch_command(config)["success"]
    assert path.read_bytes() == "# 이전 설정\r\neula=true\r\n".encode("utf-8")


def test_eula_write_failure_stops_launch(tmp_path):
    from minecraft.lifecycle import get_launch_command

    (tmp_path / "eula.txt").mkdir()
    result = get_launch_command({"server_executable": _make_fake_jar(tmp_path), "working_dir": str(tmp_path)})
    assert result["success"] is False and result["message"]


def test_managed_launch_turns_rcon_off():
    """관리형 시작은 콘솔(stdin)로 명령을 보낸다: RCON을 끄고 데몬 값도 쓰지 않는다."""
    from minecraft.lifecycle import get_launch_command, ServerPropertiesManager
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        mgr = ServerPropertiesManager(tmpdir)
        mgr.write({"enable-rcon": "true", "rcon.password": "old", "rcon.port": "25575"})

        get_launch_command({"server_executable": jar, "working_dir": tmpdir, "ram": 2, "managed": True,
                            "rcon_password": "daemon-pw", "rcon_port": 25580})
        props = mgr.read()
        assert props.get("enable-rcon") == "false"
        assert props.get("rcon.password") == "old"


def test_unmanaged_launch_turns_rcon_on_with_the_daemon_access():
    """관리형 시작을 끄면 콘솔이 없다: 데몬이 만든 포트·비밀번호로 RCON을 켜고, 그 밖에서는 끈다."""
    from minecraft.lifecycle import get_launch_command, ServerPropertiesManager
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        mgr = ServerPropertiesManager(tmpdir)
        get_launch_command({"server_executable": jar, "working_dir": tmpdir, "ram": 2, "managed": False,
                            "rcon_password": "daemon-pw", "rcon_port": 25580})
        props = mgr.read()
        assert (props.get("enable-rcon"), props.get("rcon.port"), props.get("rcon.password")) == ("true", "25580", "daemon-pw")
        assert props.get("broadcast-rcon-to-ops") == "false"

        # 데몬 접속 정보가 없으면(RCON 경로 없음) 켜지 않는다
        get_launch_command({"server_executable": jar, "working_dir": tmpdir, "ram": 2, "managed": False})
        assert mgr.read().get("enable-rcon") == "false"


def test_rcon_cannot_be_turned_on_from_settings():
    from daemon_rcon import setting_file_keys
    keys = setting_file_keys(MODULE_DIR)
    assert not {"enable_rcon", "rcon_password", "rcon_port", "broadcast_rcon_to_ops"} & set(keys)
    assert not {"enable-rcon", "rcon.password", "rcon.port", "broadcast-rcon-to-ops"} & set(keys.values())


def test_build_launch_info_working_dir_from_jar():
    """get_launch_command infers working_dir from jar path when not specified."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        result = get_launch_command({
            "server_executable": jar,
            "ram": 2,
        })
        assert result["success"] is True
        assert result["working_dir"] == os.path.abspath(tmpdir)


# get_launch_command delegates to get_launch_command

def test_get_launch_command_returns_success():
    """get_launch_command uses get_launch_command and returns its result."""
    from minecraft.lifecycle import get_launch_command
    with tempfile.TemporaryDirectory() as tmpdir:
        jar = _make_fake_jar(tmpdir)
        result = get_launch_command({
            "server_executable": jar,
            "working_dir": tmpdir,
            "ram": 2,
            "auto_eula": True,
        })
        assert result["success"] is True
        assert "program" in result
        assert "args" in result


# 데몬 계약

def test_every_daemon_function_is_registered():
    from minecraft.lifecycle import FUNCTIONS
    assert DAEMON_FUNCTIONS <= set(FUNCTIONS), sorted(DAEMON_FUNCTIONS - set(FUNCTIONS))


def test_a_console_line_without_a_command_path_says_so():
    """켜진 서버에 콘솔도 RCON도 없으면(데몬 재시작 뒤 다시 붙은 서버) 데몬은 정의에 없는 콘솔 한 줄을
    lifecycle `command`로 넘긴다 (saba-chan src/ipc/handlers/command.rs Plan::Raw). 그때 "Unknown function"이 아니라
    화면·디스코드가 아는 코드(no_command_path)로 실패한다"""
    import daemon_rcon
    from minecraft import lifecycle
    refused = ConnectionError("Daemon host request failed (no_command_path): no console or RCON")
    refused.error_code = "no_command_path"
    with mock.patch.object(daemon_rcon, "daemon_stdin_command", side_effect=refused) as stdin:
        result = lifecycle.FUNCTIONS["command"]({"command": "foo bar", "args": {}, "instance_id": "x"})
    stdin.assert_called_once_with("x", "foo bar", timeout=5)
    assert (result["success"], result["error_code"]) == (False, "no_command_path")
    assert "no_command_path" in result["message"]


def test_cli_unknown_function_returns_json_with_zero_exit():
    import daemon_rcon
    import i18n
    env = dict(os.environ)
    runtime = {os.path.dirname(daemon_rcon.__file__), os.path.dirname(i18n.__file__)}
    env["PYTHONPATH"] = os.pathsep.join([*runtime, env.get("PYTHONPATH", "")])
    proc = subprocess.run([sys.executable, "lifecycle.py", "nope"], cwd=MODULE_DIR, input="{}",
                          capture_output=True, text=True, encoding="utf-8", timeout=30, env=env)
    assert proc.returncode == 0, proc.stderr
    payload = json.loads(proc.stdout.strip().splitlines()[-1])
    assert payload["success"] is False and "Unknown function" in payload["message"]


def test_configure_writes_only_mapped_keys():
    from minecraft.lifecycle import configure, ServerPropertiesManager
    with tempfile.TemporaryDirectory() as tmpdir:
        ServerPropertiesManager(tmpdir).write({"motd": "old"})
        result = configure({"working_dir": tmpdir, "settings": {
            "motd": "new", "pvp": False, "auto_eula": True, "java_path": "java", "ram": 4,
            "java_tuning": True, "managed_start": True, "graceful_stop": True,
        }})
        assert result["success"] is True
        props = ServerPropertiesManager(tmpdir).read()
        assert props["motd"] == "new" and props["pvp"] == "false"
        for key in ("auto_eula", "java_path", "ram", "java_tuning", "managed_start", "graceful_stop"):
            assert key not in props


def test_import_settings_keeps_string_fields():
    from minecraft.lifecycle import import_settings, ServerPropertiesManager
    with tempfile.TemporaryDirectory() as tmpdir:
        ServerPropertiesManager(tmpdir).write({
            "level-seed": "-4172144997902289642", "motd": "12345", "level-name": "0042",
            "max-players": "20", "pvp": "true", "custom-key": "true",
        })
        settings = import_settings({"working_dir": tmpdir})["settings"]
        assert settings["level_seed"] == "-4172144997902289642"
        assert settings["motd"] == "12345"
        assert settings["level_name"] == "0042"
        assert settings["max_players"] == 20
        assert settings["pvp"] is True
        assert "custom-key" not in settings, "설정 화면에 없는 키는 가져오지 않는다"


def test_reset_server_keeps_jar_eula_and_bundled_java():
    from minecraft.lifecycle import reset_server
    with tempfile.TemporaryDirectory() as tmpdir:
        _make_fake_jar(tmpdir)
        open(os.path.join(tmpdir, "eula.txt"), "w").close()
        os.makedirs(os.path.join(tmpdir, "java", "bin"))
        os.makedirs(os.path.join(tmpdir, "world"))
        open(os.path.join(tmpdir, "server.properties"), "w").close()
        result = reset_server({"working_dir": tmpdir})
        assert result["success"] is True
        assert sorted(os.listdir(tmpdir)) == ["eula.txt", "java", "server.jar"]


def test_parse_major_version_variants():
    from minecraft.lifecycle import JavaDetector
    assert JavaDetector.parse_major_version("17.0.2") == 17
    assert JavaDetector.parse_major_version("1.8.0_362") == 8
    assert JavaDetector.parse_major_version("21-ea") == 21
    assert JavaDetector.parse_major_version("25") == 25
    assert JavaDetector.parse_major_version("garbage") == 0


def test_required_java_by_minecraft_version():
    from minecraft.lifecycle import required_java
    assert required_java("1.21") == 21
    assert required_java("1.21.4") == 21
    assert required_java("1.20.5") == 21
    assert required_java("1.20.6-pre1") == 21
    assert required_java("1.20.4") == 17
    assert required_java("1.18") == 17
    assert required_java("1.17.1") == 16
    assert required_java("1.16.5") == 8
    assert required_java("24w14a") >= 21
    assert required_java("26.1") >= 21
    assert required_java(None) == 17


def test_status_does_not_signal_process():
    from minecraft import lifecycle
    with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value=None), \
         mock.patch.object(lifecycle, "is_process_alive", return_value=True) as alive, \
         mock.patch.object(lifecycle.os, "kill", side_effect=AssertionError("os.kill")):
        result = lifecycle.status({"pid": 1234, "port": 25565})
    assert result["status"] == "starting"
    alive.assert_called_once_with(1234)


def test_status_pings_the_address_the_server_listens_on(tmp_path):
    """관리형 시작을 끈 서버: server-ip로 묶은 주소로 핑해야 '시작 중'에 머물지 않는다"""
    from minecraft import lifecycle
    (tmp_path / "server.properties").write_text("server-ip=192.168.0.10\n", encoding="utf-8")
    ping = {"players": {"online": 1, "max": 20}, "version": {"name": "1.21"}}
    with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value=ping) as p:
        result = lifecycle.status({"pid": 1234, "port": 25565, "working_dir": str(tmp_path)})
    assert result["status"] == "running"
    p.assert_called_once_with("192.168.0.10", 25565, timeout=3)


def test_status_without_server_list_ping_follows_the_process(tmp_path):
    """enable-status=false면 핑에 답하지 않는다: 프로세스가 살아 있으면 실행 중이다"""
    from minecraft import lifecycle
    (tmp_path / "server.properties").write_text("enable-status=false\n", encoding="utf-8")
    with mock.patch.object(lifecycle.MinecraftPing, "ping", side_effect=AssertionError("pinged")), \
         mock.patch.object(lifecycle, "is_process_alive", return_value=True):
        result = lifecycle.status({"pid": 1234, "port": 25565, "working_dir": str(tmp_path)})
    assert (result["success"], result["status"]) == (True, "running")


def test_ping_closes_socket_on_error():
    from minecraft import lifecycle
    conn = mock.MagicMock()
    conn.__enter__.return_value.sendall.side_effect = OSError("reset")
    with mock.patch.object(lifecycle.socket, "create_connection", return_value=conn):
        assert lifecycle.MinecraftPing.ping("127.0.0.1", 25565) is None
    conn.__exit__.assert_called_once()


# 콘솔 하이라이팅 규칙 (GUI syntaxHighlight.js와 같은 우선순위 방식)

def _module_toml():
    import tomllib
    with open(os.path.join(MODULE_DIR, "module.toml"), "rb") as f:
        return tomllib.load(f)


def _highlighted(line, rules):
    """priority 큰 규칙부터, 이미 칠한 칸은 덮지 않는다. [(조각, color)]"""
    import re
    styles = [None] * len(line)
    for rule in sorted(rules, key=lambda r: -r.get("priority", 0)):
        for m in re.finditer(rule["pattern"], line):
            s, e = m.span("hl") if "hl" in m.re.groupindex and m.group("hl") is not None else m.span()
            for i in range(s, e):
                if styles[i] is None:
                    styles[i] = rule["color"]
    out, start = [], 0
    for i in range(1, len(line) + 1):
        if i == len(line) or styles[i] != styles[start]:
            if styles[start] is not None:
                out.append((line[start:i], styles[start]))
            start = i
    return out


@pytest.mark.parametrize("line, level", [
    ("[17:35:00] [Server thread/WARN]: Can't keep up!", "WARN"),          # Vanilla
    ("[17:35:00 WARN]: Can't keep up!", "WARN"),                          # Paper 콘솔
    ("[17:35:00 ERROR]: [LuckPerms] Failed to load", "ERROR"),           # Paper 플러그인 로거
    ("[17:35:00] [Server thread/ERROR] [minecraft/DedicatedServer]: x", "ERROR"),  # Forge
])
def test_log_pattern_parses_level_for_vanilla_paper_forge(line, level):
    import re
    m = re.search(_module_toml()["module"]["log_pattern"], line)
    assert m and m.group("level") == level


def test_log_pattern_ignores_level_word_in_chat():
    import re
    pattern = _module_toml()["module"]["log_pattern"]
    m = re.search(pattern, "[17:25:00 INFO]: <Steve> ERROR] lol")
    assert m.group("level") == "INFO"


def test_highlight_paper_console_line_marks_timestamp_and_level():
    rules = _module_toml()["syntax_highlight"]["rules"]
    parts = _highlighted("[17:35:00 WARN]: Can't keep up! Running 5023ms behind", rules)
    assert ("[17:35:00", "timestamp") in parts
    assert ("WARN", "warn") in parts


def test_highlight_vanilla_console_line_unchanged():
    rules = _module_toml()["syntax_highlight"]["rules"]
    parts = _highlighted("[17:24:15] [Server thread/INFO]: Steve joined the game", rules)
    assert ("[17:24:15]", "timestamp") in parts
    assert ("Server thread/INFO", "dim") in parts


def test_highlight_rules_stay_fast_on_long_tokens():
    """긴 단어(base64 덤프 등) 한 줄에서 규칙이 줄 길이의 제곱으로 느려지지 않는다."""
    import re
    import time
    line = "x" * 5000
    for rule in _module_toml()["syntax_highlight"]["rules"]:
        started = time.perf_counter()
        list(re.finditer(rule["pattern"], line))
        assert time.perf_counter() - started < 0.02, rule["name"]


def test_highlight_marks_adjacent_uuids():
    rules = _module_toml()["syntax_highlight"]["rules"]
    a, b = "069a79f4-44e9-4726-a5be-fca90e38aaf5", "853c80ef-3c37-49fd-aa49-938b674adae6"
    parts = _highlighted(f"[17:24:15 INFO]: {a} {b}", rules)
    assert (a, "uuid") in parts and (b, "uuid") in parts


def test_install_reports_download_progress_to_the_daemon(tmp_path, capsys):
    """서버 jar를 받는 동안 데몬이 읽는 `PROGRESS:{json}` 줄을 낸다 (GUI 진행률이 0%에 머물지 않게)."""
    import hashlib
    import io
    from minecraft.lifecycle import ServerInstaller

    body = b"x" * 300_000

    class Resp(io.BytesIO):
        headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    details = {"has_server": True, "download_url": "https://example.invalid/server.jar", "sha1": hashlib.sha1(body).hexdigest()}
    with mock.patch.object(ServerInstaller, "get_version_details", return_value=details), \
            mock.patch("urllib.request.urlopen", return_value=Resp(body)):
        result = ServerInstaller.install_server("1.21.1", str(tmp_path))
    assert result["success"], result

    lines = [json.loads(l[len("PROGRESS:"):]) for l in capsys.readouterr().err.splitlines() if l.startswith("PROGRESS:")]
    percents = [p["percent"] for p in lines]
    assert percents and percents[-1] == 100 and percents == sorted(percents), percents
    assert len(set(percents)) == len(percents), "같은 퍼센트를 거듭 내지 않는다"
    assert all(p["message"] for p in lines)



def test_a_failed_update_download_keeps_the_running_jar(tmp_path):
    """업데이트 받기가 중간에 끊기거나 체크섬이 틀리면 지금 쓰던 jar를 지우지 않는다. 데몬은 server.jar만 백업하므로
    fabric-server-launch.jar 같은 다른 이름은 모듈이 지켜야 한다 (외부 감사 P1). 받은 것은 검증한 뒤에 바꾼다"""
    import hashlib
    import io
    from minecraft import lifecycle
    from minecraft.lifecycle import ServerInstaller

    body = b"new" * 1000

    class Resp(io.BytesIO):
        headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class Broken(Resp):
        def read(self, n=-1):
            if self.tell() >= 1000:
                raise ConnectionResetError("reset")
            return super().read(min(n, 1000))

        read1 = read  # 공용 download는 read1로 받는다

    jar = tmp_path / "fabric-server-launch.jar"
    source = {"url": "https://example.invalid/fabric.jar", "sha256": hashlib.sha256(body).hexdigest(), "build": "x"}
    details = {"has_server": True, "download_url": "https://example.invalid/server.jar", "sha1": None}
    cases = [(Broken(body), source), (Resp(body), dict(source, sha256="0" * 64))]
    for resp, src in cases:
        jar.write_bytes(b"old launcher")
        with mock.patch.object(ServerInstaller, "get_version_details", return_value=details), \
                mock.patch.object(lifecycle.server_types, "resolve_download", return_value=src), \
                mock.patch("urllib.request.urlopen", return_value=resp):
            result = ServerInstaller.install_server("1.21.1", str(tmp_path), server_type="fabric")
        assert result["success"] is False, result
        assert jar.read_bytes() == b"old launcher"
        assert sorted(p.name for p in tmp_path.iterdir()) == ["fabric-server-launch.jar"], "받다 만 파일을 남기지 않는다"

    with mock.patch.object(ServerInstaller, "get_version_details", return_value=details), \
            mock.patch.object(lifecycle.server_types, "resolve_download", return_value=source), \
            mock.patch("urllib.request.urlopen", return_value=Resp(body)):
        result = ServerInstaller.install_server("1.21.1", str(tmp_path), server_type="fabric")
    assert result["success"], result
    assert jar.read_bytes() == body
    assert not [p for p in tmp_path.iterdir() if p.name.startswith("fabric-server-launch.jar.")], "임시 파일이 남지 않는다"


def test_an_unhashed_launcher_must_arrive_whole_before_it_replaces_the_old_one(tmp_path):
    """Fabric 런처는 해시가 없다. 연결이 Content-Length보다 일찍 정상 종료되거나 받은 것이 온전한 jar가 아니면
    실패로 알리고 옛 런처를 둔다 (리뷰 561 P2-1). 온전한 jar는 해시 없이도 설치한다"""
    import io
    import zipfile
    from minecraft import lifecycle
    from minecraft.lifecycle import ServerInstaller

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("META-INF/MANIFEST.MF", "Main-Class: x\n" * 200)
    good = buf.getvalue()

    def resp(body, length):
        class Resp(io.BytesIO):
            headers = {"Content-Length": str(length)}

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False
        return Resp(body)

    jar = tmp_path / "fabric-server-launch.jar"
    source = {"url": "https://example.invalid/fabric.jar", "build": "x"}
    details = {"has_server": True, "download_url": "https://example.invalid/server.jar", "sha1": None}

    def install(r):
        with mock.patch.object(ServerInstaller, "get_version_details", return_value=details), \
                mock.patch.object(lifecycle.server_types, "resolve_download", return_value=source), \
                mock.patch("urllib.request.urlopen", return_value=r):
            return ServerInstaller.install_server("1.21.1", str(tmp_path), server_type="fabric")

    for r in (resp(good[: len(good) // 2], len(good)), resp(b"not a jar" * 100, 900)):
        jar.write_bytes(b"old launcher")
        result = install(r)
        assert result["success"] is False, result
        assert jar.read_bytes() == b"old launcher"
        assert sorted(p.name for p in tmp_path.iterdir()) == ["fabric-server-launch.jar"]

    result = install(resp(good, len(good)))
    assert result["success"], result
    assert jar.read_bytes() == good


def _install_vanilla(tmp_path, **config):
    import hashlib
    import io
    from minecraft import lifecycle

    body = b"x" * 1000

    class Resp(io.BytesIO):
        headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    details = {"has_server": True, "download_url": "https://example.invalid/server.jar", "sha1": hashlib.sha1(body).hexdigest()}
    with mock.patch.object(lifecycle.ServerInstaller, "get_version_details", return_value=details), \
            mock.patch("urllib.request.urlopen", return_value=Resp(body)):
        return lifecycle.install_server({"version": "1.21.1", "install_dir": str(tmp_path), **config})


def test_new_install_writes_the_instance_settings_to_server_properties(tmp_path):
    """새 설치는 인스턴스 설정(프리셋·옮긴 포트)을 server.properties에 쓰고, 사바쨩 설정은 쓰지 않는다."""
    result = _install_vanilla(tmp_path, settings={"port": 25570, "difficulty": "hard", "pvp": False,
                                                 "ram": "4G", "server_type": "vanilla", "level_name": "plugins"},
                              initial_settings={"level-name": r"saves\island"})
    assert result["success"], result
    assert "eula=true" in (tmp_path / "eula.txt").read_text().splitlines()

    props = (tmp_path / "server.properties").read_text(encoding="utf-8")
    assert "server-port=25570" in props and "difficulty=hard" in props and "pvp=false" in props
    assert "level-name=saves/island" in props.splitlines()
    assert "ram" not in props and "server_type" not in props

    # 업데이트 시에도 데몬은 인스턴스 설정을 보낸다. 사용자가 바꾼 게임 파일이 우선이다.
    existing = b"# kept\r\nserver-port=25580\r\nlevel-name=existing\r\n"
    (tmp_path / "server.properties").write_bytes(existing)
    updated = _install_vanilla(tmp_path, settings={"port": 25570, "level_name": "plugins", "server_type": "vanilla"})
    assert updated["success"], updated
    assert (tmp_path / "server.properties").read_bytes() == existing


@pytest.mark.parametrize("config", [{"settings": {"level_name": "plugins"}},
                                    {"settings": {"level_name": "world"}, "initial_settings": {"level-name": "mods/data"}}])
def test_install_rejects_a_world_that_overlaps_server_files(tmp_path, config):
    result = _install_vanilla(tmp_path, **config)
    assert not result["success"] and result["error_code"] == "settings_write_failed"
    assert not (tmp_path / "server.properties").exists()


def test_java_download_failure_is_reported_in_the_user_language(tmp_path, monkeypatch):
    """설치 중 Java 받기가 실패하면 영어 고정 문구가 아니라 데몬 언어(ko)로 알린다."""
    from i18n import I18n
    from minecraft import lifecycle
    monkeypatch.setenv("SABA_LANG", "ko")
    monkeypatch.setattr(sys.modules["java"], "i18n", I18n(MODULE_DIR))
    with mock.patch("urllib.request.urlopen", side_effect=OSError("boom")):
        result = lifecycle.JavaDownloader.download_jre(21, str(tmp_path))
    assert result == {"success": False, "message": "Java 다운로드 실패: boom"}


def test_format_command_leaves_console_delivery_to_the_daemon():
    from minecraft import lifecycle
    cfg = {"command": "weather", "prepare_only": True, "server_version": "26.4.1",
           "args": {"type": "rain", "duration": 5}}
    assert lifecycle.command(cfg) == {"success": True, "line": "weather rain 5s"}
    cfg.update(command="gamerule", args={"rule": "keepInventory", "value": "true"})
    assert lifecycle.command(cfg) == {"success": True, "line": "gamerule keep_inventory true"}


def test_player_count_reads_server_list_ping():
    from minecraft import lifecycle
    ping = {"players": {"online": 3, "max": 20, "sample": []}, "version": {"name": "1.21"}}
    with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value=ping) as p:
        assert lifecycle.player_count({"port": 25570}) == {"success": True, "online": 3, "max": 20}
    p.assert_called_once_with("127.0.0.1", 25570, timeout=3)
    for reply in [None, {"version": {"name": "1.21"}}, {"players": {"online": "many"}}]:
        with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value=reply):
            assert lifecycle.player_count({"port": 25570})["success"] is False, reply



def test_player_count_names_the_players_from_the_console_list():
    """이름은 데몬이 목록을 물을 때(players_detail)만 콘솔 `list`로 읽는다. 1분 갱신은 콘솔에 아무것도 보내지 않는다.
    문구는 서버 jar의 en_us.json "commands.list.players" = "There are %s of a max of %s players online: %s"
    (26.3 server jar에서 확인). 줄 앞에는 러너·서버 로그 머리가 붙는다 (검수 13, 계약 06 §2)"""
    from minecraft import lifecycle
    import daemon_rcon
    ping = {"players": {"online": 2, "max": 20}}
    reply = {"success": True, "data": {"response": "[STDOUT/INFO] [20:07:01] [Server thread/INFO]: There are 2 of a max of 20 players online: Steve, Alex_99"}}
    with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value=ping), \
         mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value=reply) as send:
        assert lifecycle.player_count({"port": 25565, "instance_id": "i1"}) == {"success": True, "online": 2, "max": 20}
        send.assert_not_called()
        result = lifecycle.player_count({"port": 25565, "instance_id": "i1", "players_detail": True})
    send.assert_called_once_with("i1", "list", timeout=5)
    assert result == {"success": True, "online": 2, "max": 20, "players": [{"name": "Steve"}, {"name": "Alex_99"}]}

    # Floodgate 베드락 이름(`.` 접두사)이 섞여 있어도 이름을 답한다
    bedrock = {"success": True, "data": {"response": "There are 2 of a max of 20 players online: Steve, .BedrockSteve"}}
    with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value=ping), \
         mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value=bedrock):
        assert lifecycle.player_count({"port": 25565, "instance_id": "i1", "players_detail": True})["players"] == \
            [{"name": "Steve"}, {"name": ".BedrockSteve"}]

    # 대상 선택자처럼 보이는 이름(`@a`)은 이름으로 답하지 않는다: 데몬 자동 강퇴의 `kick {player}` 인자가 된다
    selector = {"success": True, "data": {"response": "There are 2 of a max of 20 players online: Steve, @a"}}
    with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value=ping), \
         mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value=selector):
        assert "players" not in lifecycle.player_count({"port": 25565, "instance_id": "i1", "players_detail": True})

    # 아무도 없으면 이름 칸이 빈다
    empty = {"success": True, "data": {"response": "There are 0 of a max of 20 players online: "}}
    with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value={"players": {"online": 0, "max": 20}}), \
         mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value=empty):
        assert lifecycle.player_count({"port": 25565, "instance_id": "i1", "players_detail": True})["players"] == []

    # 문구가 다르거나(플러그인이 list를 바꿈), 이름 규칙에 맞지 않거나, 수가 맞지 않거나, 답이 없으면 이름을 짐작하지 않고 수만 답한다
    for response in ["Online (2): Steve Alex", "There are 2 of a max of 20 players online: Steve and Alex",
                     "There are 3 of a max of 20 players online: Steve, Alex", None]:
        bad = {"success": True, "data": {"response": response} if response else None}
        with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value=ping), \
             mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value=bad):
            assert lifecycle.player_count({"port": 25565, "instance_id": "i1", "players_detail": True}) == \
                {"success": True, "online": 2, "max": 20}, response

def test_player_count_without_status_answers_that_the_count_is_unknown(tmp_path):
    """enable-status=false면 핑이 늘 실패한다: 실패로 답하면 데몬이 5분 뒤 응답 없음으로 알린다 (saba-chan 리뷰 282)"""
    from minecraft import lifecycle
    (tmp_path / "server.properties").write_text("enable-status=false\n", encoding="utf-8")
    with mock.patch.object(lifecycle.MinecraftPing, "ping", side_effect=AssertionError("pinged")):
        assert lifecycle.player_count({"working_dir": str(tmp_path), "port": 25565}) == {"success": True}


def test_player_count_pings_the_address_the_server_listens_on(tmp_path):
    """server-ip를 LAN 주소로 묶으면 127.0.0.1로는 닿지 않는다"""
    from minecraft import lifecycle
    (tmp_path / "server.properties").write_text("server-ip=192.168.0.10\n", encoding="utf-8")
    ping = {"players": {"online": 1, "max": 20}}
    with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value=ping) as p:
        assert lifecycle.player_count({"working_dir": str(tmp_path), "port": 25565})["online"] == 1
    p.assert_called_once_with("192.168.0.10", 25565, timeout=3)


def test_a_sandboxed_run_pings_its_server_through_the_daemon(monkeypatch, tmp_path):
    """격리 실행은 127.0.0.1에 닿지 못해 접속자 핑이 늘 실패했다. SABA_LOOPBACK_DIR이 있으면 데몬 중계로 핑한다"""
    import daemon_rcon
    from minecraft import lifecycle
    status = json.dumps({"players": {"online": 1, "max": 20}}).encode()
    body = lifecycle.MinecraftPing._encode_varint(0) + lifecycle.MinecraftPing._encode_varint(len(status)) + status
    sent = []

    def relay(port, data, *, timeout=5, idle_ms=None):
        sent.append((port, data, idle_ms))
        return lifecycle.MinecraftPing._encode_varint(len(body)) + body
    monkeypatch.setenv("SABA_LOOPBACK_DIR", str(tmp_path))
    monkeypatch.setattr(daemon_rcon, "loopback_exchange", relay)
    monkeypatch.setattr(lifecycle.socket, "create_connection", lambda *a, **k: pytest.fail("a direct connection was tried"))
    assert lifecycle.MinecraftPing.ping("127.0.0.1", 25570)["players"]["online"] == 1
    assert sent == [(25570, lifecycle.MinecraftPing._request("127.0.0.1", 25570), 300)]


def test_find_java_picks_a_runtime_new_enough_from_the_daemon_list(monkeypatch):
    """데몬이 넘긴 런타임 중 필요한 버전 이상인 64비트를 고르고, `-version`을 돌리지 않는다"""
    import json as _json
    from minecraft.lifecycle import JavaDetector
    runtimes = [
        {"java": "C:/Program Files (x86)/Java/jre1.8.0_381/bin/java.exe", "version": "1.8.0_381", "major": 8, "arch": "x86"},
        {"java": "C:/Program Files/Java/jdk-25/bin/java.exe", "version": "25", "major": 25, "arch": "amd64"},
        {"java": "C:/Program Files/Eclipse Adoptium/jdk-21/bin/java.exe", "version": "21.0.5", "major": 21, "arch": "amd64"},
    ]
    monkeypatch.setenv("SABA_JAVA_RUNTIMES", _json.dumps(runtimes))
    monkeypatch.setattr(JavaDetector, "get_java_info", staticmethod(lambda p: pytest.fail(f"probed {p}")))
    assert JavaDetector.find_java("java", min_major=21)["major_version"] == 21
    assert JavaDetector.find_java("java", min_major=8)["major_version"] == 21  # 32비트 8보다 64비트가 먼저
    # 맞는 것이 없으면 가장 높은 버전을 돌려줘서 "Java N 이상 필요" 안내가 나온다
    assert JavaDetector.find_java("java", min_major=26)["major_version"] == 25


def test_find_java_without_daemon_list_skips_oracle_shims(monkeypatch, tmp_path):
    from minecraft.lifecycle import JavaDetector
    # Windows는 java.exe를 찾는다
    exe = "java.exe" if os.name == "nt" else "java"
    shim = tmp_path / "Oracle" / "Java" / "java8path" / exe
    real = tmp_path / "jdk-21" / "bin" / exe
    for p in (shim, real):
        p.parent.mkdir(parents=True)
        p.write_text("")
    monkeypatch.delenv("SABA_JAVA_RUNTIMES", raising=False)
    monkeypatch.delenv("JAVA_HOME", raising=False)
    monkeypatch.setattr("shutil.which", lambda name: str(shim))
    monkeypatch.setattr(JavaDetector, "WINDOWS_PATHS", [str(tmp_path)])
    monkeypatch.setattr(JavaDetector, "UNIX_PATHS", [str(tmp_path)])
    probed = []

    def info(path):
        probed.append(path)
        return {"path": path, "version": "21.0.5", "major_version": 21, "bits64": True}
    monkeypatch.setattr(JavaDetector, "get_java_info", staticmethod(info))
    found = JavaDetector.find_java(min_major=17)
    assert found["path"] == str(real)
    assert str(shim) not in probed


def test_a_bundled_java_too_old_for_the_server_is_skipped(monkeypatch, tmp_path):
    """예전 버전용으로 받아 둔 java/(JRE 17)를 1.21 서버에 쓰면 시작이 영구히 막힌다.
    번들 Java는 필요한 주 버전 이상일 때만 쓰고, 아니면 데몬이 찾은 시스템 Java를 쓴다"""
    import json as _json
    from minecraft import lifecycle
    bundled = tmp_path / "java" / "bin" / ("java.exe" if os.name == "nt" else "java")
    bundled.parent.mkdir(parents=True)
    bundled.write_text("")
    (tmp_path / "java" / "release").write_text('JAVA_VERSION="17.0.12"\n')
    system = {"java": "C:/Program Files/Eclipse Adoptium/jdk-21/bin/java.exe", "version": "21.0.5", "major": 21, "arch": "amd64"}
    monkeypatch.setenv("SABA_JAVA_RUNTIMES", _json.dumps([system]))
    config = {"working_dir": str(tmp_path), "server_version": "1.21.1"}
    assert lifecycle._launch_java_info(config, None)["path"] == system["java"]
    assert lifecycle._launch_java_info({"working_dir": str(tmp_path), "server_version": "1.20.4"}, None)["path"] == str(bundled)


def test_the_java_path_the_user_set_wins_over_the_bundled_java(monkeypatch, tmp_path):
    """사용자가 java_path를 정했는데도 서버 폴더의 java/가 먼저 쓰였다"""
    from minecraft import lifecycle
    bundled = tmp_path / "java" / "bin" / ("java.exe" if os.name == "nt" else "java")
    bundled.parent.mkdir(parents=True)
    bundled.write_text("")
    (tmp_path / "java" / "release").write_text('JAVA_VERSION="21.0.5"\n')
    mine = "D:/jdk-21/bin/java.exe"
    monkeypatch.setattr(lifecycle.JavaDetector, "get_java_info", staticmethod(
        lambda p: {"path": p, "version": "21.0.5", "major_version": 21, "bits64": True}))
    config = {"working_dir": str(tmp_path), "server_version": "1.21.1", "java_path": mine}
    assert lifecycle._launch_java_info(config, None)["path"] == mine


def test_validate_uses_the_java_the_daemon_found_without_running_it(monkeypatch, tmp_path):
    """격리 안에서는 `java -version`이 돌지 않을 수 있다. 데몬이 넘긴 런타임은 버전을 이미 알므로
    validate가 다시 돌려 보다 실패를 삼키고 JAVA_NOT_FOUND를 내지 않는다"""
    import json as _json
    from minecraft import lifecycle
    system = {"java": "C:/Program Files/Eclipse Adoptium/jdk-21/bin/java.exe", "version": "21.0.5", "major": 21, "arch": "amd64"}
    monkeypatch.setenv("SABA_JAVA_RUNTIMES", _json.dumps([system]))
    monkeypatch.setattr(lifecycle.JavaDetector, "get_java_info", staticmethod(lambda p: None))
    result = lifecycle.validate({"working_dir": str(tmp_path), "server_version": "1.21.1"})
    codes = [i["code"] for i in result.get("issues", [])]
    assert "JAVA_NOT_FOUND" not in codes and "JAVA_VERSION_TOO_OLD" not in codes, codes


def test_a_failed_jre_extraction_leaves_no_half_java(tmp_path, monkeypatch):
    """압축 풀기가 중간에 실패하면 반쯤 풀린 java/가 남아 그 뒤로 계속 골라졌다.
    새 JRE는 임시 폴더에 풀고 다 풀린 뒤에만 java/를 바꾼다"""
    import io
    import zipfile as _zip
    from minecraft import lifecycle
    old = tmp_path / "java" / "bin"
    old.mkdir(parents=True)
    (old / ("java.exe" if os.name == "nt" else "java")).write_text("old")
    buf = io.BytesIO()
    exe = "java.exe" if os.name == "nt" else "java"
    with _zip.ZipFile(buf, "w", _zip.ZIP_STORED) as zf:
        zf.writestr(f"jdk-21-jre/bin/{exe}", "new")
        zf.writestr("jdk-21-jre/lib/modules", "X" * 64)
    data = bytearray(buf.getvalue())
    data[data.index(b"X" * 64)] = ord("Y")  # 두 번째 파일의 CRC가 맞지 않는다
    body = bytes(data)

    class Resp(io.BytesIO):
        headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(lifecycle.JavaDownloader, "_platform_info", staticmethod(lambda: ("windows", "x64")))
    monkeypatch.setattr(lifecycle.JavaDetector, "get_java_info", staticmethod(lambda p: None))
    with mock.patch("urllib.request.urlopen", side_effect=_fake_adoptium(body)):
        result = lifecycle.JavaDownloader.download_jre(21, str(tmp_path))
    assert result["success"] is False
    assert (old / exe).read_text() == "old", "the previous java/ is untouched"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["java"], "no partial folder or archive is left"


def _jre_zip_response(exe):
    import io
    import zipfile as _zip
    buf = io.BytesIO()
    with _zip.ZipFile(buf, "w") as zf:
        zf.writestr(f"jdk-21-jre/bin/{exe}", "new")
    body = buf.getvalue()

    class Resp(io.BytesIO):
        headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False
    return Resp(body)


def _fake_adoptium(archive, checksum=None, seen=None, binaries=None):
    """urlopen 대역: Adoptium assets API에는 고정 판의 JRE 압축 정보(JSON)를, 그 link에는 archive를 준다"""
    import hashlib
    import io
    import urllib.parse

    class Resp(io.BytesIO):
        def __init__(self, body):
            super().__init__(body)
            self.headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def urlopen(req, timeout=None):
        url = req.full_url if hasattr(req, "full_url") else req
        if seen is not None:
            seen.append(url)
        if "/v3/assets/release_name/" in url:
            query = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
            release = urllib.parse.unquote(urllib.parse.urlsplit(url).path.rsplit("/", 1)[1])
            found = binaries if binaries is not None else [{
                "os": query["os"], "architecture": query["architecture"], "image_type": "jre",
                "package": {"link": f"https://github.com/adoptium/x/releases/download/{release}/jre.zip",
                            "checksum": checksum or hashlib.sha256(archive).hexdigest()}}]
            return Resp(json.dumps({"release_name": release, "binaries": found}).encode())
        return Resp(archive)
    return urlopen


def test_jre_download_is_pinned_and_checked_against_the_release_checksum(tmp_path, monkeypatch):
    """JRE는 그날의 최신 GA(binary/latest)가 아니라 주 버전별로 고정한 판을 받고, 그 판의 SHA-256으로 확인한다.
    해시가 다르면 풀지 않고 멈춘다 (메이커 관문 6, 감사 0.1.11 P2-2)"""
    from i18n import I18n
    from minecraft import lifecycle
    monkeypatch.setenv("SABA_LANG", "en")
    monkeypatch.setattr(sys.modules["java"], "i18n", I18n(MODULE_DIR))
    exe = "java.exe" if os.name == "nt" else "java"
    archive = _jre_zip_response(exe).getvalue()
    monkeypatch.setattr(lifecycle.JavaDownloader, "_platform_info", staticmethod(lambda: ("windows", "x64")))
    monkeypatch.setattr(lifecycle.JavaDetector, "get_java_info", staticmethod(
        lambda p: {"path": p, "version": "21.0.12", "major_version": 21, "bits64": True} if open(p).read() == "new" else None))
    seen = []
    with mock.patch("urllib.request.urlopen", side_effect=_fake_adoptium(archive, checksum="0" * 64, seen=seen)):
        result = lifecycle.JavaDownloader.download_jre(21, str(tmp_path))
    assert result["success"] is False
    assert "SHA256 mismatch" in result["message"], result
    assert not (tmp_path / "java").exists() and sorted(p.name for p in tmp_path.iterdir()) == []
    release = lifecycle.JavaDownloader._RELEASES[21]
    assert "/v3/assets/release_name/eclipse/" in seen[0] and "latest" not in seen[0], seen
    assert release.replace("+", "%2B") in seen[0] and "os=windows" in seen[0] and "architecture=x64" in seen[0]
    assert seen[1] == f"https://github.com/adoptium/x/releases/download/{release}/jre.zip"

    seen.clear()
    with mock.patch("urllib.request.urlopen", side_effect=_fake_adoptium(archive, seen=seen)):
        result = lifecycle.JavaDownloader.download_jre(21, str(tmp_path))
    assert result["success"], result
    assert (tmp_path / "java" / "bin" / exe).read_text() == "new"


def test_jre_major_without_a_pinned_release_uses_the_next_pinned_one(tmp_path, monkeypatch):
    """고정 판이 없는 주 버전(1.17의 16)은 그보다 높은 가장 낮은 고정 판을 받는다. 그런 판이 없거나
    이 플랫폼용 JRE가 없으면 아무것도 받지 않고 사용자 언어로 알린다"""
    from i18n import I18n
    from minecraft import lifecycle
    monkeypatch.setenv("SABA_LANG", "ko")
    monkeypatch.setattr(sys.modules["java"], "i18n", I18n(MODULE_DIR))
    releases = lifecycle.JavaDownloader._RELEASES
    assert lifecycle.JavaDownloader._pinned_release(16) == releases[17]
    assert lifecycle.JavaDownloader._pinned_release(8) == releases[8]
    assert lifecycle.JavaDownloader._pinned_release(max(releases) + 1) is None
    monkeypatch.setattr(lifecycle.JavaDownloader, "_platform_info", staticmethod(lambda: ("mac", "aarch64")))
    monkeypatch.setattr(lifecycle.JavaDetector, "get_java_info", staticmethod(lambda p: None))
    seen = []
    with mock.patch("urllib.request.urlopen", side_effect=_fake_adoptium(b"", seen=seen)):
        result = lifecycle.JavaDownloader.download_jre(max(releases) + 1, str(tmp_path))
    assert result == {"success": False, "message": sys.modules["java"].i18n.t(
        "errors.java_release_unavailable", version=str(max(releases) + 1), platform="mac aarch64")}
    assert seen == []
    with mock.patch("urllib.request.urlopen", side_effect=_fake_adoptium(b"", seen=seen, binaries=[])):
        result = lifecycle.JavaDownloader.download_jre(8, str(tmp_path))
    assert result["success"] is False and "aarch64" in result["message"] and "{" not in result["message"], result
    assert len(seen) == 1, "only the assets API is asked"
    assert sorted(p.name for p in tmp_path.iterdir()) == []


def test_a_new_jre_that_does_not_run_keeps_the_old_java(tmp_path, monkeypatch):
    """받은 JRE가 이 PC에서 돌지 않으면 원래 java/를 지운 뒤에야 알게 되어 돌던 런타임까지 잃었다.
    새 JRE를 먼저 확인하고, 확인된 뒤에만 바꾼다"""
    from minecraft import lifecycle
    exe = "java.exe" if os.name == "nt" else "java"
    old = tmp_path / "java" / "bin"
    old.mkdir(parents=True)
    (old / exe).write_text("old")
    monkeypatch.setattr(lifecycle.JavaDownloader, "_platform_info", staticmethod(lambda: ("windows", "x64")))
    monkeypatch.setattr(lifecycle.JavaDetector, "get_java_info", staticmethod(lambda p: None))
    with mock.patch("urllib.request.urlopen", side_effect=_fake_adoptium(_jre_zip_response(exe).getvalue())):
        result = lifecycle.JavaDownloader.download_jre(21, str(tmp_path))
    assert result["success"] is False
    assert (old / exe).read_text() == "old"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["java"]


def test_a_failed_java_swap_puts_the_old_java_back(tmp_path, monkeypatch):
    """옛 java/를 옆으로 옮긴 뒤 새 것을 들이지 못하면 java/가 없어져 다음 시작이 Java를 찾지 못했다"""
    from minecraft import lifecycle
    exe = "java.exe" if os.name == "nt" else "java"
    old = tmp_path / "java" / "bin"
    old.mkdir(parents=True)
    (old / exe).write_text("old")
    monkeypatch.setattr(lifecycle.JavaDownloader, "_platform_info", staticmethod(lambda: ("windows", "x64")))
    # 새로 받은 JRE만 돈다 (옛 java/가 돌면 받지 않고 그것을 쓴다)
    monkeypatch.setattr(lifecycle.JavaDetector, "get_java_info", staticmethod(
        lambda p: {"path": p, "version": "21.0.5", "major_version": 21, "bits64": True} if open(p).read() == "new" else None))
    real_replace = os.replace

    def replace(src, dst):
        if str(src).endswith(".part"):
            raise PermissionError("in use")
        return real_replace(src, dst)
    monkeypatch.setattr(lifecycle.os, "replace", replace)
    with mock.patch("urllib.request.urlopen", side_effect=_fake_adoptium(_jre_zip_response(exe).getvalue())):
        result = lifecycle.JavaDownloader.download_jre(21, str(tmp_path))
    assert result["success"] is False
    assert (old / exe).read_text() == "old"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["java"]


def test_reset_server_keeps_what_the_loader_needs_to_start(tmp_path):
    """서버 초기화는 월드·설정만 지운다. Forge·NeoForge(1.17+)는 libraries/의 인자 파일과
    user_jvm_args.txt로 뜨므로 지우면 다시 시작할 수 없다"""
    from minecraft import lifecycle
    keep = ["server.jar", "eula.txt", "user_jvm_args.txt", "run.bat", "fabric-server-launcher.properties",
            "libraries/net/minecraftforge/forge/47.3.0/win_args.txt", ".fabric/remappedJars/x.jar", "java/bin/java", "versions/1.21/x.jar"]
    gone = ["world/level.dat", "server.properties", "logs/latest.log", "ops.json"]
    for rel in keep + gone:
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x")
    assert lifecycle.reset_server({"working_dir": str(tmp_path)})["success"]
    for rel in keep:
        assert (tmp_path / rel).exists(), rel
    for rel in gone:
        assert not (tmp_path / rel).exists(), rel


def test_reset_server_only_deletes_what_the_server_made(tmp_path):
    """서버 폴더에 사용자 파일·데몬 파일이 섞여 있어도 서버가 만든 월드·설정만 지운다.
    예전에는 허용 목록 밖을 모두 지워 바탕화면에 설치한 서버를 초기화하면 바탕화면이 비었다"""
    from minecraft import lifecycle
    gone = ["world/level.dat", "server.properties", "ops.json", "logs/latest.log"]
    kept = ["server.jar", "Documents/report.docx", "notes.txt", "photo.png", "other-server/world/level.dat"]
    for rel in gone + kept:
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x")
    result = lifecycle.reset_server({"working_dir": str(tmp_path)})
    assert result["success"], result
    for rel in kept:
        assert (tmp_path / rel).exists(), rel
    for rel in gone:
        assert not (tmp_path / rel).exists(), rel


def test_read_lists_reads_the_whitelist_ops_and_bans_the_server_keeps(tmp_path):
    """플레이어 목록(`[[lists]]`): 서버가 서버 폴더에 두는 whitelist.json·ops.json·banned-players.json을 그대로 읽는다.
    밴은 넣은 때와 이유를 같이 주고, 이유를 주지 않은 밴의 기본 문구는 이유로 보이지 않는다. 파일을 고치지 않는다"""
    from minecraft import lifecycle
    files = {
        "whitelist.json": [{"uuid": "069a79f4-44e9-4726-a5be-fca90e38aaf5", "name": "Notch"},
                           {"uuid": "61699b2e-d327-4a01-9f1e-0ea8c3f06bc6", "name": "Dinnerbone"}],
        "ops.json": [{"uuid": "069a79f4-44e9-4726-a5be-fca90e38aaf5", "name": "Notch", "level": 4,
                      "bypassesPlayerLimit": False}],
        "banned-players.json": [
            {"uuid": "853c80ef-3c37-49fd-aa49-938b674adae6", "name": "jeb_", "created": "2026-11-09 21:03:11 +0900",
             "source": "Server", "expires": "forever", "reason": "spam"},
            {"uuid": "f8cdb683-9e90-43ee-a819-39f85d9c5d69", "name": "mollstam", "created": "not a date",
             "source": "Server", "expires": "forever", "reason": "Banned by an operator."},
        ],
    }
    for name, entries in files.items():
        (tmp_path / name).write_text(json.dumps(entries), encoding="utf-8")
    before = {name: (tmp_path / name).read_bytes() for name in files}
    seen = lifecycle.read_lists({"working_dir": str(tmp_path)})
    assert seen == {"success": True, "lists": {
        "whitelist": [{"name": "Notch"}, {"name": "Dinnerbone"}],
        "ops": [{"name": "Notch"}],
        "banned": [{"name": "jeb_", "added": "2026-11-09T21:03:11+09:00", "note": "spam"}, {"name": "mollstam"}],
    }}
    assert before == {name: (tmp_path / name).read_bytes() for name in files}


def test_read_lists_treats_missing_files_as_empty_and_reads_a_bom(tmp_path):
    """한 번도 켜지 않은 서버에는 목록 파일이 없다(빈 목록). 메모장이 BOM을 붙여 저장한 파일도 읽는다"""
    from minecraft import lifecycle
    (tmp_path / "whitelist.json").write_text('[{"uuid": "x"}, "junk", {"name": "Notch"}]', encoding="utf-8-sig")
    seen = lifecycle.read_lists({"working_dir": str(tmp_path)})
    assert seen == {"success": True, "lists": {"whitelist": [{"name": "Notch"}], "ops": [], "banned": []}}


def test_read_lists_fails_on_a_list_file_it_cannot_read(tmp_path):
    """깨진 목록 파일을 빈 목록 성공으로 답하면 화면에 명단이 비어 보이고, 그 상태로 고치면 원래 항목을 잃는다"""
    from minecraft import lifecycle
    (tmp_path / "ops.json").write_text("{not json", encoding="utf-8")
    seen = lifecycle.read_lists({"working_dir": str(tmp_path)})
    assert seen["success"] is False
    assert "ops.json" in seen["message"]


def test_reset_preview_lists_each_scope_and_a_world_only_reset_keeps_the_rest(tmp_path):
    """미리 보기는 범위(월드만·전체)마다 지울 항목을 밝히고 아무것도 지우지 않는다.
    '월드만'으로 초기화하면 설정·플러그인·모드가 남는다"""
    from minecraft import lifecycle
    files = ["world/level.dat", "world_nether/DIM-1/r.mca", "server.properties", "ops.json", "plugins/x.jar",
             "mods/y.jar", "logs/latest.log", "server.jar", "eula.txt"]
    for rel in files:
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x")
    seen = lifecycle.reset_preview({"working_dir": str(tmp_path)})
    assert seen["success"], seen
    assert [s["id"] for s in seen["scopes"]] == ["world", "all"]
    world, everything = seen["scopes"]
    assert [i["paths"] for i in world["items"]] == [["world", "world_nether", "world_the_end"]]
    listed = [p for i in everything["items"] for p in i["paths"]]
    assert len(listed) == len(set(listed))
    assert {"world", "server.properties", "ops.json", "plugins", "mods", "logs"} <= set(listed)
    assert not {"server.jar", "eula.txt"} & set(listed)
    assert all(s["label"] and all(i["label"] for i in s["items"]) for s in seen["scopes"])
    for rel in files:
        assert (tmp_path / rel).exists(), rel

    for invalid in ("nope", "", None, []):
        assert lifecycle.reset_server({"working_dir": str(tmp_path), "scope": invalid})["success"] is False
    assert (tmp_path / "world/level.dat").exists()
    assert lifecycle.reset_server({"working_dir": str(tmp_path), "scope": "world"})["success"]
    assert not (tmp_path / "world").exists() and not (tmp_path / "world_nether").exists()
    for rel in files[2:]:
        assert (tmp_path / rel).exists(), rel

    # 범위 없이 부르면 전체: 미리 보기의 '전체'에 적힌 것이 모두 지워진다
    assert lifecycle.reset_server({"working_dir": str(tmp_path)})["success"]
    assert [p for p in listed if (tmp_path / p).exists()] == []
    assert (tmp_path / "server.jar").exists() and (tmp_path / "eula.txt").exists()


def test_reset_server_keeps_daemon_files_when_the_server_lives_in_the_instance_folder(tmp_path):
    """인스턴스 폴더에 서버를 둔 경우 데몬의 백업·인스턴스 기록·로그를 지우지 않는다"""
    from minecraft import lifecycle
    for rel in ["instance.json", "settings.json", "backups/a.zip", "logs/daemon.log", "rcon.json", "server.properties", "world/level.dat"]:
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x")
    assert lifecycle.reset_server({"working_dir": str(tmp_path)})["success"]
    for rel in ["instance.json", "settings.json", "backups/a.zip", "logs/daemon.log", "rcon.json"]:
        assert (tmp_path / rel).exists(), rel
    assert not (tmp_path / "world").exists()


def test_reset_server_refuses_a_folder_that_is_not_a_server(tmp_path):
    """server.properties·eula.txt가 없는 폴더는 서버 폴더로 보지 않고 아무것도 지우지 않는다"""
    from minecraft import lifecycle
    for rel in ["server.jar", "world/level.dat", "notes.txt"]:
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x")
    result = lifecycle.reset_server({"working_dir": str(tmp_path)})
    assert result["success"] is False
    assert sorted(p.name for p in tmp_path.iterdir()) == ["notes.txt", "server.jar", "world"]


def _server_dir(root, props, files=()):
    root.mkdir(parents=True, exist_ok=True)
    (root / "server.properties").write_text(props, encoding="latin-1")
    for rel in files:
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x")
    return root


def test_reset_server_deletes_the_world_named_in_server_properties(tmp_path):
    """월드 이름은 server.properties의 level-name을 따른다(다른 차원 폴더 포함)"""
    from minecraft import lifecycle
    srv = _server_dir(tmp_path, "level-name=survival\n", ["survival/level.dat", "survival_nether/x", "survival_the_end/x"])
    assert lifecycle.reset_server({"working_dir": str(srv)})["success"]
    assert sorted(p.name for p in srv.iterdir()) == []


@pytest.mark.parametrize("first_action", ["launch", "unmanaged", "configure", "read"])
def test_full_reset_keeps_the_instance_port_and_world(tmp_path, first_action):
    from minecraft import lifecycle

    _server_dir(tmp_path, "server-port=25570\nlevel-name=survival\nmotd=old\n", ["survival/level.dat"])
    config = {"working_dir": str(tmp_path), "server_executable": _make_fake_jar(tmp_path),
              "port": 25570, "level_name": "survival"}
    assert lifecycle.reset_server({**config, "scope": "all"})["success"]
    assert not (tmp_path / "survival").exists()
    mgr = lifecycle.ServerPropertiesManager(tmp_path)
    assert lifecycle.get_launch_command({**config, "preview": True})["success"]
    assert not mgr.exists()
    if first_action == "read":
        result = lifecycle.read_properties(config)
        assert not result["exists"] and not mgr.exists()
        assert (result["properties"]["port"], result["properties"]["level_name"]) == (25570, "survival")
        return
    if first_action == "configure":
        # 부분 저장 때 데몬은 변경한 값만 settings에, 나머지는 module_settings에 보낼 수 있다.
        config["module_settings"] = {key: config.pop(key) for key in ("port", "level_name")}
        assert lifecycle.configure({**config, "settings": {"motd": "new"}})["success"]
    if first_action == "unmanaged":
        config.update(managed=False, rcon_port=25580, rcon_password="test-pw")
    assert lifecycle.get_launch_command(config)["success"]
    props = mgr.read()
    assert (props.get("server-port"), props.get("level-name")) == ("25570", "survival")
    assert props["motd"] == ("new" if first_action == "configure" else lifecycle._default_properties()["motd"])
    assert props["enable-rcon"] == ("true" if first_action == "unmanaged" else "false")
    assert lifecycle.backup_paths({**config, "backup_source": "settings"})["paths"][0] == str(tmp_path / "survival")
    assert lifecycle.backup_paths({**config, "backup_source": "running"})["success"]


@pytest.mark.parametrize("action", ["get_launch_command", "configure"])
def test_recreating_properties_refuses_a_cached_world_that_overlaps_server_files(tmp_path, action):
    from minecraft import lifecycle

    config = {"working_dir": str(tmp_path), "server_executable": _make_fake_jar(tmp_path),
              "level_name": "plugins", "settings": {"motd": "new"}}
    result = getattr(lifecycle, action)(config)
    assert not result["success"] and result["message"] == lifecycle.i18n.t("errors.properties_write_failed")
    assert not (tmp_path / "server.properties").exists()


def test_configure_checks_only_the_new_world_and_keeps_the_old_file_on_failure(tmp_path):
    from minecraft import lifecycle

    config = {"working_dir": str(tmp_path), "level_name": "plugins"}
    path = tmp_path / "server.properties"
    path.write_bytes(b"level-name=plugins\r\nmotd=old\r\n")
    assert lifecycle.configure({**config, "settings": {"motd": "new"}})["success"]
    before = b"level-name=plugins\r\nmotd=new\r\n"
    assert path.read_bytes() == before
    result = lifecycle.configure({**config, "settings": {"level_name": "backups", "motd": "lost"}})
    assert not result["success"] and result["message"] == lifecycle.i18n.t("errors.properties_write_failed")
    assert path.read_bytes() == before

    assert lifecycle.configure({**config, "settings": {"level_name": r"saves\island"}})["success"]
    assert lifecycle.ServerPropertiesManager(tmp_path).read()["level-name"] == "saves/island"
    assert lifecycle.backup_paths(config)["paths"][0] == str(tmp_path / "saves" / "island")
    assert lifecycle.reset_preview(config)["scopes"][0]["items"][0]["paths"][0] == "saves/island"


def test_reset_server_follows_a_world_in_a_subfolder_and_escaped_names(tmp_path):
    """바닐라는 하위 경로 level-name을 받고, 값은 Java properties 이스케이프로 저장된다"""
    from minecraft import lifecycle
    srv = _server_dir(tmp_path / "a", "level-name=worlds/survival\n", ["worlds/survival/level.dat", "worlds/other/level.dat"])
    assert lifecycle.reset_server({"working_dir": str(srv)})["success"]
    assert not (srv / "worlds" / "survival").exists()
    assert (srv / "worlds" / "other" / "level.dat").exists()

    srv = _server_dir(tmp_path / "b", "level-name=\\uc6d4\\ub4dc\n", ["\uc6d4\ub4dc/level.dat"])
    assert lifecycle.reset_server({"working_dir": str(srv)})["success"]
    assert not (srv / "\uc6d4\ub4dc").exists()


def test_reset_server_fails_without_deleting_when_the_world_name_is_unsafe(tmp_path):
    """폴더 밖·폴더 자신·끝 점·드라이브를 가리키는 level-name이면 아무것도 지우지 않고 실패로 알린다
    (월드를 남긴 채 성공이라고 하면 다음 시작에 옛 월드가 그대로 뜬다)"""
    from minecraft import lifecycle
    (tmp_path / "outside").mkdir()
    for i, name in enumerate(["../outside", ".", "world.", "my\\:world", "/abs"]):
        srv = _server_dir(tmp_path / f"s{i}", f"level-name={name}\n", ["world/level.dat", "ops.json"])
        result = lifecycle.reset_server({"working_dir": str(srv)})
        assert result["success"] is False, name
        assert (srv / "server.properties").exists() and (srv / "ops.json").exists(), name
    assert (tmp_path / "outside").exists()


def test_reset_server_refuses_a_world_name_that_is_a_kept_item(tmp_path):
    """level-name이 남겨야 할 항목(데몬 백업, 실행에 필요한 폴더·파일)과 같으면 지우지 않는다. Windows처럼 대소문자를 가리지 않는다"""
    from minecraft import lifecycle
    for name in ["backups", "Backups", "instance.json", "java", "libraries", "eula.txt", "server.jar"]:
        srv = _server_dir(tmp_path / name, f"level-name={name}\n",
                          ["instance.json", "backups/a.zip", "java/bin/java", "libraries/x", "eula.txt", "server.jar", "BACKUPS_nether/x"])
        before = sorted(p.name for p in srv.iterdir())
        result = lifecycle.reset_server({"working_dir": str(srv)})
        assert result["success"] is False, name
        assert sorted(p.name for p in srv.iterdir()) == before, name


@pytest.mark.parametrize("name", ["server.properties", "plugins", "Mods", "config", "ops.json", "logs", "notes.txt"])
def test_a_world_only_reset_never_removes_settings_addons_or_regular_files(tmp_path, name):
    from minecraft import lifecycle
    files = ["plugins/a.jar", "mods/b.jar", "config/c.yml", "ops.json", "logs/latest.log", "notes.txt"]
    srv = _server_dir(tmp_path, f"level-name={name}\n", files)
    config = {"working_dir": str(srv), "scope": "world"}
    assert not lifecycle.reset_preview(config)["success"]
    assert not lifecycle.reset_server(config)["success"]
    assert all((srv / rel).is_file() for rel in files + ["server.properties"])


def test_server_properties_saved_in_the_windows_locale_are_read(tmp_path, monkeypatch):
    """ANSI(cp949) 편집기로 한글 MOTD를 저장한 server.properties 때문에 시작이 UnicodeDecodeError로 막혔다.
    영문 Windows(cp1252)에서도 cp949 파일을 깨진 글자로 읽어 MOTD를 망가뜨리지 않는다"""
    import locale
    from minecraft.lifecycle import ServerPropertiesManager
    monkeypatch.setattr(locale, "getpreferredencoding", lambda do_setlocale=True: "cp1252")
    (tmp_path / "server.properties").write_bytes("motd=우리 서버\nserver-port=25565\n".encode("cp949"))
    manager = ServerPropertiesManager(str(tmp_path))
    assert manager.read()["motd"] == "우리 서버"
    assert manager.update({"server-port": "25570"})
    props = manager.read()
    assert (props["motd"], props["server-port"]) == ("우리 서버", "25570")
    # 서버는 UTF-8로 읽으므로 고쳐 쓸 때 UTF-8로 바꾼다
    assert (tmp_path / "server.properties").read_text(encoding="utf-8").startswith("motd=우리 서버")


def _jar_with_version(path, version):
    import zipfile
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("version.json", json.dumps({"id": version, "name": version, "stable": True}))


def test_installed_version_reads_the_same_config_as_start(tmp_path):
    """데몬은 설치된 버전 확인에도 시작·점검과 같은 값(server_executable 전체 경로, working_dir)을 넘긴다.
    server.jar가 아닌 이름(paper 등)도 그 경로의 jar를 읽는다 (MK7)"""
    from minecraft import lifecycle
    jar = tmp_path / "paper-1.21.4.jar"
    _jar_with_version(jar, "1.21.4")
    (tmp_path / "server.jar").write_bytes(b"not a jar")
    result = lifecycle.get_installed_version({"server_executable": str(jar), "working_dir": str(tmp_path)})
    assert result["success"] and result["version"] == "1.21.4", result


def test_offline_status_reads_the_version_from_server_executable(tmp_path):
    from minecraft import lifecycle
    jar = tmp_path / "custom.jar"
    _jar_with_version(jar, "1.20.6")
    with mock.patch.object(lifecycle.MinecraftPing, "ping", return_value=None):
        result = lifecycle.status({"server_executable": str(jar), "working_dir": str(tmp_path)})
    assert result["status"] == "stopped" and result.get("version") == "1.20.6", result


def test_install_server_names_the_jar_from_server_executable(tmp_path):
    """데몬은 설치할 실행 파일 이름을 server_executable로 넘긴다"""
    import hashlib
    import io
    from minecraft import lifecycle
    body = b"jar"

    class Resp(io.BytesIO):
        headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    details = {"has_server": True, "download_url": "https://example.invalid/server.jar", "sha1": hashlib.sha1(body).hexdigest()}
    with mock.patch.object(lifecycle.ServerInstaller, "get_version_details", return_value=details), \
            mock.patch("urllib.request.urlopen", return_value=Resp(body)):
        result = lifecycle.install_server({"version": "1.21.1", "install_dir": str(tmp_path),
                                           "server_executable": "my-server.jar", "settings": {"server_type": "vanilla"}})
    assert result["success"], result
    assert (tmp_path / "my-server.jar").is_file() and not (tmp_path / "server.jar").exists()


@pytest.mark.parametrize("jar_name", ["../escape.jar", "sub/server.jar", "C:\\escape.jar"])
def test_installer_rejects_a_jar_name_outside_the_install_root(tmp_path, jar_name):
    from daemon_rcon import PathOutside
    from minecraft import lifecycle
    details = {"has_server": True, "download_url": "https://example.invalid/server.jar"}
    with mock.patch.object(lifecycle.ServerInstaller, "get_version_details", return_value=details), \
            mock.patch("tempfile.mkstemp", side_effect=AssertionError("path must be checked before download staging")), \
            mock.patch("urllib.request.urlopen", side_effect=OSError("download should not start")) as download:
        with pytest.raises(PathOutside):
            lifecycle.ServerInstaller.install_server("1.21.1", str(tmp_path), jar_name=jar_name)
    download.assert_not_called()


def test_install_keeps_the_sdk_path_error(tmp_path):
    from daemon_rcon import PathOutside
    from minecraft import lifecycle
    with mock.patch.object(lifecycle.ServerInstaller, "install_server", side_effect=PathOutside(tmp_path / "outside")):
        with pytest.raises(PathOutside):
            lifecycle.install_server({"version": "1.21.1", "install_dir": str(tmp_path),
                                      "settings": {"server_type": "vanilla"}})


def test_diagnose_log_summarizes_an_oversized_matched_line():
    from minecraft import lifecycle
    result = lifecycle.diagnose_log({"log_lines": ["java.lang.OutOfMemoryError: " + "x" * (4 * 1024 * 1024)]})
    assert result["success"] and result["issues"]
    assert len(json.dumps(result).encode("utf-8")) < 64 * 1024
    assert result["issues"][0]["matched_line"].startswith("java.lang.OutOfMemoryError")


def test_backup_keeps_permissions_and_settings():
    """복원하면 권한·밴·화이트리스트·서버 설정도 돌아와야 한다 (PaperMC 문서: 서버 루트의 데이터 파일)"""
    import tomllib
    with open(os.path.join(os.path.dirname(__file__), "module.toml"), "rb") as f:
        paths = tomllib.load(f)["backup"]["paths"]
    for name in ("server.properties", "ops.json", "whitelist.json", "banned-players.json", "banned-ips.json"):
        assert name in paths, name


def test_backup_keeps_plugin_mod_and_server_type_configs():
    """Paper·Spigot·모드 서버는 플러그인·모드와 그 설정이 플레이 데이터다 (MK18, PaperMC 문서 "Configuration").
    사바쨩이 다시 받아 주지 않는 것이라 복원 때 같이 돌아와야 한다. 다시 만들 수 있는 캐시(.paper-remapped, libraries, logs)는 넣지 않는다"""
    import tomllib
    with open(os.path.join(os.path.dirname(__file__), "module.toml"), "rb") as f:
        paths = tomllib.load(f)["backup"]["paths"]
    # plugins/는 훅(backup_paths)이 지도 타일을 빼고 고른다
    for name in ("mods", "config", "bukkit.yml", "spigot.yml", "commands.yml", "permissions.yml", "help.yml",
                 "paper.yml", "purpur.yml", "pufferfish.yml"):
        assert name in paths, name
    for name in (".paper-remapped", "libraries", "logs", "versions", "cache"):
        assert name not in paths, name


def test_command_risks_follow_user_rule():
    """위험도 기준(사용자 지정 2026-11-06): 안전 = 조회·단순 변경·영향이 작은 게임 안 변화,
    주의 = 위험할 수도 있는 게임 안 명령·PC 자원을 많이 쓰는 명령,
    위험 = 특정 유저에게 큰 영향을 주는 게임 안 명령·설정/로그 파일을 직접 바꾸는 명령.
    게임에 직접 끄라고 보내는 명령은 사바쨩 [정지]와 같은 일이라 위험으로 두고 디스코드 목록에서 뺀다"""
    import tomllib
    with open(os.path.join(os.path.dirname(__file__), "module.toml"), "rb") as f:
        fields = {c["name"]: c for c in tomllib.load(f)["commands"]["fields"]}
    risks = {n: c.get("risk") for n, c in fields.items()}
    expected = {"safe": ("say", "list", "seed", "save-all", "save-flush", "save-on", "weather", "time"),
                "caution": ("save-off", "difficulty", "give", "tp"),
                "danger": ("kick", "gamemode", "ban", "pardon", "op", "deop", "whitelist", "whitelist-add", "whitelist-remove", "stop")}
    for risk, names in expected.items():
        for name in names:
            assert risks[name] == risk, name
    assert fields["stop"]["remote"] is False


def test_backup_and_reset_follow_the_world_in_server_properties(tmp_path):
    from minecraft import lifecycle
    (tmp_path / "server.properties").write_bytes(b"level-name=saves/Isl\\u0061nd\r\n")
    config = {"working_dir": str(tmp_path), "level_name": "old"}
    expected = ["saves/Island", "saves/Island_nether", "saves/Island_the_end"]
    paths = lifecycle.backup_paths(config)["paths"]
    assert [os.path.relpath(p, tmp_path).replace(os.sep, "/") for p in paths] == expected
    assert lifecycle.reset_preview(config)["scopes"][0]["items"][0]["paths"] == expected
    proposed = lifecycle.backup_paths({**config, "backup_source": "settings"})
    assert proposed["paths"] == [str(tmp_path / name) for name in ("old", "old_nether", "old_the_end")]


def test_live_backup_requires_the_file_and_the_instance_to_agree(tmp_path):
    from minecraft import lifecycle
    props = tmp_path / "server.properties"
    props.write_text("level-name=new\n", encoding="utf-8")
    config = {"working_dir": str(tmp_path), "level_name": "old", "backup_source": "running"}
    for name in ("old", "new"):
        (tmp_path / name).mkdir()
    result = lifecycle.backup_paths(config)
    assert result["success"] is False and result["error_code"] == "server_running"
    assert lifecycle.backup_paths({**config, "level_name": "new"})["paths"][0] == str(tmp_path / "new")
    props.write_text("motd=sample\n", encoding="utf-8")
    assert lifecycle.backup_paths(config)["success"] is False
    assert lifecycle.backup_paths({**config, "backup_source": "files"})["paths"][0] == str(tmp_path / "world")


def test_backup_refuses_an_invalid_world_instead_of_saving_the_old_one(tmp_path):
    from minecraft import lifecycle
    (tmp_path / "server.properties").write_bytes(b"level-name=../other\n")
    result = lifecycle.backup_paths({"working_dir": str(tmp_path), "level_name": "old"})
    assert result["success"] is False and result["message"]


def test_backup_leaves_out_rendered_map_tiles(tmp_path):
    """plugins/ 안에서 다시 그릴 수 있는 지도 타일(dynmap 기본 web/tiles, dynmap 위키 "Configuration.txt")은 빼고
    나머지 플러그인 데이터는 그대로 넣는다 (MA5)"""
    from minecraft import lifecycle
    import tomllib
    plugins = tmp_path / "plugins"
    (plugins / "dynmap" / "web" / "tiles" / "world").mkdir(parents=True)
    (plugins / "dynmap" / "web" / "index.html").write_text("x")
    (plugins / "dynmap" / "configuration.txt").write_text("x")
    (plugins / "LuckPerms").mkdir()
    (plugins / "LuckPerms.jar").write_text("x")
    result = lifecycle.backup_paths({"working_dir": str(tmp_path)})
    assert result["success"] is True
    got = sorted(os.path.relpath(p, tmp_path).replace(os.sep, "/") for p in result["paths"])
    assert got == ["plugins/LuckPerms", "plugins/LuckPerms.jar",
                   "plugins/dynmap/configuration.txt", "plugins/dynmap/web/index.html",
                   "world", "world_nether", "world_the_end"], got
    with open(os.path.join(os.path.dirname(lifecycle.__file__), "module.toml"), "rb") as f:
        backup = tomllib.load(f)["backup"]
    assert backup.get("hook") is True and "plugins" not in backup["paths"]


def test_backup_without_plugins_folder_and_unreadable_plugins(tmp_path):
    from minecraft import lifecycle
    result = lifecycle.backup_paths({"working_dir": str(tmp_path), "level_name": "Island"})
    assert result["success"]
    assert result["paths"] == [str(tmp_path / name) for name in ("Island", "Island_nether", "Island_the_end")]
    (tmp_path / "plugins").mkdir()
    with mock.patch.object(lifecycle.os, "listdir", side_effect=PermissionError("denied")):
        result = lifecycle.backup_paths({"working_dir": str(tmp_path)})
    assert result["success"] is False and "denied" in result.get("message", ""), result


def test_an_update_keeps_the_jar_mode_and_clears_old_leftover_downloads(tmp_path):
    """임시 파일(mkstemp, 0600)로 받아도 새 jar는 옛 jar의 권한을 따른다. 강제 종료로 남은 오래된 받기 파일은
    다음 설치가 지우고, 방금 시작한 다른 받기 파일은 건드리지 않는다 (리뷰 568 P3)"""
    import hashlib
    import io
    import time
    from minecraft.lifecycle import ServerInstaller

    body = b"new" * 1000

    class Resp(io.BytesIO):
        headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    jar = tmp_path / "server.jar"
    jar.write_bytes(b"old")
    os.chmod(jar, 0o644)
    stale = tmp_path / "server.jar.abc123.download"
    stale.write_bytes(b"x")
    os.utime(stale, (time.time() - 7200, time.time() - 7200))
    fresh = tmp_path / "server.jar.def456.download"
    fresh.write_bytes(b"y")
    details = {"has_server": True, "download_url": "https://example.invalid/server.jar", "sha1": hashlib.sha1(body).hexdigest()}
    with mock.patch.object(ServerInstaller, "get_version_details", return_value=details), \
            mock.patch("urllib.request.urlopen", return_value=Resp(body)):
        result = ServerInstaller.install_server("1.21.1", str(tmp_path))
    assert result["success"], result
    assert jar.read_bytes() == body
    if os.name != "nt":
        assert jar.stat().st_mode & 0o777 == 0o644
    assert not stale.exists()
    assert fresh.exists()


def test_an_update_still_installs_where_file_modes_cannot_be_set(tmp_path):
    """권한을 바꿀 수 없는 파일시스템(일부 네트워크·FAT 드라이브)에서도 권한 맞추기 실패로 설치를 막지 않는다 (리뷰 575 P3)"""
    import hashlib
    import io
    from minecraft.lifecycle import ServerInstaller

    body = b"new" * 1000

    class Resp(io.BytesIO):
        headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    jar = tmp_path / "server.jar"
    jar.write_bytes(b"old")
    details = {"has_server": True, "download_url": "https://example.invalid/server.jar", "sha1": hashlib.sha1(body).hexdigest()}
    with mock.patch.object(ServerInstaller, "get_version_details", return_value=details), \
            mock.patch("urllib.request.urlopen", return_value=Resp(body)), \
            mock.patch("shutil.copymode", side_effect=PermissionError("chmod not supported")):
        result = ServerInstaller.install_server("1.21.1", str(tmp_path))
    assert result["success"], result
    assert jar.read_bytes() == body


def test_ready_patterns_match_the_done_line_only_from_the_server():
    """서버가 접속을 받기 시작하면 데몬이 instance.ready를 낸다(계약 06 §4). 문구는 PC 정규 설치 26.3 서버의 실제 줄이다.
    데몬은 러너 머리를 뗀 게임 stdout 원문을 맞추므로 줄 처음의 로그 머리에 묶어, 채팅(`<이름> Done (...)`)으로는 흉내 내지 못하게 한다.
    선언은 [extensions.saba-core] 표에 둔다(코어 의존성은 그대로)"""
    import re
    import tomllib
    with open(os.path.join(os.path.dirname(__file__), "module.toml"), "rb") as f:
        toml = tomllib.load(f)
    patterns = [re.compile(p) for p in toml["extensions"]["saba-core"]["ready_patterns"]]
    # 데몬은 러너 머리 없이 게임 stdout 원문과 맞춘다. 바닐라와 Paper 계열(`[시각 INFO]: `) 머리 둘 다
    real = '[20:07:01] [Server thread/INFO]: Done (0.267s)! For help, type "help"'
    assert any(p.search('[20:07:01 INFO]: Done (3.120s)! For help, type "help"') for p in patterns)
    assert any(p.search(real) for p in patterns)
    assert any(p.search('[20:07:01] [Server thread/INFO] [minecraft/DedicatedServer]: Done (9.512s)! For help, type "help"') for p in patterns)
    chat = '[20:08:00] [Server thread/INFO]: <Steve> Done (1.0s)! For help, type "help"'
    assert not any(p.search(chat) for p in patterns)
    # 채팅에 머리 흉내("]: ")를 넣어도 줄 처음의 로그 머리부터 맞춰야 한다 (리뷰 544)
    assert not any(p.search('[20:08:00] [Server thread/INFO]: <Steve> ]: Done (1.0s)! For help, type "help"') for p in patterns)
    assert "ready_patterns" not in toml["detection"]


def test_graceful_exit_patterns_match_the_stop_line_only_from_the_server():
    """정상 종료 문구도 줄 처음의 로그 머리부터 맞춘다. 채팅에 "Stopping the server"를 친 뒤 서버가 충돌 신호 없이 죽으면
    "게임 안 정지"로 잘못 갈라 자동 재시작·알림이 빠지지 않게 한다 (EE2)"""
    import re
    import tomllib
    with open(os.path.join(os.path.dirname(__file__), "module.toml"), "rb") as f:
        toml = tomllib.load(f)
    patterns = [re.compile(p) for p in toml["detection"]["graceful_exit_patterns"]]
    assert any(p.search("[20:07:01] [Server thread/INFO]: Stopping the server") for p in patterns)
    assert any(p.search("[20:07:01 INFO]: Stopping the server") for p in patterns)
    assert any(p.search("[20:07:01] [Server thread/INFO] [minecraft/MinecraftServer]: Stopping the server") for p in patterns)
    assert not any(p.search("[20:08:00] [Server thread/INFO]: <Steve> Stopping the server") for p in patterns)
    assert not any(p.search("[20:08:00] [Server thread/INFO]: <Steve> ]: Stopping the server") for p in patterns)


def test_player_patterns_name_who_joined_or_left():
    """접속·퇴장 줄에서 이름만 잡는다(계약 06 §8.3). 문구는 server jar en_us.json(26.3) 그대로이고,
    채팅·/say로 같은 글을 써도 맞지 않는다"""
    import re
    import tomllib
    with open(os.path.join(os.path.dirname(__file__), "module.toml"), "rb") as f:
        table = tomllib.load(f)["extensions"]["saba-core"]
    join = [re.compile(p) for p in table["player_join_patterns"]]
    leave = [re.compile(p) for p in table["player_leave_patterns"]]

    def name(patterns, line):
        found = [m.group("name") for p in patterns if (m := p.search(line))]
        return found[0] if found else None
    head = "[20:08:00] [Server thread/INFO]: "
    assert name(join, head + "Steve joined the game") == "Steve"
    assert name(join, head + "Alex_99 (formerly known as OldAlex) joined the game") == "Alex_99"
    assert name(leave, head + "Steve left the game") == "Steve"
    assert name(join, "[20:08:00 INFO]: Steve joined the game") == "Steve"
    # Forge·NeoForge는 레벨 뒤에 로거 칸을 붙인다 (fmlloader log4j2.xml `[%t/%level] [minecraft/%logger{1}]: `)
    forge = "[20:08:00] [Server thread/INFO] [minecraft/MinecraftServer]: "
    assert name(join, forge + "Steve joined the game") == "Steve"
    assert name(leave, forge + "Steve left the game") == "Steve"
    assert name(join, forge + "<Alex> Steve joined the game") is None
    for spoof in ["<Steve> Alex joined the game", "[Server] Alex joined the game", "<Steve> Alex left the game",
                  "<Steve> ]: Notch joined the game", "<Steve> ]: Notch left the game",
                  "[Not Secure] <Steve> ]: Notch joined the game"]:
        assert name(join, head + spoof) is None and name(leave, head + spoof) is None, spoof


@pytest.mark.parametrize("name,content,expected", [
    ("start.bat", "@echo off\njava -Xms2G -Xmx10G -jar server.jar nogui\npause\n", "10G"),
    ("run.sh", "#!/bin/sh\nexec java -Xmx3072M -jar paper.jar --nogui\n", "3072M"),
    ("user_jvm_args.txt", "# Forge\n-Xmx6G\n", "6G"),
])
def test_import_keeps_the_memory_of_the_existing_start_script(tmp_path, name, content, expected):
    """가져온 서버는 쓰던 실행 스크립트의 -Xmx를 그대로 쓴다 (모듈 기본값 4G로 줄지 않게)"""
    from minecraft.lifecycle import import_settings, ServerPropertiesManager
    ServerPropertiesManager(str(tmp_path)).write({"motd": "kept"})
    (tmp_path / name).write_text(content, encoding="utf-8")

    settings = import_settings({"working_dir": str(tmp_path)})["settings"]

    assert settings["ram"] == expected
    assert settings["motd"] == "kept"


@pytest.mark.parametrize("name,content,expected", [
    ("start.bat", "@echo off\nREM java -Dold.comment=1\n\"%JAVA_HOME%\\bin\\java.exe\" -Xmx10G -Xms2G -XX:+UseG1GC -XX:MaxGCPauseMillis=200 "
     "-Dusing.aikars.flags=https://mcflags.emc.gs -Dfile.encoding=UTF-8 -javaagent:agent.jar -Dmy.flag=1 -Xmx%RAM% -jar server.jar nogui\npause\n",
     ["-javaagent:agent.jar", "-Dmy.flag=1"]),
    ("run.sh", "#!/bin/sh\n# java -Dold.comment=1\nexec java -Xmx3G -Dlog4j2.formatMsgNoLookups=true \"$@\" -jar paper.jar --nogui\n",
     ["-Dlog4j2.formatMsgNoLookups=true"]),
    ("run.bat", "java @user_jvm_args.txt @libraries/net/minecraftforge/forge/1.20.1-47.3.0/win_args.txt %*\n", None),
    ("start.bat", "java -Xmx4G -XX:+UseG1GC -jar server.jar nogui\n", None),
])
def test_import_moves_the_unmanaged_jvm_args_of_the_start_script_to_extra_args(tmp_path, name, content, expected):
    """가져온 서버가 쓰던 시작 스크립트의 JVM 인자 중 사바쨩이 정하지 않는 것(자바 에이전트, -D 값)은 추가 실행 인자로 옮긴다.
    메모리·GC·콘솔 인코딩은 사바쨩 값을 쓰므로 옮기지 않는다. Forge 인자 파일은 실행 때 읽으므로 옮기지 않는다"""
    from minecraft.lifecycle import import_settings, ServerPropertiesManager
    ServerPropertiesManager(str(tmp_path)).write({"motd": "kept"})
    (tmp_path / name).write_text(content, encoding="utf-8")

    result = import_settings({"working_dir": str(tmp_path)})

    assert result.get("extra_args") == expected
    assert "extra_args" not in result["settings"]


@pytest.mark.parametrize("name,content,ram,extra", [
    # 실행할 때마다 램을 입력받는 스크립트: 값을 모르므로 메모리는 모듈 기본값, 변수가 남은 인자는 옮기지 않는다
    ("start.bat", "@echo off\nset /p RAM=램 몇 GB? \njava -Xmx%RAM%G -Xms%RAM%G -jar server.jar nogui\npause\n", None, None),
    ("start.bat", '@echo off\nset /p "RAM=RAM: "\njava -Xmx%RAM%G -javaagent:a.jar -jar paper.jar\n', None, ["-javaagent:a.jar"]),
    ("start.sh", '#!/bin/bash\nread -p "RAM: " RAM\njava -Xmx${RAM}G -jar server.jar nogui\n', None, None),
    # 안내 문구의 java는 실행 줄이 아니다
    ("start.bat", "@echo off\necho java -Xmx2G 로 바꾸면 가벼워집니다\njava -Xmx6G -javaagent:x.jar -jar server.jar\n", "6G", ["-javaagent:x.jar"]),
    ("start.bat", "@echo off\necho Run: java -Xmx2G -jar server.jar\njava -Xmx6G -Dreal=1 -jar server.jar\n", "6G", ["-Dreal=1"]),
    # 메뉴: 어느 쪽을 고를지 모르므로 첫 실행 줄
    ("start.bat", "@echo off\nchoice /c 12 /m \"select\"\nif errorlevel 2 goto big\njava -Xmx4G -jar server.jar nogui\ngoto end\n:big\n"
                  "java -Xmx8G -Dbig=1 -jar server.jar nogui\n:end\n", "4G", None),
    ("start.bat", '@echo off\nset /p M=mode:\nif "%M%"=="1" (java -Xmx4G -Dfoo=1 -jar server.jar nogui) else (java -Xmx8G -jar server.jar nogui)\n',
     "4G", ["-Dfoo=1"]),
    ("start.bat", ':start\n"C:\\Program Files\\Java\\jdk-21\\bin\\java.exe" -Xmx10G -XX:+UseG1GC -Dlog4j2.formatMsgNoLookups=true -jar server.jar --nogui\n'
                  "timeout 5\ngoto start\n", "10G", ["-Dlog4j2.formatMsgNoLookups=true"]),
    ("start.bat", 'start "" /b javaw -Xmx4G -Dw=1 -jar server.jar\n', "4G", ["-Dw=1"]),
    ("start.bat", 'set JAVA="C:\\jdk\\bin\\java.exe"\n%JAVA% -Xmx4G -Dx=1 -jar server.jar\n', "4G", ["-Dx=1"]),
    ("start.sh", 'JAVA=/opt/jdk/bin/java\n"$JAVA" -Xmx5G -Dx=1 -jar server.jar\n', "5G", ["-Dx=1"]),
    # 따옴표가 닫히지 않은 줄은 인자를 가를 수 없으니 읽지 않는다
    ("start.bat", 'java -Xmx4G "-Dname=hello -jar server.jar\n', None, None),
])
def test_import_survives_user_made_start_scripts(tmp_path, name, content, ram, extra):
    """사용자가 만든 시작 스크립트(입력받는 램, 메뉴, 재시작 루프, 안내 문구)도 가져오기가 실패하지 않고, 읽을 수 있는 값만 가져온다"""
    from minecraft.lifecycle import import_settings, ServerPropertiesManager
    ServerPropertiesManager(str(tmp_path)).write({"motd": "kept"})
    (tmp_path / name).write_text(content, encoding="utf-8")

    result = import_settings({"working_dir": str(tmp_path)})

    assert result["success"] is True
    assert result["settings"].get("ram") == ram
    assert result.get("extra_args") == extra


def test_a_settings_refresh_reads_only_properties_not_the_old_start_script(tmp_path, monkeypatch):
    from minecraft import lifecycle
    (tmp_path / "server.properties").write_text("motd=Edited\n", encoding="utf-8")
    (tmp_path / "start.bat").write_text("java -Xmx12G -Dold=1 -jar server.jar\n", encoding="utf-8")
    config = {"working_dir": str(tmp_path), "ram": "4G", "instance_id": "current"}
    monkeypatch.setattr(lifecycle.plugins, "instance_commands", lambda *_: pytest.fail("unnecessary plugin scan"))
    result = lifecycle.import_settings(config)
    assert result["settings"] == {"motd": "Edited"}
    assert "extra_args" not in result and "executable_path" not in result


def test_import_without_a_start_script_leaves_the_memory_setting_alone(tmp_path):
    from minecraft.lifecycle import import_settings, ServerPropertiesManager
    ServerPropertiesManager(str(tmp_path)).write({"motd": "kept"})
    assert "ram" not in import_settings({"working_dir": str(tmp_path)})["settings"]


def test_config_files_lists_the_files_saba_chan_may_change(tmp_path):
    """가져오기를 해제할 때 되돌릴 파일: 사바쨩이 쓰는 server.properties와 eula.txt (있든 없든 경로는 알린다)"""
    from minecraft.lifecycle import FUNCTIONS
    files = FUNCTIONS["config_files"]({"working_dir": str(tmp_path)})
    assert files["success"] is True
    assert sorted(files["files"]) == sorted([str(tmp_path / "server.properties"), str(tmp_path / "eula.txt")])


def _portable_java(java_dir, major):
    """다운로드한 것처럼 둔 포터블 JRE (`release` 파일로 주 버전을 읽는다)"""
    exe = "java.exe" if os.name == "nt" else "java"
    os.makedirs(os.path.join(java_dir, "bin"), exist_ok=True)
    open(os.path.join(java_dir, "bin", exe), "w").close()
    with open(os.path.join(java_dir, "release"), "w", encoding="utf-8") as f:
        f.write(f'JAVA_VERSION="{major}.0.1"\n')
    return os.path.join(java_dir, "bin", exe)


def test_import_fetches_a_portable_java_into_the_instance_folder(tmp_path, monkeypatch):
    """가져온 서버는 PC에 깔린 Java(낮을 수 있다)를 쓰지 않고, 필요한 버전의 포터블 JRE를 인스턴스 폴더에 받는다.
    서버 폴더에는 아무것도 더하지 않는다 (해제할 때 흔적이 남지 않게)"""
    from minecraft import lifecycle
    server, instance = tmp_path / "server", tmp_path / "instance"
    server.mkdir()
    instance.mkdir()
    lifecycle.ServerPropertiesManager(str(server)).write({"motd": "kept"})
    monkeypatch.setattr(lifecycle, "_required_java_for", lambda *a, **k: 25)
    monkeypatch.setattr(lifecycle.JavaDetector, "find_java", lambda *a, **k: {"path": "java", "major_version": 25, "version": "25"})
    calls = []
    def fake_download(major, install_dir):
        calls.append((major, install_dir))
        return {"success": True, "java_path": _portable_java(os.path.join(install_dir, "java"), major)}
    monkeypatch.setattr(lifecycle.JavaDownloader, "download_jre", fake_download)

    result = lifecycle.import_settings({"working_dir": str(server), "instance_dir": str(instance), "migration_import": True})

    assert result["success"] is True
    assert calls == [(25, str(instance))]
    assert not (server / "java").exists()
    info = lifecycle._launch_java_info({"working_dir": str(server), "instance_dir": str(instance)}, None)
    assert info["path"].startswith(str(instance)) and info["major_version"] == 25


def test_import_keeps_a_portable_java_the_server_folder_already_has(tmp_path, monkeypatch):
    from minecraft import lifecycle
    server, instance = tmp_path / "server", tmp_path / "instance"
    instance.mkdir()
    _portable_java(str(server / "java"), 25)
    lifecycle.ServerPropertiesManager(str(server)).write({"motd": "kept"})
    monkeypatch.setattr(lifecycle, "_required_java_for", lambda *a, **k: 21)
    monkeypatch.setattr(lifecycle.JavaDownloader, "download_jre", lambda *a: pytest.fail("no download when the folder has one"))

    assert lifecycle.import_settings({"working_dir": str(server), "instance_dir": str(instance), "migration_import": True})["success"] is True


def test_only_the_migration_import_fetches_java(tmp_path, monkeypatch):
    """런타임 받기는 데몬이 가져오기 표시(`migration_import`)를 실은 호출에서만: 설정 창의 실제 설정 읽기(settings/live)
    같은 다른 import_settings 호출은 기본 시간 한도(120초) 안에 끝나야 하고, 열 때마다 받으려 하지 않는다"""
    from minecraft import lifecycle
    server, instance = tmp_path / "server", tmp_path / "instance"
    server.mkdir()
    instance.mkdir()
    lifecycle.ServerPropertiesManager(str(server)).write({"motd": "kept"})
    monkeypatch.setattr(lifecycle, "_required_java_for", lambda *a, **k: 25)
    monkeypatch.setattr(lifecycle.JavaDownloader, "download_jre", lambda *a: pytest.fail("no download outside the migration import"))

    result = lifecycle.import_settings({"working_dir": str(server), "instance_dir": str(instance)})

    assert result["success"] is True and result["settings"]["motd"] == "kept"


def test_a_failed_java_download_does_not_fail_the_import(tmp_path, monkeypatch):
    """받지 못해도 가져오기는 된다 (시작할 때 Java 문제로 안내한다)"""
    from minecraft import lifecycle
    server, instance = tmp_path / "server", tmp_path / "instance"
    server.mkdir()
    instance.mkdir()
    lifecycle.ServerPropertiesManager(str(server)).write({"motd": "kept"})
    monkeypatch.setattr(lifecycle, "_required_java_for", lambda *a, **k: 25)
    monkeypatch.setattr(lifecycle.JavaDownloader, "download_jre", lambda *a: {"success": False, "message": "offline"})

    result = lifecycle.import_settings({"working_dir": str(server), "instance_dir": str(instance), "migration_import": True})

    assert result["success"] is True and result["settings"]["motd"] == "kept"
    assert "offline" in result.get("warning", "")


def test_validate_leaves_the_port_check_to_the_daemon(tmp_path):
    """포트 사용 검사는 데몬이 시작마다 한다(다른 인스턴스, 다른 프로그램, TCP·UDP, Windows 예약 범위).
    모듈이 다시 확인하면 검사를 끈 사용자에게도 경고가 남는다"""
    import socket
    from minecraft import lifecycle
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        s.listen(1)
        port = s.getsockname()[1]
        result = lifecycle.validate({"working_dir": str(tmp_path), "port": port})
    assert "PORT_IN_USE" not in [i["code"] for i in result.get("issues", [])]


def test_stop_uses_the_shared_procedure_with_console_then_sigterm():
    """정지 절차(기다림·강제 종료·managed·요청 불가)는 공용 graceful_stop이 맡는다. 모듈은 요청 방법만 정한다:
    콘솔 `stop` → (콘솔이 없으면) SIGTERM"""
    from minecraft import lifecycle
    with mock.patch.object(lifecycle, "graceful_stop", side_effect=lambda config, request, i18n, module_dir: request()) as shared, \
         mock.patch.object(lifecycle, "request_console", return_value=True) as console, \
         mock.patch.object(lifecycle, "request_terminate") as term:
        assert lifecycle.stop({"pid": 99, "instance_id": "abc"}) is True
    assert shared.call_args.kwargs["module_dir"] == lifecycle.MODULE_DIR
    console.assert_called_once_with({"pid": 99, "instance_id": "abc"}, "stop")
    term.assert_not_called()
    with mock.patch.object(lifecycle, "graceful_stop", side_effect=lambda config, request, i18n, module_dir: request()), \
         mock.patch.object(lifecycle, "request_console", return_value=False), \
         mock.patch.object(lifecycle, "request_terminate", return_value=True) as term:
        assert lifecycle.stop({"pid": 99}) is True
    term.assert_called_once_with(99)


def test_diagnose_rules_come_from_module_toml_and_read_the_latest_log(tmp_path):
    """진단 규칙은 module.toml [[diagnose]] 하나에 둔다(공용 diagnose_lines). 규칙마다 문제·해결 문구가 있다"""
    from daemon_rcon import load_diagnose_rules
    from minecraft import lifecycle
    rules = load_diagnose_rules(MODULE_DIR)
    assert {"JAVA_NOT_FOUND", "EULA_NOT_ACCEPTED", "PORT_IN_USE", "SERVER_OVERLOADED"} <= {r["code"] for r in rules}
    with open(os.path.join(MODULE_DIR, "locales", "ko.json"), encoding="utf-8") as f:
        errors = json.load(f)["errors"]
    for rule in rules:
        assert rule["code"].lower() in errors["detect"] and rule["code"].lower() in errors["solutions"], rule["code"]
    (tmp_path / "logs").mkdir()
    (tmp_path / "logs" / "latest.log").write_text("[12:00:00] [main/INFO]: You need to agree to the EULA\n", encoding="utf-8")
    issues = lifecycle.diagnose_log({"working_dir": str(tmp_path)})["issues"]
    assert [(i["code"], i["severity"]) for i in issues] == [("EULA_NOT_ACCEPTED", "critical")]


def test_a_jre_archive_that_reaches_outside_the_java_folder_is_not_extracted(tmp_path):
    """받은 JRE 압축은 공용 safe_extract로 푼다: java/ 밖을 가리키는 항목이 하나라도 있으면 아무것도 쓰지 않는다"""
    import zipfile
    from minecraft import lifecycle

    def fake_download(url, dest, **kwargs):
        with zipfile.ZipFile(dest, "w") as z:
            z.writestr("jdk-21-jre/bin/java", "x")
            z.writestr("jdk-21-jre/../../evil.txt", "x")
        return {}

    with mock.patch.object(sys.modules["java"], "download", side_effect=fake_download), \
         mock.patch.object(lifecycle.JavaDownloader, "_find_bundled_java", return_value=None):
        result = lifecycle.JavaDownloader.download_jre(21, str(tmp_path))
    assert result["success"] is False
    assert not (tmp_path.parent / "evil.txt").exists()
    assert sorted(p.name for p in tmp_path.iterdir()) == []


def test_a_setting_with_a_line_break_is_a_write_failure():
    # 줄바꿈은 server.properties 한 줄을 깨뜨리므로 공용 settings_to_file이 거부한다. 모듈 예외가 아니라 저장 실패로 답해야 한다
    from minecraft.lifecycle import configure, ServerPropertiesManager
    with tempfile.TemporaryDirectory() as tmpdir:
        ServerPropertiesManager(tmpdir).write({"motd": "old"})
        result = configure({"working_dir": tmpdir, "settings": {"motd": "a\nb"}})
        assert result["success"] is False
        assert ServerPropertiesManager(tmpdir).read()["motd"] == "old"


def test_properties_use_logical_lines_and_preserve_untouched_entries(tmp_path):
    from minecraft.lifecycle import ServerPropertiesManager
    path = tmp_path / "server.properties"
    untouched = (b"! comment\\\r\n  level-name : saves/\\\r\n  Island\r\n"
                 b"other\\:key = untouched\\\\\r\nserver-port 25567\r\n")
    path.write_bytes(untouched + b"motd=first\r\nm\\u006ftd = two\\\r\n  parts  \r\n")
    manager = ServerPropertiesManager(tmp_path)
    assert manager.read() == {
        "level-name": "saves/Island", "other:key": "untouched\\", "server-port": "25567", "motd": "twoparts  ",
    }
    assert manager.update({"motd": "  tab\tand\fspaces  "})
    assert path.read_bytes() == untouched + b"motd=\\  tab\\tand\\fspaces  \r\n"
    assert manager.read()["motd"] == "  tab\tand\fspaces  "


@pytest.mark.parametrize("escape", [b"\\u00Q0", b"\\uD800"])
def test_an_invalid_java_escape_blocks_world_operations_and_writes(tmp_path, monkeypatch, escape):
    from minecraft import lifecycle
    monkeypatch.setenv("SABA_LANG", "ko")
    path = tmp_path / "server.properties"
    before = b"# heading\r\nmotd=old\nlevel-name=Island\\\r\n  " + escape + b"\n"
    path.write_bytes(before)
    config = {"working_dir": str(tmp_path)}
    for result in (lifecycle.backup_paths(config), lifecycle.reset_preview(config), lifecycle.read_properties(config),
                   lifecycle.configure({**config, "settings": {"motd": "new"}})):
        assert result["success"] is False
        assert result["message"] == "사용할 수 없는 문자가 포함되어 있습니다."
    assert path.read_bytes() == before


def test_server_properties_values_use_java_escapes():
    """PC 실측: 저장마다 '월드 유형' 형식 경고. 서버는 level-type=minecraft\\:normal로 쓴다(Java Properties)"""
    from minecraft.lifecycle import ServerPropertiesManager, configure, import_settings
    with tempfile.TemporaryDirectory() as tmpdir:
        path = os.path.join(tmpdir, "server.properties")
        with open(path, "w", encoding="utf-8") as f:
            f.write("level-type=minecraft\\:normal\nmotd=a\\\\b\\u00e9\n")
        assert ServerPropertiesManager(tmpdir).read()["level-type"] == "minecraft:normal"
        assert ServerPropertiesManager(tmpdir).read()["motd"] == "a\\bé"
        assert import_settings({"working_dir": tmpdir})["settings"]["level_type"] == "minecraft:normal"
        assert configure({"working_dir": tmpdir, "settings": {"level_type": "minecraft:flat", "motd": "x=y"}})["success"]
        text = open(path, encoding="utf-8").read()
        assert "level-type=minecraft\\:flat\n" in text and "motd=x\\=y\n" in text
        assert ServerPropertiesManager(tmpdir).read()["motd"] == "x=y"
    with tempfile.TemporaryDirectory() as tmpdir:
        ServerPropertiesManager(tmpdir).update({})
        assert "level-type=minecraft\\:normal\n" in open(os.path.join(tmpdir, "server.properties"), encoding="utf-8").read()


def test_non_ascii_values_are_written_as_unicode_escapes():
    """1.20 전 서버는 server.properties를 ISO 8859-1로 읽는다(1.20 Pre-release 1 변경 기록: UTF-8로 먼저 읽고
    ISO 8859-1로 다시 읽는다). `\\uXXXX`로 쓰면 두 쪽 모두 같은 글자로 읽는다. 이모지는 서러게이트 쌍으로 쓴다"""
    from minecraft.lifecycle import ServerPropertiesManager, configure, import_settings
    motd = "한글 서버 \U0001F600"
    with tempfile.TemporaryDirectory() as tmpdir:
        path = os.path.join(tmpdir, "server.properties")
        with open(path, "w", encoding="utf-8") as f:
            f.write("motd=old\n")
        assert configure({"working_dir": tmpdir, "settings": {"motd": motd}})["success"]
        raw = open(path, "rb").read()
        # 줄 끝은 OS 기본(Windows는 CRLF)이다
        assert b"motd=\\uD55C\\uAE00 \\uC11C\\uBC84 \\uD83D\\uDE00" in raw.splitlines()
        assert raw.decode("iso-8859-1") == raw.decode("utf-8")
        assert import_settings({"working_dir": tmpdir})["settings"]["motd"] == motd
        # 읽은 값을 그대로 다시 저장할 수 있다
        assert configure({"working_dir": tmpdir, "settings": {"motd": ServerPropertiesManager(tmpdir).read()["motd"]}})["success"]
        assert ServerPropertiesManager(tmpdir).read()["motd"] == motd
    with tempfile.TemporaryDirectory() as tmpdir:
        ServerPropertiesManager(tmpdir).write({"motd": motd})
        assert open(os.path.join(tmpdir, "server.properties"), "rb").read().isascii()
        assert ServerPropertiesManager(tmpdir).read()["motd"] == motd


def test_an_escaped_line_break_survives_import_and_save():
    """motd=a\\nb(두 줄 MOTD)는 가져온 값 그대로 다시 저장할 수 있다. 진짜 줄바꿈으로 풀면 공용 도우미가 거부한다"""
    from minecraft.lifecycle import configure, import_settings
    with tempfile.TemporaryDirectory() as tmpdir:
        path = os.path.join(tmpdir, "server.properties")
        with open(path, "w", encoding="utf-8") as f:
            f.write("motd=a\\nb\n")
        motd = import_settings({"working_dir": tmpdir})["settings"]["motd"]
        assert configure({"working_dir": tmpdir, "settings": {"motd": motd}})["success"] is True
        with open(path, encoding="utf-8") as f:
            assert "motd=a\\nb\n" in f.read()


# 공식 설치기로 까는 서버 종류 (Quilt·Forge·NeoForge·BuildTools)

def _installer_fixture(tmp_path, server_type, source, run, jre=None, bundled=None):
    """설치기 jar를 받고 Java를 갖춘 뒤 run(cmd, cwd, env)으로 설치기를 돌리는 install_server를 부른다"""
    import hashlib
    import io
    from minecraft import lifecycle
    from minecraft.lifecycle import ServerInstaller

    body = _jar_bytes({"META-INF/MANIFEST.MF": "Main-Class: installer.Main\n"})

    class Resp(io.BytesIO):
        headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    source = {"url": "https://example.invalid/installer.jar", "sha256": hashlib.sha256(body).hexdigest(),
              "installer": True, **source}
    details = {"has_server": True, "download_url": "https://example.invalid/server.jar", "sha1": None,
               "java_major_version": 21}
    calls = []

    def fake_run(cmd, cwd, env):
        calls.append({"cmd": cmd, "cwd": cwd, "env": env, "installer": open(cmd[cmd.index("-jar") + 1], "rb").read()})
        return run(cmd, cwd, env)

    def fake_jre(major, folder, image_type="jre", max_major=None):
        if jre:
            return jre(major, folder, image_type, max_major)
        assert os.path.isdir(folder), "download_jre는 있는 폴더에 받는다"
        exe = os.path.join(folder, "java", "bin", image_type)
        os.makedirs(os.path.dirname(exe), exist_ok=True)
        open(exe, "w").write(f"new {image_type}")
        return {"success": True, "java_path": exe, "version": "21"}

    with mock.patch.object(ServerInstaller, "get_version_details", return_value=details), \
            mock.patch.object(lifecycle.server_types, "resolve_download", return_value=source), \
            mock.patch("urllib.request.urlopen", return_value=Resp(body)), \
            mock.patch.object(lifecycle.JavaDownloader, "download_jre", side_effect=fake_jre) as jres, \
            mock.patch.object(lifecycle.JavaDownloader, "bundled_within", return_value=bundled), \
            mock.patch.object(ServerInstaller, "_run_installer_process", side_effect=fake_run):
        result = ServerInstaller.install_server("1.21.1", str(tmp_path), server_type=server_type)
    return result, calls, jres, body


def _jar_bytes(files):
    import io
    import zipfile
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, content in files.items():
            z.writestr(name, content)
    return buf.getvalue()


def _no_build_dirs(path):
    return [p.name for p in path.iterdir() if p.name.startswith(".saba-install")] == []


def _quilt_run(cmd, cwd, env):
    target = next(a for a in cmd if a.startswith("--install-dir=")).split("=", 1)[1]
    assert cwd == target
    open(os.path.join(cwd, "installer.jar.log"), "w").write("installer log")
    open(os.path.join(target, "quilt-server-launch.jar"), "wb").write(_jar_bytes({
        "META-INF/MANIFEST.MF": "Main-Class: org.quiltmc.loader.impl.launch.server.QuiltServerLauncher\n"}))
    open(os.path.join(target, "server.jar"), "wb").write(b"vanilla 1.21.1")
    os.makedirs(os.path.join(target, "libraries", "org", "quiltmc"))
    open(os.path.join(target, "libraries", "org", "quiltmc", "quilt-loader.jar"), "wb").write(b"loader")
    return 0, []


def test_quilt_is_installed_by_its_official_installer_with_portable_java(tmp_path):
    (tmp_path / "world").mkdir()
    (tmp_path / "world" / "level.dat").write_bytes(b"save")
    result, calls, jre, body = _installer_fixture(tmp_path, "quilt", {"build": "0.30.1"}, _quilt_run)
    assert result["success"], result
    assert result["executable_path"] == str(tmp_path / "quilt-server-launch.jar")
    assert (result["server_type"], result["build"]) == ("quilt", "0.30.1")
    # 설치기는 PC의 Java가 아니라 고정 판 포터블 Java로 돈다. 서버 폴더에 더 새 Java가 있으면 고정 판으로 바꾼다
    # 새 Java는 설치기 폴더에 받고, 설치가 끝난 뒤에 서버 폴더의 java/로 들인다
    build = os.path.dirname(calls[0]["cwd"])
    assert jre.call_args.args == (21, os.path.join(build, "runtime")) and jre.call_args.kwargs == {"max_major": 21}
    assert result["java_path"] == str(tmp_path / "java" / "bin" / "jre")
    assert (tmp_path / "java" / "bin" / "jre").read_text() == "new jre"
    cmd = calls[0]["cmd"]
    assert cmd[cmd.index("-jar") + 2:-1] == ["install", "server", "1.21.1", "0.30.1", "--download-server"]
    assert calls[0]["installer"] == body, "체크섬을 확인한 설치기를 돌린다"
    # 준비 폴더에 만든 서버를 확인한 뒤 서버 폴더로 옮긴다. 월드는 그대로다
    assert os.path.dirname(os.path.dirname(calls[0]["cwd"])) == str(tmp_path)
    assert (tmp_path / "server.jar").read_bytes() == b"vanilla 1.21.1"
    assert (tmp_path / "libraries" / "org" / "quiltmc" / "quilt-loader.jar").read_bytes() == b"loader"
    assert (tmp_path / "world" / "level.dat").read_bytes() == b"save"
    assert not (tmp_path / "installer.jar.log").exists(), "설치기 로그는 서버 폴더로 옮기지 않는다"
    assert _no_build_dirs(tmp_path), "설치기 폴더는 지운다"
    assert (tmp_path / "eula.txt").read_text(encoding="utf-8").strip().endswith("eula=true")


def test_buildtools_builds_spigot_with_a_jdk_inside_the_server_folder(tmp_path):
    (tmp_path / "server.jar").write_bytes(b"old spigot")
    (tmp_path / "paper-1.21.1.jar").write_bytes(_jar_bytes({
        "META-INF/MANIFEST.MF": "Main-Class: io.papermc.paperclip.Main\n",
        "META-INF/versions.list": "abc\t1.21.1\t1.21.1/paper-1.21.1.jar\n"}))
    built = _jar_bytes({"META-INF/MANIFEST.MF": "Main-Class: org.bukkit.craftbukkit.bootstrap.Main\n",
                        "META-INF/versions.list": "d955 *spigot-1.21.1-R0.1-SNAPSHOT.jar\n"})

    def run(cmd, cwd, env):
        out = cmd[cmd.index("--output-dir") + 1]
        assert os.path.dirname(out) == cwd
        open(os.path.join(cwd, "BuildData.txt"), "w").write("work")
        open(os.path.join(out, cmd[cmd.index("--final-name") + 1]), "wb").write(built)
        return 0, []

    result, calls, jre, _ = _installer_fixture(tmp_path, "spigot", {"build": "4344", "java_min": 21, "java_max": 23,
                                                                     "jdk": True}, run)
    assert result["success"], result
    # 서버 폴더에 남은 다른 종류의 jar(paper)는 판정에 끼지 않는다
    assert (tmp_path / "server.jar").read_bytes() == built
    assert result["executable_path"] == str(tmp_path / "server.jar")
    # BuildTools는 컴파일하므로 설치기 폴더에 받은 JDK로 돈다. 서버는 서버 폴더의 JRE로 뜬다
    build = calls[0]["cwd"]
    assert calls[0]["cmd"][0] == os.path.join(build, "java", "bin", "jdk")
    assert result["java_path"] == os.path.join(str(tmp_path), "java", "bin", "jre")
    # 메이븐 저장소·임시 파일도 설치기 폴더 안에 둔다 (사용자 홈의 ~/.m2를 채우지 않는다)
    assert calls[0]["env"]["MAVEN_OPTS"] == f"-Dmaven.repo.local={os.path.join(build, 'm2')}"
    assert f"-Djava.io.tmpdir={os.path.join(build, 'tmp')}" in calls[0]["cmd"]
    assert not (tmp_path / "BuildData.txt").exists() and _no_build_dirs(tmp_path)


def test_a_failed_installer_reports_why_and_keeps_the_old_server(tmp_path):
    (tmp_path / "server.jar").write_bytes(b"old server")
    tail = ["[INFO] BUILD FAILURE", "[ERROR] No compiler is provided in this environment.", "[INFO] done"]

    def half_done(cmd, cwd, env):
        target = next((a.split("=", 1)[1] for a in cmd if a.startswith("--install-dir=")), None)
        open(os.path.join(target, "server.jar"), "wb").write(b"half")
        return 1, tail

    result, _, _, _ = _installer_fixture(tmp_path, "quilt", {"build": "0.30.1"}, half_done)
    assert result["success"] is False and "quilt" in result["message"]
    assert "No compiler is provided" in result["message"]
    assert (tmp_path / "server.jar").read_bytes() == b"old server", "실패한 설치는 서버 폴더를 건드리지 않는다"
    assert _no_build_dirs(tmp_path)

    # 설치기가 성공이라 해도 고른 종류의 서버가 생기지 않았으면 실패다
    result, _, _, _ = _installer_fixture(tmp_path, "quilt", {"build": "0.30.1"}, lambda *a: (0, []))
    assert result["success"] is False and "quilt" in result["message"]
    assert (tmp_path / "server.jar").read_bytes() == b"old server"
    assert _no_build_dirs(tmp_path)


def test_a_failed_install_keeps_the_servers_java(tmp_path):
    """설치가 실패하면 서버 폴더의 java/는 그대로다 (새 Java는 설치가 끝난 뒤에만 들인다)"""
    (tmp_path / "java" / "bin").mkdir(parents=True)
    (tmp_path / "java" / "bin" / "java").write_text("old java 17")
    result, _, jre, _ = _installer_fixture(tmp_path, "quilt", {"build": "0.30.1"}, lambda *a: (1, ["ERROR boom"]))
    assert result["success"] is False and jre.called
    assert (tmp_path / "java" / "bin" / "java").read_text() == "old java 17"
    assert sorted(p.name for p in (tmp_path / "java" / "bin").iterdir()) == ["java"]


def test_a_usable_server_java_is_used_without_downloading(tmp_path):
    have = {"success": True, "java_path": str(tmp_path / "java" / "bin" / "java"), "version": "21"}
    result, calls, jre, _ = _installer_fixture(tmp_path, "quilt", {"build": "0.30.1"}, _quilt_run, bundled=have)
    assert result["success"], result
    assert not jre.called and calls[0]["cmd"][0] == have["java_path"] == result["java_path"]


def test_installing_a_lower_forge_build_makes_it_the_launch_target(tmp_path):
    """더 높은 빌드가 깔린 폴더에 낮은 빌드를 깔아도 다음 실행은 방금 깐 빌드다"""
    from minecraft import server_types
    newer = tmp_path / "libraries" / "net" / "neoforged" / "neoforge" / "21.1.210"
    newer.mkdir(parents=True)
    for name in ("unix_args.txt", "win_args.txt"):
        (newer / name).write_text("newer")
    (newer / "neoforge-21.1.210-universal.jar").write_bytes(b"lib")

    def run(cmd, cwd, env):
        here = os.path.join(cmd[cmd.index("--installServer") + 1], "libraries", "net", "neoforged", "neoforge",
                            "21.1.209")
        os.makedirs(here)
        for name in ("unix_args.txt", "win_args.txt"):
            open(os.path.join(here, name), "w").write("installed")
        return 0, []

    result, _, _, _ = _installer_fixture(tmp_path, "neoforge", {"build": "21.1.209"}, run)
    assert result["success"], result
    args, _ = server_types.launch_target({"server_type": "neoforge"}, None, str(tmp_path))
    assert "21.1.209" in args[0]


def test_an_installer_needs_its_portable_java(tmp_path):
    from minecraft import lifecycle
    with mock.patch.object(lifecycle.JavaDownloader, "download_jre", return_value={"success": False, "message": "offline"}), \
            mock.patch.object(lifecycle.ServerInstaller, "_run_installer_process") as run, \
            mock.patch.object(lifecycle.ServerInstaller, "get_version_details",
                              return_value={"has_server": True, "download_url": "x", "sha1": None, "java_major_version": 21}), \
            mock.patch.object(lifecycle.server_types, "resolve_download",
                              return_value={"url": "https://example.invalid/i.jar", "installer": True, "build": "1",
                                            "sha256": "ab" * 32}), \
            mock.patch.object(sys.modules["installer"], "download", return_value={"sha1": "x"}):
        result = lifecycle.ServerInstaller.install_server("1.21.1", str(tmp_path), server_type="forge")
    assert result["success"] is False and "offline" in result["message"]
    run.assert_not_called()
    assert _no_build_dirs(tmp_path)


def test_an_installer_folder_in_use_is_not_removed_but_a_stale_one_is(tmp_path):
    import time
    from minecraft.lifecycle import ServerInstaller
    fresh = tmp_path / ".saba-install-fresh"
    stale = tmp_path / ".saba-install-stale"
    for d in (fresh, stale):
        (d / "Spigot" / ".git").mkdir(parents=True)
        pack = d / "Spigot" / ".git" / "pack.idx"
        pack.write_bytes(b"x")
        os.chmod(pack, 0o444)  # git 팩 파일은 읽기 전용이다
    old = time.time() - 2 * 3600
    os.utime(stale, (old, old))
    build = ServerInstaller._make_build_dir(str(tmp_path))
    assert fresh.exists() and not stale.exists() and os.path.isdir(build)


def test_bundled_java_newer_than_an_installer_allows_is_replaced(tmp_path):
    """서버 폴더의 java/가 고정 판보다 새것이면 그대로 쓰지 않는다 (옛 Forge·BuildTools는 너무 새 Java를 거절한다)"""
    from minecraft.lifecycle import JavaDownloader
    with mock.patch.object(JavaDownloader, "_find_bundled_java", return_value="/srv/java/bin/java"), \
            mock.patch.object(lifecycle_module().JavaDetector, "get_java_info",
                              return_value={"major_version": 21, "version": "21"}), \
            mock.patch.object(JavaDownloader, "_release_package", side_effect=RuntimeError("download")) as fetch:
        assert JavaDownloader.download_jre(8, str(tmp_path))["already_exists"]
        result = JavaDownloader.download_jre(8, str(tmp_path), max_major=8)
    assert result["success"] is False and fetch.called


def lifecycle_module():
    from minecraft import lifecycle
    return lifecycle


# 디스코드 → 게임 채팅 (`[extensions.saba-core] chat_send`)

def test_send_chat_tells_everyone_with_tellraw_json():
    """보낸 사람과 본문만. 본문은 JSON 글자로 넣어 명령이 되지 않고, 클라이언트가 JSON 글자 안에서도 읽는 § 서식은 뺀다"""
    import daemon_rcon
    from minecraft import lifecycle
    with mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value={"success": True}) as send:
        result = lifecycle.FUNCTIONS["send_chat"]({"instance_id": "i1", "chat_name": "김§l치", "chat_text": 'hi "x" §cred'})
    assert result == {"success": True}
    line = send.call_args.args[1]
    assert line.startswith("tellraw @a ")
    assert json.loads(line[len("tellraw @a "):]) == ["", {"text": "<김치> ", "color": "aqua"}, {"text": 'hi "x" red'}]
    assert send.call_args.args[0] == "i1" and "\n" not in line

    with mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value={"success": False, "message": "not running"}):
        assert lifecycle.send_chat({"instance_id": "i1", "chat_name": "a", "chat_text": "b"})["success"] is False


# 실행 프로필 (힙 크기로 정한다: 소규모 ≤6G, 표준 <16G, 대규모 ≥16G)

_GIB = 1024 ** 3


def _profile_args(tmp_path, monkeypatch, ram, java_major, **extra):
    """포터블 Java(java_major)를 둔 서버의 실행 인자"""
    from minecraft.lifecycle import get_launch_command
    jar = _make_fake_jar(str(tmp_path))
    if java_major:
        _portable_java(str(tmp_path / "java"), java_major)
    monkeypatch.setattr("minecraft.lifecycle._required_java_for", lambda *a, **k: 8)
    config = {"server_executable": jar, "working_dir": str(tmp_path), **extra}
    if ram is not None:
        config["ram"] = ram
    result = get_launch_command(config)
    assert result["success"] is True, result
    return result["args"]


def test_small_profile_returns_idle_memory_and_skips_pretouch(tmp_path, monkeypatch):
    """6G 이하: G1 옵션 + 주기 GC, 처음부터 힙을 다 잡지 않는다(Xms 작게, AlwaysPreTouch 없음). Java 25면 COH"""
    args = _profile_args(tmp_path, monkeypatch, "4G", 25)
    assert "-Xmx4G" in args and "-Xms1G" in args and "-Xms4G" not in args
    assert "-XX:+UseG1GC" in args and any(a.startswith("-XX:G1PeriodicGCInterval=") for a in args)
    assert "-XX:+AlwaysPreTouch" not in args
    assert "-XX:+UseCompactObjectHeaders" in args


def test_small_profile_skips_periodic_gc_before_java_12(tmp_path, monkeypatch):
    """G1PeriodicGCInterval은 JDK 12부터 있다 (JEP 346). 그 전 Java·버전을 모르는 Java는 모르는 옵션이라 JVM이 뜨지 않는다"""
    from minecraft.lifecycle import _java_tuning
    for major in (8, 11):
        server = tmp_path / str(major)
        server.mkdir()
        args = _profile_args(server, monkeypatch, "4G", major)
        assert not any(a.startswith("-XX:G1PeriodicGCInterval") for a in args), major
        assert "-XX:+UseG1GC" in args and "-Xms1G" in args
    assert not any(a.startswith("-XX:G1PeriodicGCInterval") for a in _java_tuning({}, "4G", 0, []))


def test_standard_profile_is_aikar_g1_without_coh_below_java_25(tmp_path, monkeypatch):
    args = _profile_args(tmp_path, monkeypatch, "8G", 21)
    assert "-Xmx8G" in args and "-Xms8G" in args
    assert "-XX:+UseG1GC" in args and "-XX:+AlwaysPreTouch" in args and "-XX:MaxGCPauseMillis=200" in args
    assert not any(a.startswith("-XX:G1PeriodicGCInterval") for a in args)
    assert "-XX:+UseCompactObjectHeaders" not in args


def test_large_profile_is_g1_with_aikar_values_for_big_heaps(tmp_path, monkeypatch):
    """16G 이상: G1. Aikar 문서의 12GB 초과용 값을 쓴다 (PC 실측에서 같은 힙의 ZGC보다 틱이 빨랐다)"""
    args = _profile_args(tmp_path, monkeypatch, "16G", 25)
    assert "-XX:+UseG1GC" in args and "-XX:+UseZGC" not in args
    for flag in ("-XX:G1NewSizePercent=40", "-XX:G1MaxNewSizePercent=50", "-XX:G1HeapRegionSize=16M",
                 "-XX:G1ReservePercent=15", "-XX:InitiatingHeapOccupancyPercent=20"):
        assert flag in args
    assert "-XX:G1NewSizePercent=30" not in args and "-XX:G1HeapRegionSize=8M" not in args
    assert "-Xms16G" in args and "-XX:+AlwaysPreTouch" in args and "-XX:+UseCompactObjectHeaders" in args


@pytest.mark.parametrize("ram", ["8G", "16G"])
def test_zgc_is_used_only_when_chosen(tmp_path, monkeypatch, ram):
    """설정 java_gc = zgc면 힙 크기와 상관없이 세대별 ZGC (21·22는 -XX:+ZGenerational을 켜야 한다)"""
    args = _profile_args(tmp_path, monkeypatch, ram, 21, java_gc="zgc")
    assert "-XX:+UseZGC" in args and "-XX:+ZGenerational" in args and "-XX:+UseG1GC" not in args
    assert not any(a.startswith("-XX:G1") for a in args)
    assert f"-Xms{ram}" in args


def test_zgc_on_a_small_heap_still_returns_idle_memory(tmp_path, monkeypatch):
    """6G 이하에서 ZGC를 골라도 소규모의 목적(쉴 때 메모리 반환)을 지킨다: 시작 힙 작게, AlwaysPreTouch 없음.
    ZGC는 쓰지 않는 메모리를 기본으로 돌려준다(ZUncommit)"""
    args = _profile_args(tmp_path, monkeypatch, "4G", 21, java_gc="zgc")
    assert "-XX:+UseZGC" in args and "-Xms1G" in args and "-Xms4G" not in args
    assert "-XX:+AlwaysPreTouch" not in args


def test_zgc_on_java_25_is_generational_by_default(tmp_path, monkeypatch):
    args = _profile_args(tmp_path, monkeypatch, "16G", 25, java_gc="zgc")
    assert "-XX:+UseZGC" in args and "-XX:+ZGenerational" not in args and "-XX:+UseCompactObjectHeaders" in args


def test_zgc_falls_back_to_g1_on_old_java(tmp_path, monkeypatch):
    args = _profile_args(tmp_path, monkeypatch, "16G", 17, java_gc="zgc")
    assert "-XX:+UseZGC" not in args and "-XX:+UseG1GC" in args


def test_profile_boundaries_follow_the_heap_size(tmp_path, monkeypatch):
    from minecraft.lifecycle import _java_profile
    assert [_java_profile(v) for v in ("6G", "6144M", "6145M", "15G", "16383M", "16G", "64G")] == \
        ["small", "small", "standard", "standard", "standard", "large", "large"]


def test_java_tuning_off_keeps_plain_heap_flags(tmp_path, monkeypatch):
    args = _profile_args(tmp_path, monkeypatch, "4G", 25, java_tuning=False)
    assert "-Xmx4G" in args and "-Xms4G" in args
    assert not any(a.startswith("-XX:") for a in args)


def test_a_gc_chosen_by_the_user_wins_over_the_profile(tmp_path, monkeypatch):
    """사용자가 추가 인자로 GC를 고르면 프로필의 GC 옵션을 넣지 않는다 (JVM은 GC 두 개를 받지 않는다). COH는 그대로"""
    args = _profile_args(tmp_path, monkeypatch, "8G", 25, extra_args=["-XX:+UseShenandoahGC"])
    assert "-XX:+UseShenandoahGC" in args and "-XX:+UseG1GC" not in args and "-XX:+AlwaysPreTouch" not in args
    assert "-XX:+UseCompactObjectHeaders" in args


def test_empty_memory_is_sized_to_the_pc(tmp_path, monkeypatch):
    """비운 ram은 자동: 8G, PC가 9.5GB 미만이면 4G, 5.5GB 미만이면 PC − 1.5GB(2G 아래로는 내리지 않는다).
    데몬이 PC 메모리를 주지 않으면 8G"""
    for host, want in [(32 * _GIB, "-Xmx8G"), (int(9.5 * _GIB), "-Xmx8G"), (8 * _GIB, "-Xmx4G"),
                       (int(5.5 * _GIB), "-Xmx4G"), (4 * _GIB, "-Xmx2560M"), (2 * _GIB, "-Xmx2G")]:
        monkeypatch.setenv("SABA_HOST_MEMORY", str(host))
        assert want in _profile_args(tmp_path, monkeypatch, "", 21), host
    monkeypatch.delenv("SABA_HOST_MEMORY")
    assert "-Xmx8G" in _profile_args(tmp_path, monkeypatch, None, 21)
    monkeypatch.setenv("SABA_HOST_MEMORY", "nonsense")
    assert "-Xmx8G" in _profile_args(tmp_path, monkeypatch, "", 21)


def test_runtime_is_the_pinned_java_closest_to_25_within_the_allowed_range():
    """허용 범위(필요한 최소 ~ 서버가 받는 최대) 안에서 25에 가장 가까운 고정 판. 최대를 모르면 최소를 넘는 가장 낮은 고정 판"""
    from minecraft.lifecycle import JavaDownloader
    assert JavaDownloader.preferred_major(17, 25) == 25
    assert JavaDownloader.preferred_major(17, 22) == 21
    assert JavaDownloader.preferred_major(8, 30) == 25
    assert JavaDownloader.preferred_major(16, None) == 17
    assert JavaDownloader.preferred_major(25, None) == 25
    assert JavaDownloader.preferred_major(26, None) is None


def test_buildtools_gets_the_java_closest_to_25_it_accepts(tmp_path):
    """BuildTools가 받는 Java 범위(javaVersions)를 알면 그 안에서 25에 가장 가까운 고정 판을 받는다"""
    def run(cmd, cwd, env):
        out = cmd[cmd.index("--output-dir") + 1]
        open(os.path.join(out, cmd[cmd.index("--final-name") + 1]), "wb").write(
            _jar_bytes({"META-INF/MANIFEST.MF": "Main-Class: org.bukkit.craftbukkit.bootstrap.Main\n",
                        "META-INF/versions.list": "d955 *spigot-1.21.1-R0.1-SNAPSHOT.jar\n"}))
        return 0, []

    for java_max, want in [(23, 21), (25, 25), (27, 25)]:
        folder = tmp_path / str(java_max)
        folder.mkdir()
        result, _, jre, _ = _installer_fixture(folder, "spigot", {"build": "1", "java_min": 21, "java_max": java_max,
                                                                   "jdk": True}, run)
        assert result["success"], result
        assert {c.args[0] for c in jre.call_args_list} == {want}, (java_max, jre.call_args_list)


def test_reset_and_the_first_write_use_the_defaults_the_settings_screen_shows(tmp_path):
    """설정 기본값은 module.toml 한 곳에 둔다 (감사 A-01). 설정 초기화와 파일이 없을 때의 첫 쓰기가 화면이 보여 주는
    기본값(difficulty normal, pause-when-empty-seconds 60)을 쓰고, 원격 접속 값은 [remote_access]대로 RCON을 꺼 둔다"""
    from daemon_rcon import setting_defaults_to_file
    from minecraft import lifecycle
    shown = setting_defaults_to_file(MODULE_DIR)
    assert (shown["difficulty"], shown["pause-when-empty-seconds"]) == ("normal", "60")
    (tmp_path / "server.properties").write_text("difficulty=hard\n", encoding="utf-8")
    assert lifecycle.reset_properties({"working_dir": str(tmp_path)})["success"]
    assert lifecycle.ServerPropertiesManager(str(tmp_path)).read() == {**shown, "enable-rcon": "false"}
    fresh = tmp_path / "fresh"
    fresh.mkdir()
    assert lifecycle.ServerPropertiesManager(str(fresh)).update({"motd": "hi"})
    assert lifecycle.ServerPropertiesManager(str(fresh)).read() == {**shown, "enable-rcon": "false", "motd": "hi"}
    props = lifecycle.read_properties({"working_dir": str(tmp_path / "none")})["properties"]
    assert (props["difficulty"], props["pause_when_empty_seconds"]) == ("normal", 60)


def test_reset_properties_keeps_this_servers_port(tmp_path):
    """설정 초기화 뒤에도 이 서버의 포트(config port)는 그대로다. 기본값 25565로 쓰면 데몬이 파일을 다시 읽어
    인스턴스 포트까지 25565로 맞추고, 포트를 옮겨 둔 둘째 서버가 첫 서버와 겹친다"""
    from minecraft import lifecycle
    (tmp_path / "server.properties").write_text("server-port=25570\nmotd=mine\n", encoding="utf-8")
    assert lifecycle.reset_properties({"working_dir": str(tmp_path), "port": 25570})["success"]
    props = lifecycle.ServerPropertiesManager(str(tmp_path)).read()
    assert props["server-port"] == "25570"
    assert props["motd"] == lifecycle._default_properties()["motd"]


def test_gamerule_names_follow_the_server_version():
    """1.21.11(25w44a)부터 게임 규칙 이름이 snake_case로 바뀌었다 (26.3 `help gamerule` 실측).
    옛 이름을 새 서버에, 새 이름을 옛 서버에 보내면 서버가 거절하므로 버전에 맞는 이름으로 바꿔 보내고, 서버 답을 돌려준다.
    뜻이 뒤집힌 규칙(disableRaids → raids)은 바꾸지 않는다"""
    import daemon_rcon
    from minecraft import lifecycle
    reply = {"success": True, "data": {"response": "[02:33:25] [Server thread/INFO]: Gamerule keep_inventory is now set to: true"}}

    def run(rule, version, value="true"):
        with mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value=reply) as stdin:
            result = lifecycle.FUNCTIONS["command"]({"command": "gamerule", "args": {"rule": rule, "value": value}, "instance_id": "x", "server_version": version})
        return stdin.call_args.args[1], result

    line, result = run("keepInventory", "26.3")
    assert line == "gamerule keep_inventory true"
    assert result["success"] and result["response"] == reply["data"]["response"]
    assert reply["data"]["response"] not in result.get("message", "")
    assert run("doDaylightCycle", "1.21.11")[0] == "gamerule advance_time true"
    assert run("doInsomnia", "25w46a")[0] == "gamerule spawn_phantoms true"
    assert run("keep_inventory", "1.21.1")[0] == "gamerule keepInventory true"
    assert run("minecraft:keep_inventory", "26.3")[0] == "gamerule minecraft:keep_inventory true"
    assert run("disableRaids", "26.3")[0] == "gamerule disableRaids true"
    # 버전을 모르면 친 그대로, 값이 비면 지금 값을 묻는다
    assert run("keepInventory", None)[0] == "gamerule keepInventory true"
    assert run("keepInventory", "26.3", value="")[0] == "gamerule keep_inventory"
    assert run("minecraft:allow_entering_nether_using_portals", "1.21.9")[0] == "gamerule allowEnteringNetherUsingPortals true"
    assert run("commandBlocksEnabled", "1.21.11")[0] == "gamerule command_blocks_work true"
    assert run("spawnMonsters", "26.4.1")[0] == "gamerule spawn_monsters true"
    assert run("pvp", "1.21.9", value=False)[0] == "gamerule pvp false"
    assert run("randomTickSpeed", "26.4.1", value=0)[0] == "gamerule random_tick_speed 0"


@pytest.mark.parametrize("version,duration,expected", [
    ("1.19.3", 60, "60"), ("23w03a", 60, "60s"), ("1.19.4", 60, "60s"),
    ("1.21.9", "60s", "60s"), ("26.4.1", "60", "60s"), ("26.4.1", "1200t", "1200t"),
    ("26.4.1", "0.5d", "0.5d"), ("1.18.2", "60s", "60"), ("26.4.1", "", ""),
])
def test_weather_seconds_follow_the_game_version(version, duration, expected):
    import daemon_rcon
    from minecraft import lifecycle
    reply = {"success": True, "data": {"response": "[12:00:00 INFO]: <Alex> other\nSet the weather to rain"}}
    with mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value=reply) as send:
        result = lifecycle.command({"command": "weather", "args": {"type": "rain", "duration": duration},
                                    "instance_id": "x", "server_version": version})
    assert result["success"] and send.call_args.args[1] == ("weather rain " + expected).rstrip()
    assert result["response"] == reply["data"]["response"] and "Alex" not in result.get("message", "")


@pytest.mark.parametrize("version,duration", [
    ("1.18.2", "1.5"), ("1.18.2", "21t"), ("26.4.1", "0"), ("26.4.1", "1000001s"),
    ("26.4.1", "nan"), ("26.4.1", "1ss"), ("26.4.1", "1e4"), ("26.4.1", "-1"),
])
def test_invalid_weather_is_not_sent(version, duration):
    import daemon_rcon
    from minecraft import lifecycle
    with mock.patch.object(daemon_rcon, "daemon_stdin_command") as send:
        result = lifecycle.command({"command": "weather", "args": {"type": "rain", "duration": duration},
                                    "instance_id": "x", "server_version": version})
    assert not result["success"] and result["error_code"] == "invalid_argument"
    send.assert_not_called()


def test_versioned_properties_are_filtered_on_creation_and_import_without_changing_legacy_values(tmp_path):
    from minecraft import lifecycle
    config = {"working_dir": str(tmp_path), "server_version": "26.4.1",
              "settings": {"motd": "hello", "pvp": True, "enable_command_block": False, "spawn_animals": False}}
    path = tmp_path / "server.properties"
    assert lifecycle.configure(config)["updated_keys"] == ["motd"]
    assert not {"pvp", "enable-command-block", "spawn-animals", "spawn-npcs", "allow-nether", "spawn-monsters"}.intersection(
        lifecycle.ServerPropertiesManager(tmp_path).read())
    path.write_text("pvp=false\nspawn-animals=true\nmotd=before\n", encoding="utf-8")
    assert lifecycle.configure(config)["success"]
    assert path.read_text(encoding="utf-8") == "pvp=false\nspawn-animals=true\nmotd=hello\n"
    assert lifecycle.read_properties(config)["properties"] == {"motd": "hello"}
    assert lifecycle.read_properties({**config, "server_version": "1.21.8"})["properties"]["pvp"] is False
    assert lifecycle.configure({**config, "server_version": "1.21.1"})["success"]
    assert "pvp=true" in path.read_text(encoding="utf-8")


def test_new_connection_status_and_spam_settings_round_trip_only_on_supported_releases(tmp_path):
    from minecraft import lifecycle
    spam = {"chat_spam_threshold_seconds": 0, "command_spam_threshold_seconds": 15}
    connection = {"allowed_connection_ids": "alpha,beta", "enable_legacy_status": False,
                  "status_contact_details": "운영 문의", "key_rotation_period_seconds": 75}
    for version, expected in (("26.1", {}), ("26.2", spam), ("26.4.1", {**spam, **connection})):
        folder = tmp_path / version
        folder.mkdir()
        config = {"working_dir": str(folder), "server_version": version, "settings": {**spam, **connection}}
        assert lifecycle.configure(config)["success"]
        written = lifecycle.ServerPropertiesManager(folder).read()
        actual = {key: written.get(key.replace("_", "-")) for key in config["settings"] if key.replace("_", "-") in written}
        assert actual == {k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in expected.items()}
        read = lifecycle.read_properties(config)["properties"]
        assert {k: read[k] for k in config["settings"] if k in read} == expected


def test_install_and_reset_do_not_reintroduce_retired_settings(tmp_path):
    from minecraft import lifecycle
    result = _install_vanilla(tmp_path, version="26.4.1", settings={"port": 25321, "pvp": True},
                              initial_settings={"spawn-monsters": "false", "spawn_animals": False})
    assert result["success"]
    config = {"working_dir": str(tmp_path), "server_version": "26.4.1", "port": 25321}
    mgr = lifecycle.ServerPropertiesManager(tmp_path)
    for phase in ("install", "reset"):
        if phase == "reset":
            assert lifecycle.reset_properties(config)["success"]
        values = mgr.read()
        assert values["server-port"] == "25321"
        assert not {"spawn-monsters", "pvp", "spawn-animals"}.intersection(values), phase


def test_no_command_path_is_not_a_successful_weather_change():
    import daemon_rcon
    from minecraft import lifecycle
    reply = {"success": False, "error_code": "no_command_path"}
    with mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value=reply):
        result = lifecycle.command({"command": "weather", "args": {"type": "clear"}, "server_version": "26.4.1"})
    assert not result["success"] and result["error_code"] == "no_command_path"


def test_command_units_use_the_server_jar_when_the_installed_version_is_missing(tmp_path):
    import daemon_rcon
    from minecraft import lifecycle
    _jar_with_version(tmp_path / "server.jar", "1.19.3")
    with mock.patch.object(daemon_rcon, "daemon_stdin_command", return_value={"success": True}) as send:
        lifecycle.command({"command": "weather", "args": {"type": "clear", "duration": 60},
                           "working_dir": str(tmp_path), "server_executable": "server.jar"})
    assert send.call_args.args[1] == "weather clear 60"


def test_an_unreadable_properties_file_is_an_error_not_empty_settings(tmp_path, monkeypatch):
    """읽지 못한 server.properties를 빈 설정으로 답하지 않는다 (원인이 사용자 답에 남게)"""
    from minecraft.lifecycle import read_properties
    from pathlib import Path
    (tmp_path / "server.properties").write_text("motd=hi\n")

    def denied(*_args, **_kwargs):
        raise PermissionError(13, "Access is denied")
    monkeypatch.setattr(Path, "read_bytes", denied)

    with pytest.raises(PermissionError):
        read_properties({"working_dir": str(tmp_path)})


@pytest.mark.parametrize(("function", "config"), [
    ("list_versions", {}),
    ("get_version_details", {"version": "1.21.11"}),
    ("install_server", {"version": "1.21.11", "install_dir": "."}),
])
def test_version_lookup_without_network_answers_a_translated_error(function, config, tmp_path, monkeypatch):
    """Mojang 버전 목록을 받지 못하면 예외(데몬의 module_exception, 영어)가 아니라 locales 문구의 실패로 답한다"""
    import urllib.error
    from minecraft import lifecycle
    monkeypatch.chdir(tmp_path)
    server_types = sys.modules[lifecycle.ServerInstaller.__module__].server_types
    with mock.patch.object(server_types, "_get_json", side_effect=urllib.error.URLError("offline")):
        result = lifecycle.FUNCTIONS[function](config)
    head = lifecycle.i18n.t("errors.version_manifest_failed", error="\0").split("\0")[0]
    assert result["success"] is False
    assert result["message"].startswith(head) and "offline" in result["message"]


def test_a_console_line_the_daemon_cannot_send_is_a_translated_error(monkeypatch):
    """데몬이 콘솔 한 줄을 보내지 못하면 locales 문구로 답하고 데몬의 거절 코드는 그대로 싣는다"""
    import daemon_rcon
    from minecraft import lifecycle
    error = ConnectionError("no console")
    error.error_code = "no_command_path"
    monkeypatch.setattr(daemon_rcon, "daemon_stdin_command", mock.Mock(side_effect=error))
    result = lifecycle.FUNCTIONS["command"]({"command": "say hi", "instance_id": "x"})
    assert result == {"success": False, "error_code": "no_command_path",
                      "message": lifecycle.i18n.t("errors.command_send_failed", error="no console")}


def test_first_install_fails_when_the_chosen_settings_cannot_be_written(tmp_path):
    """첫 설치에서 고른 설정을 server.properties에 쓰지 못하면 설치는 settings_write_failed 실패다 (02-modules 계약).
    서버 파일만 깔렸다고 성공으로 답하면 사용자는 설정이 빠진 것을 모른다"""
    import io
    from minecraft import lifecycle
    from minecraft.lifecycle import ServerInstaller
    body = _jar_bytes({"META-INF/MANIFEST.MF": "Main-Class: net.minecraft.Main\n"})

    class Resp(io.BytesIO):
        headers = {"Content-Length": str(len(body))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    details = {"has_server": True, "download_url": "https://example.invalid/server.jar", "sha1": None}
    with mock.patch.object(ServerInstaller, "get_version_details", return_value=details), \
            mock.patch("urllib.request.urlopen", return_value=Resp(body)), \
            mock.patch.object(lifecycle.ServerPropertiesManager, "update", return_value=False):
        result = ServerInstaller.install_server("1.21.1", str(tmp_path), initial_settings={"motd": "hi"})
    assert result["success"] is False
    assert result["error_code"] == "settings_write_failed"


def test_start_is_refused_when_the_rcon_policy_cannot_be_saved(tmp_path):
    """실행 전 RCON 정책을 server.properties에 쓰지 못하면 시작하지 않는다(palworld의 REST 정책과 같다).
    관리형 시작인데 RCON이 켜진 채 뜨거나, 관리형 시작을 껐는데 RCON이 꺼진 채 뜨면 데몬이 명령을 보낼 길이 어긋난다"""
    from minecraft import lifecycle
    (tmp_path / "server.properties").write_text("enable-rcon=true\n", encoding="utf-8")
    (tmp_path / "server.jar").write_bytes(b"jar")
    with mock.patch.object(lifecycle.ServerPropertiesManager, "update", return_value=False):
        result = lifecycle.get_launch_command({"working_dir": str(tmp_path), "server_executable": str(tmp_path / "server.jar"),
                                               "java_path": "java"})
    assert result["success"] is False
    assert result["message"] == lifecycle.i18n.t("errors.properties_write_failed")


