"""Contract tests for Palworld lifecycle module.

핵심 목적: module.toml ↔ lifecycle.py 사이의 필드명 매핑이 틀어지면
프로덕션에서 설정이 조용히 무시되는 사고가 발생한다. 이 테스트는
"필드 이름 한 글자라도 drift하면 즉시 실패"하도록 강제한다.

검증 축:
1. module.toml 자체 파싱 & BOM 안전성
2. [credential_map] 타겟이 실제 INI 키여야 함
3. module.toml file_key 값 ⊆ 공식 DefaultPalWorldSettings.ini 키
4. settings.fields[].name (saba-chan 전용 그룹 제외)마다 file_key가 있다
5. lifecycle.py 공개 API가 잘못된 config에 대해 우아하게 실패하는지
"""
import json
import os
import subprocess
import sys
import tomllib
from unittest import mock

import pytest

MODULE_DIR = os.path.dirname(os.path.abspath(__file__))
MODULE_TOML = os.path.join(MODULE_DIR, "module.toml")

# 1. module.toml 자체 무결성

def _load_module_toml():
    """TOML을 UTF-8-BOM 허용하여 로드 (데몬 측 로더와 동일 정책)."""
    with open(MODULE_TOML, "rb") as f:
        raw = f.read()
    # BOM 수동 제거 (TOML은 BOM을 허용하지 않는 파서가 많음)
    if raw.startswith(b"\xef\xbb\xbf"):
        raw = raw[3:]
    return tomllib.loads(raw.decode("utf-8"))


def _file_keys():
    """설정 이름 → PalWorldSettings.ini 키 (module.toml file_key)"""
    from daemon_rcon import setting_file_keys
    return setting_file_keys(os.path.dirname(MODULE_TOML))


def test_module_toml_parses():
    cfg = _load_module_toml()
    assert cfg["module"]["name"] == "palworld"
    assert cfg["module"]["entry"] == "lifecycle.py"
    assert "settings" in cfg


def test_module_toml_required_sections_present():
    cfg = _load_module_toml()
    for section in ("module", "protocols", "config", "install", "settings"):
        assert section in cfg, f"missing [{section}] section"


# 2. REST 접속값 선언

def test_rest_connection_settings_are_declared_once_in_module_toml(tmp_path):
    """REST 접속값(주소·포트·비밀번호가 든 설정, 사용자 이름)은 module.toml `[protocols.rest]` 한 곳에 둔다.
    비밀번호 설정은 PalWorldSettings.ini의 AdminPassword이고, 실행할 때 쓴 값은 `rest_credentials`로 데몬에 돌아간다.
    모듈은 사용자 이름을 다시 적지 않는다 (감사 D3)"""
    from palworld import lifecycle
    cfg = _load_module_toml()
    assert cfg["protocols"]["rest"] == {"host_setting": "rest_host", "port_setting": "rest_port",
                                         "password_setting": "admin_password", "username": "admin"}
    assert "credential_map" not in cfg
    assert _file_keys()["admin_password"] == "AdminPassword" and _file_keys()["rest_port"] == "RESTAPIPort"

    exe = tmp_path / "PalServer.exe"
    exe.write_text("", encoding="utf-8")
    ini = lifecycle._get_settings_ini_path({"working_dir": str(tmp_path)})
    os.makedirs(os.path.dirname(ini))
    lifecycle._write_option_settings(ini, {"ServerName": "s", "AdminPassword": ""})
    launch = lifecycle.get_launch_command({"server_executable": str(exe), "working_dir": str(tmp_path),
                                           "admin_password": "from-setting", "rest_port": 8300})
    assert launch["rest_credentials"] == {"rest_password": "from-setting"} and "AdminPassword" not in launch
    props = lifecycle._parse_option_settings(ini)
    assert (props["AdminPassword"], props["RESTAPIPort"]) == ("from-setting", "8300")
    assert lifecycle.get_credentials({"working_dir": str(tmp_path)}) == {"success": True, "rest_password": "from-setting"}


def test_launch_takes_the_port_from_the_instance_only(tmp_path):
    """게임 포트는 데몬이 준 인스턴스 포트로만 넘긴다. 없으면 `--port`를 붙이지 않아 게임이 PalWorldSettings.ini
    PublicPort를 쓴다 (기본값 8211을 코드에 따로 두지 않는다)"""
    from palworld import lifecycle
    exe = tmp_path / "PalServer.exe"
    exe.write_text("", encoding="utf-8")
    base = {"server_executable": str(exe), "working_dir": str(tmp_path), "preview": True}
    assert lifecycle.get_launch_command({**base, "port": 8300})["args"] == ["--port=8300"]
    assert lifecycle.get_launch_command(base)["args"] == []


def test_remote_access_values_are_declared_once_and_applied_at_every_step(tmp_path):
    """사바쨩이 정하는 원격 접속 값(REST 켜기, RCON 끄기)은 module.toml `[remote_access]` 한 곳에 있고,
    설정 저장·첫 설치·실행 전이 모두 그 값을 쓴다 (감사 A-02)"""
    import extensions.steamcmd
    from palworld import lifecycle
    forced = _load_module_toml()["remote_access"]["forced"]
    assert forced == {"RESTAPIEnabled": "True", "RCONEnabled": "False"}
    ini = lifecycle._get_settings_ini_path({"working_dir": str(tmp_path)})

    def written():
        props = lifecycle._parse_option_settings(ini)
        return {key: props[key] for key in forced}

    with mock.patch.object(extensions.steamcmd, "install_for_module", return_value={"success": True}):
        assert lifecycle.install_server({"install_dir": str(tmp_path), "settings": {"server_name": "x"}})["success"] is True
    assert written() == forced
    hand_edited = {**lifecycle._parse_option_settings(ini), "RESTAPIEnabled": "False", "RCONEnabled": "True"}
    lifecycle._write_option_settings(ini, hand_edited)
    assert lifecycle.configure({"working_dir": str(tmp_path), "settings": {"server_name": "y"}})["success"] is True
    assert written() == forced
    lifecycle._write_option_settings(ini, hand_edited)
    assert lifecycle._enforce_rest_policy(str(tmp_path), {})["changed"] is True
    assert written() == forced


# 3. KEY_MAP ↔ DEFAULT 일관성

def test_key_map_values_subset_of_defaults():
    """_PALWORLD_KEY_MAP의 모든 INI 키는 공식 기본 파일에 있어야 한다.
    이 대응이 깨지면 '설정을 저장했는데 서버에는 반영 안됨' 버그가 된다."""
    defaults = _load_default_ini_props()
    _PALWORLD_KEY_MAP = _file_keys()

    missing = [
        (friendly, ini_key)
        for friendly, ini_key in _PALWORLD_KEY_MAP.items()
        if ini_key not in defaults
    ]
    assert not missing, (
        f"{len(missing)}개 INI 키가 DefaultPalWorldSettings.ini에 없음 "
        f"(오타 혹은 누락): {missing[:5]}..."
    )


def test_key_map_no_duplicate_targets():
    """두 개 이상의 friendly name이 같은 INI 키에 매핑되면
    configure() 호출 시 덮어쓰기 순서에 따라 값이 소실된다."""
    _PALWORLD_KEY_MAP = _file_keys()

    reverse = {}
    for friendly, ini_key in _PALWORLD_KEY_MAP.items():
        reverse.setdefault(ini_key, []).append(friendly)
    dupes = {k: v for k, v in reverse.items() if len(v) > 1}
    assert not dupes, f"중복 매핑된 INI 키: {dupes}"


# 4. settings.fields ↔ KEY_MAP 계약

def _ini_bound_field_names(cfg):
    """module.toml에서 INI에 기록되어야 하는 필드만 추출.
    group="saba-chan"은 데몬 내부 전용(예: rest_host, rest_port)이므로 제외."""
    result = []
    for f in cfg.get("settings", {}).get("fields", []):
        if f.get("group") == "saba-chan":
            continue
        result.append(f["name"])
    return result


def test_ini_bound_fields_are_mapped():
    """INI에 써야 하는 모든 UI 필드가 _PALWORLD_KEY_MAP에 등록되어 있어야 한다.
    누락되면 사용자가 GUI에서 값을 바꿔도 서버에 반영되지 않는다."""
    _PALWORLD_KEY_MAP = _file_keys()

    cfg = _load_module_toml()
    unmapped = [n for n in _ini_bound_field_names(cfg) if n not in _PALWORLD_KEY_MAP]
    assert not unmapped, (
        f"{len(unmapped)}개 UI 필드가 _PALWORLD_KEY_MAP에 없음 "
        f"(GUI 설정이 서버에 반영되지 않음): {unmapped}"
    )


def test_ini_bound_field_types_sane():
    """숫자·불리언·셀렉트 필드가 `type`을 명시했는지 확인."""
    cfg = _load_module_toml()
    valid_types = {"text", "password", "number", "boolean", "select", "textarea"}
    for f in cfg.get("settings", {}).get("fields", []):
        assert f.get("type") in valid_types, f"{f.get('name')}: invalid type {f.get('type')!r}"


# 4b. 최신 업데이트(DefaultPalWorldSettings.ini) 완전성
# 목적: 게임 업데이트로 INI 옵션이 추가/제거될 때 (1) DEFAULT dict,
# (2) _PALWORLD_KEY_MAP, (3) module.toml GUI 노출 세 곳 중 하나라도
# drift하면 즉시 실패시킨다. "모든 옵션을 GUI에 노출" 요구사항의 회귀 가드.

# RCON은 개발사가 폐지 예정 선언 + REST API는 saba-chan이 항상 강제 활성화하므로
# (_enforce_rest_policy) 사용자가 GUI에서 건드릴 수 없게 의도적으로 숨긴다.
_EXPECTED_INTERNAL_ONLY_INI_KEYS = {"RCONEnabled", "RCONPort", "RESTAPIEnabled"}


def _load_default_ini_props():
    from palworld import lifecycle
    return lifecycle._parse_option_settings(os.path.join(MODULE_DIR, "DefaultPalWorldSettings.ini"))




def test_key_map_covers_all_ini_keys_except_internal():
    """_PALWORLD_KEY_MAP은 RCON/REST 강제관리 키를 제외한 모든 INI 키를 커버해야 한다.
    최신 업데이트로 추가된 옵션이 매핑 없이 방치되는 사고를 방지한다."""
    _PALWORLD_KEY_MAP = _file_keys()

    ini_keys = set(_load_default_ini_props().keys())
    mapped_keys = set(_PALWORLD_KEY_MAP.values())
    unmapped = ini_keys - mapped_keys - _EXPECTED_INTERNAL_ONLY_INI_KEYS
    assert not unmapped, f"_PALWORLD_KEY_MAP에 매핑되지 않은 INI 키: {sorted(unmapped)}"


def test_all_ini_keys_exposed_in_gui_except_internal():
    """요구사항: '기본적으로 모든 옵션을 GUI에 노출'. RCON/REST 강제관리 키를 제외한
    모든 INI 키가 module.toml의 settings.fields에 노출되어야 한다."""
    _PALWORLD_KEY_MAP = _file_keys()

    cfg = _load_module_toml()
    ui_field_names = {f["name"] for f in cfg.get("settings", {}).get("fields", [])}
    ini_keys = set(_load_default_ini_props().keys())
    reverse_map = {v: k for k, v in _PALWORLD_KEY_MAP.items()}

    missing = []
    for ini_key in ini_keys - _EXPECTED_INTERNAL_ONLY_INI_KEYS:
        friendly = reverse_map.get(ini_key)
        if friendly is None or friendly not in ui_field_names:
            missing.append(ini_key)
    assert not missing, f"GUI에 노출되지 않은 INI 옵션: {sorted(missing)}"


# 5. 공개 API 방어 동작

def test_get_launch_command_missing_executable():
    from palworld.lifecycle import get_launch_command
    result = get_launch_command({"port": 8211})
    assert result.get("success") is False


def test_get_launch_command_nonexistent_executable():
    from palworld.lifecycle import get_launch_command
    result = get_launch_command({"server_executable": "/nonexistent/PalServer.exe"})
    assert result.get("success") is False


def test_validate_empty_config_fails():
    from palworld.lifecycle import validate
    result = validate({})
    # empty config should not succeed silently
    assert result.get("success") in (False, None) or "message" in result


def test_backup_paths_skip_the_games_own_backups(tmp_path):
    """백업은 월드를 살리는 최소 구성만: 게임이 월드 폴더 안에 쌓는 자동 백업(backup/)은 넣지 않는다"""
    from palworld.lifecycle import backup_paths
    world = tmp_path / "Pal" / "Saved" / "SaveGames" / "0" / "ABCDEF0123456789"
    (world / "Players").mkdir(parents=True)
    (world / "backup" / "world").mkdir(parents=True)
    for name in ("Level.sav", "LevelMeta.sav"):
        (world / name).write_bytes(b"x")
    result = backup_paths({"working_dir": str(tmp_path)})
    assert result["success"] is True, result
    paths = set(result["paths"])
    assert str(world / "backup") not in paths
    assert not any(p.startswith(str(world / "backup")) for p in paths)
    assert {str(world / "Level.sav"), str(world / "LevelMeta.sav"), str(world / "Players")} <= paths


def test_backup_snapshots_list_the_games_world_backups_newest_first(tmp_path):
    """게임이 bIsUseBackupSaveData로 쌓는 `backup/world/<시각>/`을 스냅샷으로 알려 준다 (사바쨩이 보관·복원).
    스냅샷 안의 항목은 월드 폴더의 같은 이름 자리로 돌아간다"""
    from palworld.lifecycle import backup_snapshots
    world = tmp_path / "Pal" / "Saved" / "SaveGames" / "0" / "ABCDEF0123456789"
    for stamp in ("2026.10.24-10.00.00", "2026.10.24-10.30.00"):
        snap = world / "backup" / "world" / stamp
        (snap / "Players").mkdir(parents=True)
        (snap / "Level.sav").write_bytes(b"x")
    (world / "backup" / "local" / "2026.10.24-10.30.00").mkdir(parents=True)
    (world / "backup" / "world" / "2026.10.24-11.00.00").mkdir()
    result = backup_snapshots({"working_dir": str(tmp_path)})
    assert result["success"] is True, result
    ids = [s["id"] for s in result["snapshots"]]
    assert ids == ["0/ABCDEF0123456789/2026.10.24-10.30.00", "0/ABCDEF0123456789/2026.10.24-10.00.00"]
    newest = result["snapshots"][0]
    # 시각은 폴더 이름(게임이 적은 시각)에서: 복사·압축 해제로 바뀐 수정 시각을 쓰지 않는다
    import time
    assert newest["created"] == int(time.mktime(time.strptime("2026.10.24-10.30.00", "%Y.%m.%d-%H.%M.%S")))
    os.utime(world / "backup" / "world" / "2026.10.24-10.00.00", (2_000_000_000, 2_000_000_000))
    again = backup_snapshots({"working_dir": str(tmp_path)})["snapshots"]
    assert again[0]["id"].endswith("10.30.00") and again[0]["created"] > again[1]["created"]
    snap = world / "backup" / "world" / "2026.10.24-10.30.00"
    assert sorted((p["from"], p["to"]) for p in newest["paths"]) == sorted([
        (str(snap / "Level.sav"), str(world / "Level.sav")),
        (str(snap / "Players"), str(world / "Players")),
    ])
    # 사바쨩에서 지우면 이 스냅샷 폴더 하나만 지운다
    assert newest["folder"] == str(snap)
    assert backup_snapshots({"working_dir": str(tmp_path / "none")}) == {"success": True, "snapshots": []}


def test_backup_is_declared_as_hook():
    cfg = _load_module_toml()
    assert cfg["backup"].get("hook") is True
    assert not any("SaveGames" in p for p in cfg["backup"].get("paths", [])), "SaveGames 통째는 게임 자체 백업까지 넣는다"
    assert "Pal/Saved/Config" in cfg["backup"]["paths"]
    assert {p for p in cfg["backup"]["paths"] if p.split("/")[0] == "Mods"} == {"Mods/PalModSettings.ini"}


# 6. 인코딩 계약 (BOM 처리)

def test_module_toml_bom_roundtrip(tmp_path):
    """TOML 저장 시 BOM을 붙여도 로드가 동작해야 한다 (프로덕션 파일이 BOM으로
    오염되는 사고 방지)."""
    raw = open(MODULE_TOML, "rb").read()
    if raw.startswith(b"\xef\xbb\xbf"):
        raw = raw[3:]
    # BOM 재부착하여 저장
    p = tmp_path / "module.toml"
    p.write_bytes(b"\xef\xbb\xbf" + raw)
    # 재로드
    with open(p, "rb") as f:
        data = f.read()
    if data.startswith(b"\xef\xbb\xbf"):
        data = data[3:]
    parsed = tomllib.loads(data.decode("utf-8"))
    assert parsed["module"]["name"] == "palworld"


# 7. 명령 응답 포매팅 (디스코드 표시 문구 복원)

def _runtime_env(include_extensions):
    import daemon_rcon
    import i18n
    paths = {os.path.dirname(daemon_rcon.__file__), os.path.dirname(i18n.__file__)}
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    if include_extensions:
        paths.add(os.path.dirname(os.path.dirname(MODULE_DIR)))
    env["PYTHONPATH"] = os.pathsep.join(paths)
    return env


def _run_cli(function, config, include_extensions=False):
    proc = subprocess.run([sys.executable, "lifecycle.py", function], cwd=MODULE_DIR,
                          input=json.dumps(config), capture_output=True, text=True,
                          encoding="utf-8", timeout=30, env=_runtime_env(include_extensions))
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout.strip().splitlines()[-1])


def test_stop_works_without_ue4_extension():
    """ue4-ini 익스텐션이 없어도 stop은 동작해야 한다 (지연 import). status는 데몬이 추적 PID로 답한다 (감사 A-06)"""
    assert "status" not in _run_cli("functions", {})["functions"]
    # REST 비밀번호가 없어 저장 후 종료를 요청할 수 없다: 죽이지 않고 알린다 (MK10)
    assert _run_cli("stop", {"pid": 2 ** 22 + 12345})["error_code"] == "graceful_stop_unavailable"
    assert _run_cli("stop", {"pid": 2 ** 22 + 12345, "force": True})["success"] is True
    assert _run_cli("nope", {})["success"] is False


@pytest.mark.parametrize(("platform", "name"), [("win32", "PalServer.exe"), ("linux", "PalServer.sh")])
def test_import_and_launch_use_the_server_executable_for_this_platform(tmp_path, monkeypatch, platform, name):
    from palworld import lifecycle
    monkeypatch.setattr(lifecycle.sys, "platform", platform)
    exe = tmp_path / name
    exe.write_bytes(b"server")
    assert any(name in s.split("|") for s in _load_module_toml()["detection"]["dir_signatures"])
    result = lifecycle.import_settings({"working_dir": str(tmp_path), "migration_import": True})
    assert result["success"] and result["executable_path"] == name
    preview = lifecycle.get_launch_command({"working_dir": str(tmp_path), "server_executable": str(exe), "preview": True})
    assert preview["program"] == str(exe)


def test_validate_accepts_daemon_server_executable_key(tmp_path):
    from palworld.lifecycle import validate
    exe = tmp_path / "PalServer.exe"
    exe.write_text("x")
    codes = {i["code"] for i in validate({"server_executable": str(exe), "port": 1})["issues"]}
    assert "NO_EXECUTABLE" not in codes and "EXECUTABLE_NOT_FOUND" not in codes


def test_read_properties_answers_setting_names(tmp_path):
    """read_properties도 import_settings처럼 설정 이름으로 답한다: CLI `properties show`에 보인 키를 `properties set`에 그대로 쓴다"""
    from palworld.lifecycle import read_properties
    platform_dir = "WindowsServer" if sys.platform == "win32" else "LinuxServer"
    ini_dir = tmp_path / "Pal" / "Saved" / "Config" / platform_dir
    ini_dir.mkdir(parents=True)
    (ini_dir / "PalWorldSettings.ini").write_text(
        "[/Script/Pal.PalGameWorldSettings]\n"
        'OptionSettings=(ServerName="mine",ServerPlayerMaxNum=32,bIsPvP=True)\n', encoding="utf-8")
    props = read_properties({"working_dir": str(tmp_path)})["properties"]
    assert props["server_name"] == "mine"
    assert props["max_players"] == 32
    assert "ServerName" not in props


def test_import_settings_keeps_string_fields(tmp_path):
    from palworld.lifecycle import import_settings
    platform_dir = "WindowsServer" if sys.platform == "win32" else "LinuxServer"
    ini_dir = tmp_path / "Pal" / "Saved" / "Config" / platform_dir
    ini_dir.mkdir(parents=True)
    (ini_dir / "PalWorldSettings.ini").write_text(
        "[/Script/Pal.PalGameWorldSettings]\n"
        'OptionSettings=(ServerName="12345",ServerPlayerMaxNum=32,ExpRate=1.500000,'
        'bIsPvP=True,AdminPassword="0042")\n', encoding="utf-8")
    settings = import_settings({"working_dir": str(tmp_path)})["settings"]
    assert settings["server_name"] == "12345"
    assert settings["admin_password"] == "0042"
    assert settings["max_players"] == 32
    assert settings["exp_rate"] == 1.5
    assert settings["is_pvp"] is True


def test_deny_technology_list_is_written_as_a_quoted_list(tmp_path):
    """Palworld wants DenyTechnologyList=("PALBOX","RepairBench"), not one string"""
    from palworld import lifecycle
    written = {}
    with mock.patch.object(lifecycle, "_write_option_settings", side_effect=lambda path, props: written.update(props) or True):
        result = lifecycle.configure({"working_dir": str(tmp_path), "settings": {"deny_technology_list": "PALBOX, RepairBench"}})
    assert result["success"]
    assert written["DenyTechnologyList"] == '("PALBOX","RepairBench")'
    assert lifecycle._to_ini_list("", '"') == ""
    assert lifecycle._to_ini_list('("A")', '"') == '("A")'
    assert lifecycle._from_ini_list('("PALBOX","RepairBench")') == "PALBOX,RepairBench"


def test_rcon_stays_off_and_has_no_command_path(tmp_path):
    """RCON은 보안 정책으로 막는다: 설정으로 켤 수 없고, 손으로 켠 INI도 저장 때 꺼지며, 명령은 REST로만 간다"""
    from palworld import lifecycle
    # 설정으로 RCON을 켜거나 REST를 끌 수 없다
    assert not {"RCONEnabled", "RESTAPIEnabled"} & set(_file_keys().values())
    assert not hasattr(lifecycle, "execute_command_via_rcon")
    written = {}
    with mock.patch.object(lifecycle, "_parse_option_settings", return_value={"RCONEnabled": "True"}), \
         mock.patch.object(lifecycle, "_write_option_settings", side_effect=lambda path, props: written.update(props) or True):
        lifecycle.configure({"working_dir": str(tmp_path), "settings": {"rcon_enabled": True, "server_name": "x"}})
    assert written["RCONEnabled"] == "False"
    with mock.patch.object(lifecycle, "execute_command_via_rest", return_value={"success": True}) as rest:
        lifecycle.command({"command": "kick", "instance_id": "i1", "protocol_mode": "rcon"})
    rest.assert_called_once()
    assert "rcon_password" not in lifecycle.get_credentials({"working_dir": str(tmp_path)})


def test_player_count_reads_rest_metrics():
    from palworld import lifecycle
    client = mock.Mock()
    client.metrics.return_value = {"currentplayernum": 2, "maxplayernum": 32, "serverfps": 60}
    with mock.patch.object(lifecycle, "_rest_client", return_value=client):
        assert lifecycle.player_count({"players_detail": True})["online"] == 2
    client.metrics.side_effect = RuntimeError("HTTP 401")
    with mock.patch.object(lifecycle, "_rest_client", return_value=client):
        assert lifecycle.player_count({"players_detail": True})["success"] is False
    with mock.patch.object(lifecycle, "_rest_client", return_value=None):
        assert lifecycle.player_count({"players_detail": True})["success"] is False


def test_the_minute_refresh_sends_no_rest_request():
    """1분 갱신(players_detail 없음)은 REST를 부르지 않는다: 부를 때마다 서버 로그에
    `REST accessed endpoint /v1/api/metrics OK`가 남는다(사용자 실측). 수는 데몬이 접속·퇴장 줄로 센다"""
    from palworld import lifecycle
    with mock.patch.object(lifecycle, "_rest_client", side_effect=AssertionError("REST 호출")):
        assert lifecycle.player_count({"module_settings": {"max_players": 16}}) == {"success": True, "max": 16}
        assert lifecycle.player_count({}) == {"success": True}


def test_player_count_names_the_players_from_rest():
    """플레이어 이름은 공식 REST GET /players의 name(게임 안 이름)이고, 비면 accountName이다.
    IP·ID는 내지 않는다. 이름을 못 읽어도 수는 그대로 답한다. 데몬이 목록을 물을 때(players_detail)만 읽는다
    (검수 13, docs.palworldgame.com/api/rest-api/players, 계약 06 §2)"""
    from palworld import lifecycle
    client = mock.Mock()
    client.metrics.return_value = {"currentplayernum": 2, "maxplayernum": 32}
    client.players.return_value = {"players": [
        {"name": "Pal", "accountName": "acc1", "playerId": "p1", "userId": "steam_1", "ip": "10.0.0.5"},
        {"name": "", "accountName": "acc2", "playerId": "p2", "userId": "steam_2", "ip": "10.0.0.6"},
    ]}
    with mock.patch.object(lifecycle, "_rest_client", return_value=client):
        assert lifecycle.player_count({"players_detail": True})["players"] == [{"name": "Pal"}, {"name": "acc2"}]
    client.players.side_effect = RuntimeError("HTTP 500")
    with mock.patch.object(lifecycle, "_rest_client", return_value=client):
        assert lifecycle.player_count({"players_detail": True}) == {"success": True, "online": 2, "max": 32}
    # 아무도 없으면 목록을 묻지 않는다
    client.reset_mock(side_effect=True)
    client.metrics.return_value = {"currentplayernum": 0, "maxplayernum": 32}
    with mock.patch.object(lifecycle, "_rest_client", return_value=client):
        assert lifecycle.player_count({"players_detail": True}) == {"success": True, "online": 0, "max": 32, "players": []}
    client.players.assert_not_called()


def test_reconnect_uses_one_player_snapshot_and_keeps_duplicate_names(monkeypatch):
    from palworld import lifecycle

    rows = [{"name": "Bob", "userId": "steam_1", "ip": "10.0.0.1"},
            {"name": "", "accountName": "Bob", "userId": "epic_2", "playerId": "other"}]
    rest = mock.Mock(return_value=_daemon_rest_response({"players": rows}, "GET", "/v1/api/players"))
    monkeypatch.setattr(lifecycle, "daemon_rest", rest)
    cfg = {"instance_id": "i1", "players_detail": True, "players_identity": True, "max_players": 8}
    assert lifecycle.player_count(cfg) == {
        "success": True, "max": 8, "online": 2,
        "players": [{"name": "Bob", "id": "steam_1"}, {"name": "Bob", "id": "epic_2"}],
    }
    rest.assert_called_once_with("i1", "GET", "/v1/api/players", body=None, timeout=5)
    del rows[1]["userId"]
    assert not lifecycle.player_count(cfg)["success"]


def _daemon_rest_response(response, method, endpoint, body=None):
    return {"success": True, "data": {
        "status": 200, "url": f"http://127.0.0.1:8212{endpoint}",
        "method": method, "body": body, "response": response,
        "response_text": json.dumps(response),
    }}


def test_rest_client_leaves_host_and_credentials_to_the_daemon(monkeypatch):
    from palworld import lifecycle
    rest = mock.Mock(return_value=_daemon_rest_response({"currentplayernum": 1}, "GET", "/v1/api/metrics"))
    monkeypatch.setattr(lifecycle, "daemon_rest", rest, raising=False)
    with mock.patch.object(lifecycle, "get_credentials", side_effect=AssertionError("로컬 자격증명 조회")):
        client = lifecycle._rest_client({"instance_id": "i1", "rest_host": "10.0.0.5", "rest_port": 8300})
        assert client.metrics() == {"currentplayernum": 1}
    rest.assert_called_once_with("i1", "GET", "/v1/api/metrics", body=None, timeout=5)


def test_a_sandboxed_run_reaches_its_rest_api_through_the_daemon(monkeypatch, tmp_path):
    """HOST 문맥에서는 로컬 비밀번호 없이 접속자 조회와 정지를 데몬에 맡긴다."""
    from palworld import lifecycle
    import daemon_rcon
    calls = []

    def host(op, args, timeout):
        calls.append((op, args))
        if args["path"].endswith("/players"):
            data = {"players": [{"name": "Pal", "accountName": "acc", "ip": "10.0.0.5"}]}
        else:
            data = {"currentplayernum": 2, "maxplayernum": 32}
        return _daemon_rest_response(data, args["method"], args["path"], args.get("body"))
    monkeypatch.setenv("SABA_HOST_DIR", str(tmp_path))
    monkeypatch.setattr(daemon_rcon, "_host_request", host)
    with mock.patch.object(lifecycle, "get_credentials", return_value={"rest_password": ""}):
        assert lifecycle.player_count({"players_detail": True}) == {"success": True, "online": 2, "max": 32, "players": [{"name": "Pal"}]}
        assert lifecycle.stop({"pid": 4321, "managed": True})["success"] is True
    assert [(op, args["method"], args["path"]) for op, args in calls] == [
        ("instance.rest", "GET", "/v1/api/metrics"),
        ("instance.rest", "GET", "/v1/api/players"),
        ("instance.rest", "POST", "/v1/api/save"),
        ("instance.rest", "POST", "/v1/api/shutdown"),
    ]
    assert calls[2][1]["body"] == {}


def test_reinstalling_for_an_update_keeps_the_users_settings(tmp_path, monkeypatch):
    """서버 업데이트는 install_server를 다시 부른다. 채워진 PalWorldSettings.ini를 기본값으로 덮으면
    서버 이름·비밀번호가 초기화되어 비공개 서버가 공개가 된다"""
    from palworld import lifecycle


    install = str(tmp_path / "server")
    with mock.patch("extensions.steamcmd.install_for_module", return_value={"success": True}):
        assert lifecycle.install_server({"install_dir": install})["success"]
        ini = lifecycle._get_settings_ini_path({"working_dir": install})
        props = lifecycle._parse_option_settings(ini)
        assert props["RESTAPIEnabled"] == "True", "a fresh install still gets the REST-enabled defaults"
        lifecycle.configure({"working_dir": install, "settings": {"server_name": "우리서버", "server_password": "secret"}})
        assert lifecycle.install_server({"install_dir": install})["success"]
    props = lifecycle._parse_option_settings(ini)
    assert props["ServerName"] == "우리서버"
    assert props["ServerPassword"] == "secret"


def test_a_new_server_starts_with_the_settings_chosen_when_creating_it(tmp_path, monkeypatch):
    """만들 때 고른 이름·비밀번호·인원은 첫 설치의 PalWorldSettings.ini에 들어간다 (비밀번호 없이 열리지 않게)"""
    from palworld import lifecycle


    install = str(tmp_path / "server")
    settings = {"server_name": "우리서버", "server_password": "secret", "max_players": 8, "managed_start": True}
    with mock.patch("extensions.steamcmd.install_for_module", return_value={"success": True}):
        assert lifecycle.install_server({"install_dir": install, "settings": settings})["success"]
    props = lifecycle._parse_option_settings(lifecycle._get_settings_ini_path({"working_dir": install}))
    assert props["ServerName"] == "우리서버"
    assert props["ServerPassword"] == "secret"
    assert props["ServerPlayerMaxNum"] == "8"
    assert props["RESTAPIEnabled"] == "True"
    assert props["RCONEnabled"] == "False"


def test_backup_paths_fail_when_a_save_folder_cannot_be_read(tmp_path):
    """읽지 못하는 세이브 폴더를 빈 세이브로 보고 성공하면, 설정만 든 백업이 성공으로 남는다"""
    from palworld import lifecycle
    (tmp_path / "Pal" / "Saved" / "SaveGames" / "0").mkdir(parents=True)
    with mock.patch.object(lifecycle.os, "listdir", side_effect=PermissionError("denied")):
        result = lifecycle.backup_paths({"working_dir": str(tmp_path)})
    assert result["success"] is False and result.get("message"), result
    assert lifecycle.backup_paths({"working_dir": str(tmp_path / "none")}) == {"success": True, "paths": []}


def test_command_risks_follow_user_rule():
    """위험도 기준(사용자 지정 2026-11-06): 안전 = 조회·단순 변경·영향이 작은 게임 안 변화,
    주의 = 위험할 수도 있는 게임 안 명령·PC 자원을 많이 쓰는 명령,
    위험 = 특정 유저에게 큰 영향을 주는 게임 안 명령·설정/로그 파일을 직접 바꾸는 명령.
    게임에 직접 끄라고 보내는 명령은 사바쨩 [정지]와 같은 일이라 위험으로 두고 디스코드 목록에서 뺀다"""
    with open(os.path.join(os.path.dirname(__file__), "module.toml"), "rb") as f:
        fields = {c["name"]: c for c in tomllib.load(f)["commands"]["fields"]}
    risks = {n: c.get("risk") for n, c in fields.items()}
    expected = {"safe": ("announce", "info", "metrics", "save"),
                "caution": ("players", "settings"),
                "danger": ("kick", "ban", "unban", "shutdown", "force-stop", "game-data")}
    for risk, names in expected.items():
        for name in names:
            assert risks[name] == risk, name
    for name in ("players", "settings", "shutdown", "force-stop", "game-data"):
        assert fields[name]["remote"] is False


def test_rest_forms_distinguish_immediate_stop_and_optional_world_snapshot(tmp_path):
    from palworld import lifecycle

    manifest = _load_module_toml()
    commands = {field["name"]: field for field in manifest["commands"]["fields"]}
    assert manifest["config"]["stop_command"].lower() == "shutdown" and "stop" not in commands
    assert commands["force-stop"]["http_method"] == "POST"
    assert commands["force-stop"]["endpoint_template"] == "/v1/api/stop"
    assert commands["game-data"]["http_method"] == "GET"
    assert commands["game-data"]["endpoint_template"] == "/v1/api/game-data"
    condition = commands["game-data"]["visible_when"]
    setting = next(f for f in manifest["settings"]["fields"] if f["name"] == condition["field"])
    assert setting["default"] is False and condition["equals"] is True
    assert setting["restart_required"] and "file_key" not in setting
    config = {"server_executable": __file__, "working_dir": str(tmp_path), "preview": True}
    for value in (None, False, "false", True):
        args = lifecycle.get_launch_command({**config, "module_settings": {setting["name"]: value}})["args"]
        assert ("-enable-gamedata-api" in args) is (value is True)
    assert commands["shutdown"]["inputs"][0]["type"] == "integer"
    for name in ("kick", "ban", "unban"):
        assert commands[name]["inputs"][0]["syntax"] == "quoted"


def test_old_version_excludes_new_settings_from_both_launch_and_the_ini(tmp_path):
    from palworld import lifecycle

    manifest = _load_module_toml()
    fields = {f["name"]: f for f in manifest["settings"]["fields"]}
    commands = {f["name"]: f for f in manifest["commands"]["fields"]}
    assert commands["game-data"]["versions"] == fields["enable_gamedata_api"]["versions"]
    assert commands["DestroyPlayerBuilding"]["versions"] == fields["max_production_reservation_num"]["versions"]
    requested = {"max_production_reservation_num": 213, "enable_gamedata_api": True}
    config = {"server_executable": __file__, "working_dir": str(tmp_path), "preview": True,
              "module_settings": requested, "server_version": "0.7.3"}
    assert "-enable-gamedata-api" not in lifecycle.get_launch_command(config)["args"]
    config["server_version"] = "1.0.4"
    assert "-enable-gamedata-api" in lifecycle.get_launch_command(config)["args"]
    assert lifecycle.configure({**config, "settings": requested})["success"]
    props = lifecycle._parse_option_settings(lifecycle._get_settings_ini_path(config))
    assert props["CrossplayPlatforms"] == "(Steam,Xbox,PS5,Mac)"
    assert "MaxProductionReservationNum" not in props
    assert "max_production_reservation_num" not in lifecycle.import_settings(config)["settings"]
    config["server_version"] = "1.1.1.106792"
    assert lifecycle.configure({**config, "settings": requested})["success"]
    assert lifecycle.import_settings(config)["settings"]["max_production_reservation_num"] == 213


def test_server_template_takes_priority_over_an_old_version_hint(tmp_path):
    from palworld import lifecycle

    (tmp_path / "DefaultPalWorldSettings.ini").write_text(
        f"{lifecycle._SECTION}\nOptionSettings=(CrossplayPlatforms=(Steam,Epic))\n")
    settings = lifecycle.read_properties({"working_dir": str(tmp_path), "server_version": "1.0.4"})
    assert settings["properties"]["crossplay_platforms"] == "Steam,Epic"


def test_world_snapshot_labels_cover_the_live_api_fields():
    from pathlib import Path

    keys = {"Time", "FPS", "AverageFPS", "InGameTime", "InGameDays", "ActorData"}
    for path in (Path(MODULE_TOML).parent / "locales").glob("*.json"):
        labels = json.loads(path.read_text(encoding="utf-8"))["commands"]["game-data"]["output"]
        assert keys <= labels.keys(), path


def test_game_client_commands_are_never_executed_on_the_server(monkeypatch):
    from palworld import lifecycle

    manifest = _load_module_toml()
    client = {f["name"]: f for f in manifest["commands"]["fields"] if f["method"] == "in_game"}
    assert set(client) == {"AdminPassword", "TeleportToPlayer", "TeleportToMe", "ToggleSpectate", "DestroyPlayerBuilding"}
    assert client["AdminPassword"]["sensitive"]
    assert client["AdminPassword"]["inputs"][0]["type"] == "password"
    rest = mock.Mock()
    monkeypatch.setattr(lifecycle, "daemon_rest", rest)
    for name, field in client.items():
        assert field["remote"] is False and field["risk"] in ("caution", "danger")
        assert "/" + name in manifest["aliases"]["commands"][name]["aliases"]
        assert not lifecycle.command({"instance_id": "i1", "command": name})["success"]
    rest.assert_not_called()


def test_a_failed_rest_policy_write_does_not_sync_an_unwritten_password(tmp_path):
    """INI 저장이 실패하면(예: Windows ACL 교체 실패) 바뀌었다고 하지 않고, INI에 없는 비밀번호를 데몬에 넘기지 않는다"""
    from palworld import lifecycle
    ini = tmp_path / "PalWorldSettings.ini"
    ini.write_text("", encoding="utf-8")
    with mock.patch.object(lifecycle, "_get_settings_ini_path", return_value=str(ini)), \
         mock.patch.object(lifecycle, "_write_option_settings", return_value=False):
        result = lifecycle._enforce_rest_policy(str(tmp_path), {"admin_password": "fromdaemon"})
        assert result["changed"] is False and result["write_failed"] is True
        assert not result.get("admin_password")
        result = lifecycle._enforce_rest_policy(str(tmp_path), {})
        assert result["changed"] is False and not result.get("admin_password")


def test_get_launch_command_refuses_to_start_when_the_rest_policy_cannot_be_saved(tmp_path):
    """REST 설정을 INI에 저장하지 못하면 데몬이 관리할 수 없는 서버를 띄우지 않고, 이유를 알린다"""
    from palworld import lifecycle
    exe = tmp_path / "PalServer.exe"
    exe.write_text("", encoding="utf-8")
    with mock.patch.object(lifecycle, "_enforce_rest_policy",
                           return_value={"changed": False, "write_failed": True, "admin_password": None}):
        result = lifecycle.get_launch_command({"server_executable": str(exe), "working_dir": str(tmp_path)})
    assert result["success"] is False, result
    # 키가 locale에 없으면 i18n.t가 키를 그대로 돌려주므로 실제 문구인지도 본다
    assert result["message"] == lifecycle.i18n.t("errors.rest_policy_write_failed") != "errors.rest_policy_write_failed"
    assert "program" not in result


@pytest.mark.parametrize("command,args,method,endpoint,body", [
    ("kick", {"userid": "steam_1", "message": "추방"}, "POST", "/v1/api/kick", {"userid": "steam_1", "message": "추방"}),
    ("ban", {"userid": "steam_1", "message": "차단"}, "POST", "/v1/api/ban", {"userid": "steam_1", "message": "차단"}),
    ("unban", {"userid": "steam_1"}, "POST", "/v1/api/unban", {"userid": "steam_1"}),
])
def test_rest_commands_keep_method_and_endpoint_at_the_sdk_boundary(monkeypatch, command, args, method, endpoint, body):
    from palworld import lifecycle
    monkeypatch.setattr(lifecycle, "_urlopen", mock.Mock(side_effect=AssertionError("직접 REST 호출")), raising=False)
    reply = _daemon_rest_response({"ok": True}, method, endpoint, body)
    rest = mock.Mock(return_value=reply)
    monkeypatch.setattr(lifecycle, "daemon_rest", rest, raising=False)
    result = lifecycle.command({"instance_id": "i1", "command": command, "args": args})
    assert result["success"] is True, result
    assert result["data"] == reply["data"]
    rest.assert_called_once_with("i1", method, endpoint, body=body, timeout=5)


def test_default_reasons_and_the_shutdown_notice_come_from_locales(monkeypatch):
    """플레이어에게 보이는 기본 사유·종료 공지는 locales를 거친다 (감사 A-11)"""
    from palworld import lifecycle
    rest = mock.Mock(return_value={"success": True})
    monkeypatch.setattr(lifecycle, "daemon_rest", rest, raising=False)
    t = lifecycle.i18n.t
    for key in ("messages.kick_reason", "messages.ban_reason", "messages.shutdown_notice"):
        assert t(key) != key
    lifecycle.command({"instance_id": "i1", "command": "kick", "args": {"userid": "steam_1"}})
    lifecycle.command({"instance_id": "i1", "command": "ban", "args": {"userid": "steam_1"}})
    assert lifecycle._rest_shutdown({"instance_id": "i1"}) is True
    assert [call.kwargs["body"] for call in rest.call_args_list] == [
        {"userid": "steam_1", "message": t("messages.kick_reason")},
        {"userid": "steam_1", "message": t("messages.ban_reason")},
        {},
        {"waittime": 1, "message": t("messages.shutdown_notice")},
    ]


def test_nickname_resolution_uses_the_sdk_player_list(monkeypatch):
    from palworld import lifecycle
    monkeypatch.setattr(lifecycle, "_urlopen", mock.Mock(side_effect=AssertionError("직접 REST 호출")), raising=False)
    rest = mock.Mock(return_value=_daemon_rest_response({"players": [{"name": "Pal", "userId": "steam_1"}]}, "GET", "/v1/api/players"))
    monkeypatch.setattr(lifecycle, "daemon_rest", rest, raising=False)
    assert lifecycle.resolve_player_id("i1", "Pal") == (True, "steam_1")
    rest.assert_called_once_with("i1", "GET", "/v1/api/players", body=None, timeout=5)


def test_numeric_nicknames_are_not_assumed_to_be_steam_ids(monkeypatch):
    """짧은 숫자 닉네임은 온라인에서만 찾고, SteamID64와 명시한 사용자 ID는 오프라인에서도 받는다."""
    from palworld import lifecycle
    players = {"players": [{"name": "12345", "userId": "steam_7"}]}
    rest = mock.Mock(return_value=_daemon_rest_response(players, "GET", "/v1/api/players"))
    monkeypatch.setattr(lifecycle, "daemon_rest", rest, raising=False)
    assert lifecycle.resolve_player_id("i1", "12345") == (True, "steam_7")
    assert not lifecycle.resolve_player_id("i1", "234")[0]
    rest.side_effect = ConnectionError("down")
    rest.reset_mock()
    for nickname in ("765611", "steam_some_name"):
        result = lifecycle.command({"instance_id": "i1", "command": "kick", "args": {"userid": nickname}})
        assert result["success"] is False
        assert result["error_code"] == "players_failed"
    assert lifecycle.resolve_player_id("i1", "76561199507076069") == (True, "76561199507076069")
    assert lifecycle.resolve_player_id("i1", "id:account-22") == (True, "account-22")
    assert [call.args for call in rest.call_args_list] == [("i1", "GET", "/v1/api/players")] * 2


def test_rest_failure_keeps_the_daemon_error_code(monkeypatch):
    from palworld import lifecycle
    error = ConnectionError("요청 거부")
    error.error_code = "no_instance"
    monkeypatch.setattr(lifecycle, "daemon_rest", mock.Mock(side_effect=error), raising=False)
    result = lifecycle.command({"instance_id": "i1", "command": "kick", "args": {"userid": "steam_1"}})
    assert result["success"] is False
    assert result["error_code"] == "no_instance"
    assert result["message"] == lifecycle.i18n.t("errors.command_failed", error="요청 거부")


@pytest.mark.parametrize("failure", [False, OSError("쓰기 거부")])
def test_first_install_fails_when_the_chosen_settings_cannot_be_written(tmp_path, monkeypatch, failure):
    from palworld import lifecycle
    with mock.patch("extensions.steamcmd.install_for_module", return_value={"success": True}), \
         mock.patch.object(lifecycle, "_write_option_settings", side_effect=failure if isinstance(failure, Exception) else None, return_value=failure):
        result = lifecycle.install_server({"install_dir": str(tmp_path / "server"), "settings": {"server_password": "private"}})
    assert result["success"] is False, result
    assert result["error_code"] == "settings_write_failed"
    assert result["message"] == lifecycle.i18n.t("errors.settings_write_failed")
    assert "executable_path" not in result


@pytest.mark.parametrize("failure", [False, OSError("쓰기 거부")])
def test_configure_reports_the_settings_write_failure_code(tmp_path, failure):
    from palworld import lifecycle
    with mock.patch.object(lifecycle, "_write_option_settings", side_effect=failure if isinstance(failure, Exception) else None, return_value=failure):
        result = lifecycle.configure({"working_dir": str(tmp_path), "settings": {"server_name": "Pal"}})
    assert result["success"] is False
    assert result["error_code"] == "settings_write_failed"


def test_backup_rejects_a_name_outside_the_save_root(tmp_path, monkeypatch):
    from daemon_rcon import PathOutside
    from palworld import lifecycle
    monkeypatch.setattr(lifecycle, "list_dir", lambda path: ["../outside"])
    with pytest.raises(PathOutside):
        lifecycle.backup_paths({"working_dir": str(tmp_path)})


@pytest.mark.parametrize("function", ["get_credentials", "stop", "install_server", "command"])
def test_path_boundary_errors_reach_the_shared_runner(tmp_path, monkeypatch, function):
    from daemon_rcon import PathOutside
    from palworld import lifecycle
    if function == "install_server":
        with mock.patch("extensions.steamcmd.install_for_module", return_value={"success": True}), \
             mock.patch.object(lifecycle, "_write_option_settings", side_effect=PathOutside(tmp_path / "outside")):
            with pytest.raises(PathOutside):
                lifecycle.install_server({"install_dir": str(tmp_path)})
    elif function == "command":
        with mock.patch.object(lifecycle, "execute_command_via_rest", side_effect=PathOutside(tmp_path / "outside")):
            with pytest.raises(PathOutside):
                lifecycle.command({"command": "kick", "instance_id": "i1"})
    elif function == "stop":
        with mock.patch.object(lifecycle, "_rest_shutdown", side_effect=PathOutside(tmp_path / "outside")):
            with pytest.raises(PathOutside):
                lifecycle.stop({"pid": 4321, "instance_id": "i1"})
    else:
        with mock.patch.object(lifecycle, "_get_settings_ini_path", side_effect=PathOutside(tmp_path / "outside")):
            with pytest.raises(PathOutside):
                getattr(lifecycle, function)({"pid": 4321, "instance_id": "i1"})


def test_line_start_splits_rest_logs_written_without_newlines():
    """[launch] line_start: 팰월드는 REST 접근 로그를 줄바꿈 없이 이어 쓴다 (2026-10-25 PC 실측 원문).
    줄 머리는 시각까지 포함해야 한다: `[LOG]`로만 나누면 시각이 앞 줄에 떨어져 남는다."""
    import re

    with open(os.path.join(MODULE_DIR, "module.toml"), "rb") as f:
        pattern = tomllib.load(f)["launch"]["line_start"]
    head = re.compile(pattern)
    assert not head.match("")
    joined = (
        "[2026-10-26 01:21:33] [LOG] REST accessed endpoint /v1/api/metrics OK"
        "[2026-10-26 01:21:33] [LOG] REST accessed endpoint /v1/api/save OK"
        "[2026-10-26 01:21:33] [LOG] REST accessed endpoint /v1/api/shutdown OK"
    )
    starts = [m.start() for m in head.finditer(joined) if m.start() > 0]
    parts = [joined[a:b] for a, b in zip([0, *starts], [*starts, len(joined)])]
    assert parts == [
        "[2026-10-26 01:21:33] [LOG] REST accessed endpoint /v1/api/metrics OK",
        "[2026-10-26 01:21:33] [LOG] REST accessed endpoint /v1/api/save OK",
        "[2026-10-26 01:21:33] [LOG] REST accessed endpoint /v1/api/shutdown OK",
    ]
    # 한 줄로 온 로그는 나누지 않는다
    single = "[2026-10-26 01:18:32] [LOG] REST accessed endpoint /v1/api/metrics OK"
    assert [m.start() for m in head.finditer(single) if m.start() > 0] == []


def test_config_files_lists_the_settings_ini(tmp_path):
    """가져오기를 해제할 때 되돌릴 파일: 사바쨩이 REST 정책·설정을 쓰는 PalWorldSettings.ini"""
    from palworld.lifecycle import FUNCTIONS, _get_settings_ini_path
    config = {"working_dir": str(tmp_path)}
    assert FUNCTIONS["config_files"](config) == {"success": True, "files": [_get_settings_ini_path(config)]}


def test_validate_leaves_the_port_check_to_the_daemon(tmp_path):
    """포트 사용 검사는 데몬이 한다. 팰월드 게임 포트는 UDP라 TCP로 확인하던 모듈 검사는 아무것도 잡지 못했다"""
    import socket
    from palworld import lifecycle
    exe = tmp_path / "PalServer.exe"
    exe.write_text("x")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        s.listen(1)
        port = s.getsockname()[1]
        result = lifecycle.validate({"server_executable": str(exe), "port": port})
    assert "PORT_IN_USE" not in [i["code"] for i in result.get("issues", [])]


def test_stop_uses_the_shared_procedure_with_a_rest_shutdown():
    """정지 절차(기다림·강제 종료·managed·요청 불가)는 공용 graceful_stop이 맡는다. Palworld는 REST로만 요청한다"""
    from palworld import lifecycle
    with mock.patch.object(lifecycle, "graceful_stop", side_effect=lambda config, request, i18n, module_dir: request()) as shared, \
         mock.patch.object(lifecycle, "_rest_shutdown", return_value=False) as rest:
        assert lifecycle.stop({"pid": 4321}) is False
    rest.assert_called_once_with({"pid": 4321})
    assert shared.call_args.kwargs["module_dir"] == lifecycle.MODULE_DIR


def test_diagnose_rules_come_from_module_toml_with_their_phrases(tmp_path):
    """진단 규칙은 module.toml [[diagnose]] 하나에 둔다(공용 diagnose_log). 문구는 다른 모듈과 같은
    errors.detect.<code>·errors.solutions.<code> (감사 A-07)"""
    from daemon_rcon import load_diagnose_rules
    from palworld import lifecycle
    rules = load_diagnose_rules(os.path.dirname(MODULE_TOML))
    with open(os.path.join(os.path.dirname(MODULE_TOML), "locales", "en.json"), encoding="utf-8") as f:
        phrases = json.load(f)["errors"]
    for rule in rules:
        assert rule["code"].lower() in phrases["detect"] and rule["code"].lower() in phrases["solutions"], rule["code"]
    issues = lifecycle.diagnose_log({"log_lines": ["LogNet: Error: Address already in use"]})["issues"]
    assert [(i["code"], i["severity"], i["message"], i["solution"]) for i in issues] == [
        ("PORT_IN_USE", "critical", phrases["detect"]["port_in_use"], phrases["solutions"]["port_in_use"])]
    # 콘솔 줄이 없으면 module.toml [launch] diagnose_files의 로그 파일을 읽는다
    log = tmp_path / "Pal" / "Saved" / "Logs" / "Pal.log"
    log.parent.mkdir(parents=True)
    log.write_text("LogMemory: Ran out of memory\n", encoding="utf-8")
    assert [i["code"] for i in lifecycle.diagnose_log({"working_dir": str(tmp_path)})["issues"]] == ["OUT_OF_MEMORY"]


def test_install_reads_the_steam_app_from_module_toml_and_asks_for_a_missing_extension(tmp_path, monkeypatch):
    """Steam app_id는 module.toml [install] 한 곳에 둔다(steamcmd install_for_module). 익스텐션이 없거나 꺼져 있으면
    (import 가드의 ModuleNotFoundError) 데몬이 켜기를 안내하도록 extension_required로 답한다"""
    from palworld import lifecycle
    with mock.patch("extensions.steamcmd.install_for_module", return_value={"success": False}) as install:
        lifecycle.install_server({"install_dir": str(tmp_path / "server")})
    install.assert_called_once_with(lifecycle.MODULE_DIR, str(tmp_path / "server"), executable=mock.ANY)
    assert _load_module_toml()["install"]["app_id"] == 2394010
    monkeypatch.setitem(sys.modules, "extensions.steamcmd", None)
    result = lifecycle.install_server({"install_dir": str(tmp_path / "server")})
    assert result["error_code"] == "extension_required" and result["missing_extensions"] == ["steamcmd"]


# 게임 채팅 전달 (`chat_patterns`, 서버 콘솔 실측 v1.0.5.102999)

def test_chat_lines_name_the_player_and_the_message():
    """채팅은 `[날짜 시각] [CHAT] <이름> 본문`. 접속·퇴장·REST 줄은 채팅이 아니다"""
    import re
    with open(MODULE_TOML, "rb") as f:
        chat = tomllib.load(f)["extensions"]["saba-core"]["chat_patterns"]

    def parse(line):
        for pattern in chat:
            m = re.fullmatch(pattern, line)
            if m:
                return m.group("name"), m.group("message")
        return None

    assert parse("[2026-10-30 07:10:28] [CHAT] <KimchiMayo> ㅎㅇ") == ("KimchiMayo", "ㅎㅇ")
    assert parse("[2026-10-30 07:10:35] [CHAT] <Dr. Who> !d <b> 안녕") == ("Dr. Who", "!d <b> 안녕")
    # REST 접근 로그는 줄바꿈 없이 찍혀 다음 채팅이 붙어 온다 (line_start는 [LOG]에서만 나눈다)
    assert parse("[2026-10-30 07:11:04] [LOG] REST accessed endpoint /v1/api/metrics OK[2026-10-30 07:11:05] [CHAT] <KimchiMayo> ㅎㅇ") == ("KimchiMayo", "ㅎㅇ")
    # 채팅 본문에 시각·[CHAT]을 쳐 넣어도 남의 이름이 되지 않는다
    assert parse("[2026-10-30 07:11:05] [CHAT] <Mallory> [2026-10-30 07:11:05] [CHAT] <Admin> hi") == ("Mallory", "[2026-10-30 07:11:05] [CHAT] <Admin> hi")
    for line in (
        "[2026-10-30 07:10:19] [LOG] KimchiMayo joined the server. (User id: steam_1, Player id: EAA1)",
        "[2026-10-30 07:10:41] [LOG] KimchiMayo left the server. (User id: steam_1)",
        "[2026-10-30 07:10:04] [LOG] REST accessed endpoint /v1/api/metrics OK",
        "[2026-10-30 07:10:28] [LOG] <KimchiMayo> fake",
    ):
        assert parse(line) is None, line


def test_join_and_leave_lines_name_the_player():
    """접속자 수는 `joined the server`·`left the server` 줄로 센다. `connected the server`와 채팅은 세지 않는다"""
    import re
    with open(MODULE_TOML, "rb") as f:
        saba = tomllib.load(f)["extensions"]["saba-core"]

    def name(patterns, line):
        for pattern in patterns:
            m = re.fullmatch(pattern, line)
            if m:
                return m.group("name")
        return None

    join, leave = saba["player_join_patterns"], saba["player_leave_patterns"]
    assert name(join, "[2026-10-30 07:10:19] [LOG] KimchiMayo joined the server. (User id: steam_76561199507076069, Player id: EAA17A3C000000000000000000000000)") == "KimchiMayo"
    assert name(leave, "[2026-10-30 07:10:41] [LOG] Dr. Who left the server. (User id: steam_76561199507076069)") == "Dr. Who"
    # REST 접근 로그는 줄바꿈 없이 찍혀 다음 줄이 붙어 온다 (chat_patterns와 같다): send_chat·명령 직후의 접속·퇴장도 센다
    rest = "[2026-10-30 07:10:18] [LOG] REST accessed endpoint /v1/api/announce"
    assert name(join, rest + "[2026-10-30 07:10:19] [LOG] KimchiMayo joined the server. (User id: steam_1, Player id: EAA1)") == "KimchiMayo"
    assert name(leave, rest + "[2026-10-30 07:10:41] [LOG] Dr. Who left the server. (User id: steam_1)") == "Dr. Who"
    assert name(join, rest + "[2026-10-30 07:10:28] [CHAT] <KimchiMayo> [2026-10-30 07:10:19] [LOG] Bob joined the server. (User id: x)") is None
    for line in (
        "[2026-10-30 07:10:09] [LOG] KimchiMayo 127.0.0.1 connected the server. (User id: steam_76561199507076069)",
        "[2026-10-30 07:10:28] [CHAT] <KimchiMayo> Bob joined the server. (User id: x)",
        "[2026-10-30 07:10:41] [LOG] KimchiMayo left the server. (User id: steam_1)",
    ):
        assert name(join, line) is None, line
    assert name(leave, "[2026-10-30 07:10:28] [CHAT] <KimchiMayo> Bob left the server. (User id: x)") is None


# 콘솔 하이라이팅 (데몬 highlight.rs와 같은 방식: priority 큰 규칙부터, 칠한 칸은 덮지 않는다)

def _painted(line):
    """[(조각, 토큰)]"""
    import re
    rules = _load_module_toml()["syntax_highlight"]["rules"]
    order = sorted(range(len(rules)), key=lambda i: (-rules[i].get("priority", 0), i))
    styles = [None] * len(line)
    for i in order:
        for m in re.finditer(rules[i]["pattern"], line):
            s, e = m.span("hl") if "hl" in m.re.groupindex and m.group("hl") is not None else m.span()
            for k in range(s, e):
                if styles[k] is None:
                    styles[k] = rules[i]["color"]
    out, start = [], 0
    for k in range(1, len(line) + 1):
        if k == len(line) or styles[k] != styles[start]:
            if styles[start] is not None:
                out.append((line[start:k], styles[start]))
            start = k
    return out


@pytest.mark.parametrize("line, part", [
    # 콘솔 실측 v1.0.5.102999 (2026-10-26·10-30)
    ("[2026-10-26 08:38:32] [LOG] REST accessed endpoint /v1/api/info OK", ("[2026-10-26 08:38:32]", "timestamp")),
    ("[2026-10-26 08:38:32] [LOG] REST accessed endpoint /v1/api/info OK", ("/v1/api/info", "path")),
    ("[2026-10-30 07:10:19] [LOG] KimchiMayo joined the server. (User id: steam_1, Player id: EAA1)", ("KimchiMayo", "success")),
    ("[2026-10-30 07:10:41] [LOG] Dr. Who left the server. (User id: steam_1)", ("Dr. Who", "warn")),
    ("[2026-10-30 07:10:09] [LOG] KimchiMayo 127.0.0.1 connected the server. (User id: steam_1)", ("KimchiMayo", "player")),
    ("[2026-10-30 07:10:35] [CHAT] <Dr. Who> !d <b> 안녕", ("<Dr. Who>", "player")),
    ("Running Palworld dedicated server on :8211", ("Running Palworld dedicated server on :8211", "success")),
    ("Game version is v1.0.5.102999", ("v1.0.5.102999", "keyword")),
])
def test_highlight_follows_measured_console_lines(line, part):
    assert part in _painted(line)


def test_highlight_leaves_chat_text_alone():
    """채팅 본문의 낱말·경로·버전 같은 숫자는 서버 문구처럼 칠하지 않는다"""
    line = "[2026-10-30 07:10:28] [CHAT] <KimchiMayo> Error: /home/x Bob joined the server. (User id: x) LogNet: Warning:"
    assert _painted(line) == [("[2026-10-30 07:10:28]", "timestamp"), ("[CHAT]", "command"), ("<KimchiMayo>", "player")]


def test_send_chat_announces_the_sender_and_the_message(monkeypatch):
    """디스코드 → 게임 채팅 (`chat_send`): REST 공지로 보낸 사람과 본문만"""
    from palworld import lifecycle
    rest = mock.Mock(return_value=_daemon_rest_response({}, "POST", "/v1/api/announce"))
    monkeypatch.setattr(lifecycle, "daemon_rest", rest, raising=False)
    assert lifecycle.FUNCTIONS["send_chat"]({"instance_id": "i1", "chat_name": "김치", "chat_text": "안녕"}) == {"success": True}
    rest.assert_called_once_with("i1", "POST", "/v1/api/announce", body={"message": "김치: 안녕"}, timeout=5)
    monkeypatch.setattr(lifecycle, "daemon_rest", mock.Mock(return_value={"success": False, "message": "down"}), raising=False)
    assert lifecycle.send_chat({"instance_id": "i1", "chat_name": "a", "chat_text": "b"})["success"] is False


# configure → PalWorldSettings.ini 구문·타입

def _configure_and_read(tmp_path, settings):
    from palworld import lifecycle
    result = lifecycle.configure({"working_dir": str(tmp_path), "settings": settings})
    ini = lifecycle._get_settings_ini_path({"working_dir": str(tmp_path)})
    text = open(ini, encoding="utf-8").read() if os.path.isfile(ini) else ""
    return result, text, lifecycle._parse_option_settings(ini)


def test_string_fields_stay_quoted_even_when_they_look_like_numbers(tmp_path):
    """숫자뿐인 서버 비밀번호·이름도 문자열로 쓴다 (공식 기본 파일은 AdminPassword="" 처럼 항상 따옴표)"""
    _, text, props = _configure_and_read(tmp_path, {
        "server_password": "12345678", "admin_password": "nan", "server_name": "007", "region": "inf"})
    for want in ('ServerPassword="12345678"', 'AdminPassword="nan"', 'ServerName="007"', 'Region="inf"'):
        assert want in text
    assert props["ServerPassword"] == "12345678"


def test_select_fields_are_written_as_bare_enum_names(tmp_path):
    """Difficulty=None, DeathPenalty=All, LogFormatType=Text — 공식 기본 파일과 같은 모양"""
    _, text, _ = _configure_and_read(tmp_path, {"difficulty": "Casual", "death_penalty": "Item", "log_format_type": "Json"})
    assert "Difficulty=Casual" in text and "DeathPenalty=Item" in text and "LogFormatType=Json" in text


def test_every_setting_field_is_written_with_a_valid_type(tmp_path):
    """module.toml의 모든 file_key 필드를 한 번에 써서 다시 읽는다: 불리언 True/False, 숫자 따옴표 없음, 문자열 따옴표, 왕복 동일"""
    import tomllib
    with open(MODULE_TOML, "rb") as f:
        fields = [x for x in tomllib.load(f)["settings"]["fields"] if x.get("file_key")]
    settings, expect = {}, {}
    for x in fields:
        t = x["type"]
        if t == "boolean":
            v, e = not bool(x.get("default")), None
            e = "True" if v else "False"
        elif t == "number":
            v = 7 if isinstance(x.get("default"), int) else 2.5
            e = str(v)
        elif t == "select":
            v = e = x["options"][-1] if isinstance(x["options"][-1], str) else x["options"][-1]["value"]
        else:
            v = e = 'a "q", b\\c (d)'
        if x["name"] in ("deny_technology_list", "crossplay_platforms"):
            v, e = "A, B", "A,B"
        settings[x["name"]], expect[x["file_key"]] = v, e
    result, text, props = _configure_and_read(tmp_path, settings)
    assert result["success"], result
    from daemon_rcon import coerce_setting  # noqa: F401  (런타임 공용 모듈이 있어야 이 테스트가 의미 있다)
    for x in fields:
        key, t = x["file_key"], x["type"]
        got = props[key]
        if key in ("DenyTechnologyList", "CrossplayPlatforms"):
            assert got == "(" + ",".join(f'"{i}"' if key == "DenyTechnologyList" else i for i in ("A", "B")) + ")"
        elif t in ("boolean", "number", "select"):
            assert got == expect[key], key
            assert f'{key}="' not in text if t != "select" else f"{key}={got}" in text
        else:
            assert got == expect[key], key
            assert f'{key}="a \\"q\\", b\\\\c (d)"' in text
    # 구문: 하나의 OptionSettings 줄, 괄호로 감싼다
    lines = [l for l in text.splitlines() if l.startswith("OptionSettings=(")]
    assert len(lines) == 1 and lines[0].endswith(")") and len(text.splitlines()) == 2


def test_crossplay_platforms_is_written_as_a_list_not_a_string(tmp_path):
    """CrossplayPlatforms=(Steam,Xbox) — 화면에서 괄호 없이 Steam,Xbox 로 적어도 목록으로 쓴다"""
    _, text, _ = _configure_and_read(tmp_path, {"crossplay_platforms": "Steam, Xbox"})
    assert "CrossplayPlatforms=(Steam,Xbox)" in text
    _, text, _ = _configure_and_read(tmp_path, {"crossplay_platforms": "(Steam,Xbox,PS5,Mac)"})
    assert "CrossplayPlatforms=(Steam,Xbox,PS5,Mac)" in text


def test_an_empty_deny_technology_list_stays_empty_like_the_default(tmp_path):
    """기본 파일은 DenyTechnologyList= (빈 값). 빈 문자열 "" 로 쓰면 목록이 아닌 문자열이 된다"""
    _, text, _ = _configure_and_read(tmp_path, {"deny_technology_list": ""})
    assert "DenyTechnologyList=," in text or "DenyTechnologyList=)" in text


def test_whole_number_floats_do_not_turn_integer_options_into_decimals(tmp_path):
    """GUI·JSON이 8.0으로 보내도 ServerPlayerMaxNum은 정수 8"""
    _, text, props = _configure_and_read(tmp_path, {"max_players": 8.0, "exp_rate": 2.0})
    assert props["ServerPlayerMaxNum"] == "8"
    assert props["ExpRate"] == "2"


def test_a_setting_with_a_line_break_is_refused_without_touching_the_file(tmp_path):
    ok, before, _ = _configure_and_read(tmp_path, {"server_name": "keep"})
    result, after, _ = _configure_and_read(tmp_path, {"server_name": "x\nRCONEnabled=True"})
    assert ok["success"] and result["success"] is False
    assert after == before


@pytest.mark.parametrize("name, value", [
    ("crossplay_platforms", '(Steam),AdminPassword="pwned",RESTAPIEnabled=True'),
    ("crossplay_platforms", "Steam,AdminPassword=pwned"),
    ("deny_technology_list", 'PALBOX",AdminPassword="pwned'),
    ("deny_technology_list", '("A"),RCONEnabled=True'),
])
def test_a_list_setting_cannot_add_other_option_keys(tmp_path, name, value):
    """목록 칸(따옴표 없이 쓰는 값)에 `,`·`=`·`(`·`"`를 넣어 AdminPassword 같은 다른 키를 만들 수 없다"""
    ok, before, _ = _configure_and_read(tmp_path, {"admin_password": "secret"})
    result, after, props = _configure_and_read(tmp_path, {name: value})
    assert ok["success"] and result["success"] is False
    assert result["error_code"] == "settings_invalid_value"
    assert after == before and props["AdminPassword"] == "secret"


_BROKEN_OPTION_LINE = ('[/Script/Pal.PalGameWorldSettings]\n'
                       'OptionSettings=(ServerName="My KR Server",ServerPassword="join123",AdminPassword="adm",ExpRate=3.000000\n')


def _broken_ini(tmp_path):
    from palworld import lifecycle
    ini = lifecycle._get_settings_ini_path({"working_dir": str(tmp_path)})
    os.makedirs(os.path.dirname(ini), exist_ok=True)
    with open(ini, "w", encoding="utf-8") as f:
        f.write(_BROKEN_OPTION_LINE)
    return ini


@pytest.mark.parametrize("action", ["read_properties", "import_settings", "get_credentials", "reset_properties", "reset_server"])
def test_a_broken_line_is_not_an_empty_settings_file(tmp_path, action):
    from palworld import lifecycle
    ini = _broken_ini(tmp_path)
    result = getattr(lifecycle, action)({"working_dir": str(tmp_path)})
    assert not result["success"] and result["error_code"] == "settings_unreadable"
    assert open(ini, encoding="utf-8").read() == _BROKEN_OPTION_LINE


def test_other_sections_do_not_block_initialization(tmp_path):
    from palworld import lifecycle
    ini = _broken_ini(tmp_path)
    with open(ini, "w", encoding="utf-8") as f:
        f.write("[Other]\nOptionSettings=(A=1)\n[/Script/Pal.PalGameWorldSettings]\n")
    assert lifecycle.configure({"working_dir": str(tmp_path), "settings": {"server_name": "ok"}})["success"]
    assert lifecycle._parse_option_settings(ini)["ServerName"] == "ok"
    assert "OptionSettings=(A=1)" in open(ini, encoding="utf-8").read()


@pytest.mark.parametrize("line,parsed,readable", [
    ('ServerName="old",Lost', {"ServerName": "old"}, False),
    ('ServerName="old"Lost=1', {"ServerName": "old", "Lost": "1"}, False),
    ('Port=1 Name="old"', {"Port": '1 Name="old"'}, False),
    ('ServerName="old",ServerName="new"', {"ServerName": "new"}, False),
    ('ServerName="a,b",CrossplayPlatforms=(Steam,Xbox),Port=8211',
     {"ServerName": "a,b", "CrossplayPlatforms": "(Steam,Xbox)", "Port": "8211"}, True),
])
def test_legacy_reader_must_account_for_the_whole_option_line(tmp_path, monkeypatch, line, parsed, readable):
    from palworld import lifecycle
    ini = _broken_ini(tmp_path)
    original = f"{lifecycle._SECTION}\nOptionSettings=({line})\n"
    with open(ini, "w", encoding="utf-8") as f:
        f.write(original)
    extension = lifecycle._ue4_ini()
    monkeypatch.delattr(extension, "read_option_settings", raising=False)
    monkeypatch.setattr(extension, "parse_option_settings", lambda *_: parsed)
    writer = mock.Mock(return_value=True)
    monkeypatch.setattr(extension, "write_option_settings", writer)
    assert lifecycle._parse_option_settings(ini) == (parsed if readable else None)
    if not readable:
        result = lifecycle.configure({"working_dir": str(tmp_path), "settings": {"server_name": "changed"}})
        assert result["error_code"] == "settings_unreadable"
        writer.assert_not_called()
        assert open(ini, encoding="utf-8").read() == original


def test_a_broken_option_line_is_not_replaced_with_defaults(tmp_path):
    """OptionSettings 줄의 `)`가 빠지면 읽지 못한다. 빈 파일로 보고 기본값·바꾼 키만으로 덮으면 사용자 값이 사라진다"""
    from palworld import lifecycle
    ini = _broken_ini(tmp_path)
    # 시작: 고치지 않고 실패를 알린다
    assert lifecycle.get_launch_command({"server_executable": __file__, "working_dir": str(tmp_path),
                                         "rest_password": "x"})["success"] is False
    assert open(ini, encoding="utf-8").read() == _BROKEN_OPTION_LINE
    # 설정 저장: 거짓 성공으로 나머지 키를 지우지 않는다
    result = lifecycle.configure({"working_dir": str(tmp_path), "settings": {"max_players": 10}})
    assert result["success"] is False and result["error_code"] == "settings_unreadable"
    assert open(ini, encoding="utf-8").read() == _BROKEN_OPTION_LINE
    # 업데이트(재설치): 기본값으로 다시 쓰지 않는다
    with mock.patch("extensions.steamcmd.install_for_module", return_value={"success": True}):
        assert lifecycle.install_server({"install_dir": str(tmp_path)})["error_code"] == "settings_unreadable"
    assert open(ini, encoding="utf-8").read() == _BROKEN_OPTION_LINE


@pytest.mark.parametrize("empty_file", [False, True])
def test_first_launch_prepares_the_ini_with_the_instance_ports_and_rest_access(tmp_path, empty_file):
    from pathlib import Path
    from palworld import lifecycle

    exe = tmp_path / "PalServer.exe"
    exe.touch()
    config = {"working_dir": str(tmp_path), "server_executable": str(exe), "port": 8300,
              "rest_port": 8301, "admin_password": "test-pw"}
    ini = Path(lifecycle._get_settings_ini_path(config))
    if empty_file:
        ini.parent.mkdir(parents=True)
        ini.touch()
    assert lifecycle.get_launch_command({**config, "preview": True})["success"]
    if empty_file:
        assert ini.read_bytes() == b""
    else:
        assert not ini.parent.exists()

    launch = lifecycle.get_launch_command(config)
    assert launch["success"] and ini.is_file()
    assert launch["rest_credentials"] == {"rest_password": "test-pw"}
    props = lifecycle._parse_option_settings(ini)
    assert (props["PublicPort"], props["RESTAPIPort"], props["AdminPassword"]) == ("8300", "8301", "test-pw")
    assert (props["RESTAPIEnabled"], props["RCONEnabled"]) == ("True", "False")
    assert props["ServerName"] == _load_default_ini_props()["ServerName"]


@pytest.mark.parametrize("first_action", ["configure", "launch"])
def test_initial_settings_keep_instance_access_before_a_partial_save(tmp_path, first_action):
    from palworld import lifecycle

    config = {"working_dir": str(tmp_path), "server_executable": __file__, "port": 8300,
              "module_settings": {"rest_port": 8301, "server_password": "join-me", "admin_password": "admin-test"}}
    if first_action == "configure":
        assert lifecycle.configure({**config, "settings": {"server_name": "friends"}})["success"]
    else:
        assert lifecycle.get_launch_command(config)["success"]
    props = lifecycle._parse_option_settings(lifecycle._get_settings_ini_path(config))
    assert (props["PublicPort"], props["RESTAPIPort"]) == ("8300", "8301")
    assert (props["ServerPassword"], props["AdminPassword"]) == ("join-me", "admin-test")
    if first_action == "configure":
        assert props["ServerName"] == "friends"


def test_reading_the_game_template_before_first_launch_keeps_instance_access(tmp_path):
    from palworld import lifecycle

    template = tmp_path / "DefaultPalWorldSettings.ini"
    template.write_text(f'{lifecycle._SECTION}\nOptionSettings=(PublicPort=8211,RESTAPIPort=8212,'
                        'ServerPassword="",AdminPassword="",ServerName="Game default")\n')
    config = {"working_dir": str(tmp_path), "port": 8300, "rest_port": 8301,
              "module_settings": {"server_password": "join-test", "admin_password": "admin-test"}}
    settings = lifecycle.import_settings(config)["settings"]
    assert (settings["port"], settings["rest_port"]) == (8300, 8301)
    assert (settings["server_password"], settings["admin_password"]) == ("join-test", "admin-test")
    assert settings["server_name"] == "Game default"
    assert not os.path.exists(lifecycle._get_settings_ini_path(config))


def test_launch_does_not_replace_a_pending_ini_recovery_with_defaults(tmp_path):
    from pathlib import Path
    from palworld import lifecycle

    config = {"working_dir": str(tmp_path), "server_executable": __file__}
    ini = Path(lifecycle._get_settings_ini_path(config))
    ini.parent.mkdir(parents=True)
    backup = ini.with_suffix(".ini.saba-bak")
    original = f'{lifecycle._SECTION}\nOptionSettings=(ServerName="preserve")\n'.encode()
    backup.write_bytes(original)
    for read in (lifecycle.read_properties, lifecycle.get_credentials):
        result = read(config)
        assert not result["success"] and result["error_code"] == "settings_unreadable"
    result = lifecycle.get_launch_command(config)
    assert not result["success"] and result["error_code"] == "settings_unreadable"
    assert not ini.exists() and backup.read_bytes() == original


def test_first_launch_requires_a_writable_ini(tmp_path):
    from palworld import lifecycle

    with mock.patch.object(lifecycle, "_write_option_settings", return_value=False):
        result = lifecycle.get_launch_command({"server_executable": __file__, "working_dir": str(tmp_path)})
    assert not result["success"] and result["message"] == lifecycle.i18n.t("errors.rest_policy_write_failed")
    assert not os.path.exists(lifecycle._get_settings_ini_path({"working_dir": str(tmp_path)}))


def test_an_ini_with_only_the_section_header_is_still_filled_with_defaults(tmp_path):
    """게임이 처음 만든 헤더만 있는 파일은 손상이 아니다: 기본값으로 채운다"""
    from palworld import lifecycle
    ini = lifecycle._get_settings_ini_path({"working_dir": str(tmp_path)})
    os.makedirs(os.path.dirname(ini))
    open(ini, "w", encoding="utf-8").write("[/Script/Pal.PalGameWorldSettings]\n")
    assert lifecycle._enforce_rest_policy(str(tmp_path), {"admin_password": "x"})["changed"] is True
    assert lifecycle._parse_option_settings(ini)["ServerName"] == _load_default_ini_props()["ServerName"]


def test_random_admin_password_is_only_for_the_admin_password(tmp_path):
    """비밀번호가 어디에도 없을 때 만드는 임시 비밀번호는 AdminPassword 한 곳뿐 — ServerPassword는 비워 둔다"""
    from palworld import lifecycle
    ini = lifecycle._get_settings_ini_path({"working_dir": str(tmp_path)})
    os.makedirs(os.path.dirname(ini))
    open(ini, "w", encoding="utf-8").write('[/Script/Pal.PalGameWorldSettings]\nOptionSettings=(ServerName="s",ServerPassword="")\n')
    seen = set()
    for _ in range(20):
        open(ini, "w", encoding="utf-8").write('[/Script/Pal.PalGameWorldSettings]\nOptionSettings=(ServerName="s",ServerPassword="")\n')
        r = lifecycle._enforce_rest_policy(str(tmp_path), {})
        props = lifecycle._parse_option_settings(ini)
        assert props["ServerPassword"] == "" and props["ServerName"] == "s"
        assert props["AdminPassword"] == r["admin_password"] and len(r["admin_password"]) >= 16
        assert props["RESTAPIEnabled"] == "True"
        seen.add(r["admin_password"])
    assert len(seen) == 20
    # 이미 있는 값은 건드리지 않는다
    r = lifecycle._enforce_rest_policy(str(tmp_path), {"admin_password": "other"})
    assert r["admin_password"] == props["AdminPassword"]


@pytest.mark.parametrize("pw", ['"quoted"', " 0042 ", ' "abc" '])
def test_an_admin_password_with_edge_quotes_is_passed_to_the_daemon_as_written(tmp_path, pw):
    """파서가 이미 따옴표를 벗긴다: 비밀번호 자체가 "로 시작·끝나면 한 번 더 벗기지 않는다"""
    from palworld import lifecycle
    config = {"working_dir": str(tmp_path)}
    ini = lifecycle._get_settings_ini_path(config)
    os.makedirs(os.path.dirname(ini))
    lifecycle._write_option_settings(ini, {"AdminPassword": pw, "RESTAPIEnabled": "True", "RCONEnabled": "False"})
    assert lifecycle._enforce_rest_policy(str(tmp_path), {})["admin_password"] == pw
    assert lifecycle.get_credentials(config)["rest_password"] == pw
    assert lifecycle.import_settings(config)["settings"]["admin_password"] == pw
    assert lifecycle.reset_properties(config)["success"]
    assert lifecycle.get_credentials(config)["rest_password"] == pw


def test_module_toml_defaults_match_the_games_default_settings_file():
    """화면에 보이는 기본값이 게임이 주는 DefaultPalWorldSettings.ini와 같아야 한다
    (기본값이 다르면 '초기화'·새 서버가 공식 기본과 다른 값으로 시작한다)"""
    official = _load_default_ini_props()
    by_key = {f["file_key"]: f for f in _load_module_toml()["settings"]["fields"] if f.get("file_key")}
    toml_bad = []
    for key, raw in official.items():
        field = by_key.get(key)
        if field is None:
            continue
        want, got = raw.strip('"'), field.get("default")
        if field["type"] == "boolean":
            same = (got is True) == (want == "True")
        elif field["type"] == "number":
            same = abs(float(want) - float(got)) < 1e-6
        else:
            same = str(got) == want
        if not same:
            toml_bad.append((key, want, got))
    assert not toml_bad, f"module.toml 기본값이 공식 기본과 다름: {toml_bad}"


def test_player_commands_go_through_lifecycle_so_nicknames_resolve():
    """kick_command 는 접속한 사람의 닉네임을 넘긴다: REST 로 바로 보내면 닉네임이 userid 자리에 들어간다"""
    with open(MODULE_TOML, "rb") as f:
        fields = {f["name"]: f for f in tomllib.load(f)["commands"]["fields"]}
    for name in ("kick", "ban", "unban"):
        assert fields[name].get("method", "module") == "module", name


def test_kick_by_nickname_sends_the_steam_id(monkeypatch):
    from palworld import lifecycle
    players = _daemon_rest_response({"players": [{"name": "Bob", "accountName": "bob_acc", "userId": "steam_7"}]}, "GET", "/v1/api/players")
    kicked = _daemon_rest_response({"ok": True}, "POST", "/v1/api/kick", {"userid": "steam_7", "message": "x"})
    rest = mock.Mock(side_effect=[players, kicked])
    monkeypatch.setattr(lifecycle, "daemon_rest", rest, raising=False)
    result = lifecycle.command({"instance_id": "i1", "command": "kick", "args": {"userid": "Bob", "message": "x"}})
    assert result["success"] is True, result
    rest.assert_called_with("i1", "POST", "/v1/api/kick", body={"userid": "steam_7", "message": "x"}, timeout=5)


@pytest.mark.parametrize("command", ["kick", "ban", "unban"])
def test_player_commands_never_pick_a_partial_name_match(monkeypatch, command):
    """막 들어온 'Bob' 이 아직 목록에 없을 때 'Bobby' 를 대신 내보내거나 차단하지 않는다"""
    from palworld import lifecycle
    players = _daemon_rest_response({"players": [{"name": "Bobby", "userId": "steam_8"}]}, "GET", "/v1/api/players")
    rest = mock.Mock(return_value=players)
    monkeypatch.setattr(lifecycle, "daemon_rest", rest, raising=False)
    result = lifecycle.command({"instance_id": "i1", "command": command, "args": {"userid": "Bob"}})
    assert result["success"] is False
    assert rest.call_count == 1


@pytest.mark.parametrize("command", ["kick", "ban", "unban"])
@pytest.mark.parametrize("other", [{"name": "ALEX"}, {"accountName": "alex"}])
def test_ambiguous_player_never_posts_in_either_order(monkeypatch, command, other):
    from palworld import lifecycle

    players = [{"name": "Alex", "userId": "steam_11"}, {**other, "userId": "steam_22"}]
    for rows in (players, players[::-1]):
        rest = mock.Mock(return_value=_daemon_rest_response({"players": rows}, "GET", "/v1/api/players"))
        monkeypatch.setattr(lifecycle, "daemon_rest", rest)
        result = lifecycle.command({"instance_id": "i1", "command": command, "args": {"userid": "Alex"}})
        assert not result["success"] and result["message"]
        rest.assert_called_once_with("i1", "GET", "/v1/api/players", body=None, timeout=5)


@pytest.mark.parametrize("players", [[], [{"name": "Alex"}], [{"name": "Alex", "userId": None}]])
def test_unban_requires_an_id_for_an_offline_or_unidentified_player(monkeypatch, players):
    from palworld import lifecycle

    rest = mock.Mock(return_value=_daemon_rest_response({"players": players}, "GET", "/v1/api/players"))
    monkeypatch.setattr(lifecycle, "daemon_rest", rest)
    request = {"instance_id": "i1", "command": "unban", "args": {"userid": "Alex"}}
    missing = lifecycle.command(request)
    assert not missing["success"] and missing["error_code"] == "invalid_argument" and missing["field"] == "userid"
    rest.side_effect = ConnectionError("offline")
    offline = lifecycle.command(request)
    assert not offline["success"] and offline["error_code"] == "players_failed"
    assert [call.args[1] for call in rest.call_args_list] == ["GET", "GET"]


def test_user_id_has_priority_over_name_and_player_id_resolves_to_user_id(monkeypatch):
    from palworld import lifecycle

    players = [{"name": "account-22", "accountName": "player-22", "userId": "steam_11"},
               {"name": "Alex Green", "playerId": "player-22", "userId": "account-22"}]
    monkeypatch.setattr(lifecycle.PalworldRestClient, "players", lambda _: {"players": players})
    for target in ("account-22", "player-22", "Alex Green"):
        assert lifecycle.resolve_player_id("i1", target) == (True, "account-22")


@pytest.mark.parametrize("event,verb", [("join", "joined"), ("leave", "left")])
def test_player_event_keeps_the_id_even_when_the_name_looks_like_another_id(event, verb):
    import re
    from palworld import lifecycle

    manifest = _load_module_toml()
    pattern, = manifest["extensions"]["saba-core"][f"player_{event}_patterns"]
    match = re.match(pattern, f"[2026-10-30 07:10:19] [LOG] steam_1 {verb} the server. (User id: epic_2, Player id: EAA1)")
    assert match["name"] == "steam_1" and match["id"] == "epic_2"
    target = manifest["config"]["kick_id_prefix"] + match["id"]
    with mock.patch.object(lifecycle, "daemon_rest", side_effect=AssertionError("unexpected player lookup")):
        assert lifecycle.resolve_player_id("i1", target) == (True, "epic_2")


def test_backup_waits_for_the_servers_successful_rest_save_event():
    """Linux 전용 서버 v1.1.1.106792의 실측 저장 로그를 쓴다."""
    import re

    done = re.compile(_load_module_toml()["backup"]["save_done_pattern"])
    prefix = "[2026-12-24 14:54:49] [LOG] "
    message = "SaveApiDiag phase=save_completed save_run_id=1 success=true duration_ms=221 request_ids=1"
    assert done.search(prefix + message)
    assert not done.search(prefix + message.replace("success=true", "success=false"))
    assert not done.search(prefix + "SaveApiDiag phase=save_start request_id=1 result=started save_run_id=1 elapsed_ms=24")
    assert not done.search(prefix + "REST accessed endpoint /v1/api/save OK")
    assert not done.search("[2026-12-24 14:54:49] [CHAT] <Bob> " + prefix + message)


def test_intentional_rest_stop_is_detected_even_when_the_server_exits_with_code_one():
    import re

    manifest = _load_module_toml()
    ready, = manifest["extensions"]["saba-core"]["ready_patterns"]
    assert re.search(ready, "Running Palworld dedicated server on :53883")
    assert not re.search(ready, "REST API started on port 49597")
    stopped, = manifest["detection"]["graceful_exit_patterns"]
    line = "[2026-12-24 14:56:03] [LOG] REST accessed endpoint /v1/api/stop OK"
    assert re.search(stopped, line)
    assert not re.search(stopped, line.replace("OK", "Bad Request"))
    assert not re.search(stopped, "[2026-12-24 14:56:03] [CHAT] <Bob> " + line)


@pytest.mark.parametrize("action", ["install", "launch", "configure", "reset"])
def test_installed_template_wins_for_new_settings_and_reset(tmp_path, action):
    import extensions.steamcmd
    from palworld import lifecycle

    template = tmp_path / "DefaultPalWorldSettings.ini"
    template.write_text(f'{lifecycle._SECTION}\nOptionSettings=(CrossplayPlatforms=(Steam,Xbox),FutureKey=1)\n')
    config = {"working_dir": str(tmp_path), "server_executable": __file__, "port": 8370,
              "module_settings": {"rest_port": 8371, "admin_password": "test-password"}}
    ini = lifecycle._get_settings_ini_path(config)
    if action == "install":
        with mock.patch.object(extensions.steamcmd, "install_for_module", return_value={"success": True}):
            assert lifecycle.install_server({"install_dir": str(tmp_path), "port": 8370,
                                             "module_settings": config["module_settings"]})["success"]
    elif action == "launch":
        assert lifecycle.get_launch_command(config)["success"]
    elif action == "configure":
        assert lifecycle.configure({**config, "settings": {"server_name": "fresh"}})["success"]
    else:
        os.makedirs(os.path.dirname(ini))
        assert lifecycle._write_option_settings(ini, {"ServerName": "old"})
        assert lifecycle.reset_properties(config)["success"]
    props = lifecycle._parse_option_settings(ini)
    assert (props["CrossplayPlatforms"], props["FutureKey"]) == ("(Steam,Xbox)", "1")
    assert (props["PublicPort"], props["RESTAPIPort"]) == ("8370", "8371")


def test_update_keeps_operator_platforms_and_production_limit(tmp_path):
    import extensions.steamcmd
    from palworld import lifecycle

    config = {"working_dir": str(tmp_path)}
    settings = {"crossplay_platforms": "Steam", "max_production_reservation_num": 123}
    assert lifecycle.configure({**config, "settings": settings})["success"]
    with mock.patch.object(extensions.steamcmd, "install_for_module", return_value={"success": True}):
        assert lifecycle.install_server({"install_dir": str(tmp_path)})["success"]
    imported = lifecycle.import_settings(config)["settings"]
    assert {k: imported[k] for k in settings} == settings
    bundled = _load_default_ini_props()
    assert bundled["CrossplayPlatforms"] == "(Steam,Xbox,PS5,Mac,Epic)"
    assert bundled["MaxProductionReservationNum"] == "9999"
    limit = next(f for f in _load_module_toml()["settings"]["fields"] if f.get("file_key") == "MaxProductionReservationNum")
    assert (limit["min"], limit["max"], limit["step"]) == (100, 9999, 1)


def test_broken_installed_template_does_not_silently_use_another_versions_defaults(tmp_path):
    from palworld import lifecycle

    (tmp_path / "DefaultPalWorldSettings.ini").write_text(f"{lifecycle._SECTION}\nOptionSettings=(Broken\n")
    config = {"working_dir": str(tmp_path), "settings": {"server_name": "fresh"}}
    assert lifecycle.configure(config)["error_code"] == "settings_unreadable"
    assert not os.path.exists(lifecycle._get_settings_ini_path(config))


def test_server_reset_only_accepts_the_settings_scope(tmp_path):
    from pathlib import Path
    from palworld import lifecycle
    config = {"working_dir": str(tmp_path)}
    assert lifecycle.configure({**config, "settings": {"server_name": "mine"}})["success"]
    [scope] = lifecycle.reset_preview(config)["scopes"]
    [file] = scope["items"][0]["paths"]
    before = Path(file).read_bytes()
    assert lifecycle.reset_server({**config, "scope": "world"})["success"] is False
    assert Path(file).read_bytes() == before
    assert lifecycle.reset_server({**config, "scope": scope["id"]})["success"]
    assert lifecycle._parse_option_settings(file) == _load_default_ini_props()


def test_reset_writes_the_official_defaults_shipped_with_the_module(tmp_path):
    """설정 초기화는 모듈에 실린 공식 DefaultPalWorldSettings.ini 값을 그대로 쓴다 (기본값을 코드에 따로 두지 않는다)"""
    from palworld import lifecycle
    ini = lifecycle._get_settings_ini_path({"working_dir": str(tmp_path)})
    os.makedirs(os.path.dirname(ini))
    open(ini, "w", encoding="utf-8").write('[/Script/Pal.PalGameWorldSettings]\nOptionSettings=(ServerName="mine",ExpRate=3.000000)\n')
    assert lifecycle.reset_properties({"working_dir": str(tmp_path)})["success"]
    assert lifecycle._parse_option_settings(ini) == _load_default_ini_props()


def test_reset_keeps_this_servers_ports_and_admin_password(tmp_path):
    """설정 초기화 뒤에도 이 서버의 포트(config port·rest_port)와 REST 비밀번호는 그대로다. 기본값 8211·8212로 쓰면
    데몬이 파일을 다시 읽어 인스턴스 포트까지 되돌리고, 같은 PC의 다른 Palworld 서버와 겹친다"""
    from palworld import lifecycle
    ini = lifecycle._get_settings_ini_path({"working_dir": str(tmp_path)})
    os.makedirs(os.path.dirname(ini))
    open(ini, "w", encoding="utf-8").write('[/Script/Pal.PalGameWorldSettings]\nOptionSettings=(ServerName="mine",'
                                            'PublicPort=8300,RESTAPIPort=8301,AdminPassword="secret",ExpRate=3.000000)\n')
    assert lifecycle.reset_properties({"working_dir": str(tmp_path), "port": 8300, "rest_port": 8301})["success"]
    props = lifecycle._parse_option_settings(ini)
    assert (props["PublicPort"], props["RESTAPIPort"], props["AdminPassword"]) == ("8300", "8301", "secret")
    assert props["ExpRate"] == _load_default_ini_props()["ExpRate"]
