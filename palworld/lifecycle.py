#!/usr/bin/env python3
"""
Palworld 서버 모듈 진입점. 데몬이 부르는 함수는 맨 아래 FUNCTIONS 표에 있다.
"""

import sys
import os
import re
import traceback
from i18n import I18n

import daemon_rcon
from daemon_rcon import (PathOutside, chat_reply, coerce_setting, config_value, daemon_rest, enforce_remote_access,
                         format_setting, graceful_stop, list_dir, load_extension, load_setting_types, player_capacity,
                         remote_access_values, safe_join, setting_file_keys)

# Initialize i18n
MODULE_DIR = os.path.dirname(os.path.abspath(__file__))
i18n = I18n(MODULE_DIR)


class RestError(RuntimeError):
    """REST 요청 실패. 데몬이 거절한 이유(error_code)가 있으면 지닌다"""

    def __init__(self, message, error_code=None):
        super().__init__(message)
        self.error_code = error_code


class PalworldRestClient:
    """인스턴스의 REST 요청을 데몬에 맡긴다 (주소·비밀번호는 데몬이 붙인다). 이 모듈의 REST 호출은 모두 여기를 지난다"""

    def __init__(self, instance_id, timeout=5):
        self.instance_id = instance_id
        self.timeout = timeout

    def call(self, method, path, payload=None):
        """데몬의 답 전체. 요청을 보내지 못했거나 서버가 거절하면 RestError"""
        try:
            result = daemon_rest(self.instance_id, method, f"/v1/api{path}", body=payload, timeout=self.timeout)
        except ConnectionError as e:
            raise RestError(str(e), getattr(e, "error_code", None)) from e
        if not result.get("success", True):
            raise RestError(result.get("message") or result.get("error") or i18n.t("errors.daemon_error", error="REST"),
                            result.get("error_code"))
        return result

    def _get(self, path):
        return (self.call("GET", path).get("data") or {}).get("response")

    def players(self):
        return self._get("/players")

    def metrics(self):
        return self._get("/metrics")

    def save(self):
        return self.call("POST", "/save", {})

    def shutdown(self, message):
        return self.call("POST", "/shutdown", {"waittime": 1, "message": message})

    def announce(self, message):
        return self.call("POST", "/announce", {"message": message})

    def kick(self, userid, message):
        return self.call("POST", "/kick", {"userid": userid, "message": message})

    def ban(self, userid, message):
        return self.call("POST", "/ban", {"userid": userid, "message": message})

    def unban(self, userid):
        return self.call("POST", "/unban", {"userid": userid})


def _exact_player_id(players, player_input):
    """name(캐릭터 이름)이나 accountName(Steam 계정 이름)이 정확히 같은 사람의 ID (대소문자 무시)"""
    player_input_lower = player_input.lower()
    for player in players:
        player_name = player.get("name", "")
        account_name = player.get("accountName", "")
        if player_name.lower() == player_input_lower or account_name.lower() == player_input_lower:
            player_userid = player.get("userId") or player.get("playerId") or player.get("steamId")
            return player_userid
    return None


def resolve_player_id(instance_id, player_input, allow_partial=True):
    """
    플레이어 입력값을 SteamID로 변환합니다.
    - steam_ 로 시작하면 그대로 반환
    - 숫자만 있으면 이름이 정확히 같은 사람을 먼저 찾고, 없으면(목록을 못 읽어도) ID로 보고 그대로 반환
    - 닉네임이면 플레이어 목록에서 검색하여 SteamID로 변환
    - allow_partial=False 면 이름이 정확히 같은 사람만 찾는다 (내보내기·차단이 엉뚱한 사람에게 가지 않게)
    
    Returns:
        tuple: (success, steamid_or_error_message)
    """
    if player_input.startswith("steam_"):
        return (True, player_input)

    # 숫자만 있는 입력은 닉네임(예: 12345)일 수도 있으니 정확히 같은 이름을 먼저 찾는다
    if player_input.isdigit():
        try:
            matched = _exact_player_id(PalworldRestClient(instance_id).players().get("players", []), player_input)
        except PathOutside:
            raise
        except Exception as e:
            print(f"[Palworld] Player list unavailable for '{player_input}': {e}", file=sys.stderr)
            matched = None
        if matched:
            return (True, matched)
        return (True, player_input)

    # 닉네임으로 간주하고 플레이어 목록에서 검색
    try:
        players = PalworldRestClient(instance_id).players().get("players", [])
        matched = _exact_player_id(players, player_input)
        if matched:
            return (True, matched)

        player_input_lower = player_input.lower()
        if not allow_partial:
            return (False, i18n.t("errors.player_not_found"))

        # 부분 일치 검색
        partial_matches = []
        for player in players:
            player_name = player.get("name", "")
            account_name = player.get("accountName", "")
            player_userid = player.get("userId") or player.get("playerId") or player.get("steamId")
                
            # 부분 일치 (캐릭터 이름 또는 Steam 계정 이름)
            if player_input_lower in player_name.lower() or player_input_lower in account_name.lower():
                display_name = f"{account_name} ({player_name})" if account_name else player_name
                partial_matches.append((display_name, player_userid))
            
        if len(partial_matches) == 1:
            return (True, partial_matches[0][1])
        elif len(partial_matches) > 1:
            names = [m[0] for m in partial_matches]
            return (False, i18n.t("errors.player_ambiguous", player=player_input, names=", ".join(names)))
            
        return (False, i18n.t("errors.player_not_found"))
    
    except PathOutside:
        raise
    except Exception as e:
        print(f"[Palworld] Error resolving player: {e}", file=sys.stderr)
        return (False, i18n.t("errors.player_list_failed", error=str(e)))


def _unreadable_settings():
    return {"success": False, "error_code": "settings_unreadable",
            "message": i18n.t("errors.settings_unreadable")}

def _enforce_rest_policy(working_dir, config=None):
    """실행 전 PalWorldSettings.ini를 사바쨩이 조작할 수 있게 맞춘다.

    - 원격 접속 값(REST 켜기, RCON 끄기)은 module.toml `[remote_access]` (공용 enforce_remote_access)
    - RESTAPIPort는 데몬이 접속할 포트(설정 rest_port)
    - AdminPassword(REST 인증 비밀번호)가 비어 있으면 설정 admin_password, 그것도 없으면 새로 만든다
    - ServerPassword(접속 비밀번호)는 건드리지 않는다

    INI가 없거나 비어 있으면 기본값으로 만든다. 바뀐 것과 실제 AdminPassword를 돌려준다.
    """
    config = config or {}
    ini_path = _get_settings_ini_path({"working_dir": working_dir})
    props = _parse_option_settings(ini_path) if ini_path else None
    if props is None:
        return {"changed": False, "unreadable": True}
    ini_admin_pw = props.get("AdminPassword", "")
    changed = False

    if not props:
        props = _initial_settings(config)
        if not props:
            return {"changed": False, "unreadable": True}
        changed = True

    if enforce_remote_access(MODULE_DIR, config, props, props.update):
        changed = True

    # 데몬이 접속할 REST 포트(설정 rest_port, 자동 배정될 수 있다)를 INI에 맞춘다
    rest_port = config_value(config, "rest_port")
    if rest_port and props.get("RESTAPIPort") != str(rest_port):
        props["RESTAPIPort"] = str(rest_port)
        changed = True

    # 데몬은 시작할 때 "비밀번호 자동 생성"이 켜져 있으면 빈 admin_password만 채우고, 꺼져 있으면 비워 둔다.
    # 그래서 config에 없을 수 있다: 그때는 INI 값을 쓰거나 여기서 만든다 (get_launch_command가 데몬에 돌려준다)
    current_admin_pw = props.get("AdminPassword", "")
    if not current_admin_pw:
        current_admin_pw = config_value(config, "admin_password")
        if not current_admin_pw:
            import uuid
            current_admin_pw = uuid.uuid4().hex[:16]
            print("[Palworld] No password from daemon or INI — generated fallback AdminPassword", file=sys.stderr)
        props["AdminPassword"] = current_admin_pw
        changed = True

    if changed:
        if not _write_option_settings(ini_path, props):
            # 저장하지 못했다: INI에 실제로 있는 비밀번호만 데몬에 넘긴다
            print("[Palworld] Failed to write REST policy to PalWorldSettings.ini", file=sys.stderr)
            return {"changed": False, "write_failed": True, "admin_password": ini_admin_pw}
        return {"changed": True, "admin_password": current_admin_pw}
    return {"changed": False, "admin_password": current_admin_pw}


def get_launch_command(config):
    """데몬이 띄울 서버 실행 명령"""
    executable = config.get("server_executable")
    if not executable:
        return {
            "success": False,
            "message": i18n.t("errors.no_executable")
        }

    if not os.path.isfile(executable):
        return {
            "success": False,
            "message": i18n.t("errors.executable_not_found", path=executable)
        }

    port = config.get("port")
    working_dir = config.get("working_dir")
    if not working_dir:
        working_dir = os.path.dirname(os.path.abspath(executable))

    abs_working_dir = os.path.abspath(working_dir)

    # Enforce REST-only policy before launch (미리보기는 INI를 고치지 않는다)
    rest_result = None if config.get("preview") else _enforce_rest_policy(abs_working_dir, config)
    if rest_result and rest_result.get("write_failed"):
        # REST가 꺼진 채 뜨면 데몬이 상태 확인·종료를 못 한다: 띄우지 않고 이유를 알린다
        return {"success": False, "message": i18n.t("errors.rest_policy_write_failed")}
    if rest_result and rest_result.get("unreadable"):
        return _unreadable_settings()

    # 인스턴스 포트가 없으면 게임이 PalWorldSettings.ini PublicPort를 쓴다
    args = [f"--port={port}"] if port else []

    # PalServer.exe는 실제 서버(Shipping-Cmd)를 띄우고 빠지는 런처다. 데몬(saba-runner)이
    # 실제 서버의 PID·종료 코드를 쥐도록 런처가 하는 그대로 실제 서버를 직접 띄운다.
    # 실제 서버 exe가 없으면(다른 배포 형태) 예전처럼 런처를 띄운다.
    program = os.path.abspath(executable)
    real_server = str(safe_join(os.path.dirname(program), "Pal", "Binaries", "Win64",
                                "PalServer-Win64-Shipping-Cmd.exe"))
    if program.lower().endswith(".exe") and os.path.isfile(real_server):
        program = real_server
        args = ["Pal"] + args  # 런처가 붙이는 프로젝트 이름

    result = {
        "success": True,
        "program": program,
        "args": args,
        "working_dir": abs_working_dir,
        "env_vars": {},
    }

    # 실제로 쓰는 REST 비밀번호를 데몬에 돌려준다: 데몬이 module.toml `[protocols.rest] password_setting`에 적는다
    if rest_result and rest_result.get("admin_password"):
        result["rest_credentials"] = {"rest_password": rest_result["admin_password"]}

    return result


def _rest_client(config):
    """데몬의 인스턴스 문맥이 있으면 REST 클라이언트를 만든다."""
    instance_id = config.get("instance_id")
    if not instance_id and not os.environ.get("SABA_HOST_DIR"):
        return None
    return PalworldRestClient(instance_id)


def player_count(config):
    """접속자 수 (module.toml [status] players). 데몬이 켜진 서버에 1분마다 부른다.
    1분 갱신(players_detail 없음)에는 REST를 부르지 않는다: 부를 때마다 서버 로그에 `REST accessed endpoint` 줄이 남는다.
    그때 수는 데몬이 접속·퇴장 줄로 센다(player_join/leave_patterns). 최대 인원만 알려 준다"""
    if not config.get("players_detail"):
        return player_capacity(config)
    client = _rest_client(config)
    if client is None:
        return {"success": False, "message": i18n.t("errors.player_list_failed", error="AdminPassword")}
    try:
        metrics = client.metrics()
        result = {"success": True, "online": int(metrics["currentplayernum"]), "max": int(metrics.get("maxplayernum") or 0)}
    except (RuntimeError, KeyError, TypeError, ValueError) as e:
        return {"success": False, "message": i18n.t("errors.player_list_failed", error=str(e))}
    if result["online"] == 0:
        result["players"] = []
        return result
    # 이름은 공식 REST GET /players: name(게임 안 이름), 비면 accountName. IP·ID는 내지 않는다
    try:
        names = (p.get("name") or p.get("accountName") for p in client.players()["players"])
        result["players"] = [{"name": n} for n in names if n]
    except (RuntimeError, KeyError, TypeError, AttributeError) as e:
        # 이름을 못 읽어도 수는 맞다: 수만 답한다
        print(f"[Palworld] REST players failed: {e}", file=sys.stderr)
    return result


def _rest_shutdown(config):
    """REST로 저장 후 종료를 요청한다. 요청이 들어가면 True."""
    client = _rest_client(config)
    if client is None:
        return False
    try:
        client.save()
    except RuntimeError as e:
        print(f"[Palworld] REST save before shutdown failed: {e}", file=sys.stderr)
    try:
        client.shutdown(i18n.t("messages.shutdown_notice"))
        return True
    except RuntimeError as e:
        print(f"[Palworld] REST shutdown failed: {e}", file=sys.stderr)
        return False


def stop(config):
    """Stop Palworld server.

    Palworld는 콘솔(stdin) 명령을 받지 않으므로 REST로 저장·종료를 요청한다. 기다림·강제 종료·managed·
    요청 불가(`graceful_stop_unavailable`)는 공용 절차(graceful_stop)가 맡는다. 데몬이 준 PID(와 자식)만 다룬다.
    """
    return graceful_stop(config, lambda: _rest_shutdown(config), i18n, module_dir=MODULE_DIR)


def get_credentials(config):
    """게임 설정 파일에서 직접 credential을 읽어 반환합니다.
    Rust daemon이 명령어 실행 전에 호출하여 실제 비밀번호를 얻습니다.
    매번 파일에서 읽으므로 메모리 동기화 문제가 없습니다."""
    ini_path = _get_settings_ini_path(config)
    props = _parse_option_settings(ini_path) if ini_path else {}
    if props is None:
        return _unreadable_settings()
    return {"success": True, "rest_password": props.get("AdminPassword", "")}


def _default_settings(config=None, template=None):
    """새 INI는 모듈에 실린 기본값으로 만든다. 조회 때는 서버에 설치된 기본 파일도 읽는다."""
    defaults = _parse_option_settings(template or os.path.join(MODULE_DIR, "DefaultPalWorldSettings.ini"))
    if defaults and config:
        # 새 INI를 데몬이 다시 읽어도 이 인스턴스의 포트가 기본값으로 돌아가지 않게 한다.
        for key, ini_key in (("port", "PublicPort"), ("rest_port", "RESTAPIPort")):
            port = config_value(config, key)
            if port:
                defaults[ini_key] = str(port)
    return defaults


def _initial_settings(config, template=None):
    """첫 조회와 새 파일 생성은 기존 인스턴스의 접속 설정을 이어받는다. 명시적 초기화에는 쓰지 않는다."""
    defaults = _default_settings(config, template)
    if defaults:
        try:
            _apply_settings(defaults, {key: config_value(config, key) for key in ("server_password", "admin_password")})
        except ValueError:
            return None
    return defaults


def _get_settings_ini_path(config):
    """Resolve path to PalWorldSettings.ini from config."""
    working_dir = config.get("working_dir")
    if not working_dir:
        exe = config.get("server_executable")
        if exe:
            working_dir = os.path.dirname(os.path.abspath(exe))
    if not working_dir:
        return None

    platform_dir = "WindowsServer" if sys.platform == "win32" else "LinuxServer"

    ini_path = str(safe_join(working_dir, "Pal", "Saved", "Config", platform_dir, "PalWorldSettings.ini"))
    return ini_path


class ExtensionMissing(Exception):
    """익스텐션이 없거나 꺼져 있다. reply는 공용 `extension_required` 답 (FUNCTIONS 감싸기가 그대로 돌려준다)"""

    def __init__(self, reply):
        super().__init__(reply["message"])
        self.reply = reply


def _ue4_ini():
    """PalWorldSettings.ini를 읽고 쓰는 ue4-ini 익스텐션. 없어도 모듈은 답하고, INI를 만지는 함수만 extension_required로 답한다"""
    ue4_ini, missing = load_extension(i18n, "ue4-ini")
    if missing:
        raise ExtensionMissing(missing)
    return ue4_ini


# PalWorldSettings.ini에서 설정이 든 섹션
_SECTION = "[/Script/Pal.PalGameWorldSettings]"


def _legacy_options(ue4_ini, ini_path):
    """0.1.12는 중간에 읽기를 멈춰도 앞쪽 값만 돌려준다. 원문의 모든 키가 순서대로 한 번씩 있어야 한다."""
    props = ue4_ini.parse_option_settings(ini_path, _SECTION)
    if not os.path.isfile(ini_path):
        return props
    with open(ini_path, "rb") as f:
        raw = f.read()
    if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        text = raw.decode("utf-16")
    elif raw.startswith(b"\xef\xbb\xbf"):
        text = raw.decode("utf-8-sig")
    else:
        text = raw.decode("utf-8", errors="replace")  # 값은 확장이 읽는다. 여기서는 구분자와 키만 검사한다.
    active = found = False
    field = re.compile(r'\s*(\w+)=(?:"(?:[^"\\]|\\.)*"|\([^()]*\)|[^,()"=]*)(?:,|$)')
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("["):
            active = line == _SECTION
        elif active and re.match(r"OptionSettings\s*=", line):
            if found or not (line.startswith("OptionSettings=(") and line.endswith(")")):
                return None
            found = True
            body = line[len("OptionSettings=("):-1].strip()
            pos = 0
            for key in props:
                match = field.match(body, pos)
                if not match or match[1] != key:
                    return None
                pos = match.end()
            if pos != len(body):
                return None
    return props if found or not props else None


def _parse_option_settings(ini_path):
    """빈 설정은 {}, 읽지 못한 파일은 None. 손상된 파일을 기본값으로 덮지 않는다."""
    # 예전 ue4_ini가 교체 도중 남긴 원본이다. 새 설정을 쓰면 확장이 복구 직후 그 위에 덮어쓴다.
    if not os.path.exists(ini_path) and os.path.isfile(f"{ini_path}.saba-bak"):
        return None
    ue4_ini = _ue4_ini()
    try:
        if hasattr(ue4_ini, "read_option_settings"):
            return ue4_ini.read_option_settings(ini_path, _SECTION)
        return _legacy_options(ue4_ini, ini_path)
    except PathOutside:
        raise
    except (OSError, ValueError):
        return None


def _write_option_settings(ini_path, props):
    ue4_ini = _ue4_ini()
    # 값 모양이 아니라 module.toml 필드 종류로 따옴표를 정한다: 숫자뿐인 비밀번호도 문자열, 열거형은 따옴표 없이
    keys, types = setting_file_keys(MODULE_DIR), load_setting_types(MODULE_DIR)
    quoted = {k for name, k in keys.items() if types.get(name) in ("text", "password")} - set(_LIST_KEYS)
    bare = {k for name, k in keys.items() if types.get(name) == "select"} | set(_LIST_KEYS)
    return ue4_ini.write_option_settings(ini_path, props, _SECTION, quoted_keys=quoted, bare_keys=bare)


def validate(config):
    """Validate prerequisites before starting Palworld server."""
    issues = []
    executable = config.get("server_executable")

    # 실행 파일 검사
    if not executable:
        issues.append({
            "code": "NO_EXECUTABLE",
            "severity": "critical",
            "message": i18n.t("validate.no_executable"),
            "solution": i18n.t("validate.no_executable_hint"),
        })
    elif not os.path.isfile(executable):
        issues.append({
            "code": "EXECUTABLE_NOT_FOUND",
            "severity": "critical",
            "message": i18n.t("validate.executable_not_found", path=executable),
            "solution": i18n.t("validate.executable_not_found_hint"),
        })

    working_dir = config.get("working_dir")
    if not working_dir and executable:
        working_dir = os.path.dirname(os.path.abspath(executable))
    if working_dir and not os.path.isdir(working_dir):
        try:
            os.makedirs(working_dir, exist_ok=True)
        except OSError:
            issues.append({
                "code": "WORKING_DIR_ERROR",
                "severity": "critical",
                "message": i18n.t("validate.cannot_create_dir", path=working_dir),
                "solution": i18n.t("validate.cannot_create_dir_hint"),
            })

    ini_path = _get_settings_ini_path(config)
    settings_exist = ini_path and os.path.isfile(ini_path)

    return {
        "success": len([i for i in issues if i["severity"] == "critical"]) == 0,
        "issues": issues,
        "settings_file_exists": settings_exist,
    }


# 목록 값 INI 키 → 항목 따옴표. 화면에서는 쉼표로 적고("PALBOX,RepairBench"),
# INI에는 괄호 목록으로 쓴다: DenyTechnologyList=("PALBOX","RepairBench"). 새 목록 키는 여기 한 줄만 추가
_LIST_KEYS = {
    "DenyTechnologyList": '"',
    "CrossplayPlatforms": "",  # 플랫폼 이름은 열거형이라 따옴표 없이: (Steam,Xbox,PS5,Mac)
}


# 목록 항목(기술·플랫폼 이름)에 쓸 수 있는 글자. 목록은 따옴표 없이 OptionSettings 줄에 들어가므로
# `,` `=` `(` `)` `"`가 들어가면 AdminPassword 같은 다른 키를 만들어 낸다
_LIST_ITEM = re.compile(r"[A-Za-z0-9_.\-]+")


def _to_ini_list(value, quote):
    """"a, b" → ("a","b"). 괄호 목록으로 적어도 항목을 다시 검사한다. 빈 값은 빈 값.
    항목에 허용하지 않는 글자가 있으면 ValueError"""
    text = str(value).strip()
    if text.startswith("(") and text.endswith(")"):
        text = text[1:-1].strip()
    if not text:
        return text
    items = [item.strip().strip('"') for item in text.split(",")]
    items = [item for item in items if item]
    if not all(_LIST_ITEM.fullmatch(item) for item in items):
        raise ValueError("invalid list item")
    return "(" + ",".join(f"{quote}{item}{quote}" for item in items) + ")"


def _from_ini_list(value):
    """("a","b") → a,b"""
    text = str(value).strip()
    if text.startswith("(") and text.endswith(")"):
        text = text[1:-1]
    return ",".join(item.strip().strip('"') for item in text.split(",") if item.strip().strip('"'))


def _apply_settings(props, settings):
    """saba-chan 설정 키를 INI 값으로 바꿔 `props`에 넣고, 바꾼 INI 키 목록을 돌려준다.
    module.toml file_key가 없는 키(데몬 내부 필드 등)는 건너뛴다"""
    keys = setting_file_keys(MODULE_DIR)
    updated_keys = []
    for key, value in (settings or {}).items():
        ini_key = keys.get(key)
        if ini_key is None or value is None:
            continue
        # 줄바꿈이 든 값은 거절한다(ValueError): 다른 키를 만들어 내거나 파일을 깨뜨린다
        value = format_setting(value, true="True", false="False", name=key)
        if ini_key in _LIST_KEYS:
            value = _to_ini_list(value, _LIST_KEYS[ini_key])
        props[ini_key] = value
        updated_keys.append(ini_key)
    return updated_keys


def configure(config):
    """Apply settings to PalWorldSettings.ini."""
    settings = config.get("settings", {})
    if not settings:
        return {"success": False, "message": i18n.t("errors.no_settings")}

    ini_path = _get_settings_ini_path(config)
    if not ini_path:
        return {"success": False, "message": i18n.t("errors.no_server_dir")}

    props = _parse_option_settings(ini_path)
    if props == {}:
        props = _initial_settings(config)
    if not props:
        return _unreadable_settings()
    try:
        updated_keys = _apply_settings(props, settings)
    except ValueError:
        return {"success": False, "error_code": "settings_invalid_value",
                "message": i18n.t("errors.settings_invalid_value")}

    # 원격 접속 값은 사바쨩이 정한다(module.toml [remote_access]): 손으로 바꾼 INI라도 저장할 때 되돌린다
    props.update(remote_access_values(MODULE_DIR, config))
    try:
        ok = _write_option_settings(ini_path, props)
    except OSError:
        ok = False
    if not ok:
        return {"success": False, "error_code": "settings_write_failed",
                "message": i18n.t("errors.settings_write_failed")}
    return {
        "success": True,
        "message": i18n.t("messages.settings_updated"),
        "updated_keys": updated_keys,
    }


def _settings_from_ini(ini_props):
    """PalWorldSettings.ini 값 {INI 키: 문자열} → {설정 이름: 값}. 설정 화면에 없는 키는 뺀다"""
    reverse_map = {v: k for k, v in setting_file_keys(MODULE_DIR).items()}
    types = load_setting_types(MODULE_DIR)
    settings = {}
    for ini_key, raw_value in ini_props.items():
        saba_key = reverse_map.get(ini_key)
        if saba_key is None:
            continue
        if ini_key in _LIST_KEYS:
            settings[saba_key] = _from_ini_list(raw_value)
            continue
        settings[saba_key] = coerce_setting(raw_value, types.get(saba_key))
    return settings


def _server_exe_name():
    return "PalServer.exe" if sys.platform == "win32" else "PalServer.sh"


def import_settings(config):
    """PalWorldSettings.ini → {설정 이름: 값} (가져오기·live 설정)"""
    result = read_properties(config)
    if not result.get("success"):
        return result
    settings = result.get("properties", {})
    imported = {"success": True, "settings": settings}
    if config.get("migration_import") and config.get("working_dir"):
        name = _server_exe_name()
        if safe_join(config["working_dir"], name).is_file():
            imported["executable_path"] = name
    if not settings:
        imported["message"] = i18n.t("messages.no_properties_found")
    return imported


def config_files(config):
    """사바쨩이 고칠 수 있는 게임 설정 파일 (가져온 서버를 해제할 때 데몬이 가져오기 전 내용으로 되돌린다)"""
    ini_path = _get_settings_ini_path(config)
    if not ini_path:
        return {"success": False, "message": i18n.t("errors.no_server_dir")}
    return {"success": True, "files": [ini_path]}


def read_properties(config):
    """PalWorldSettings.ini → {설정 이름: 값}. 파일이 없으면 서버 폴더의 DefaultPalWorldSettings.ini"""
    ini_path = _get_settings_ini_path(config)
    if not ini_path:
        return {"success": False, "message": i18n.t("errors.no_server_dir")}

    exists = os.path.isfile(ini_path)
    props = _parse_option_settings(ini_path)
    if props is None:
        return _unreadable_settings()
    if not exists:
        working_dir = config.get("working_dir") or os.path.dirname(os.path.abspath(config["server_executable"]))
        ini_path = str(safe_join(working_dir, "DefaultPalWorldSettings.ini"))
        if not os.path.isfile(ini_path):
            return {"success": True, "exists": False, "properties": {}, "message": i18n.t("errors.settings_not_found")}

        props = _initial_settings(config, ini_path)
        if props is None:
            return _unreadable_settings()
    result = {"success": True, "exists": exists, "properties": _settings_from_ini(props)}
    if not exists:
        result["message"] = i18n.t("messages.using_defaults")
    return result


def reset_properties(config):
    """Reset PalWorldSettings.ini to factory defaults (preserves world data)."""
    ini_path = _get_settings_ini_path(config)
    if not ini_path:
        return {"success": False, "message": i18n.t("reset.no_path")}

    if not os.path.isfile(ini_path):
        return {"success": False, "message": i18n.t("reset.not_found")}

    current = _parse_option_settings(ini_path)
    defaults = _default_settings(config)
    if current is None or not defaults:
        return _unreadable_settings()
    # 데몬이 REST에 붙이는 비밀번호도 유지한다.
    admin_password = current.get("AdminPassword")
    if admin_password:
        defaults["AdminPassword"] = admin_password
    ok = _write_option_settings(ini_path, defaults)
    return {
        "success": ok,
        "message": i18n.t("reset.settings_success") if ok else i18n.t("reset.settings_failed"),
    }


_RESET_SCOPE = "settings"


def reset_server(config):
    """설정만 기본값으로 되돌린다. 월드와 세이브는 유지한다."""
    if config.get("scope", _RESET_SCOPE) != _RESET_SCOPE:
        return {"success": False, "message": i18n.t("errors.unknown_reset_scope", scope=config["scope"])}
    return reset_properties(config)


def reset_preview(config):
    """초기화 확인 창에 보일 것 (데몬 `GET /server/reset`): 설정 파일 하나를 기본값으로 되돌리고 월드는 남는다"""
    ini_path = _get_settings_ini_path(config)
    if not ini_path:
        return {"success": False, "message": i18n.t("reset.no_path")}
    item = {"label": i18n.t("reset.items.settings"), "paths": [ini_path]}
    return {"success": True, "scopes": [{"id": _RESET_SCOPE, "items": [item], "note": i18n.t("reset.description")}]}


def backup_paths(config):
    """백업할 세이브 (데몬 `[backup] hook`): `Pal/Saved/SaveGames/<번호>/<월드>/` 안의 항목 전부.
    다만 게임이 월드 폴더 안에 쌓는 자동 백업 `backup/`(bIsUseBackupSaveData)은 뺀다.
    설정 폴더(`Pal/Saved/Config`)는 module.toml `paths`에 있다."""
    saves = safe_join(config.get("working_dir") or "", "Pal", "Saved", "SaveGames")
    try:
        return {"success": True, "paths": _save_entries(saves)}
    except OSError as e:
        return {"success": False, "message": i18n.t("errors.backup_paths_failed", error=str(e))}


def _snapshot_time(stamp, path):
    """스냅샷 시각: 게임이 폴더 이름에 적은 시각(YYYY.MM.DD-HH.MM.SS, 이 PC 시간대). 읽지 못하면 폴더 수정 시각.
    수정 시각은 복사·압축 해제로 바뀌어 순서가 뒤집힐 수 있다"""
    import time
    try:
        return int(time.mktime(time.strptime(stamp, "%Y.%m.%d-%H.%M.%S")))
    except (ValueError, OverflowError):
        return int(os.path.getmtime(path))


def backup_snapshots(config):
    """게임이 스스로 만든 월드 자동 백업 (데몬 `[backup] snapshots`): `SaveGames/<번호>/<월드>/backup/world/<시각>/`.
    새것부터. 스냅샷 안의 항목(Level.sav, Players/ …)은 월드 폴더의 같은 이름 자리로 돌아간다.
    `folder`는 사바쨩에서 지울 때 없앨 그 스냅샷 폴더다"""
    saves = safe_join(config.get("working_dir") or "", "Pal", "Saved", "SaveGames")
    try:
        snapshots = []
        for slot in list_dir(saves):
            slot_path = safe_join(saves, slot)
            if not os.path.isdir(slot_path):
                continue
            for world in list_dir(slot_path):
                world_path = safe_join(slot_path, world)
                kept = safe_join(world_path, "backup", "world")
                if not os.path.isdir(kept):
                    continue
                for stamp in list_dir(kept):
                    snap = safe_join(kept, stamp)
                    if not os.path.isdir(snap):
                        continue
                    entries = list_dir(snap)
                    if not entries:
                        continue
                    snapshots.append({
                        "id": f"{slot}/{world}/{stamp}",
                        "created": _snapshot_time(stamp, snap),
                        "folder": str(snap),
                        "paths": [{"from": str(safe_join(snap, name)), "to": str(safe_join(world_path, name))}
                                  for name in entries],
                    })
        # 게임이 적은 시각 순 (CLI·GUI의 "가장 최근"과 데몬의 기본 선택이 같은 것을 고른다)
        snapshots.sort(key=lambda s: s["created"], reverse=True)
        return {"success": True, "snapshots": snapshots}
    except OSError as e:
        return {"success": False, "message": i18n.t("errors.backup_paths_failed", error=str(e))}


def _save_entries(saves):
    paths = []
    for slot in list_dir(saves):
        slot_path = safe_join(saves, slot)
        if not os.path.isdir(slot_path):
            paths.append(str(slot_path))
            continue
        for world in list_dir(slot_path):
            world_path = safe_join(slot_path, world)
            if not os.path.isdir(world_path):
                paths.append(str(world_path))
                continue
            paths.extend(str(safe_join(world_path, name)) for name in list_dir(world_path)
                         if name.lower() != "backup")
    return paths



def diagnose_log(config):
    """서버 로그 진단. 규칙은 module.toml [[diagnose]], 콘솔 줄이 없을 때 읽을 파일은 [launch] diagnose_files"""
    return daemon_rcon.diagnose_log(config, MODULE_DIR, i18n)


def install_server(config):
    """Install Palworld dedicated server via the SteamCMD extension (app_id는 module.toml [install]).

    익스텐션이 없거나 꺼져 있으면(import 가드) `extension_required`로 답해 데몬이 켜기를 안내한다.
    """
    install_dir = config.get("install_dir", "")
    if not install_dir:
        return {"success": False, "message": i18n.t("errors.no_install_dir")}

    steamcmd, missing = load_extension(i18n, "steamcmd")
    if missing:
        return missing
    result = steamcmd.install_for_module(MODULE_DIR, install_dir, executable=_server_exe_name())

    if result.get("success"):
        # 프로비저닝 마지막 단계: 기본 설정으로 PalWorldSettings.ini 생성.
        # 서버를 한 번도 실행하지 않으면 INI가 비어있어 REST API가 활성화되지 않음.
        # 기본 값 + 사바쨩이 정하는 원격 접속 값(module.toml [remote_access])을 미리 기록한다.
        try:
            ini_path = _get_settings_ini_path({"working_dir": install_dir})
            os.makedirs(os.path.dirname(ini_path), exist_ok=True)

            # 업데이트도 install_server를 다시 부른다: 사용자가 채운 INI는 그대로 둔다
            current = _parse_option_settings(ini_path)
            if current is None:
                return _unreadable_settings()
            if not current:
                defaults = _initial_settings(config)
                if not defaults:
                    return _unreadable_settings()
                # 만들 때 고른 설정(이름·비밀번호·인원·포트 등)을 처음 값으로
                _apply_settings(defaults, config.get("settings"))
                defaults.update(remote_access_values(MODULE_DIR, config))
                if not _write_option_settings(ini_path, defaults):
                    print("[Palworld] Provisioning: failed to write default INI", file=sys.stderr)
                    return {"success": False, "error_code": "settings_write_failed",
                            "message": i18n.t("errors.settings_write_failed")}
        except (PathOutside, ExtensionMissing):
            raise
        except Exception as e:
            print(
                f"[Palworld] Provisioning: failed to write default INI: {e}",
                file=sys.stderr,
            )
            return {"success": False, "error_code": "settings_write_failed",
                    "message": i18n.t("errors.settings_write_failed")}

    return result


def command(config):
    """method = "module" 명령(kick·ban·unban)을 REST로 실행한다.
    method = "rest" 명령은 module.toml 정의대로 데몬이 직접 보내므로 여기 오지 않는다"""
    try:
        command_text = config.get("command")
        args = config.get("args", {})
        if not command_text:
            return {"success": False, "message": i18n.t("errors.no_command")}
        client = _rest_client(config)
        if client is None:
            return {"success": False, "message": i18n.t("errors.no_instance_id")}

        command_lower = command_text.lower()
        if command_lower not in ("kick", "ban", "unban"):
            return {"success": False, "message": i18n.t("errors.unknown_command", command=command_lower)}

        # 닉네임을 SteamID로 바꾼다
        player_input = args.get("userid")
        if player_input:
            success, result = resolve_player_id(client.instance_id, player_input, allow_partial=command_lower == "unban")
            if success:
                args = {**args, "userid": result}
            elif command_lower != "unban":
                # unban은 오프라인일 수 있으므로 실패해도 진행
                return {"success": False, "message": result}
            else:
                print(f"[Palworld] Player lookup failed for unban, using original: {player_input}", file=sys.stderr)

        return execute_command_via_rest(client, command_lower, args)

    except PathOutside:
        raise
    except Exception as e:
        traceback.print_exc()
        return {
            "success": False,
            "message": i18n.t("errors.command_failed", error=str(e))
        }


def execute_command_via_rest(client, command_lower, args):
    """kick·ban·unban을 보내고 데몬의 답에 결과 문구를 붙인다. 사유를 주지 않으면 기본 사유(locales)"""
    userid = args.get("userid")
    if not userid:
        return {"success": False, "message": i18n.t("errors.userid_required")}
    try:
        if command_lower == "kick":
            result = client.kick(userid, args.get("message") or i18n.t("messages.kick_reason"))
        elif command_lower == "ban":
            result = client.ban(userid, args.get("message") or i18n.t("messages.ban_reason"))
        else:
            result = client.unban(userid)
    except RestError as e:
        print(f"[Palworld] REST {command_lower} failed: {e}", file=sys.stderr)
        result = {"success": False, "message": i18n.t("errors.command_failed", error=str(e))}
        if e.error_code:
            result["error_code"] = e.error_code
        return result
    return {**result, "success": True, "protocol": "rest", "message": i18n.t("messages.command_executed", command=command_lower)}


def send_chat(config):
    """디스코드 → 게임 채팅 (`[extensions.saba-core] chat_send`). 콘솔 입력이 없어 REST 공지로 이름·본문을 알린다"""
    message = f"{config.get('chat_name', '')}: {config.get('chat_text', '')}"
    return chat_reply(lambda: PalworldRestClient(config.get("instance_id", "")).announce(message), i18n)


# Function dispatch table (matches daemon's expected interface)
FUNCTIONS = {
    "stop": stop,
    "command": command,
    "send_chat": send_chat,
    "get_launch_command": get_launch_command,
    "get_credentials": get_credentials,
    "validate": validate,
    "configure": configure,
    "read_properties": read_properties,
    "import_settings": import_settings,
    "config_files": config_files,
    "reset_properties": reset_properties,
    "reset_server": reset_server,
    "reset_preview": reset_preview,
    "diagnose_log": diagnose_log,
    "install_server": install_server,
    "player_count": player_count,
    "backup_paths": backup_paths,
    "backup_snapshots": backup_snapshots,
}


def _answering_missing_extension(fn):
    """익스텐션이 꺼져 있으면 예외 대신 `extension_required`로 답한다 (데몬이 설치 안내를 띄운다)"""
    def call(config):
        try:
            return fn(config)
        except ExtensionMissing as e:
            return e.reply
    return call


if __name__ == "__main__":
    # 공용 진입점: 깨진 stdin·모르는 함수·함수 안의 예외도 JSON으로 답하고 종료 코드 0을 지킨다
    from daemon_rcon import run_lifecycle
    run_lifecycle({name: _answering_missing_extension(fn) for name, fn in FUNCTIONS.items()})
