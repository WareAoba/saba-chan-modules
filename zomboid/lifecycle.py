#!/usr/bin/env python3
"""
Project Zomboid 서버 모듈 진입점. 데몬이 부르는 함수는 맨 아래 FUNCTIONS 표에 있다.

- 동봉 JRE(jre64)와 공식 실행 스크립트의 classpath로 띄운다
- 설정은 설치 폴더 밖 <데이터 폴더>/Server/<servername>.ini에 있다
- 관리 시작이면 콘솔(stdin)로, 아니면 데몬이 정한 포트·비밀번호의 RCON으로 명령을 보낸다
"""

import sys
import os
import re
import math
import sqlite3
from pathlib import Path


MODULE_DIR = os.path.dirname(os.path.abspath(__file__))

from i18n import I18n

import daemon_rcon
from daemon_rcon import (COMPACT_OBJECT_HEADERS, PathOutside, safe_join, safe_name, daemon_stdin_command, enforce_remote_access,
                         graceful_stop, java_heap, java_release_major, list_dir, load_extension, module_manifest, player_capacity, rcon_access,
                         read_key_values, remote_access_values, request_console, request_terminate,
                         delete_paths, setting_default, setting_defaults_to_file, setting_fields, stop_command,
                         settings_from_file, settings_to_file, update_key_values)

i18n = I18n(MODULE_DIR)


def _server_name(config):
    """서버 이름 (-servername). 칸을 비우면 module.toml 기본값(PZ 기본 프로필 servertest)"""
    name = config.get("server_name") or setting_default(MODULE_DIR, "server_name")
    if not safe_name(name):
        raise PathOutside(name)
    return name


def _cache_dir(config):
    """인스턴스 데이터 폴더 설정 (자리표시자가 남아 있으면 없는 것으로 본다)"""
    cache_dir = str(config.get("cache_dir") or "")
    return cache_dir if cache_dir and "{" not in cache_dir else ""


def _legacy_config_dir(config):
    """예전 인스턴스의 config_dir. cache_dir이 있으면 쓰지 않는다. 끝의 구분자는 떼어 낸다"""
    if _cache_dir(config):
        return ""
    raw = str(config.get("config_dir") or "")
    return os.path.normpath(raw) if raw else ""


def _legacy_layout(config):
    """예전 config_dir을 (데이터 폴더, ini 폴더)로 푼다. 없으면 None.

    config_dir은 ini가 있는 폴더(<데이터 폴더>/Server)이거나 데이터 폴더 자체(…/Zomboid,
    ini는 그 아래 Server/)였다. 이름이 Server가 아니어도 아래에 Server/ 폴더가 있으면 데이터 폴더로 본다.
    """
    legacy = _legacy_config_dir(config)
    if not legacy:
        return None
    if os.path.basename(legacy).lower() == "server":
        return os.path.dirname(legacy), legacy
    # 게임은 언제나 <데이터 폴더>/Server/ 를 읽는다: Server/ 폴더가 있으면 그쪽이 맞다
    # (예전 버그로 데이터 폴더 바로 아래 남은 <이름>.ini는 게임이 읽지 않는 파일이다)
    server_dir = os.path.join(legacy, "Server")
    if os.path.isdir(server_dir):
        return legacy, server_dir
    return legacy, legacy


def _zomboid_home(config):
    """PZ 데이터 폴더 (-cachedir): ini, 세이브, 콘솔 로그가 여기 있다.

    `cache_dir` 설정이 있으면 그 폴더(새 인스턴스는 인스턴스마다 따로 받는다),
    없으면 PZ 기본값인 ~/Zomboid (이전에 만든 인스턴스와 가져온 서버).
    """
    cache_dir = _cache_dir(config)
    if cache_dir:
        return cache_dir
    layout = _legacy_layout(config)
    if layout:
        return layout[0]
    data_home = str(config.get("data_home") or "")
    if data_home and "{" not in data_home:
        return data_home
    if sys.platform == "win32":
        return os.path.join(os.environ.get("USERPROFILE", ""), "Zomboid")
    return os.path.join(os.path.expanduser("~"), "Zomboid")


class IniManager:
    """Read/write Project Zomboid server INI files.
    
    PZ uses a simple key=value format (one per line), no sections.
    Comments start with # and should be preserved.
    """

    @staticmethod
    def get_ini_path(config):
        """Determine the path to {servername}.ini."""
        server_name = _server_name(config)
        # 예전 인스턴스: config_dir 바로 아래에 ini가 있다 (cache_dir이 있으면 그쪽이 우선)
        layout = _legacy_layout(config)
        if layout:
            if layout[0] != layout[1]:
                return str(safe_join(layout[0], os.path.basename(layout[1]), f"{server_name}.ini"))
            return str(safe_join(layout[0], f"{server_name}.ini"))
        return str(safe_join(_zomboid_home(config), "Server", f"{server_name}.ini"))

    @staticmethod
    def read(ini_path):
        """Read an INI file and return {key: value} dict. 값은 첫 "=" 뒤를 그대로 둔다(비밀번호의 앞뒤 공백도 값이다).
        인코딩 추측(UTF-8 → cp949 → 로캘, PZ·메모장이 ANSI로 쓴 파일)은 공용 read_key_values가 한다"""
        if not os.path.exists(ini_path):
            return {}
        return read_key_values(ini_path)

    @staticmethod
    def update(ini_path, updates):
        """주어진 키만 고친다. 주석·순서·다른 키·원래 인코딩은 그대로 두고, 없는 키는 끝에 붙이며, 파일이 없으면 만든다"""
        os.makedirs(os.path.dirname(ini_path), exist_ok=True)
        update_key_values(ini_path, updates)

    write = update


def _find_server_dir(config):
    """Resolve the server installation directory.
    
    Checks multiple config keys:
      - executable_path: user-configured full path (from module settings)
      - server_executable: instance executable path (from Rust daemon)
      - working_dir: explicit working directory
    """
    # Check executable_path (module settings) first
    executable = config.get("executable_path", "")
    if executable and os.path.exists(executable):
        return os.path.dirname(os.path.abspath(executable))
    
    # Fallback: server_executable (Rust daemon sends instance.executable_path as this key)
    server_exe = config.get("server_executable", "")
    if server_exe and os.path.exists(server_exe):
        return os.path.dirname(os.path.abspath(server_exe))
    
    working_dir = config.get("working_dir", "")
    if working_dir and os.path.isdir(working_dir):
        return working_dir
    
    return ""


# 배치/쉘 스크립트 파싱으로 JVM 실행 정보 추출

def _find_launch_script(server_dir):
    """서버 디렉토리에서 공식 실행 스크립트를 찾습니다."""
    if not server_dir:
        return None
    if sys.platform == "win32":
        candidates = [
            os.path.join(server_dir, "StartServer64.bat"),
            os.path.join(server_dir, "StartServer64_nosteam.bat"),
            os.path.join(server_dir, "StartServer.bat"),
        ]
    else:
        candidates = [
            os.path.join(server_dir, "start-server.sh"),
            os.path.join(server_dir, "StartServer.sh"),
        ]
    for path in candidates:
        if os.path.isfile(path):
            return path
    return None


def _parse_launch_script(script_path):
    """배치/쉘 스크립트를 파싱하여 JVM 실행 정보를 추출합니다.

    Returns dict:
        java_exe:    str   — JRE 상대 경로 (e.g. "jre64/bin/java.exe")
        classpath:   str   — classpath 문자열
        jvm_flags:   list  — -D, -XX, -Xms, -Xmx 등 JVM 플래그
        main_class:  str   — 메인 클래스 (e.g. "zombie.network.GameServer")
        extra_args:  list  — main_class 뒤 인자 (e.g. ["-statistic", "0"])
        memory:      tuple — (Xms, Xmx) 원본 문자열 (e.g. ("16g", "16g"))
    또는 파싱 실패 시 None.
    """
    if not script_path or not os.path.isfile(script_path):
        return None

    try:
        with open(script_path, "r", encoding="utf-8", errors="replace") as f:
            content = f.read()
    except PathOutside:
        raise
    except Exception:
        return None

    is_bat = script_path.lower().endswith(".bat")
    variables = {}  # SET 변수 저장

    if is_bat:
        return _parse_bat(content, variables)
    else:
        return _parse_sh(content, variables)


def _parse_bat(content, variables):
    """Windows .bat 파일에서 Java 실행 명령을 파싱합니다."""
    # SET 변수 (SET PZ_CLASSPATH=..., SET JAVA_HOME=... 등)
    for m in re.finditer(r'(?im)^\s*SET\s+(\w+)=(.+)$', content):
        variables[m.group(1).strip()] = m.group(2).strip()
    for m in re.finditer(r'(?im)^\s*SET\s+"(\w+)=([^"\r\n]*)"', content):  # set "VAR=값"
        variables[m.group(1)] = m.group(2).strip()

    # "java" 또는 "java.exe"가 든 첫 실행 행 (SET, REM, PAUSE 등 명령은 건너뛴다)
    java_line = None
    for line in content.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        bare = stripped.lstrip("@").strip()
        if re.match(r'(?i)^(SET|REM|PAUSE|ECHO|CD|SETLOCAL|ENDLOCAL|IF|GOTO|CALL)\b', bare):
            continue
        if re.search(r'java(?:\.exe)?\b', bare, re.IGNORECASE):
            java_line = bare
            break

    if not java_line:
        return None

    # 변수 치환 (%VAR%)
    def expand_var(m):
        name = m.group(1)
        return variables.get(name, m.group(0))
    java_line = re.sub(r'%(\w+)%', expand_var, java_line)
    # %~dp0 = 스크립트 폴더 (= 서버 폴더, 상대 경로와 같다)
    java_line = re.sub(r'(?i)%~dp0', '', java_line)
    # 후행 %1 %2 등 제거
    java_line = re.sub(r'%\d+', '', java_line).strip()

    return _parse_java_cmdline(java_line)


def _parse_sh(content, variables):
    """Linux .sh 파일에서 Java 실행 명령을 파싱합니다."""
    # 변수 (export VAR=..., VAR=...)
    for m in re.finditer(r'(?m)^(?:export\s+)?(\w+)=["\'"]?([^"\'"\n]+)', content):
        variables[m.group(1).strip()] = m.group(2).strip()

    java_line = None
    for line in content.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if re.search(r'java\b', stripped, re.IGNORECASE):
            java_line = stripped
            break

    if not java_line:
        return None

    # exec 접두사 제거
    java_line = re.sub(r'^exec\s+', '', java_line).strip()

    # 변수 치환 ($VAR, ${VAR})
    def expand_var(m):
        name = m.group(1) or m.group(2)
        return variables.get(name, m.group(0))
    java_line = re.sub(r'\$\{(\w+)\}|\$(\w+)', expand_var, java_line)
    # 후행 "$@" "$1" 등 제거
    java_line = re.sub(r'"\$[@\d]+"|\$[@\d]+', '', java_line).strip()

    return _parse_java_cmdline(java_line)


def _parse_java_cmdline(cmdline):
    """java 명령행 문자열을 파싱하여 구조화된 정보를 반환합니다."""
    # 따옴표 안의 java 경로 추출
    m = re.match(r'^"([^"]+)"\s*(.*)$', cmdline)
    if m:
        java_exe = m.group(1).strip()
        rest = m.group(2)
    else:
        parts = cmdline.split(None, 1)
        java_exe = parts[0].strip('"')
        rest = parts[1] if len(parts) > 1 else ""

    # 경로 정규화 (.\jre64\bin\java.exe → jre64/bin/java.exe)
    java_exe = java_exe.replace("\\", "/").removeprefix("./")

    # 토큰 분리 (따옴표 인식)
    tokens = []
    for tok in re.finditer(r'"[^"]*"|[^\s]+', rest):
        tokens.append(tok.group().strip('"'))

    jvm_flags = []
    classpath = ""
    main_class = ""
    extra_args = []
    memory = (None, None)

    i = 0
    found_main = False
    while i < len(tokens):
        tok = tokens[i]
        if found_main:
            extra_args.append(tok)
        elif tok == "-cp" or tok == "-classpath":
            if i + 1 < len(tokens):
                classpath = tokens[i + 1]
                i += 1
        elif tok.startswith("-Xms"):
            jvm_flags.append(tok)
            xms = tok[4:]
            memory = (xms, memory[1])
        elif tok.startswith("-Xmx"):
            jvm_flags.append(tok)
            xmx = tok[4:]
            memory = (memory[0], xmx)
        elif tok.startswith("-"):
            jvm_flags.append(tok)
        else:
            # 첫 번째 비-플래그 토큰이 메인 클래스
            main_class = tok
            found_main = True
        i += 1

    if not main_class:
        return None

    return {
        "java_exe": java_exe,
        "classpath": classpath,
        "jvm_flags": jvm_flags,
        "main_class": main_class,
        "extra_args": extra_args,
        "memory": memory,
    }


# 스크립트가 실행할 때 입력받던 값처럼 사바쨩이 채울 수 없는 변수 (%RAM%, $RAM, ${RAM})
_UNRESOLVED_RE = re.compile(r"%[^%\s]+%|\$\{?\w+")


def _known_game_args(args):
    """메인 클래스 뒤 인자에서 값을 모르는 변수가 남은 것을 뺀다. 값 자리였으면 그 옵션(-adminusername 등)도 함께"""
    out = []
    for arg in args:
        if _UNRESOLVED_RE.search(arg):
            if out and out[-1].startswith("-") and not _UNRESOLVED_RE.search(out[-1]):
                out.pop()
            continue
        out.append(arg)
    return out


def _bundled_java(server_dir, path):
    java = Path(server_dir, path).resolve()
    return str(java) if java.is_relative_to(Path(server_dir).resolve()) and java.is_file() else None


def _usable_classpath(server_dir, info, separator):
    """설치 폴더를 기준으로 JAR, 와일드카드 또는 메인 클래스가 있는 디렉터리를 확인한다."""
    classpath = info["classpath"]
    if not classpath or _UNRESOLVED_RE.search(classpath):
        return False
    main = info["main_class"].replace(".", "/") + ".class"
    for entry in classpath.split(separator):
        path = Path(server_dir, entry)
        if path.name == "*":
            if any(p.is_file() for p in path.parent.glob("*.jar")):
                return True
        elif path.is_file() or (path / main).is_file():
            return True
    return False


def _parse_launch_info(config, server_dir):
    """배치/쉘 스크립트를 파싱하여 실행 정보를 반환합니다.
    
    파싱 성공 시 dict, 실패 시 None (폴백 로직 사용).
    반환 dict에는 절대 경로가 설정됩니다.
    """
    script = _find_launch_script(server_dir)
    if not script:
        return None

    info = _parse_launch_script(script)
    if not info:
        return None

    # java_exe 절대 경로 해석
    java_abs = _bundled_java(server_dir, info["java_exe"])
    if not java_abs:
        # 파싱된 경로에 파일이 없으면 기존 탐색으로 폴백
        return None
    info["java_exe_abs"] = java_abs
    if not _usable_classpath(server_dir, info, ";" if script.lower().endswith(".bat") else ":"):
        info["classpath"] = ""

    return info


# 폴백 헬퍼 (배치파일 파싱 실패 시 사용)

def _find_java(server_dir):
    """Find the bundled Java executable within the PZ server directory."""
    if not server_dir:
        return None
    
    # PZ bundles its own JRE in jre64/bin/ (Windows) or jre64/bin/ (Linux)
    executable = "java.exe" if sys.platform == "win32" else "java"
    for jre in ("jre64", "jre"):
        java_path = _bundled_java(server_dir, Path(jre, "bin", executable))
        if java_path:
            return java_path
    
    return None


def _coh_flags(java_path, flags):
    """동봉 JRE가 Java 25 이상이면 Compact Object Headers(JEP 519, 힙 절약)를 켠다. 스크립트가 이미 정했으면 그대로 둔다"""
    java_home = os.path.dirname(os.path.dirname(java_path))
    if any("CompactObjectHeaders" in f for f in flags) or java_release_major(java_home) < 25:
        return []
    return [COMPACT_OBJECT_HEADERS]


# 게임 공식 실행 스크립트의 JVM 인자 (메모리·GC·라이브러리 경로 말고)
_OFFICIAL_JVM_FLAGS = (
    "-Djava.awt.headless=true",
    "-Dzomboid.steam=1",
    "-Dzomboid.znetlog=1",
    "-XX:-CreateCoredumpOnCrash",
    "-XX:-OmitStackTraceInFastThrow",
)


def _is_jvm_arg(arg):
    """메인 클래스 앞에 와야 JVM이 읽는 인자 (-D·-X·-javaagent 등). PZ 게임 인자(-debug, -nosteam 등)는 이렇게 시작하지 않는다"""
    return arg.startswith(("-D", "-X", "-javaagent:", "-agentlib:", "-agentpath:", "--add-", "--enable-"))


def _managed_jvm_arg(arg):
    """사바쨩이 정하는 JVM 인자: 공식 스크립트 인자, 메모리, GC, 라이브러리 경로, 데이터 폴더, Compact Object Headers"""
    return (arg in _OFFICIAL_JVM_FLAGS or arg == "-Dzomboid.steam=0" or arg == COMPACT_OBJECT_HEADERS
            or arg.startswith(("-Xms", "-Xmx", "-Djava.library.path=", "-Ddeployment.user.cachedir="))
            or bool(re.fullmatch(r"-XX:\+Use\w+GC|-XX:[+-]ZGenerational", arg)))


def _unmanaged_args(args, managed):
    """앱이 정하는 옵션과 그 값을 함께 뺀다. 값이 -D 등으로 시작해도 JVM 옵션으로 옮기지 않는다."""
    tokens = iter(args)
    for arg in tokens:
        key, equals, _ = arg.partition("=")
        if key.lower() in managed:
            if not equals:
                next(tokens, None)
        else:
            yield arg


def _gc_flags(config, flags):
    """기본은 게임 공식 스크립트의 GC 그대로(ZGC). 설정 java_gc = g1이면 스크립트의 GC 옵션을 G1 하나로 바꾼다
    (ZGC를 못 쓰는 오래된 Windows Server 등)"""
    if config.get("java_gc") != "g1":
        return flags
    out, placed = [], False
    for flag in flags:
        if re.fullmatch(r"-XX:\+Use\w+GC", flag):
            if not placed:
                out.append("-XX:+UseG1GC")
                placed = True
        elif not re.fullmatch(r"-XX:[+-]ZGenerational", flag):
            out.append(flag)
    return out if placed else ["-XX:+UseG1GC", *out]


def _resolve_classpath(server_dir):
    """Build the Java classpath from the PZ server's java/ directory."""
    java_dir = os.path.join(server_dir, "java")
    if not os.path.isdir(java_dir):
        return ""
    
    jars = []
    for f in sorted(os.listdir(java_dir)):
        if f.lower().endswith(".jar") and os.path.isfile(os.path.join(java_dir, f)):
            jars.append(os.path.join("java", f))
    
    sep = ";" if sys.platform == "win32" else ":"
    return sep.join(jars)


def _get_native_libs(server_dir):
    """Build the java.library.path for PZ native libraries."""
    if sys.platform == "win32":
        paths = ["natives/", "natives/win64/", "."]
    else:
        paths = ["natives/", "natives/linux64/", "."]
    
    return ";".join(paths) if sys.platform == "win32" else ":".join(paths)


def _enforce_rcon_policy(ini_path, config=None):
    """RCON은 관리형 시작을 끈 서버에서만 켠다 (Project Zomboid는 RCONPassword가 비면 RCON을 끈다).

    관리형 시작은 콘솔(stdin)로 명령을 보낸다. 끄면 콘솔이 없어 데몬이 만든 포트·비밀번호의 RCON으로 보낸다.
    쓸 값은 module.toml `[remote_access]` (공용 remote_access_values).
    Returns the RCON password written ("" when RCON is off).
    """
    access = rcon_access(config)
    if os.path.exists(ini_path):
        enforce_remote_access(MODULE_DIR, config, IniManager.read(ini_path), lambda changes: IniManager.update(ini_path, changes))
    elif access:
        # 첫 시작: 서버가 만들 기본값 위에 RCON을 얹어 미리 만든다 (콘솔도 RCON도 없이 뜨지 않게)
        IniManager.update(ini_path, {**setting_defaults_to_file(MODULE_DIR, version=_file_version(config)), **remote_access_values(MODULE_DIR, config)})
    return access[1] if access else ""


def _launch_runtime(config, server_dir):
    """실행 전 점검과 시작이 같은 Java와 클래스 경로를 고른다."""
    parsed = _parse_launch_info(config, server_dir)
    java_path = parsed["java_exe_abs"] if parsed else _find_java(server_dir)
    classpath = parsed["classpath"] if parsed else ""
    if not classpath:
        classpath = _resolve_classpath(server_dir)
    return parsed, java_path, classpath


def validate(config):
    """시작 전에 서버 폴더, 프로필, Java 실행 환경과 최초 관리자 암호를 확인한다."""
    issues = []
    try:
        _server_name(config)
    except PathOutside as e:
        return {"success": False, "issues": [{
            "severity": "critical", "code": "invalid_server_name",
            "message": i18n.t("errors.invalid_server_name", name=e.path),
        }]}
    server_dir = _find_server_dir(config)
    
    if not server_dir or not os.path.isdir(server_dir):
        issues.append({
            "severity": "critical",
            "code": "no_server_dir",
            "message": i18n.t("errors.no_server_dir"),
            "solution": i18n.t("errors.solutions.no_server_dir"),
        })
        return {"success": False, "issues": issues}
    
    _, java_path, classpath = _launch_runtime(config, server_dir)
    if not java_path or not classpath:
        if not java_path:
            code = "java_not_found" if _find_launch_script(server_dir) else "executable_not_found"
        else:
            code = "classpath_not_found"
        issues.append({
            "severity": "critical", "code": code,
            "message": i18n.t(f"errors.{code}"),
            "solution": i18n.t(f"errors.solutions.{code}"),
        })
    
    # 첫 실행에 관리자 비밀번호가 없으면 PZ가 콘솔에서 비밀번호를 기다리며 멈춘다: 켜기 전에 막는다
    if not config.get("admin_password") and not _has_server_db(config):
        issues.append({
            "severity": "critical",
            "code": "admin_password_required",
            "message": i18n.t("errors.admin_password_required"),
            "solution": i18n.t("errors.solutions.admin_password_required"),
        })

    has_errors = any(i["severity"] in ("error", "critical") for i in issues)
    return {"success": not has_errors, "issues": issues}


def _has_server_db(config):
    """이 서버 이름의 계정 DB(<데이터 폴더>/db/<이름>.db)에 계정이 있는가. 있으면 관리자 계정이 이미 만들어졌다.
    빈 파일·깨진 파일·계정 없는 DB(첫 실행이 비밀번호 전에 멈춘 경우)는 없는 것으로 본다"""
    server_name = _server_name(config)
    path = safe_join(_zomboid_home(config), "db", f"{server_name}.db")
    if not path.is_file() or path.stat().st_size == 0:
        return False
    try:
        conn = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)
        try:
            return conn.execute("SELECT 1 FROM whitelist LIMIT 1").fetchone() is not None
        finally:
            conn.close()
    except sqlite3.Error:
        return False


def get_launch_command(config):
    """데몬이 띄울 서버 실행 명령.

    배치/쉘 스크립트를 파싱하여 JVM 실행 정보를 추출합니다.
    PZ 업데이트로 classpath·JVM 플래그가 변경되어도 자동 반영됩니다.
    파싱 실패 시 기존 하드코딩 폴백을 사용합니다.
    """
    server_dir = _find_server_dir(config)
    if not server_dir:
        return {"success": False, "message": i18n.t("errors.no_server_dir")}
    
    # 사용자 설정값. 비었으면 PC에 맞춘 자동값
    # 설정 ram은 GB 숫자. 비었거나 읽을 수 없으면 PC 메모리에 맞춘 자동값 (minecraft와 같은 공용 java_heap)
    heap = java_heap(config.get("ram"))
    try:
        server_name = _server_name(config)
    except PathOutside as e:
        return {"success": False, "message": i18n.t("errors.invalid_server_name", name=e.path)}
    preview = bool(config.get("preview"))  # 미리보기는 파일·폴더를 만들거나 고치지 않는다
    parsed, java_path, classpath = _launch_runtime(config, server_dir)
    if not java_path:
        return {"success": False, "message": i18n.t("errors.java_not_found")}
    if not classpath:
        return {"success": False, "message": i18n.t("errors.classpath_not_found")}
    if not preview:
        _enforce_rcon_policy(IniManager.get_ini_path(config), config)

    try:
        port = int(config.get("port") or 0)
    except (ValueError, TypeError):
        port = 0
    managed = {"-servername", "-adminpassword", "-cachedir"}
    if 0 < port <= 65535:
        managed.update(("-port", "-udpport"))

    # 사용자가 더한 인자 중 JVM 인자는 메인 클래스 앞에, 게임 인자는 뒤에 넣는다.
    user_args = config.get("extra_args")
    user_args = list(_unmanaged_args(map(str, user_args), managed)) if isinstance(user_args, list) else []
    in_script = set(parsed["jvm_flags"]) if parsed else set()
    user_jvm = [a for a in user_args if _is_jvm_arg(a) and a not in in_script and not _managed_jvm_arg(a)]
    user_game = [a for a in user_args if not _is_jvm_arg(a)]

    if parsed:
        # 파싱된 JVM 플래그에서 메모리 설정만 사용자 값으로 교체. 값을 모르는 변수가 남은 플래그는 뺀다 (JVM이 시작을 거절한다)
        jvm_flags = []
        for flag in parsed["jvm_flags"]:
            if flag.startswith("-Xms"):
                jvm_flags.append(f"-Xms{heap}")
            elif flag.startswith("-Xmx"):
                jvm_flags.append(f"-Xmx{heap}")
            elif not flag.startswith("-Ddeployment.user.cachedir=") and not _UNRESOLVED_RE.search(flag):
                jvm_flags.append(flag)
        jvm_flags = _gc_flags(config, jvm_flags)
        jvm_flags += _coh_flags(java_path, jvm_flags)
        
        main_class = parsed["main_class"]
        extra_args = _known_game_args(_unmanaged_args(parsed["extra_args"], managed))
        args = jvm_flags + user_jvm + ["-cp", classpath, main_class] + extra_args + user_game
    else:
        # 2차: 하드코딩 폴백
        native_libs = _get_native_libs(server_dir)
        
        args = _gc_flags(config, [
            *_OFFICIAL_JVM_FLAGS,
            "-XX:+UseZGC",
            f"-Xms{heap}",
            f"-Xmx{heap}",
            *_coh_flags(java_path, []),
            f"-Djava.library.path={native_libs}",
            "-cp", classpath,
            "zombie.network.GameServer",
            "-statistic", "0",
        ])
        main = args.index("-cp")
        args = args[:main] + user_jvm + args[main:] + user_game
    
    # B42는 debug 속성의 존재만 확인한다. -Ddebug=false도 디버그 모드를 켠다.
    if "debug_mode" in config:
        args = [a for a in args if a.partition("=")[0] != "-Ddebug"]
        if config["debug_mode"] is True:
            args.insert(args.index("-cp"), "-Ddebug=true")
    args.extend(["-servername", server_name])
    if "no_steam" in config:
        steam = "0" if config["no_steam"] else "1"
        args = [f"-Dzomboid.steam={steam}" if a in ("-Dzomboid.steam=0", "-Dzomboid.steam=1") else a
                for a in args if a.lower() != "-nosteam"]
        if config["no_steam"]:
            args.append("-nosteam")
    
    # 데몬이 정한 포트(다른 인스턴스와 겹치지 않게 옮긴 값). ini의 DefaultPort보다 앞선다
    if 0 < port <= 65535:
        args.extend(["-port", str(port)])
        # 두 번째 포트(ini UDPPort): ini 값이 남으면 다른 인스턴스와 겹친다. udp_port 설정은 데몬이 다른 포트와
        # 함께 옮기고 충돌을 검사한다. 그 설정이 없던 인스턴스는 기본 간격대로 port+1
        try:
            udp_port = int(config.get("udp_port") or 0)
        except (ValueError, TypeError):
            udp_port = 0
        if not 0 < udp_port <= 65535:
            udp_port = port + 1 if port < 65535 else 0
        if udp_port:
            args.extend(["-udpport", str(udp_port)])

    # Admin password is needed only while the server creates its first account database.
    admin_password = config.get("admin_password", "")
    if admin_password and not _has_server_db(config):
        args.extend(["-adminpassword", admin_password])
    
    # 인스턴스마다 따로 둔 데이터 폴더 (없으면 PZ 기본 ~/Zomboid)
    if _cache_dir(config) or _legacy_config_dir(config) or config.get("data_home"):
        home = _zomboid_home(config)
        if not preview:
            try:
                os.makedirs(home, exist_ok=True)
            except OSError:
                return {"success": False, "message": i18n.t("errors.data_home_unavailable")}
        # 가져온 서버의 스크립트에 있던 -cachedir는 빼고 데몬이 정한 폴더 하나만 넘긴다
        args.append(f"-cachedir={home}")
    
    return {
        "success": True,
        "program": java_path,
        "args": args,
        "working_dir": server_dir,
        "extra_args_placed": True,
    }


def _request_stop(config):
    """저장 후 종료 요청: 콘솔 `[config] stop_command`(quit: 서버가 저장하고 끝난다, PZ 위키 "Server commands") → SIGTERM"""
    return request_console(config, stop_command(MODULE_DIR)) or request_terminate(config.get("pid"))


def stop(config):
    """Stop the server.

    Ask for a save-and-exit (console `quit`, else SIGTERM); waiting, force kill, managed and
    `graceful_stop_unavailable` are handled by the shared procedure (graceful_stop). With managed start off, the console `quit` goes over RCON (daemon).
    The daemon stops managed servers with a console itself, so this runs mostly without one.
    """
    return graceful_stop(config, lambda: _request_stop(config), i18n, module_dir=MODULE_DIR)


def get_installed_version(config):
    """게임을 시작할 때 출력한 버전을 읽는다. 콘솔에 명령을 보내지 않는다."""
    pattern = re.compile(module_manifest(MODULE_DIR)["extensions"]["saba-core"]["version_pattern"])
    try:
        path = safe_join(_zomboid_home(config), "server-console.txt")
        with path.open("rb") as stream:
            lines = stream.read(64 * 1024).decode("utf-8-sig", "replace").splitlines()
        for line in lines:
            match = pattern.match(line)
            if match:
                return {"success": True, "version": match["version"]}
    except FileNotFoundError:
        pass
    return {"success": False, "message": i18n.t("errors.version_unknown")}


def _file_version(config):
    version = config.get("server_version")
    if re.match(r"^\d+", str(version or "")):
        return version
    if _cache_dir(config) or _legacy_config_dir(config) or config.get("data_home"):
        found = get_installed_version(config).get("version")
        if found:
            return found
    return "41" if version == "legacy41" else version


def _valid_option(field, value):
    """설정 저장과 changeoption에 같은 범위·형식을 적용한다."""
    kind = field["type"]
    if kind == "number":
        try:
            number = float(value)
        except (ValueError, TypeError, OverflowError):
            return False
        return (math.isfinite(number) and field.get("min", -math.inf) <= number <= field.get("max", math.inf)
                and (field.get("format") != "integer" or re.fullmatch(r"-?[0-9]+", value)))
    if kind == "boolean":
        return value.lower() in ("true", "false")
    if kind == "select":
        return value in field["options"]
    return not field.get("pattern") or re.fullmatch(field["pattern"], value)


def _ini_updates(settings, version=None):
    updates = settings_to_file(MODULE_DIR, settings, version=version)
    for field in setting_fields(MODULE_DIR, version=version):
        key = field.get("file_key")
        if key in updates and not _valid_option(field, updates[key]):
            raise ValueError(i18n.t("errors.invalid_option", option=key))
    return updates


def _verify_ini(ini_path, updates):
    """다음 시작 전에는 파일에 요청한 값이 실제로 기록됐는지만 확인할 수 있다."""
    saved = IniManager.read(ini_path)
    for key, value in updates.items():
        if saved.get(key) != value:
            raise ValueError(i18n.t("errors.option_not_saved", option=key))


def configure(config):
    """Apply settings from saba-chan to servertest.ini.
    
    Maps internal key names to PZ INI key names and writes them.
    """
    settings = config.get("settings", {})
    if not settings:
        return {"success": False, "message": i18n.t("errors.no_settings")}
    
    ini_path = IniManager.get_ini_path(config)
    try:
        updates = _ini_updates(settings, _file_version(config))
    except PathOutside:
        raise
    except ValueError as e:
        return {"success": False, "message": i18n.t("errors.properties_write_failed", error=str(e))}
    
    if not updates:
        return {"success": True, "updated_keys": [], "message": i18n.t("messages.no_mappable_settings")}
    
    try:
        IniManager.update(ini_path, updates)
        _verify_ini(ini_path, updates)
        return {
            "success": True,
            "updated_keys": list(updates.keys()),
            "message": i18n.t("messages.properties_updated"),
        }
    except PathOutside:
        raise
    except Exception as e:
        return {
            "success": False,
            "message": i18n.t("errors.properties_write_failed", error=str(e)),
        }


def _heap_gb(value):
    """-Xmx 값("16g", "8192m") → GB 정수 (ram 설정 단위). 읽을 수 없으면 None"""
    m = re.fullmatch(r"(\d+)([kKmMgG])", str(value or "").strip())
    if not m:
        return None
    size = int(m.group(1))
    unit = m.group(2).lower()
    gb = size if unit == "g" else size // 1024 if unit == "m" else size // (1024 * 1024)
    return max(1, gb)


def _script_settings(server_dir):
    """쓰던 실행 스크립트가 정한 메모리(-Xmx)·서버 이름(-servername)·데이터 폴더(-cachedir).
    가져오기가 모듈 기본값(4GB, servertest, ~/Zomboid)으로 덮지 않게 한다. 읽지 못한 값은 빠진다"""
    # 실행할 때 쓰는 스크립트와 같은 것 (Windows는 .bat, 그 밖은 .sh)
    script = _find_launch_script(server_dir) if server_dir else None
    info = _parse_launch_script(script) if script else None
    if not info:
        return {}, []
    found = {}
    ram = _heap_gb(info["memory"][1])
    if ram:
        found["ram"] = ram
    for flag in info["jvm_flags"]:
        if flag.partition("=")[0] == "-Ddebug":
            found["debug_mode"] = True
        if flag.startswith("-Ddeployment.user.cachedir=") and not _UNRESOLVED_RE.search(flag):
            found["data_home"] = flag.split("=", 1)[1]
    args = _known_game_args(info["extra_args"])  # 실행할 때 입력받던 값(%NAME%)은 가져오지 않는다
    if "-nosteam" in args or "-Dzomboid.steam=0" in info["jvm_flags"]:
        found["no_steam"] = True
    for i, arg in enumerate(args):
        if arg == "-servername" and i + 1 < len(args):
            found["server_name"] = args[i + 1]
        elif arg.startswith("-cachedir="):
            found["data_home"] = arg.split("=", 1)[1]
    # 상대 경로는 서버가 도는 폴더(서버 폴더) 기준이다
    if found.get("data_home"):
        found["data_home"] = os.path.normpath(os.path.join(server_dir, os.path.expanduser(found["data_home"])))
    # Steam 업데이트 뒤에도 쓰던 모드 로더 등은 추가 실행 인자로 남긴다.
    extra = [a for a in info["jvm_flags"] if a.partition("=")[0] != "-Ddebug"
             and not _managed_jvm_arg(a) and not _UNRESOLVED_RE.search(a)]
    return found, extra


def _only_profile(home):
    """데이터 폴더의 Server/에 프로필(ini)이 하나뿐이고 PZ 기본값(servertest)이 아니면 그 이름"""
    try:
        names = [f[:-4] for f in os.listdir(os.path.join(home, "Server")) if f.lower().endswith(".ini")]
    except OSError:
        return None
    return names[0] if len(names) == 1 and names[0] != setting_default(MODULE_DIR, "server_name") else None


def import_settings(config):
    """Read server INI and return settings in saba-chan key format.

    Used during migration to import existing server settings into saba-chan.
    실행 스크립트의 메모리·서버 이름·데이터 폴더도 읽고, 스크립트가 서버 이름을 정하지 않았으면
    데이터 폴더에 하나뿐인 프로필을 쓴다 (쓰던 월드 대신 새 servertest 월드가 뜨지 않게).
    """
    # 일반 설정 동기화 때는 빈 메모리(자동)와 기본 프로필도 사용자가 고른 값이다.
    found, script_args = {}, []
    if not config.get("instance_id") or config.get("migration_import"):
        found, script_args = _script_settings(_find_server_dir(config))
        found = {key: value for key, value in found.items() if key not in config}
        config = {**config, **found}
        if "server_name" not in config:
            profile = _only_profile(_zomboid_home(config))
            if profile:
                found["server_name"] = config["server_name"] = profile
        if "server_name" in found and not safe_name(found["server_name"]):
            # 스크립트의 이름이 프로필 폴더 밖을 가리키면 그 이름은 쓰지 않는다
            found.pop("server_name")
            config.pop("server_name", None)

    # 읽지 못한 ini(없음·권한 없음) 대신 기본값을 가져오면 사용자 설정을 기본값으로 덮는다
    if not os.path.isfile(IniManager.get_ini_path(config)):
        raw_props = {}
    else:
        result = read_properties(config)
        if not result.get("success"):
            return result
        raw_props = result.get("properties", {})
    extra = {"extra_args": script_args} if script_args else {}
    if not raw_props:
        return {"success": True, "settings": {**found, "data_home": _zomboid_home(config)}, **extra,
                "message": i18n.t("messages.no_properties_found")}

    settings = {**raw_props, **found}
    settings["data_home"] = _zomboid_home(config)

    return {"success": True, "settings": settings, **extra}


def config_files(config):
    """사바쨩이 고칠 수 있는 게임 설정 파일 (가져온 서버를 해제할 때 데몬이 가져오기 전 내용으로 되돌린다)"""
    return {"success": True, "files": [IniManager.get_ini_path(config)]}


def read_properties(config):
    """서버 INI → {설정 이름: 값}. 설정 화면에 없는 키는 돌려주지 않는다. INI가 없으면 module.toml 기본값"""
    ini_path = IniManager.get_ini_path(config)
    version = _file_version(config)
    if not os.path.exists(ini_path):
        return {
            "success": True,
            "properties": settings_from_file(MODULE_DIR, setting_defaults_to_file(MODULE_DIR, version=version), version=version),
            "message": i18n.t("messages.properties_using_defaults"),
        }
    return {"success": True, "properties": settings_from_file(MODULE_DIR, IniManager.read(ini_path), version=version)}


def _invalid_argument(field, rule="pattern"):
    return {"success": False, "error_code": "invalid_argument", "field": field, "rule": rule,
            "message": i18n.t("errors.invalid_option", option=field)}


def _runtime_option(args, version):
    key = str(args.get("option") or "")
    value = str(args.get("value", ""))
    field = next((f for f in setting_fields(MODULE_DIR, version=version) if f.get("file_key") == key), None)
    # RCON은 데몬이 소유한다. 자격 증명·경로·포트도 콘솔에 노출하지 않는다.
    if (not field or field["type"] == "password" or field.get("format") == "path"
            or field.get("port") or key in ("ServerPlayerID", "ResetID")):
        return _invalid_argument("option")
    if not _valid_option(field, value):
        return _invalid_argument("value")
    return f'changeoption {key} "{value}"'


def _command_line(name, args, version):
    # 공통 검사는 데몬이 한다. 모듈에서 직접 조립하는 값에도 인자 경계를 적용한다.
    fields = module_manifest(MODULE_DIR)["commands"]["fields"]
    spec = next((c for c in fields if c["name"] == name), None)
    if not spec or spec["method"] != "module" and (args or spec.get("console_template") != name):
        return _invalid_argument("command")
    for field, raw in args.items():
        value = str(raw)
        if any(c in value for c in "\r\n\0"):
            return _invalid_argument(field, "line_break")
        if '"' in value:
            error = _invalid_argument(field, "quote")
            error["message"] = i18n.t("errors.quote_not_allowed")
            if not spec.get("sensitive"):
                error["params"] = {"value": value}
            return error
    if name == "changeoption":
        return _runtime_option(args, version)
    if name in ("createhorde2", "removezombies"):
        # 서버의 -이름 값 쌍은 순서가 자유롭다. 거짓과 0은 유효한 값이다.
        pairs = [name]
        for field in spec["inputs"]:
            key = field["name"]
            value = args.get(key)
            if value is None or value == "":
                if field.get("required"):
                    return _invalid_argument(key, "missing")
                continue
            if field["type"] == "boolean":
                value = str(value).lower()
            if field.get("syntax") == "quoted":
                value = f'"{value}"'
            pairs.extend((f"-{key}", str(value)))
        return " ".join(pairs)
    if name in ("kick", "banuser", "godmod", "invisible", "removeadmin"):
        player = str(args.get("player") or "").strip()
        if not player:
            return _invalid_argument("player", "missing")
        legacy = re.match(r"^(?:41(?:\.|$)|legacy41)", str(version))
        if name == "removeadmin":
            # B42의 옛 명령은 빈 권한을 지정해 서버가 거절한다.
            return f'removeadmin "{player}"' if legacy else f'setaccesslevel "{player}" user'
        if name in ("godmod", "invisible"):
            state = str(args.get("value", "")).lower()
            if state not in ("true", "false"):
                return _invalid_argument("value", "not_option")
            suffix = "" if legacy else "player"
            return f'{name}{suffix} "{player}" -{state}'
        reason = str(args.get("reason") or "").strip()
        line = f'{name} "{player}"'
        if name == "banuser" and str(args.get("ip", "")).lower() == "true":
            line += " -ip"
        return f'{line} -r "{reason}"' if reason else line
    return name


def command(config):
    """전송 결과와 게임의 답을 분리한다. 채팅에는 명령 인수와 서버 로그를 보내지 않는다."""
    name = config.get("command", "")
    if not name:
        return {"success": False, "message": i18n.t("errors.no_command")}
    instance_id = config.get("instance_id", "")
    if not instance_id and not config.get("prepare_only"):
        return {"success": False, "message": i18n.t("errors.server_not_running")}
    line = _command_line(name, config.get("args") or {}, _file_version(config))
    if isinstance(line, dict):
        return line
    if config.get("prepare_only"):
        return {"success": True, "line": line}
    try:
        result = daemon_stdin_command(instance_id, line)
    except PathOutside:
        raise
    except Exception as e:
        return {"success": False, "error_code": getattr(e, "error_code", None),
                "message": i18n.t("errors.command_send_failed", error=type(e).__name__)}
    if not isinstance(result, dict) or result.get("success") is False:
        return {"success": False, "message": i18n.t("errors.server_not_running")}
    data = result.get("data") or {}
    answer = str(data.get("response") or "").strip() if isinstance(data, dict) else ""
    return {"success": True, "response": answer, "message": i18n.t("messages.command_sent", command=name)}


# 콘솔·RCON `players`의 답: "Players connected (N): " 다음 줄마다 "-이름" (B42.23.0 Windows 실측)
_PLAYERS_HEAD_RE = re.compile(r"^(?:LOG\s*:\s+General\s+[^>]*>\s*)?Players connected \((\d+)\):?\s*$")


def player_count(config):
    """접속자 (module.toml [status] players). 1분 갱신(players_detail 없음)에는 콘솔·RCON에 묻지 않는다:
    수는 데몬이 접속·퇴장 줄로 센다. 사용자가 목록을 물을 때만 `players`를 한 번 보낸다"""
    if not config.get("players_detail"):
        return player_capacity(config)
    try:
        reply = daemon_stdin_command(config.get("instance_id", ""), "players", timeout=5)
    except PathOutside:
        raise
    except Exception as e:
        print(f"[Zomboid] players failed: {e}", file=sys.stderr)
        return {"success": False, "message": i18n.t("errors.players_unavailable"),
                "error_code": getattr(e, "error_code", None)}
    response = ((reply or {}).get("data") or {}).get("response") or ""
    lines = [line.strip() for line in str(response).splitlines()]
    for i, line in enumerate(lines):
        head = _PLAYERS_HEAD_RE.search(line)
        if not head:
            continue
        online = int(head.group(1))
        names = []
        for rest in lines[i + 1:]:
            if not rest.startswith("-"):
                break
            names.append(rest[1:].strip())
        result = {**player_capacity(config), "online": online}
        if len(names) == online:
            result["players"] = [{"name": n} for n in names]
        return result
    return {"success": False, "message": i18n.t("errors.players_unavailable")}


def diagnose_log(config):
    """Analyze server log for known error patterns (module.toml [[diagnose]], 공용 diagnose_log).
    데몬이 준 이번 실행의 콘솔 줄을 먼저 보고, 없으면 서버 콘솔 로그(server-console.txt) 끝부분을 본다.
    클라이언트 로그(console.txt)는 보지 않는다: 같은 PC에서 게임을 한 기록을 서버 문제로 보게 된다"""
    files = [os.path.join(_zomboid_home(config), "server-console.txt")]
    if config.get("working_dir"):
        files.insert(0, os.path.join(config["working_dir"], "server-console.txt"))
    return daemon_rcon.diagnose_log(config, MODULE_DIR, i18n, files=files)


# 서버마다 고를 수 있는 Steam 브랜치 (첫 항목이 기본). 이름은 locales `versions.<id>`.
# 42.23 공개 채널만 제공한다. 암호가 필요한 보관용 빌드로 자동 전환하지 않는다.
STEAM_BRANCHES = ("public", "pre-release")


def list_versions(config):
    """고를 수 있는 Steam 브랜치. 앱의 "서버 버전" 칸이 보이고, 고른 id가 `install_server`의 `version`으로 온다."""
    return {
        "success": True,
        "versions": [{"id": branch, "name": i18n.t(f"versions.{branch}")} for branch in STEAM_BRANCHES],
        "latest": {"release": STEAM_BRANCHES[0]},
    }


def install_server(config):
    """Install/update the Project Zomboid dedicated server via SteamCMD.

    Uses the saba-chan SteamCMD extension for portable, automatic download
    (Steam app and anonymous login come from module.toml [install]).
    `version`: 받을 Steam 브랜치(`list_versions`의 id). 없으면 module.toml [install]의 브랜치(없으면 정식).
    """
    branch = config.get("version") or config.get("install_branch") or STEAM_BRANCHES[0]
    if branch not in STEAM_BRANCHES:
        return {"success": False, "message": i18n.t("errors.unknown_branch", branch=branch)}
    install_dir = config.get("install_dir", "")
    if not install_dir:
        return {"success": False, "message": i18n.t("errors.no_install_dir")}

    previous = {**config, **(config.get("settings") or {})}
    version = str(_file_version(previous) or "")
    if (version.startswith("41.") or version in ("41", "legacy41")
            or str(config.get("install_branch") or "").startswith("legacy41")):
        return {"success": False, "error_code": "incompatible_save", "message": i18n.t("errors.incompatible_save")}

    # app_id는 module.toml [install]. 익스텐션이 없거나 꺼져 있으면(import 가드) 데몬이 켜기를 안내하게 답한다
    steamcmd, missing = load_extension(i18n, "steamcmd")
    if missing:
        return missing
    # 정식으로 돌아갈 때도 브랜치 이름(public)을 적어 넘긴다: -beta 없이 받으면 받아 둔 브랜치에 머문다
    result = steamcmd.install_for_module(MODULE_DIR, install_dir, beta=branch,
                                         executable="StartServer64.bat" if sys.platform == "win32" else "start-server.sh")

    if result.get("success"):
        if result.get("verification") != "matched":
            return {"success": False, "error_code": "install_unverified", "message": i18n.t("errors.install_unverified")}
        settings_error = _write_initial_ini(config)
        if settings_error:
            return settings_error
    return result


def _write_initial_ini(config):
    """첫 설치: 만들 때 고른 설정(접속 암호·인원·포트 등)으로 서버 ini를 만든다. 서버는 첫 실행 때 나머지 키를
    기본값으로 채운다. 이미 있으면(업데이트) 건드리지 않는다"""
    settings = config.get("settings") or {}
    ini_path = IniManager.get_ini_path({**config, **settings})
    if os.path.exists(ini_path):
        return
    try:
        updates = _ini_updates(settings, "42")
        if not updates:
            return
        IniManager.write(ini_path, updates)
        _verify_ini(ini_path, updates)
    except PathOutside:
        raise
    except Exception as e:
        return {"success": False, "error_code": "settings_write_failed", "message": i18n.t("errors.settings_write_failed", error=str(e))}


def _reset_world_dir(config):
    """초기화가 지우는 이 서버의 월드 폴더 `<data folder>/Saves/Multiplayer/{servername}`. 이름이 안전하지 않으면 실패 응답(dict)"""
    try:
        server_name = _server_name(config)
    except PathOutside as e:
        return {"success": False, "message": i18n.t("errors.invalid_server_name", name=e.path)}
    return str(safe_join(_zomboid_home(config), "Saves", "Multiplayer", server_name))


_RESET_SCOPE = "world"


def reset_preview(config):
    """초기화 확인 창에 보일 것 (데몬 `GET /server/reset`): 이 서버의 월드 폴더 하나. 설정은 남는다"""
    saves_dir = _reset_world_dir(config)
    if isinstance(saves_dir, dict):
        return saves_dir
    item = {"label": i18n.t("reset.items.world"), "paths": [saves_dir]}
    return {"success": True, "scopes": [{"id": _RESET_SCOPE, "items": [item], "note": i18n.t("reset.description")}]}


def reset_server(config):
    """Reset the server world (delete save data, keep settings).
    
    Deletes: <data folder>/Saves/Multiplayer/{servername}/
    Keeps: <data folder>/Server/{servername}.ini and .lua files
    """
    if config.get("scope", _RESET_SCOPE) != _RESET_SCOPE:
        return {"success": False, "message": i18n.t("errors.unknown_reset_scope", scope=config["scope"])}
    saves_dir = _reset_world_dir(config)
    if isinstance(saves_dir, dict):
        return saves_dir
    
    # 접근할 수 없는 폴더를 '없음'으로 보고 성공을 돌려주지 않는다 (delete_paths는 권한 오류를 오류로 센다)
    deleted, errors = delete_paths([saves_dir])
    
    if errors:
        return {
            "success": False,
            "message": i18n.t("errors.server_reset_partial", errors=", ".join(errors)),
        }
    
    return {
        "success": True,
        "message": i18n.t("messages.server_reset_complete"),
        "deleted": deleted,
    }


# 서버가 처음 띄울 때 Server/에 만드는 이 서버의 설정 파일(.ini 말고)
_SERVER_LUA_KINDS = ("SandboxVars", "spawnregions", "spawnpoints")


def _backup_zip_info(path):
    """PZ 백업 zip의 readme.txt: (서버 이름, 월드가 들었는가). 읽지 못하면 None.
    42.21 실측: `ServerName: <이름>`, 월드가 없던 때는 `World version in this backup is:World isn't exist`"""
    import zipfile
    try:
        with zipfile.ZipFile(path) as z:
            text = z.read("readme.txt").decode("utf-8", "replace")
    except (OSError, KeyError, zipfile.BadZipFile):
        return None
    fields = dict(line.split(":", 1) for line in text.splitlines() if ":" in line)
    name = fields.get("ServerName", "").strip()
    world = fields.get("World version in this backup is", "").strip()
    return name, bool(world) and world != "World isn't exist"


def backup_snapshots(config):
    """서버가 스스로 만든 백업 (데몬 `[backup] snapshots`): BackupsOnStart·BackupsOnVersionChange 등이 만든
    `<데이터 폴더>/backups/<종류>/backup_N.zip`(N=1이 가장 새것, 42.21 실측). zip 하나라 `archive`로 알리고,
    zip 안의 이 서버 세이브·DB·설정(`Saves/Multiplayer/<이름>`, `db/<이름>.db`, `Server/<이름>…`)만 데이터 폴더의 같은 자리로 돌아간다.
    다른 서버 이름의 백업과 월드가 없던 때의 백업은 뺀다"""
    server_name = _server_name(config)
    home = _zomboid_home(config)
    root = safe_join(home, "backups")
    try:
        snapshots = []
        for kind in list_dir(root):
            folder = safe_join(root, kind)
            if not os.path.isdir(folder):
                continue
            for name in list_dir(folder):
                path = safe_join(folder, name)
                if not (name.endswith(".zip") and os.path.isfile(path)):
                    continue
                info = _backup_zip_info(path)
                if not info or info != (server_name, True):
                    continue
                inner = [f"Saves/Multiplayer/{server_name}", f"db/{server_name}.db", f"Server/{server_name}.ini"]
                inner += [f"Server/{server_name}_{kind_}.lua" for kind_ in _SERVER_LUA_KINDS]
                snapshots.append({
                    "id": f"{kind}/{name[:-4]}",
                    "created": int(os.path.getmtime(path)),
                    "archive": str(path),
                    "paths": [{"from": p, "to": str(safe_join(home, *p.split("/")))} for p in inner],
                })
        snapshots.sort(key=lambda s: s["created"], reverse=True)
        return {"success": True, "snapshots": snapshots}
    except OSError as e:
        return {"success": False, "message": i18n.t("errors.backup_paths_failed", error=str(e))}





def _server_config_files(server_dir, server_name):
    """Server/ 폴더에서 이 서버 이름의 파일: `<이름>.ini`와 `<이름>_<종류>.lua`(SandboxVars·spawnregions·spawnpoints).
    `<이름>_2.ini`나 `<이름>_2_SandboxVars.lua`는 다른 서버(`<이름>_2`) 것이다.
    정해진 파일은 지금 없어도 낸다: 데몬은 훅 경로 안만 복원하므로, 지워진 파일도 되살릴 수 있어야 한다"""
    ini = str(safe_join(server_dir, f"{server_name}.ini"))
    prefix = f"{server_name}_"
    lua = {f"{prefix}{kind}.lua" for kind in _SERVER_LUA_KINDS}
    try:
        names = os.listdir(server_dir)
    except FileNotFoundError:
        names = []
    # 읽지 못하는 폴더(권한·I/O)는 OSError로 올린다: 설정 일부가 조용히 빠진 백업을 성공으로 남기지 않는다
    lua.update(n for n in names
               if n.startswith(prefix) and n.endswith(".lua") and "_" not in n[len(prefix):])
    return [ini] + [str(safe_join(server_dir, n)) for n in sorted(lua)]


def backup_paths(config):
    """백업할 세이브 위치 (데몬 `[backup] hook`): 이 서버 이름의 월드, 플레이어 DB, 서버 설정 파일.
    Server/ 폴더째 넣으면 다른 서버 이름의 설정까지 들어가므로 이 서버 것만 고른다"""
    server_name = _server_name(config)
    home = _zomboid_home(config)
    server_dir = os.path.dirname(IniManager.get_ini_path(config))
    try:
        config_files = _server_config_files(server_dir, server_name)
    except OSError as e:
        return {"success": False, "message": i18n.t("errors.backup_paths_failed", error=str(e))}
    paths = [
        str(safe_join(home, "Saves", "Multiplayer", server_name)),
        str(safe_join(home, "db", f"{server_name}.db")),
        *config_files,
    ]
    # 옛 백업은 Server/ 폴더를 통째로 담았다: 그 폴더를 복원 허용 범위로 알린다(백업 대상은 아니다, MA3)
    return {"success": True, "paths": paths, "restore_roots": [server_dir]}


FUNCTIONS = {
    "validate":           validate,
    "get_launch_command": get_launch_command,
    "stop":               stop,
    "command":            command,
    "configure":          configure,
    "import_settings":    import_settings,
    "config_files":       config_files,
    "read_properties":    read_properties,
    "diagnose_log":       diagnose_log,
    "list_versions":      list_versions,
    "get_installed_version": get_installed_version,
    "install_server":     install_server,
    "reset_server":       reset_server,
    "reset_preview":      reset_preview,
    "backup_paths":       backup_paths,
    "backup_snapshots":   backup_snapshots,
    "player_count":       player_count,
}


if __name__ == "__main__":
    # 공용 진입점: 깨진 stdin은 빈 설정으로 계속 실행하지 않고 거절한다(기본 세이브 이름으로 지우지 않게).
    # 모르는 함수·함수 안의 예외도 JSON으로 답하고 종료 코드 0을 지킨다
    from daemon_rcon import run_lifecycle
    run_lifecycle(FUNCTIONS)
