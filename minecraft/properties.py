#!/usr/bin/env python3
"""
Minecraft 모듈: eula.txt와 server.properties(ServerPropertiesManager) 읽고 쓰기.
lifecycle.py·installer.py가 쓴다
"""

import codecs
import locale
import os
import re
import time
from pathlib import Path

from daemon_rcon import (PathOutside, atomic_write, config_value, read_key_values, remote_access_values, safe_name,
                         setting_default, setting_defaults_to_file, settings_to_file, update_key_values)
from i18n import I18n

MODULE_DIR = os.path.dirname(os.path.abspath(__file__))


# 초기화가 지우는 서버 생성 항목, 미리 보기에 보이는 묶음별 (이름은 locales `reset.items.<묶음>`). 월드는 level-name으로 따로 구한다
RESET_GROUPS = (
    ("settings", ("server.properties",)),
    ("lists", ("ops.json", "whitelist.json", "banned-players.json", "banned-ips.json")),
    ("addons", ("plugins", "mods", "config", "permissions.yml", "commands.yml", "help.yml",
                "bukkit.yml", "spigot.yml", "paper.yml", "purpur.yml", "wepif.yml")),
    ("logs", ("logs", "crash-reports", "cache", "debug", "usercache.json", "version_history.json", ".console_history")),
)
# 초기화가 지우지 않는 것: 서버를 띄우는 파일·폴더(.jar도)와 인스턴스 폴더의 데몬 파일
_RESET_KEEP = {
    "eula.txt", "user_jvm_args.txt", "run.bat", "run.sh",
    "fabric-server-launcher.properties", "quilt-server-launcher.properties",
    "java", "libraries", "versions", ".fabric", ".quilt",
    "instance.json", "settings.json", "settings.json.tmp", "managed.pid", "run", "backups", "rcon.json", "rcon.json.tmp", "migration",
}
_NON_WORLD_ROOTS = _RESET_KEEP | {path.casefold() for _, paths in RESET_GROUPS for path in paths}


def world_paths(name, working_path):
    """저장·백업·초기화에서 같은 월드 경로를 사용한다."""
    name = name or setting_default(MODULE_DIR, "level_name")
    if not isinstance(name, str):
        raise ValueError(I18n(MODULE_DIR).t("errors.unsafe_world_name", name=str(name)))
    parts = re.split(r"[\\/]", name)
    first = parts[0].casefold()
    if not all(safe_name(p) for p in parts) or first in _NON_WORLD_ROOTS or first.endswith(".jar"):
        raise ValueError(I18n(MODULE_DIR).t("errors.unsafe_world_name", name=name))
    base = working_path.resolve()
    world = "/".join(parts)
    paths = [world, f"{world}_nether", f"{world}_the_end"]
    for rel in paths:
        path = base / rel
        if path.resolve() != path or (path.exists() and not path.is_dir()):
            raise ValueError(I18n(MODULE_DIR).t("errors.unsafe_world_name", name=name))
    return paths


def ensure_eula(working_dir):
    """설치·시작 때 eula.txt를 준비한다. 이미 켜져 있으면 파일을 그대로 둔다."""
    path = os.path.join(working_dir, "eula.txt")
    try:
        if os.path.islink(path):
            return False
        if not os.path.exists(path):
            atomic_write(path, b"# Minecraft EULA: https://aka.ms/MinecraftEULA\neula=true\n")
            return True
        # Java Properties는 첫 키 앞의 BOM도 키에 포함한다. 주석 앞의 UTF-8 BOM은 그대로 둔다.
        with open(path, "rb") as f:
            prefix = f.read(len(codecs.BOM_UTF8))
            after_bom = f.readline() if prefix == codecs.BOM_UTF8 else None
        options = {}
        if prefix.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
            # Windows PowerShell이 쓴 UTF-16 파일에 다른 인코딩의 줄을 덧붙이지 않는다.
            options = {"encodings": ("utf-16",), "write_encoding": "utf-8"}
        elif after_bom is not None and (not after_bom or after_bom.partition(b"=")[0].strip() == b"eula"):
            options = {"write_encoding": "utf-8"}
        elif read_key_values(path, comments=("#", "!")).get("eula", "").lstrip().lower() == "true":
            return True
        update_key_values(path, {"eula": "true"}, comments=("#", "!"), **options)
        return True
    except (OSError, UnicodeError):
        return False


class InvalidPropertyCharacter(ValueError):
    def __init__(self):
        super().__init__(I18n(MODULE_DIR).t("errors.invalid_property_character"))

    def response(self):
        return {"success": False, "message": str(self)}


def _unescape_property(value):
    """Java .properties 값의 이스케이프를 푼다 (\\uXXXX, \\:, \\= 등).
    줄바꿈 \\n·\\r은 이스케이프 모양 그대로 둔다: 한 줄 값만 저장할 수 있어 진짜 줄바꿈으로 풀면 다시 저장하지 못한다"""
    def repl(m):
        s = m.group(1)
        if len(s) == 11:  # 서러게이트 쌍(BMP 밖 글자)은 한 글자로 합친다
            return chr(0x10000 + ((int(s[1:5], 16) - 0xD800) << 10) + int(s[7:], 16) - 0xDC00)
        if len(s) == 5:
            return chr(int(s[1:], 16))
        if s == "u":
            raise InvalidPropertyCharacter()
        if s in "nr":
            return "\\" + s
        return {"t": "\t", "f": "\f"}.get(s, s)
    text = re.sub(r"\\(u[dD][89abAB][0-9a-fA-F]{2}\\u[dD][c-fC-F][0-9a-fA-F]{2}|u[0-9a-fA-F]{4}|.)", repl, value)
    if re.search(r"[\ud800-\udfff]", text):
        raise InvalidPropertyCharacter()
    return text


def _default_properties(config=None):
    """새 server.properties의 값: module.toml 설정 기본값(공용 setting_defaults_to_file) 위에 사바쨩이 정하는
    원격 접속 값(module.toml [remote_access]). 기본값을 module.toml 한 곳에만 둔다. 동봉 server.properties는
    1.21.9 서버가 만든 키 목록의 기준 파일일 뿐이다 (test_module_toml)"""
    # 전체 초기화로 파일이 사라져도 인스턴스에 배정한 포트와 백업할 월드 이름은 유지한다.
    instance = {key: value for key in ("port", "level_name") if (value := config_value(config, key))}
    version = (config or {}).get("server_version")
    return {**setting_defaults_to_file(MODULE_DIR, version=version), **settings_to_file(MODULE_DIR, instance),
            **remote_access_values(MODULE_DIR, config)}


def _utf16_escapes(m):
    """글자 하나를 `\\uXXXX`로 (BMP 밖은 서러게이트 쌍 두 개)"""
    units = m.group(0).encode("utf-16-be", "surrogatepass").hex().upper()
    return "".join("\\u" + units[i:i + 4] for i in range(0, len(units), 4))


def _escape_property(value):
    """Java Properties.store(Writer)처럼 값을 쓴다: `\\`·`=`·`:`·`#`·`!` 앞에 `\\`, 맨 앞 공백도 이스케이프.
    서버가 쓰는 파일과 같은 모양(level-type=minecraft\\:normal)이 된다. 줄바꿈 이스케이프 \\n·\\r은 그대로 둔다
    (_unescape_property가 풀지 않은 모양). 진짜 줄바꿈은 공용 도우미가 거부한다.
    ASCII가 아닌 글자는 Properties.store(OutputStream)처럼 `\\uXXXX`로 쓴다: 1.20 전 서버는 이 파일을 ISO 8859-1로 읽는다"""
    value = str(value)
    out = re.sub(r"\\(?![nr])|[=:#!]", lambda m: "\\" + m.group(0), value)
    out = out.replace("\t", r"\t").replace("\f", r"\f")
    out = re.sub(r"[^\x20-\x7e]", _utf16_escapes, out)
    return "\\" + out if out.startswith(" ") else out


def _properties_text(path):
    raw = Path(path).read_bytes()
    for encoding in ("utf-8-sig", "cp949", locale.getpreferredencoding(False)):
        try:
            return raw.decode(encoding)
        except (UnicodeDecodeError, LookupError):
            continue
    return raw.decode("latin-1")


def _entries(text):
    """Java Properties.load의 논리 행과 원문을 함께 읽는다. 주석과 빈 줄은 키가 없다."""
    lines = iter(re.finditer(r"([^\r\n]*)(\r\n?|\n|$)", text))
    for line in lines:
        start = line.start()
        if start == len(text):
            break
        part = line[1].lstrip(" \t\f")
        if not part or part.startswith(("#", "!")):
            yield None, None, line[0]
            continue
        parts = []
        while (len(part) - len(part.rstrip("\\"))) % 2:
            parts.append(part[:-1])
            line = next(lines)
            part = line[1].lstrip(" \t\f")
        logical = "".join(parts) + part
        key = re.match(r"(?:\\.|[^\\=: \t\f])*", logical)[0]
        value = logical[len(key):].lstrip(" \t\f")
        if value.startswith(("=", ":")):
            value = value[1:].lstrip(" \t\f")
        yield _unescape_property(key), _unescape_property(value), text[start:line.end()]


class ServerPropertiesManager:
    """Read/write Minecraft server.properties files. 값은 Java Properties 이스케이프로 읽고 쓴다"""

    def __init__(self, working_dir):
        self.path = os.path.join(working_dir, "server.properties")

    def exists(self):
        return os.path.isfile(self.path)

    def read(self):
        """서버가 마지막으로 읽는 값을 쓴다."""
        try:
            text = _properties_text(self.path)
        except FileNotFoundError:
            return {}
        return {key: value for key, value, _ in _entries(text) if key is not None}

    def _checked(self, changes):
        """실제로 쓸 키만 검사한다. 다른 값을 바꿀 때 기존 월드를 다시 검사하지 않는다."""
        pending = dict(changes)
        if "level-name" in pending:
            pending["level-name"] = world_paths(pending["level-name"], Path(self.path).parent)[0]
        return pending

    def write(self, properties):
        """Write a full properties dict (replaces entire file)."""
        header = (
            "#Minecraft server properties\n"
            f"#Generated by saba-chan on {time.strftime('%c')}\n"
        )
        try:
            body = "".join(f"{key}={_escape_property(value)}\n" for key, value in sorted(self._checked(properties).items()))
            atomic_write(self.path, (header + body).encode("utf-8"))
            return True
        except PathOutside:
            raise
        except (OSError, ValueError):
            return False

    def update(self, changes, config=None):
        """바뀐 키는 이어진 줄과 중복까지 한 번에 바꾼다. 나머지는 주석과 줄바꿈까지 보존한다."""
        try:
            if not self.exists():
                return self.write({**_default_properties(config), **changes})
            pending = self._checked(changes)
            text = _properties_text(self.path)
            newline = "\r\n" if "\r\n" in text else "\r" if "\r" in text else "\n"
            out = []
            for key, _, raw in _entries(text):
                if key not in changes:
                    out.append(raw)
                elif key in pending:
                    out.append(f"{key}={_escape_property(pending.pop(key))}{newline}")
            if pending and out and not out[-1].endswith(("\n", "\r")):
                out.append(newline)
            out.extend(f"{key}={_escape_property(value)}{newline}" for key, value in pending.items())
            updated = "".join(out)
            if updated != text:
                atomic_write(self.path, updated.encode("utf-8"))
            return True
        except (InvalidPropertyCharacter, PathOutside):
            raise
        except (OSError, ValueError):
            return False
