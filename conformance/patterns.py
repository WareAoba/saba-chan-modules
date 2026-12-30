"""모듈 단위 테스트와 적합성 검사에서 데몬의 [patterns] 참조를 풀어 읽는다."""
import re

_REFERENCE = re.compile(r"(?<!\\)\{([a-zA-Z_][a-zA-Z_0-9]*)\}")


def command_patterns(manifest):
    fragments = manifest.get("patterns", {})
    resolved = {}
    active = set()
    budget = 1 << 20  # 데몬 PATTERN_EXPANSION_LIMIT

    def expand(match):
        nonlocal budget
        name = match[1]
        if name not in fragments:
            return match[0]
        if name in active:
            raise ValueError(f"순환 참조: {name}")
        if name not in resolved:
            active.add(name)
            resolved[name] = "(?:" + _REFERENCE.sub(expand, fragments[name]) + ")"
            active.remove(name)
        budget -= len(resolved[name].encode("utf-8"))
        if budget < 0:
            raise ValueError("[patterns] 크기 한도 초과")
        return resolved[name]

    if not fragments:
        return manifest
    commands = dict(manifest.get("commands", {}))
    for key in ("failure_patterns", "unchanged_patterns", "redact_patterns"):
        if key in commands:
            commands[key] = [_REFERENCE.sub(expand, value) for value in commands[key]]
    commands["fields"] = [
        dict(field, reply_pattern=_REFERENCE.sub(expand, field["reply_pattern"]))
        if "reply_pattern" in field else field for field in commands.get("fields", [])
    ]
    return dict(manifest, commands=commands)
