"""module.toml의 명령 답 모양 (데몬 채팅 답이 쓰는 정규식)

- failure_patterns: 서버가 명령을 거절한 줄만 실패로 본다. 공지·채팅 본문에 같은 문구가 있어도 실패가 아니다
- seed reply_pattern: 콘솔 답에서 시드 숫자를 뽑는다
"""
import json
import pathlib
import re
import tomllib

from conformance.patterns import command_patterns

MANIFEST = command_patterns(tomllib.loads((pathlib.Path(__file__).parent / "module.toml").read_text(encoding="utf-8-sig")))
FAILURES = [re.compile(p) for p in MANIFEST["commands"]["failure_patterns"]]
UNCHANGED = [re.compile(p) for p in MANIFEST["commands"].get("unchanged_patterns", [])]


def failure(console):
    for pattern in FAILURES:
        m = pattern.search(console)
        if m:
            return m.group("reason")
    return None


def test_rejections_are_failures():
    for line, reason in [
        ("[12:00:00] [Server thread/INFO]: No player was found", "No player was found"),
        # 26.x는 명령 답 앞에 `System chat: `을 붙인다 (PC 정규 설치 26.3 `list` 답에서 확인)
        ("[12:00:00] [Server thread/INFO]: System chat: No player was found", "No player was found"),
        ("[12:00:00] [Server thread/INFO]: Unknown or incomplete command. See below for error", "Unknown or incomplete command"),
        ("[12:00:00 INFO]: Incorrect argument for command", "Incorrect argument for command"),
        ("[12:00:00] [Server thread/INFO]: Unknown item 'minecraft:dimond'", "Unknown item 'minecraft:dimond'"),
    ]:
        assert failure(f"[11:59:59] [Server thread/INFO]: other\n{line}") == reason, line


def test_the_same_words_in_a_message_are_not_failures():
    for line in [
        "[12:00:00] [Server thread/INFO]: [Server] No player was found",
        "[12:00:00] [Server thread/INFO]: <Steve> Unknown or incomplete command",
        "[12:00:00] [Server thread/INFO]: Gave 1 [Diamond] to Steve",
    ]:
        assert failure(line) is None, line


def test_dedicated_server_denials_match_console_and_rcon_but_not_chat():
    # 26.4.1 server.jar assets/minecraft/lang/en_us.json
    for text in (
        "No player was found", "No entity was found", "That player does not exist",
        "Incorrect argument for command", "Unknown or incomplete command. See below for error",
        "Nothing changed. The player is already banned", "Nothing changed. The player is not an operator",
        "Nothing changed. The player is already an operator", "Nothing changed. The player isn't banned",
        "Saving is already turned off", "Saving is already turned on",
        "Unable to save the game (is there enough disk space?)",
        "Player is already whitelisted", "Player is not whitelisted",
        "Whitelist is already turned on", "Whitelist is already turned off",
    ):
        unchanged = text.startswith(("Nothing changed", "Saving is already", "Player is ", "Whitelist is already"))
        for prefix in ("", "System chat: ", *HEADS, HEADS[0] + "System chat: "):
            assert bool(failure(prefix + text)) != unchanged, text
            assert any(p.search(prefix + text) for p in UNCHANGED) == unchanged, text
            assert not any(p.search(prefix + "<Alex> " + text) for p in FAILURES + UNCHANGED)
            assert not any(p.search(prefix + "[Server] " + text) for p in FAILURES + UNCHANGED)


def test_dedicated_server_distinguishes_refusals_from_commands_that_changed_nothing():
    denied = [
        "Unable to summon entity due to duplicate UUIDs", "Entity Pig has no attribute minecraft:attack_knockback",
        "A team already exists by that name", "An objective already exists by that name",
        "There is no feature with type \"minecraft:none\"", "Could not find a structure of type \"minecraft:test\" nearby",
        "Invalid IP address", "No bossbar exists with the ID 'minecraft:missing'", "Failed to place template",
        "Target either already has the tag or has too many tags", "No targets accepted items into the specified slots",
        "World border cannot be smaller than 1 block wide", "You cannot trigger this objective yet",
        "Too many blocks in the specified area (maximum 32768, but specified 50000)",
        "Can't schedule for current tick", "Invalid position for summon", "Cannot spectate yourself",
    ]
    unchanged = [
        "No blocks were filled", "No blocks were cloned", "No biome entries were changed",
        "Target has no effects to remove", "No new recipes were learned", "Pack 'demo' is already enabled!",
        "Couldn't grant advancement sample to Alex as they already have it",
    ]
    for line in denied + unchanged:
        for head in ("", HEADS[0] + "System chat: "):
            assert bool(failure(head + line)) == (line in denied), line
            assert any(p.search(head + line) for p in UNCHANGED) == (line in unchanged), line
            for source in ("<Alex> ", "[Server] "):
                assert not any(p.search(head + source + line) for p in FAILURES + UNCHANGED), line
    for line in ("There are no objectives", "There are no teams", "No longer spectating an entity"):
        assert not any(p.search(line) for p in FAILURES + UNCHANGED)


def test_seed_reply_reads_the_number():
    field = next(f for f in MANIFEST["commands"]["fields"] if f["name"] == "seed")
    m = re.search(field["reply_pattern"], "[12:00:00] [Server thread/INFO]: Seed: [-4172144997902289642]")
    assert m and m.group("seed") == "-4172144997902289642"
    assert not re.search(field["reply_pattern"], "[12:00:00 INFO]: <Alex> Seed: [1]")


def test_help_returns_all_usage_lines_without_adjacent_chat():
    pattern = re.compile(command("help")["reply_pattern"])
    for header in ("", HEADS[0] + "System chat: "):
        usage = [header + text for text in ("/time set (<time>|<timemarker>)", "/time add <time>", "/time pause")]
        block = "\r\n".join(usage)
        reply = pattern.search(block + "\r\n" + HEADS[0] + "<Alex> /time query")
        assert reply.group().splitlines() == usage


def test_live_server_responses_are_recognized_without_forwarding_other_chat():
    # 26.4.1 전용 서버와 Paper·Folia 26.3의 파이프 응답.
    for name, text in (
        ("advancement", "Granted the advancement [Minecraft] to Alex"),
        ("clear", "Found 128 matching item(s) on player Alex"),
        ("debug", "Started tick profiling"),
        ("debug", "Stopped tick profiling after 1.35 second(s) and 28 tick(s) (20.72 tick(s) per second)"),
        ("debug", "Traced 1 command(s) from function 'qa:marker' to output file debug-trace.txt"),
        ("effect", "Removed every effect from Alex"),
        ("enchant", "Applied enchantment Unbreaking I to Alex's item"),
        ("execute", "Test passed. Count: 1"),
        ("experience", "Alex has 0 experience levels"),
        ("function", "Function qa:marker returned 17"),
        ("item", "Replaced 1 slot(s) on Alex with [Stone]"),
        ("jfr", "JFR profiling started"),
        ("jfr", r"JFR profiling stopped and dumped to debug\server-2026-12-27-181835.jfr"),
        ("loot", "Dropped 9 items"),
        ("particle", "Displaying particle minecraft:flame"),
        ("perf", "Started a 10-second performance profiling run (use '/perf stop' to stop early)"),
        ("perf", "Stopped performance profiling after 1.07 second(s) and 22 tick(s) (20.52 tick(s) per second)"),
        ("playsound", "Played sound minecraft:block.note_block.pling to Alex"),
        ("posteffect", "Removed all post effects from Alex"),
        ("vanilla-recipe", "Unlocked 1 recipe(s) for Alex"),
        ("ride", "Pig started riding Cow"),
        ("ride", "Pig stopped riding Cow"),
        ("schedule", "Scheduled function 'qa:marker' in 1200 tick(s) at gametime 1578"),
        ("schedule", "Removed 1 schedule(s) with ID qa:marker"),
        ("spawnpoint", "Set spawn point to 0, 64, 0 [0.0, 0.0] in minecraft:overworld for Alex"),
        ("spectate", "Now spectating Pig"),
        ("spreadplayers", "Spread 1 entity/entities around 0.5, 0.5 with an average distance of 0.00 block(s) apart"),
        ("stopsound", "Stopped all sounds"),
        ("swing", "Made Alex swing an arm"),
        ("tag", "There are no tags on the 0 entities"),
        ("title", "Cleared titles for Alex"),
        ("transfer", "Transferring Alex to 127.0.0.1:25565"),
        ("trigger", "Triggered [points]"),
        ("compute", "minecraft:brewing/uses_default returned value 20"),
        ("fillbiome", "4 biome entry/entries set between 0, 64, 0 and 1, 64, 1"),
        ("gamerule", "Game rule keep_inventory is currently set to false"),
        ("locate", "The nearest minecraft:plains is at [128, 66, 176] (249 blocks away)"),
        ("place", 'Placed "minecraft:oak" at 0, 90, 0'),
        ("team", "There are no teams"),
        ("scoreboard", "Probe has 42 [trial]"),
        ("rotate", "Rotated Pig"),
        ("setworldspawn", "Set the world spawn point to 0, 64, 0 [0.0, 0.0] in minecraft:overworld"),
        ("time-query", "Clock minecraft:overworld is at 25188 tick(s)"),
        ("save-off", "Automatic saving is now disabled"),
        ("save-flush", "Saved the game"),
        ("save-on", "Automatic saving is now enabled"),
    ):
        pattern = re.compile(command(name)["reply_pattern"])
        assert pattern.search(HEADS[0] + "System chat: " + text)
        assert pattern.search(text)
        assert not pattern.search(HEADS[1] + "<Alex> " + text)
        assert not pattern.search(HEADS[1] + "[Server] " + text)
    for text in ("Unknown function 'minecraft:demo'", "That position is not loaded",
                 "Could not set the block", "Test failed", "Entity Pig has no profile",
                 "Failed to dump JFR recording: Not currently profiling"):
        assert failure(text)
        assert not failure(HEADS[0] + "[Server] " + text)


def test_repeating_start_and_mount_leaves_the_previous_state():
    for text in ("The tick profiler is already started", "The performance profiler is already started",
                 "Pig is already riding Cow"):
        assert any(p.search(HEADS[0] + text) for p in UNCHANGED)
        assert not any(p.search(HEADS[0] + "<Alex> " + text) for p in UNCHANGED)
    assert failure("Pig couldn't start riding Cow")


def test_denials_and_start_messages_are_not_completion():
    for text in ("Only one player is allowed, but the provided selector allows more than one",
                 "No matches for selector 'qa:missing' of type 'minecraft:test_instance'",
                 "Must specify at least one player to transfer", "Pig cannot be spectated",
                 "Test qa:absent could not be found", "Entity Pig has no loot table"):
        assert failure(text)
        assert not failure(HEADS[0] + "<Alex> " + text)
    for name, text in (("function", "Running function qa:marker"), ("test", "Running 1 test(s)..."),
                       ("reload", "Reloading!"), ("trigger", "Enabled trigger [points] for Alex")):
        assert not re.search(command(name).get("reply_pattern", r"$.+"), text)


GRACEFUL = [re.compile(p) for p in MANIFEST["detection"]["graceful_exit_patterns"]]


def graceful(line):
    return any(p.search(line) for p in GRACEFUL)


def test_stop_command_answer_is_a_graceful_exit():
    for line in [
        "[12:00:00] [Server thread/INFO]: Stopping the server",
        # 26.x는 명령 답 앞에 `System chat: `을 붙인다 (PC 정규 설치 26.3 파이프 실측의 stop 답)
        "[12:00:00] [Server thread/INFO]: System chat: Stopping the server",
        "[12:00:00 INFO]: Stopping the server",
    ]:
        assert graceful(line), line


def test_chat_with_the_stop_words_is_not_a_graceful_exit():
    for line in [
        "[12:00:00] [Server thread/INFO]: <Steve> Stopping the server",
        "[12:00:00] [Server thread/INFO]: [Server] Stopping the server",
        "[12:00:00] [Server thread/INFO]: System chat: <Steve> Stopping the server",
    ]:
        assert not graceful(line), line


# 실제 서버 줄 (클라우드 Linux 실측 2026-10-28: 26.3 바닐라·Paper·Forge·NeoForge·Fabric·Spigot, 26.1 바닐라·NeoForge, Folia 26.1.2)
# 로그 머리 세 모양: 바닐라·Fabric·Quilt·Spigot `[시각] [스레드/레벨]: `, Paper 계열 `[시각 레벨]: `,
# Forge·NeoForge `[시각] [스레드/레벨] [minecraft/로거]: `. 26.3은 명령 답 앞에 `System chat: `을 붙이고 26.1은 붙이지 않는다
HEADS = ["[20:36:46] [Server thread/INFO]: ", "[19:56:12 INFO]: ", "[20:38:12] [Server thread/INFO] [minecraft/MinecraftServer]: "]


def test_a_missing_teleport_target_is_a_failure():
    """`tp <없는 이름> …`의 답은 `No entity was found`다 (`No player was found`가 아니다)"""
    for head in HEADS:
        for body in ["No entity was found", "System chat: No entity was found"]:
            assert failure(head + body) == "No entity was found", head + body


EXT = MANIFEST["extensions"]["saba-core"]
JOIN = [re.compile(p) for p in EXT["player_join_patterns"]]
LEAVE = [re.compile(p) for p in EXT["player_leave_patterns"]]


def test_join_and_leave_lines_of_every_server_family():
    for head in HEADS:
        assert any(p.search(head + "SabaBot joined the game") for p in JOIN), head
        assert any(p.search(head + "SabaBot left the game") for p in LEAVE), head


CHAT = [re.compile(p) for p in EXT["chat_patterns"]]


def _chat(line):
    for p in CHAT:
        m = p.search(line)
        if m:
            return m.group("name"), m.group("message")
    return None


def test_chat_lines_name_the_player_and_the_message():
    """게임 채팅 전달: `<이름> 본문`(서명 없는 채팅은 `[Not Secure] ` 앞머리)만 채팅이다"""
    for head in HEADS:
        assert _chat(head + "<Steve> Hello everyone!") == ("Steve", "Hello everyone!"), head
        assert _chat(head + "[Not Secure] <Alex> !d 안녕") == ("Alex", "!d 안녕"), head
        assert _chat(head + "<Steve> <Bob> fake") == ("Steve", "<Bob> fake"), "a typed name stays in the message"
        for other in ["[Steve] said by /say", "* Steve waves", "Steve joined the game", "System chat: <Steve> x"]:
            assert _chat(head + other) is None, other
    assert _chat("<Steve> no log head") is None


RULES = {r["name"]: r for r in MANIFEST["syntax_highlight"]["rules"]}


def highlight(name, line):
    m = re.search(RULES[name]["pattern"], line)
    if not m:
        return None
    return m.group("hl") if "hl" in m.re.groupindex else m.group(0)


def test_rejected_commands_are_colored_as_errors():
    for head in HEADS:
        for body, hl in [
            ("System chat: No player was found", "No player was found"),
            ("No entity was found", "No entity was found"),
            ("System chat: Unknown or incomplete command. See below for error", "Unknown or incomplete command. See below for error"),
            ("System chat: Incorrect argument for command", "Incorrect argument for command"),
            ("System chat: Unknown item 'minecraft:not_an_item_saba'", "Unknown item 'minecraft:not_an_item_saba'"),
        ]:
            assert highlight("command_rejected", head + body) == hl, head + body
    assert highlight("command_rejected", "[20:00:00] [Server thread/INFO]: [Not Secure] [Server] No player was found") is None
    assert highlight("command_rejected", "[20:00:00] [Server thread/INFO]: <Steve> No entity was found") is None
    # 채팅에 로그 머리 끝(`]: `)을 흉내 내도 칠하지 않는다
    assert highlight("command_rejected", "[20:00:00] [Server thread/INFO]: <Steve> x]: No player was found") is None
    assert highlight("player_join", "[20:00:00] [Server thread/INFO]: <Steve> a]: Bob joined the game") is None
    # 틀린 자리 표시: 오류 다음 줄 `System chat: ...ive Steve not_an_item_saba<--[HERE]`
    assert highlight("command_error_here", "[20:00:00 INFO]: System chat: ...ive Steve not_an_item_saba<--[HERE]") == "<--[HERE]"


def test_admin_feedback_of_26x_is_highlighted():
    for body, hl in [
        ("System chat: Made Steve a server operator", "Made Steve a server operator"),
        ("System chat: Made Steve no longer a server operator", "Made Steve no longer a server operator"),
        ("System chat: Added Steve to the whitelist", "Added Steve to the whitelist"),
        ("System chat: Removed Steve from the whitelist", "Removed Steve from the whitelist"),
        ("System chat: Banned Steve: saba test", "Banned Steve"),
        ("System chat: Unbanned Steve", "Unbanned Steve"),
        ("Kicked SabaBot: saba test", "Kicked SabaBot"),
        ("Teleported SabaBot to 0.500000, 100.000000, 0.500000", "Teleported SabaBot"),
        ("Set SabaBot's game mode to Creative Mode", "Set SabaBot's game mode"),
    ]:
        for head in HEADS:
            assert highlight("admin_target", head + body) == hl, head + body


def test_bukkit_unknown_command_is_a_failure():
    """Spigot은 모르는 명령에 `Unknown command. Type "/help" for help.`(spigot.yml messages.unknown-command),
    CraftBukkit은 `Type "help"`로 답한다 (실측 26.1·26.3)"""
    for line in ['[21:20:21] [Server thread/INFO]: Unknown command. Type "/help" for help.',
                 '[22:00:00] [Server thread/INFO]: Unknown command. Type "help" for help.']:
        assert failure(line) == "Unknown command", line
        assert highlight("command_rejected", line) == line.split("]: ", 1)[1]
    assert failure('[22:00:00] [Server thread/INFO]: <Steve> Unknown command. Type "help" for help.') is None


def test_spigot_kick_leave_line_ends_with_a_period():
    """Spigot·CraftBukkit은 추방·밴으로 나갈 때 `left the game.`을 찍는다 (실측 26.1, 보통 퇴장은 마침표가 없다)"""
    line = "[20:49:16] [Server thread/INFO]: SabaBot left the game."
    m = next((p.search(line) for p in LEAVE if p.search(line)), None)
    assert m and m.group("name") == "SabaBot"
    assert highlight("player_leave", line) == "SabaBot"


def test_system_chat_join_and_leave_lines_are_counted():
    """PC 실측 (2026-10-30): 접속·퇴장이 `System chat: ` 뒤에 찍힌다. 채팅 줄은 그대로 `<이름> 본문`"""
    head = "[05:19:12] [Server thread/INFO]: "
    for patterns, rule, line in ((JOIN, "player_join", "System chat: KimchiMayo joined the game"),
                                 (LEAVE, "player_leave", "System chat: KimchiMayo left the game")):
        m = next((p.search(head + line) for p in patterns if p.search(head + line)), None)
        assert m and m.group("name") == "KimchiMayo", line
        assert highlight(rule, head + line) == "KimchiMayo"
    # 플레이어가 채팅에 같은 문구를 쳐도 세지 않는다
    assert not any(p.search(head + "<Steve> System chat: Bob joined the game") for p in JOIN)
    assert not any(p.search(head + "System chat: <Steve> Bob left the game") for p in LEAVE)


def _event_name(patterns, line):
    found = [m.group("name") for p in patterns if (m := p.search(line))]
    return found[0] if found else None


def test_bedrock_and_offline_names_join_leave_and_chat():
    """Floodgate는 베드락 이름 앞에 `.`을 붙인다(Floodgate config.yml username-prefix 기본값). online-mode=false 서버는
    `-` 같은 글자도 받는다. `/say`(`[이름] …`)·`/me`(`* 이름 …`) 줄은 접속·퇴장이 아니다"""
    for head in HEADS:
        for who in [".BedrockSteve", "Name-1"]:
            assert _event_name(JOIN, head + who + " joined the game") == who, head
            assert _event_name(JOIN, head + who + " (formerly known as .Old-Name) joined the game") == who, head
            assert _event_name(LEAVE, head + who + " left the game") == who, head
            assert _chat(head + f"<{who}> hello") == (who, "hello"), head
        for spoof in ["[Steve] joined the game", "[Steve] left the game", "* joined the game", "* left the game",
                      "[.Steve] X joined the game", "<.Steve> X left the game"]:
            assert _event_name(JOIN, head + spoof) is None and _event_name(LEAVE, head + spoof) is None, spoof
        # 접속 이름은 데몬 자동 강퇴의 `kick {player}` 인자가 된다: 대상 선택자(`@a`)가 이름으로 잡히면 전원 강퇴다
        for selector in ["@a", "@e", "@p", "Steve;stop", "@a[limit=1]"]:
            assert _event_name(JOIN, head + selector + " joined the game") is None, selector
            assert _event_name(LEAVE, head + selector + " left the game") is None, selector
            assert _chat(head + f"<{selector}> hello") is None, selector
    head = HEADS[0]
    assert highlight("player_join", head + ".BedrockSteve joined the game") == ".BedrockSteve"
    assert highlight("player_leave", head + ".BedrockSteve left the game") == ".BedrockSteve"
    assert highlight("player_login", head + ".BedrockSteve[/127.0.0.1:57348] logged in with entity id 21 at (0.5, 68.0, 0.5)") == ".BedrockSteve"
    assert highlight("player_disconnect_reason", head + ".BedrockSteve lost connection: Disconnected") == "Disconnected"


def test_player_events_are_bound_to_the_message_start():
    head = HEADS[0]
    assert highlight("player_join", head + "SabaBot joined the game") == "SabaBot"
    assert highlight("player_leave", head + "SabaBot left the game") == "SabaBot"
    assert highlight("player_join", head + "<Steve> Bob joined the game") is None
    assert highlight("player_leave", head + "[Not Secure] [Server] Bob left the game") is None
    assert highlight("player_login", head + "SabaBot[/127.0.0.1:57348] logged in with entity id 21 at (0.5, 68.0, 0.5)") == "SabaBot"
    assert highlight("player_disconnect_reason", head + "SabaBot lost connection: You are banned from this server") == "You are banned from this server"


def test_structure_of_the_three_log_heads_is_dimmed():
    assert highlight("system_chat", HEADS[0] + "System chat: Saved the game") == "System chat:"
    assert highlight("not_secure", HEADS[1] + "[Not Secure] [Server] 사바쨩 시험 공지 test") == "[Not Secure]"
    assert highlight("forge_logger", HEADS[2] + "Done (5.2s)!") == "[minecraft/MinecraftServer]"
    assert highlight("plugin_tag", "[19:55:12 INFO]: [spark] Starting background profiler...") == "[spark]"
    assert highlight("plugin_tag", "[19:55:12 INFO]: [Not Secure] [Server] hi") is None
    # JVM이 표준 오류로 내는 경고 (로그 머리 없음)
    assert highlight("jvm_warning", "WARNING: A restricted method in java.lang.System has been called")


def test_a_live_backup_waits_for_the_flushed_save():
    """켜진 서버 백업은 `save-all flush`를 보내고 "Saved the game" 줄을 기다린다 (실측 26.x 11종·1.20.4 4종:
    1.20.4는 답 뒤 2~3초 지나 이 줄이 나왔다). 채팅으로 같은 말을 쳐도, 저장 시작 줄에도 맞지 않는다"""
    backup = MANIFEST["backup"]
    fields = {f["name"]: f for f in MANIFEST["commands"]["fields"]}
    assert fields[backup["save_command"]]["console_template"] == "save-all flush"
    assert fields[backup["save_command"]].get("remote") is False
    done = re.compile(backup["save_done_pattern"])
    for head in HEADS:
        for body in ["Saved the game", "System chat: Saved the game"]:
            assert done.search(head + body), head + body
        assert not done.search(head + "Saving the game (this may take a moment!)")
        assert not done.search(head + "<Steve> Saved the game")
        assert not done.search(head + "<Steve> x]: Saved the game")
    # RCON 답에는 로그 머리가 없다 (데몬이 시작하지 않은 서버는 RCON으로만 저장 명령을 보낸다)
    assert done.search("Saved the game")
    assert not done.search("<Steve> Saved the game")


def test_folia_rejects_the_backup_save():
    """Folia에는 save-all이 없다: 그 답이 실패 모양에 걸려야 데몬이 저장 없는 백업을 만들지 않는다 (실측 Folia 26.1.2)"""
    assert failure("[22:30:37 INFO]: Unknown or incomplete command. See below for error") is not None
    for name in ("save-all", MANIFEST["backup"]["save_command"]):
        assert command(name)["disabled_when"] == {"field": "server_type", "equals": "folia"}
    for name in ("save-off", "save-on"):
        assert "disabled_when" not in command(name)


def test_advancement_challenge_and_goal_titles_are_highlighted():
    """바닐라 발전 과제 알림 세 가지(advancement·challenge·goal), 제목에 '·?·숫자가 들어가도 칠한다"""
    head = "[17:50:00] [Server thread/INFO]: "
    assert highlight("advancement", head + "Steve has made the advancement [Isn't It Iron Pick]") == "Isn't It Iron Pick"
    assert highlight("advancement", head + "Steve has completed the challenge [Adventuring Time]") == "Adventuring Time"
    assert highlight("advancement", head + "Steve has reached the goal [Who's the Pillager Now?]") == "Who's the Pillager Now?"


def command(name):
    return next(f for f in MANIFEST["commands"]["fields"] if f["name"] == name)


def required_inputs(name):
    return [i["name"] for i in command(name).get("inputs", []) if i.get("required")]


def test_dedicated_server_commands_and_redirects():
    # 26.4.1 전용 서버의 help 출력. 항상 실행 주체를 밝혀야 하는 두 명령도 포함한다.
    dedicated = set("""
        advancement attribute ban ban-ip banlist bossbar clear clone compute damage data datapack debug
        defaultgamemode deop dialog difficulty effect enchant execute experience fetchprofile fill fillbiome
        forceload function gamemode gamerule give help item jfr kick kill list locate loot me msg op pardon
        pardon-ip particle perf place playsound posteffect random recipe reload return ride rotate save-all
        save-off save-on say schedule scoreboard seed setblock setidletimeout setworldspawn spawnpoint
        spectate spreadplayers stop stopsound stopwatch summon swing tag team teammsg teleport tellraw
        test tick time title transfer trigger version waypoint weather whitelist worldborder
    """.split())
    fields = MANIFEST["commands"]["fields"]
    roots = {f.get("console_template", f["name"]).split(" run ")[-1].split()[0] for f in fields}
    redirects = {"tp": "teleport", "tm": "teammsg", "tell": "msg", "w": "msg", "xp": "experience"}
    assert {redirects.get(name, name) for name in roots} == dedicated
    for alias, root in redirects.items():
        assert any({root, alias} <= {f["name"], *MANIFEST["aliases"]["commands"].get(f["name"], {}).get("aliases", [])}
                   for f in fields), alias
    assert len(fields) == len({f["name"] for f in fields})
    for f in fields:
        assert f["description"] and f["risk"] in {"safe", "caution", "danger"}, f["name"]
        assert [i["name"] for i in f["inputs"]] != ["args"], f["name"]
    for path in (pathlib.Path(__file__).parent / "locales").glob("*.json"):
        localized = json.loads(path.read_text(encoding="utf-8"))["commands"]
        for f in fields:
            entry = localized[f["name"]]
            assert entry["label"] and entry["description"], (path.name, f["name"])
            for item in f["inputs"]:
                assert entry["inputs"][item["name"]]["label"], (path.name, f["name"], item["name"])


def test_subcommands_amounts_and_permission_boundaries():
    assert required_inputs("difficulty") == []
    assert command("list")["inputs"][0]["options"] == ["uuids"]
    assert command("time")["console_template"] == "time set {value}"
    assert command("time-add")["console_template"] == "time add {value}"
    assert command("time-query")["console_template"] == "time query {value}"
    assert command("weather")["method"] == "module"
    count = command("give")["inputs"][-1]
    assert count["type"] == "integer" and count["default"] == 1 and count["min"] == 1
    assert count.get("max", 128) >= 128
    for name in ("execute", "return", "function", "schedule", "transfer", "test", "datapack"):
        assert command(name)["risk"] == "danger" and command(name)["remote"] is False, name
    for name in ("teammsg", "trigger"):
        field = command(name)
        assert field["remote"] is False and field["console_template"].startswith("execute as {player} run " + name)
        assert "player" in required_inputs(name)


def test_console_commands_require_what_the_console_needs():
    """콘솔은 실행 주체가 플레이어가 아니라 대상 없는 `gamemode <mode>`가 실패하고,
    `whitelist add|remove`는 <targets>가 있어야 한다 (minecraft.wiki Commands/gamemode·Commands/whitelist).
    빈 칸으로 보내 서버가 거절하게 두지 않고 데몬이 먼저 '필수'로 막는다"""
    assert required_inputs("gamemode") == ["mode", "player"]
    assert command("whitelist-add")["console_template"] == "whitelist add {player}"
    assert command("whitelist-remove")["console_template"] == "whitelist remove {player}"
    assert required_inputs("whitelist-add") == required_inputs("whitelist-remove") == ["player"]
    # 인자가 없는 나머지 동작만 `whitelist`에 남는다
    whitelist = command("whitelist")
    assert whitelist["console_template"] == "whitelist {action}"
    assert [i["name"] for i in whitelist["inputs"]] == ["action"]
    assert whitelist["inputs"][0]["options"] == ["list", "on", "off", "reload"]


def test_gamerule_takes_any_rule_name_and_an_optional_value():
    """`gamerule <rule name> [<value>]` (minecraft.wiki Commands/gamerule). 규칙 이름은 1.21.11(스냅숏 25w44a)부터
    snake_case 리소스 위치로 바뀌어(doDaylightCycle → minecraft:advance_time) 고정 선택지는 어느 한쪽 버전에서
    없는 규칙이 된다. 그래서 직접 입력이고, lifecycle.command()가 이름을 서버 버전에 맞춘다(method = "module").
    값을 비우면 서버가 지금 값을 답한다"""
    gamerule = command("gamerule")
    assert gamerule["method"] == "module" and "console_template" not in gamerule
    assert gamerule["risk"] == "caution"
    assert required_inputs("gamerule") == ["rule"]
    assert {i.get("type", "text") for i in gamerule["inputs"]} == {"text"}


def test_the_java_path_setting_declares_the_java_runtime():
    """데몬은 `runtime = "java"`인 설정을 가진 모듈에만 찾은 Java 목록(SABA_JAVA_RUNTIMES)을 넘기고,
    사용자가 고른 경로를 격리된 실행에 열어 준다 (감사 D4: 데몬이 java_path라는 이름을 알지 않는다)"""
    fields = {f["name"]: f for f in MANIFEST["settings"]["fields"]}
    assert {name for name, f in fields.items() if "runtime" in f} == {"java_path"}
    assert fields["java_path"]["runtime"] == "java"


def test_server_properties_follow_release_and_distribution():
    """동봉한 1.21.9 계열의 키와 Vanilla 26.4.1이 만든 키를 각각 대조한다."""
    fields = {f["name"]: f for f in MANIFEST["settings"]["fields"]}
    ranged = {name: f["versions"] for name, f in fields.items() if "versions" in f}
    assert ranged == {
        "spawn_animals": "<1.21.2",
        "spawn_npcs": "<1.21.2",
        "pvp": "<1.21.9",
        "allow_nether": "<1.21.9",
        "spawn_monsters": "<1.21.9",
        "enable_command_block": "<1.21.9",
        "chat_spam_threshold_seconds": ">=26.2",
        "command_spam_threshold_seconds": ">=26.2",
        "allowed_connection_ids": ">=26.4",
        "status_contact_details": ">=26.4",
        "enable_legacy_status": ">=26.4",
        "key_rotation_period_seconds": ">=26.4",
    }
    reference = (pathlib.Path(__file__).parent / "server.properties").read_text(encoding="utf-8")
    current_keys = {line.split("=", 1)[0] for line in reference.splitlines() if "=" in line and not line.startswith("#")}
    fixed = {"enable-rcon", "rcon.password", "rcon.port", "broadcast-rcon-to-ops"}
    assert {f["file_key"] for f in fields.values() if "file_key" in f and "versions" not in f} == current_keys - fixed
    kinds = fields["debug"]["visible_when"]
    assert kinds["field"] == "server_type" and "vanilla" not in kinds["in"]
    assert {"paper", "folia"}.issubset(kinds["in"])



def test_player_lists_use_declared_commands_and_the_whitelist_setting():
    """플레이어 목록(`[[lists]]`): 넣기·빼기는 이미 있는 명령이고 첫 입력이 플레이어 이름이다.
    목록을 쓸지 정하는 설정(`setting`)은 켜고 끄는 값이다"""
    commands = {c["name"]: c for c in MANIFEST["commands"]["fields"]}
    settings = {f["name"]: f for f in MANIFEST["settings"]["fields"]}
    lists = {entry["id"]: entry for entry in MANIFEST["lists"]}
    for entry in lists.values():
        for name in (entry["add"], entry["remove"]):
            assert commands[name]["inputs"][0]["name"] == "player", name
        if "setting" in entry:
            assert settings[entry["setting"]]["type"] == "boolean", entry["id"]
    locales = pathlib.Path(__file__).parent / "locales"
    for path in sorted(locales.glob("*.json")):
        names = json.loads(path.read_text(encoding="utf-8")).get("lists", {})
        assert set(names) == set(lists) and all(names.values()), path.name
