# 사바쨩 모듈 개발 가이드

모듈은 게임 서버 하나를 사바쨩 데몬이 다룰 수 있게 해 주는 "설명서"다. 이 문서는 모듈을 **만드는 순서와 요령**을 다룬다. 키와 함수의 기준은 saba-chan의 [모듈 계약](https://github.com/WareAoba/saba-chan/blob/main/docs/architecture/02-modules.md)이다. 여기서는 그 표를 되풀이하지 않는다.

참고할 실제 모듈:

| 모듈 | 볼 만한 점 |
|---|---|
| `minecraft` | 콘솔(stdin) 명령, `download` 설치, 백업, 공지, 버전 목록 |
| `zomboid` | 콘솔 명령, `steamcmd` 설치, 인스턴스별 데이터 폴더(`cache_dir`) |
| `palworld` | 콘솔이 없는 게임: REST 명령, `[protocols.rest]`·`[remote_access]`, `ue4-ini` 익스텐션 |
| `__example` | 주석이 달린 빈 틀 (`__example__module.toml`, `__example__lifecycle.py`) |
| `terraria` | 공식 zip 설치(OS 폴더 고르기), cp1252 설정 파일 보존, 포터블 런타임(XNA), 의사 콘솔(`console = "pty"`), 언어별 콘솔 문구 |

## 0. 만들기 전에: 조사와 실측

모듈이 틀리는 가장 흔한 이유는 문서나 기억으로 값을 채우는 것이다. 코드를 쓰기 전에 게임을 조사하고, 실제 서버를 받아 실행해 본다.
조사 표, 배포물 확인, 서버 실행의 절차는 [maker/references/research.md](../maker/references/research.md)에 있다.
지난 모듈에서 실제로 난 결함과 막는 방법은 [maker/references/lessons.md](../maker/references/lessons.md)에 있다.

## 1. 통신 경로: STDIN → REST → RCON

- 게임 명령은 전부 데몬을 거친다. 게임이 지원하는 것 중 **서버 콘솔(stdin)**을 먼저, 없으면 게임의 **REST API**, 둘 다 없을 때만 **RCON**을 쓴다. REST가 있으면 RCON은 `supported`에 넣지 않는다. 콘솔 게임이 RCON도 받으면 `supported = ["stdin", "rcon"]`과 `rcon_port`를 적는다: 데몬은 관리형 시작을 끈 인스턴스(콘솔이 없다)에만 RCON을 쓴다(02-modules.md §1.2 RCON 정책, minecraft·zomboid).
- 콘솔이나 REST가 있는 게임에 RCON 설정이 있으면 모듈이 실행 전·설정 저장·첫 설치 때마다 **끈다**. 끄는 값은 코드에 적지 않고 module.toml `[remote_access]` 한 곳에 적는다(saba-core 0.1.14-beta.2). 공용 `remote_access_values(MODULE_DIR, config)`가 그 값을 주고 `enforce_remote_access`가 실행 전에 파일과 다른 값만 쓴다. 예: minecraft `[remote_access.rcon] off = { enable-rcon = "false" }`, palworld `forced = { RESTAPIEnabled = "True", RCONEnabled = "False" }`, zomboid는 `RCONPassword`를 비운다. 관리형 시작을 끈 콘솔 게임(stdin이 없다)만 데몬이 준 포트·비밀번호로 RCON을 켠다(`[remote_access.rcon] on`·`port`·`password`).
- **RCON만 받는 게임**(`supported = ["rcon"]`): `[protocols] rcon_port`(게임의 기본 RCON 포트)가 필수다. 데몬이 처음 시작할 때 인스턴스마다 포트와 무작위 비밀번호를 정해 인스턴스 폴더 `rcon.json`에 두고, 모듈 config에 `rcon_port`·`rcon_password`로 넘긴다. 모듈은 `get_launch_command`(또는 실행 전 준비)에서 이 값을 게임 설정에 쓰고, RCON을 127.0.0.1에서만 받게 한다. 데몬은 `127.0.0.1:<rcon_port>`에만 접속한다.
  - 콘솔 명령(`method = "console"`)과 정의에 없는 한 줄은 데몬이 RCON으로 보낸다. 모듈이 RCON 소켓을 직접 열지 않는다.
  - 정지는 데몬이 RCON으로 `stop_command`를 보내지 않는다. 모듈 `stop()`이 데몬을 거쳐 RCON으로 정지 명령을 보낸다: `daemon_rcon_command(instance_id, "<정지 명령>")`(0.1.12+). 보낼 수 없으면 `graceful_stop_unavailable`(§3 stop).
  - RCON 포트·비밀번호를 설정 화면(`[[settings.fields]]`)에 두지 않는다. 비밀번호를 로그·응답·오류 문구에 쓰지 않는다.
- 공용 도우미 파일 이름은 `daemon_rcon.py`지만 RCON 클라이언트가 아니다. 데몬 API와 프로세스 처리 도우미다(§5).

## 2. 데몬과 모듈이 주고받는 방식

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/module-call-dark.svg">
  <img src="images/module-call-light.svg" alt="데몬이 python lifecycle.py &lt;함수 이름&gt;을 띄워 stdin으로 설정 JSON을 넣고, stdout에서 결과 JSON을, stderr에서 로그와 PROGRESS 진행 상황을 받는다.">
</picture>

- 함수마다 새 Python 프로세스가 뜬다. 모듈은 상태를 메모리에 들고 있지 않는다. 필요한 값은 매번 config나 게임 설정 파일에서 읽는다.
- 답은 늘 JSON 객체이고 `success: bool`을 넣는다. 실패해도 **종료 코드 0**으로 끝낸다(0이 아니면 데몬이 stdout을 버린다).
- 로그는 `print(..., file=sys.stderr)`로만 쓴다. stdout에 찍으면 결과 JSON이 깨질 수 있다.
- 데몬은 `PYTHONPATH`에 공용 폴더(`i18n.py`, `daemon_rcon.py`)와 익스텐션 폴더를 넣는다. `SABA_LANG`은 호출 언어다. 공용 파일을 모듈 폴더에 복사하지 않는다.
- 0.1.10부터 모든 Python 호출에 `SABA_HOST_DIR`을 준다. SDK가 이 통로로 인스턴스의 stdin·REST 요청을 보낸다. 모듈은 HOST 파일이나 IPC 토큰을 직접 다루지 않는다. 0.1.12부터 데몬은 모듈에 IPC 토큰(`SABA_TOKEN_PATH`)을 주지 않아 데몬 HTTP API를 직접 부를 수 없고, `daemon_post`와 HTTP 대체 길은 지웠다. `SABA_HOST_DIR`이 없으면 SDK가 `ConnectionError`(`error_code` `no_host`)를 낸다.
- 결과 stdout의 상한은 4 MiB다. 일반 stderr는 마지막 200줄, 합계 64 KiB만 보존한다. 일반 호출은 최대 8개, `install_server`는 별도로 최대 2개가 동시에 실행된다. 기본 기한은 120초이고 설치는 1800초다. 자리 대기도 기한에 들지만 격리 실행 준비는 빠진다. 전체 규칙과 오류 필드는 [실행기 계약](https://github.com/WareAoba/saba-chan/blob/main/docs/architecture/01-daemon-core.md#71-srcpluginmodrs-python-모듈익스텐션-실행기-단발-프로세스)을 따른다.

### 서버 실행: managed가 기본

모든 서버는 기본으로 **managed**다. saba-runner가 서버를 띄우고 PID, 콘솔 입출력, 종료 코드를 쥔다. 데몬이 재시작해도 콘솔(stdin)은 이어진다.

- 데몬이 `get_launch_command`를 부르고, 받은 `program`/`args`/`working_dir`/`env_vars`로 서버를 띄운다. 모듈은 프로세스를 직접 띄우지 않는다.
- 인스턴스 설정 `managed_start = false`면 non-managed다. 이때도 데몬이 같은 `get_launch_command`로 띄우고, 정지는 모듈의 `stop`에 맡긴다. 상태는 모듈에 `status`가 있으면 그것을 부르고, 없으면 데몬이 추적하는 PID가 살아 있는지로 답한다(saba-core 0.1.14-beta.2).
- config의 `managed`(bool)로 지금 어느 쪽인지 알 수 있다.

### 데몬이 함수를 부르는 때

| 때 | 함수 |
|---|---|
| 서버 시작 전 점검 (critical 문제가 있으면 시작하지 않는다) | `validate` |
| 서버 시작 | `get_launch_command` |
| 정지: 콘솔이 있는 managed 서버는 데몬이 `[config] stop_command`를 stdin으로 보낸다. 콘솔이 없거나 non-managed면 | `stop` |
| non-managed 상태 조회 (선택. 없으면 데몬이 추적 PID로 답한다) | `status` |
| `method = "module"` 명령 | `command` |
| REST 명령 전에 접속 정보가 필요할 때 | `get_credentials` |
| 설정 화면 저장 / 읽기 / 초기화 | `configure` / `read_properties`, `import_settings` / `reset_properties`, `reset_server` |
| 기존 서버 가져오기 | `import_settings` |
| 설치·업데이트 | `list_versions`, `get_version_details`, `install_server`, `get_installed_version` |
| 기타 | `accept_agreements`(`[[agreements]]`를 선언했을 때), `diagnose_log`, `backup_paths`(`[backup] hook = true`일 때), `instance_commands`(`[commands] hook = true`일 때) |
| 조회·접속자 수 | `[[queries]]`의 `function`, `[status] players`가 가리키는 함수 (이름은 module.toml이 정한다) |

필수는 `get_launch_command` 하나다. 나머지는 지원할 기능만 만들고, 만들었으면 `FUNCTIONS` 표에 꼭 넣는다. 훅을 켰거나 module.toml이 이름으로 가리킨 함수는 반드시 만든다(적합성 키트가 둘 다 검사한다).

## 3. 빠른 시작

1. 폴더를 만든다. 폴더 이름 = `[module] name` (영문 소문자).
   ```
   mygame/
     module.toml
     lifecycle.py
     locales/en.json   (선택, 화면 문구)
     icon.png          (선택)
   ```
2. `__example/__example__module.toml`을 `module.toml`로, `__example/__example__lifecycle.py`를 `lifecycle.py`로 복사한다. `__example/locales/`도 복사하고 필요 없는 부분을 지운다.
3. 최소 `module.toml`:
   ```toml
   [module]
   schema_version = 1
   name = "mygame"
   version = "0.1.0"
   entry = "lifecycle.py"

   [module.dependencies]
   saba-core = ">=0.1.2"

   [protocols]
   supported = ["stdin"]
   default = "stdin"
   interaction_mode = "console"

   [config]
   server_executable = "GameServer.exe"
   default_port = 7777
   stop_command = "quit"
   ```
4. 최소 `lifecycle.py`:
   ```python
   import os
   from daemon_rcon import config_value, run_lifecycle

   def get_launch_command(config):
       exe = config.get("server_executable", "")
       if not exe or not os.path.exists(exe):
           return {"success": False, "message": f"Server executable not found: {exe}"}
       port = config_value(config, "port", 7777)
       return {
           "success": True,
           "program": exe,
           "args": [f"-port={port}"],
           "working_dir": config.get("working_dir") or os.path.dirname(exe),
           "env_vars": {},
       }

   FUNCTIONS = {"get_launch_command": get_launch_command}

   if __name__ == "__main__":
       run_lifecycle(FUNCTIONS)
   ```
   `run_lifecycle()`이 stdin 읽기, 모르는 함수 답, 예외를 JSON으로 바꾸기, 종료 코드 0, 그리고 데몬이 지원 기능을 묻는 예약 함수 `functions`의 답을 처리한다. 진입점을 직접 쓰면 `functions`도 직접 답해야 한다.
5. 데몬 없이 돌려 본다.
   ```bash
   echo '{"server_executable": "C:/Games/MyGame/GameServer.exe", "port": 7777}' | python lifecycle.py get_launch_command
   ```
   (`daemon_rcon`을 찾으려면 `PYTHONPATH`에 saba-chan 저장소의 `modules/`를 넣는다.)
6. 검사한다(§7).

그 다음은 필요한 만큼 늘린다: `validate` → 설정 화면(`[[settings.fields]]` + `configure`/`import_settings`) → 명령(`[[commands.fields]]`) → 설치(`[install]`) → 크래시 판정(`[detection]`) → 백업·공지 → 조회·접속자 수·약관·프리셋(§4 "선택 기능"). `__example__module.toml`의 "선택 기능" 절에 주석으로 된 예가 있다.

## 4. lifecycle.py 작성 요령

### config에서 값 읽기

데몬은 인스턴스 설정(`module_settings`)을 config 최상위에 펼쳐 넣는다. 함수에 따라 `settings` 안에 들어오기도 하므로 `daemon_rcon.config_value(config, key, default)`로 읽는다(최상위 → `module_settings` → `settings` 순서, 빈 값은 없는 값).

자주 오는 키: `instance_id`, `server_executable`, `working_dir`, `port`, `managed`, `protocol_mode`, `server_version`, `extension_data`, REST 게임이면 `[protocols.rest]`가 가리키는 설정(예: `rest_host`·`rest_port`·`admin_password`)이 다른 설정처럼 그 이름으로 온다. `stop`에는 `pid`·`force`, `command`에는 `command`·`args`, `configure`에는 `settings`가 더해진다.

### validate

```python
def validate(config):
    issues = []
    exe = config.get("server_executable", "")
    if not exe or not os.path.exists(exe):
        issues.append({"code": "EXECUTABLE_NOT_FOUND", "severity": "critical", "message": "..."})
    return {"success": not any(i["severity"] == "critical" for i in issues), "issues": issues}
```

`severity: "critical"`이 하나라도 있으면 데몬이 서버를 켜지 않고 그 메시지를 보여 준다. `"warning"`은 표시만 한다.

### stop: managed는 요청 뒤 반환

콘솔이 있는 managed 서버는 데몬이 `stop_command`를 보내고 기다린다. `[config] stop_signal = "interrupt"`면 데몬이 그보다 먼저 Ctrl+C를 보내고 기다린다(saba-core 0.1.13, Ctrl+C를 받으면 저장하고 끝나는 서버용). 보내지 못하면 `stop_command`·`stop` 순서로 넘어간다. stdin이 없거나 REST로 정지하는 managed 서버는 모듈의 `stop`을 부른다. 이때 모듈은 저장·종료 요청을 보낸 뒤 바로 `success: true`로 답한다. 서버가 아직 살아 있어도 요청이 접수됐으면 성공이다. 종료 대기와 강제 종료는 데몬이 맡는다.

요청할 길이 없으면 서버를 끝내지 않고 `{"success": false, "error_code": "graceful_stop_unavailable", "message": <모듈 locales>}`로 답한다. 데몬은 기다리거나 강제 종료하지 않고 사용자에게 알린다. 사용자가 강제 종료를 고르면 데몬이 처리한다.

`managed: false`일 때만 모듈이 정상 종료 요청, `wait_for_exit`, `force_kill` 순서를 맡는다. 콘솔·REST가 없으면 POSIX의 `SIGTERM`을 시도할 수 있다. 정상 종료를 요청할 길이 없으면 여기서도 `graceful_stop_unavailable`로 답한다. 대기 시간은 데몬이 준 `stop_timeout`을 쓴다. `stop_call_limit`은 함수 호출 전체의 제한이다. 이 키가 없는 옛 데몬에서는 호출이 120초 안에 끝나게 한다. `force: true`인 non-managed 정지는 바로 강제 종료한다.

```python
from daemon_rcon import daemon_stdin_command, force_kill, wait_for_exit

def stop(config):
    pid = config.get("pid")
    managed = config.get("managed", False)
    if not pid:
        return {"success": False, "message": "No PID provided"}
    if managed or not config.get("force"):
        try:
            daemon_stdin_command(config.get("instance_id"), "quit", timeout=5)
        except (ConnectionError, TimeoutError) as e:
            print(f"console stop unavailable: {e}", file=sys.stderr)
            return {"success": False, "error_code": "graceful_stop_unavailable",
                    "message": i18n.t("errors.graceful_stop_unavailable")}
        if managed:
            return {"success": True, "message": i18n.t("messages.stop_requested")}
        if wait_for_exit(pid, timeout=config.get("stop_timeout", 30)):
            return {"success": True, "message": "Stopped"}
    ok, error = force_kill(pid)
    return {"success": ok, "message": "Force killed" if ok else str(error)}
```

REST 게임은 예제의 콘솔 요청 대신 `daemon_rest(instance_id, method, path, body=...)`로 저장·종료를 요청한다. non-managed 프로세스 확인과 종료는 `is_process_alive`, `wait_for_exit`, `force_kill`을 쓴다. Windows에서 `os.kill(pid, 0)`은 프로세스를 끝내 버린다. 데몬이 넘긴 `pid`만 다루고 실행 파일 이름으로 프로세스를 찾아 죽이지 않는다.

### 사용자 값으로 경로 만들기

설정 이름이나 월드 이름을 경로에 붙일 때는 `safe_join`을 쓴다. 이름 조각마다 인자를 나눠 전달한다.

```python
from daemon_rcon import config_value, safe_join

world_dir = safe_join(config["working_dir"], config_value(config, "world_name", "world"))
```

`safe_join(root, *parts)`는 루트 안의 실제 경로를 `Path`로 돌려준다. 절대 경로, 드라이브, `..`, 구분자가 든 이름 조각과 루트 밖으로 나가는 링크는 `PathOutside`다. 넓은 `except Exception`이 있으면 `PathOutside`도 import하고 그 앞에 `except PathOutside: raise`를 둔다. `run_lifecycle`이 이 예외를 `module_path_outside`와 `message`·`path`로 바꾼다. 결과를 JSON으로 바꿀 수 없으면 `module_bad_output`, 다른 함수 예외는 `module_exception`이다.

서버 폴더 밖에 데이터를 두는 모듈은 데이터 루트를 선언한다. 경로 설정은 `type = "file"` 또는 `format = "path"`로 선언한다.

```toml
[extensions.saba-core]
data_roots = ["{data_dir}", "{home}/MyGame"]
```

`{home}`은 데몬 사용자의 홈 폴더다. 설정 자리는 사용자가 직접 고른 값이나 마이그레이션에서 읽은 path형 값만 허용 루트가 된다. 모듈 기본값만으로 외부 폴더를 열지 않는다. 데이터 루트는 `{home}` 또는 path형 설정 자리로 시작해야 한다. `..`나 다른 절대 경로는 선언할 수 없다. 백업·복원·설치·마이그레이션의 반환 경로도 데몬이 실제 경로로 검사한다. `verified` 모듈도 같은 검사를 받는다. 세부 규칙은 [모듈 계약 §2.1](https://github.com/WareAoba/saba-chan/blob/main/docs/architecture/02-modules.md#21-실행-방식-dsrcpluginmodrs)을 따른다.

### 설정 화면: configure / import_settings

- 게임 설정 파일에 없는 값(실행 방식, 메모리, Java 경로, 실행 인자로만 쓰는 값)은 `group = "saba-chan"`으로 선언한다. 데몬이 이 값들을 `configure`에 넘기지 않으므로 게임 파일에 잘못 쓰일 일이 없다. 진입 파일은 config 최상위에서 읽는다.
- 나머지 설정의 `group`은 앱이 정한 공통 카테고리(`player`·`world`·`mob`·`item`·`building`·`admin`·`pvp`·`communication`·`network`·`integration`·`advanced`)만 쓴다. 없으면 서버 설정 카드에 놓인다. 모르는 이름은 로드는 되지만 경고와 함께 고급 카드로 가고, 모듈 저장소 검사(JSON Schema)에서는 실패한다.
- `module.toml` `[[settings.fields]]`의 `name`과 게임 설정 파일의 키는 각 설정의 `file_key` 한 곳에서 잇고, `configure`(사바쨩 → 파일)는 공용 `settings_to_file`, `read_properties`·`import_settings`(파일 → 사바쨩)는 `settings_from_file`을 쓴다. 읽기 둘은 설정 이름만 돌려준다(설정 화면에 없는 키는 넣지 않는다).
- 파일에서 읽은 문자열은 `load_setting_types(MODULE_DIR)` + `coerce_setting(value, type)`으로 필드 타입에 맞춘다(비밀번호처럼 숫자로 보이는 문자열은 바꾸지 않는다).
- 목록 값처럼 게임 형식이 따로 있는 값은 쓸 때 바꾼다. 예: palworld `_LIST_KEYS`가 `PALBOX, RepairBench`를 `("PALBOX","RepairBench")`로 쓴다.
- RCON 설정은 여기서도 늘 끈다(§1): `props.update(remote_access_values(MODULE_DIR, config))`.

### 명령: 선언으로 먼저, 코드는 마지막

`[[commands.fields]]`의 `method`로 고른다.

| 게임 | method | 데몬이 하는 일 |
|---|---|---|
| 콘솔 명령을 받는다 | `"console"` + `console_template` | 입력을 채워 stdin 또는 RCON에 한 줄을 보낸다. 응답에서 `reply_pattern`에 맞는 부분을 반환한다 |
| REST API가 있다 | `"rest"` + `http_method`, `endpoint_template` | 게임 REST를 직접 부른다. 붙을 곳과 사용자 이름은 `[protocols.rest]`, 비밀번호는 `get_credentials`(`rest_password`)로 |
| 여러 단계를 처리해야 한다 | `"module"` (기본) | lifecycle.py의 `command(config)`를 호출한다 |
| 접속한 플레이어만 실행할 수 있다 | `"in_game"` | 명령 목록에 사용 불가 사유를 표시하고 실행을 차단한다 |

```toml
[[commands.fields]]
name = "say"
risk = "safe"
label = "Send Chat Message"
description = "Broadcast a message to the server"
method = "console"
console_template = "say {message}"
inputs = [ { name = "message", type = "text", label = "Message", required = true } ]
```

- `risk`(`safe`/`caution`/`danger`)와 `description`은 AI 명령 해석이 읽고, 위험도가 기본 권한 단계와 실행 전 확인을 정한다. 기준(사용자 지정 2026-11-06): `safe` = 조회 전부·단순 변경·영향이 작은 게임 안 변화(날씨·시간, 공지, 저장), `caution` = 위험할 수도 있는 게임 안 명령(난이도, 이동, 아이템·경험치·무적 지급)·PC 자원을 많이 쓰는 명령·개인정보(IP·위치) 조회, `danger` = 특정 유저에게 큰 영향을 주는 게임 안 명령(추방·밴·권한·허용 목록)·설정/로그 파일을 직접 바꾸는 명령·게임에 직접 끄라고 보내는 명령(이것은 `remote = false`도). 무엇을 하는지 모르는 명령(plugin.yml이 선언한 명령 등)도 `danger`.
- 입력 필드에 `type = "integer"`를 쓰면 소수를 거절한다. `pattern`은 값 전체에 적용한다. `syntax`는 `word`, `quoted` 또는 마지막 칸의 `rest`로 지정한다. 이름이 틀린 인자와 허용하지 않은 따옴표를 검사한다.
- 게임 문법에 따라 콘솔 한 줄을 조립하려면 `method = "module"`과 `console_heads`로 허용할 첫 낱말을 선언한다. `prepare_only`가 참이면 `{"success":true,"line":"…"}`을 반환한다. 데몬이 그 줄을 검사하고 보낸다.
- 새 양식에는 `console`과 `console_template`을 쓴다. 기존 `rcon`·`rcon_template`은 이 이름으로 읽는다. `dual`·`both`와 방식 생략은 `module`로 읽는다.
- 서버 버전과 설정에 따라 `versions`, `visible_when`, `disabled_when`을 지정한다. 시작 로그에서 버전을 확인할 수 있으면 `[extensions.saba-core] version_pattern`에 `version` 그룹을 둔다.
- 확인한 답에는 명령의 `reply_pattern`을 쓴다. 서버 거절과 변경 없음은 `[commands] failure_patterns`·`unchanged_patterns`에 나눈다. 비밀번호 입력은 `type = "password"`로 선언한다. 명령 전체가 민감하면 `sensitive = true`를 쓴다. 서버가 값을 출력하면 `redact_patterns`에서 `secret`으로 가릴 부분을 지정한다.

### 설치

- `[install] method = "download"`: 모듈의 `list_versions` / `install_server`가 내려받는다(minecraft).
  - `install_server`는 config `install_dir`에 `server_executable`(받을 실행 파일 이름, 요청이 없으면 `[config] server_executable`)로 둔다. `get_installed_version`은 시작·점검과 같은 config(`server_executable` 전체 경로, `working_dir`)를 받는다.
- `method = "steamcmd"` 같은 익스텐션 방식: 익스텐션이 설치를 맡고, 모듈은 `[install] requires_extensions`와 `[module.dependencies] ext-<id>`로 필요를 선언한다(zomboid, palworld).
- 익스텐션은 함수 안에서 공용 `load_extension(i18n, "<id>")`로 불러오고, 없으면 죽지 말고 그 답(`error_code: "extension_required"`, `missing_extensions: [...]`)을 돌려준다(palworld `ExtensionMissing`).
- 첫 설치에서 사용자가 고른 설정을 게임 파일에 쓰지 못하면 `success: false`, `error_code: "settings_write_failed"`, `message`로 답한다. 파일만 설치됐다고 성공으로 답하지 않는다.
- 배포물에 여러 OS 폴더가 있으면 OS 폴더 이름으로 고른다. 실행 파일 이름 일치, 경로 길이, 첫 항목으로 고르지 않는다. 고른 폴더가 없거나 둘 이상이면 실패로 답한다.
- 기존 설정·월드를 덮지 않는다. 동봉 예시 설정은 없을 때만 푼다.
- 받은 파일을 검증한다. 공식 체크섬이 있으면 받는 모든 바이너리에 쓴다. 공식 체크섬이 없으면 HTTPS와 고정된 공식 호스트, 압축 무결성(CRC), 기대 실행 파일의 존재로 확인한다. 조사 표에 "공식 체크섬 없음"과 근거 URL을 적는다. 체크섬을 지어내거나 커뮤니티 해시를 쓰지 않는다.
- 테스트는 실제 배포물과 같은 구조(모든 OS 폴더)의 가짜 압축 파일로 한다. OS마다 그 OS 파일만 풀리는지 본다.

### 실행 전제: 고정 판 포터블 런타임

서버가 배포물 밖에서 기대하는 런타임(Java, XNA Framework, VC++ 재배포 등)은 PC에 이미 설치돼 있어도 쓰지 않는다. 어디서나 같은 실행 환경을 지키기 위해서다.

1. 공식 재배포 파일의 주소, 크기, 서명, SHA-256을 조사 표에 적는다.
2. 서버가 실제로 쓰는 파일의 최소 집합을 실측으로 정한다. 테라리아는 XNA 4개(`Microsoft.Xna.Framework`, `.Game`, `.Graphics`, `.Xact`), `XnaNative.dll`, `msvcr100.dll`, `msvcp100.dll`이다.
3. `install_server`에서 고정 판을 받아 검증한다. 공식 체크섬이 없으면 서명을 확인한 파일의 SHA-256을 모듈에 고정한다.
4. 필요한 파일만 서버 폴더(또는 인스턴스 폴더)에 두고 그 경로로 실행한다.
5. `validate`는 그 파일이 없으면 `severity: "critical"`과 전용 `code`로 막고, 서버를 다시 설치하라고 안내한다.

관리자 권한, 시스템 설치, Windows 서비스를 쓰지 않는다. 한계도 적어 둔다. .NET Framework는 같은 이름·버전의 어셈블리가 GAC에 있으면 GAC 쪽을 먼저 읽는다. 네이티브 DLL은 서버 폴더의 것이 먼저 쓰인다.

### 격리 실행

공식 카탈로그에서 받지 않은 모듈은 "확인 안 됨"으로 Windows는 AppContainer, 리눅스는 bubblewrap 안에서 돈다. 새로 만든 모듈은 모두 이 상태로 시험한다. Windows 격리 실행에서는 다음을 쓸 수 없다.

| 쓸 수 없는 것 | 대신 쓰는 것 |
|---|---|
| 루프백(데몬 API, 로컬 게임 서버 REST) | `daemon_stdin_command`, `daemon_rest`, `loopback_http`, `loopback_exchange` (데몬이 중계한다) |
| Windows Installer(`msiexec`, 오류 1601)와 다른 서비스 | 설치 파일 형식(MSI, CAB 등)을 Python으로 직접 읽는다 |
| `tempfile.mkdtemp`이 인스턴스 폴더에 만든 폴더 | `tempfile.mkstemp`, 또는 직접 만든 폴더. Python 3.13 이후 `mkdtemp`은 현재 사용자만 쓰는 권한을 붙여, 격리 계정이 그 안에 쓰지 못한다 |
| 허용되지 않은 폴더 쓰기 | 인스턴스 폴더, 작업 폴더, 설치 폴더, `data_roots`에 선언한 폴더 |

격리 때문에 공용 도우미가 실패하면 모듈에서 우회하지 않는다. 데몬·공용 도우미 문제로 보고한다.

### 콘솔 방식

데몬은 기본으로 서버 stdin·stdout을 파이프로 잇는다(`[launch] console = "pipe"`). 어떤 서버는 파이프에서 다르게 동작한다.

- 출력을 끝날 때까지 모아 두는 서버: 팰월드
- stdin이 파이프면 콘솔 입력을 읽지 않는 서버: 테라리아 Windows 서버. 명령과 `exit`에 답하지 않았고, 정지가 60초 뒤 강제 종료로 끝났다

이런 서버는 `[launch] console = "pty"`로 의사 콘솔(Windows ConPTY, unix pty)에서 띄운다. 의사 콘솔에서는 입력한 명령이 콘솔에 다시 찍히고, 줄 나눔이 달라질 수 있다. 테라리아는 프롬프트 `:`와 `Server started`가 다른 줄로 나왔다. 패턴은 두 경우를 모두 받게 쓴다.

### 콘솔 패턴

준비 완료(`[extensions.saba-core] ready_patterns`), 접속·퇴장(`player_join_patterns`, `player_leave_patterns`), 게임 채팅(`chat_patterns`, `name`·`message` 그룹. 디스코드 글을 게임으로 보내려면 `chat_send`에 함수 이름을 적고, 그 함수는 `chat_name`·`chat_text`를 받아 게임 채팅으로 알린다), 정상 종료(`[detection] graceful_exit_patterns`) 패턴은 실측한 원문으로만 쓴다.

- 줄 처음과 끝에 묶는다. 채팅에 같은 문구가 찍혀도 맞지 않게 한다(`<Server> Server started`).
- 줄 앞에 프롬프트가 붙을 수 있으면 `^(?:<프롬프트>)?`로 받는다.
- 서버 언어 설정이 문구를 번역하면 언어마다 실측한 문구를 모두 넣는다. 영어만 넣으면 다른 언어로 설정한 서버는 준비·정상 종료가 보이지 않는다.
- 테스트는 실측 원문 줄(접두 있음·없음)이 맞고 채팅 줄이 맞지 않는지 본다.

### 설정 파일의 형식

- 그 형식의 공식 문법으로 읽고 쓴다. 예: Java `.properties`에는 `\:`, `\=` 이스케이프와 줄 끝 `\` 이어짐이 있다.
- 인코딩을 가정하지 않는다. 실제 인코딩으로 읽고, 읽은 인코딩과 줄바꿈으로 다시 쓴다. 테라리아 Windows `serverconfig.txt`는 cp1252이고 주석에 0x92가 있다. UTF-8로만 읽으면 시작, 설정 저장, 가져오기가 모두 실패한다.
- 바뀐 키만 고치고 다른 키, 주석, 순서는 그대로 둔다.
- 파일 없음, 읽기 실패, 파싱 실패를 구별한다. 못 읽었으면 쓰지 않는다.
- 왕복 테스트를 쓴다. `configure`로 쓴 파일을 `import_settings`로 읽으면 같은 값이 나와야 한다. 특수 문자와 공식 파일의 원래 바이트를 테스트에 넣는다.

### 크래시 판정, 백업, 공지

- `[detection] graceful_exit_patterns`(정상 종료 문구)와 `crash_artifacts`(크래시 때 생기는 파일)를 적어야 데몬이 크래시만 골라 자동 재시작한다. 판정 순서는 [02-modules.md](https://github.com/WareAoba/saba-chan/blob/main/docs/architecture/02-modules.md) §3.6에 있다.
- `[backup] paths`(작업 폴더 기준, `{설정 이름}` 치환), `save_command`(백업 직전 보낼 `[commands.fields]` 이름), 경로를 코드로 계산해야 하면 `hook = true` + `backup_paths(config)` → `{"success": true, "paths": [...], "restore_roots": [...]}`(`restore_roots`는 선택: 예전에 더 넓게 담은 백업도 복원되게 하는 범위이고 백업 대상은 아니다). 훅이 실패하면 백업도, 그 백업을 전제로 한 업데이트·복원도 멈춘다.
- 실행 중 저장을 지원하면 완료를 확인할 `save_done_pattern`이 필요하다. 진행률만 있고 완료를 확인할 수 없으면 `offline_only = true`를 선언한다.
- `[config] announce_command`: 예약 재시작 예고·공지에 쓸 `[commands.fields]` 이름(`message` 입력 하나).

### 선택 기능: 조회, 접속자 수, 인스턴스별 명령, 약관, 프리셋, 권한

키의 정확한 규칙은 [모듈 계약](https://github.com/WareAoba/saba-chan/blob/main/docs/architecture/02-modules.md)에 있다. 여기서는 언제 쓰는지만 적는다.

- **설정 필드 선택 키**: 포트는 `port = true`(여러 인스턴스를 만들 때 데몬이 겹치지 않게 옮긴다). 서버를 만들 때 골라야 하는 값(서버 종류처럼 받을 파일이 달라지는 값)은 `install = true` + `type = "select"`. 실행 인자로 들어가는 값은 `arg`, 값 형식은 `format`/`pattern`(데몬이 저장 때 검사하므로 모듈이 다시 검사하지 않아도 된다). `type`은 스키마 1이면 `text` `number` `password` `boolean` `select` `file`만, 스키마 2(`schema_version = 2`)면 `list` `multiline`도 쓴다.
- **`[[queries]]`**: 접속자 목록처럼 읽기만 하는 조회. `function`이 `{"success": true, "data": ...}`를 돌려준다. 챗봇과 일반 사용자도 부르므로 아무것도 바꾸지 않는다.
- `[status] players` 함수는 주기 갱신 때 콘솔·RCON·REST를 호출하지 않는다. 명단을 요청할 때는 `players_detail: true`를 받고 `online`과 `players`를 답한다. 기준 명단 복구에는 `players_identity: true`를 받는다. 콘솔 명단은 `players_command`와 `player_name_pattern`의 `name` 그룹으로 선언한다. 이때 데몬이 조회를 맡는다. 대상 ID가 필요한 자동 강퇴는 `[config] kick_id_prefix`를 선언한다.
- **`[commands] hook = true` + `instance_commands`**: 설치된 플러그인처럼 서버 폴더에 따라 달라지는 명령. module.toml 명령 뒤에 붙는다.
  - `[commands] watch_paths`에 서버 폴더 기준 감시 경로를 적으면 파일 변경 때 목록을 다시 읽는다. 설치와 활성화 여부를 구분해 `components`로 돌려준다.
- **`[[agreements]]` + `accept_agreements`**: 게임 EULA처럼 사용자가 직접 동의해야 하는 약관. 동의는 데몬이 이 PC에서만 받는다. 모듈은 `accepted_agreements`에 자기 id가 있을 때만 파일(예: eula.txt)에 쓰고, 동의를 가정하지 않는다.
- **`[[presets]]`**: 서버를 만들 때 고르는 추천 설정 묶음. 비밀번호·경로 설정은 넣지 못한다.
- **`[permissions]`**: 코드가 네트워크·프로세스 실행·네이티브 코드 등을 쓰면 선언한다. `saba-core module audit`과 적합성 키트가 선언하지 않은 사용을 찾는다.

## 5. 공용 도우미 (`daemon_rcon.py`, 데몬이 배포)

함수 목록과 시그니처, 도입 버전은 [02-modules.md §2.5](https://github.com/WareAoba/saba-chan/blob/main/docs/architecture/02-modules.md)에 있다(원본은 `daemon_rcon.SINCE`).

콘솔 명령은 `daemon_stdin_command`, REST는 `daemon_rest`를 쓴다. SDK는 `SABA_HOST_DIR`의 HOST 통로로만 보낸다. HOST의 대상은 데몬이 정한 현재 인스턴스다. 모듈이 다른 `instance_id`를 넘겨도 대상을 바꾸지 못한다. 인스턴스 없는 호출은 `no_instance`로 실패한다. 요청 한도는 실행당 64건, 건당 30초, 보내기 64 KiB, 받기 1 MiB다. `LOOPBACK`과 요청 수를 함께 센다. HOST 실패는 `error_code` 속성이 있는 `ConnectionError`다.

`daemon_rest`의 `path`는 게임 REST의 endpoint다. RCON만 받는 게임의 정지 명령은 `daemon_rcon_command(instance_id, ...)`를 쓴다(§1).

SDK를 import하면 `module.toml`의 `[module.dependencies]`에 최소 코어 버전을 선언한다. `daemon_rcon.py`의 `SINCE`에서 쓰는 이름 중 가장 높은 버전을 고른다. 예제의 기존 함수는 `>=0.1.2`다. `safe_join`, `PathOutside`, `daemon_rest`를 쓰면 `>=0.1.10`으로 올린다. 범위·상한은 지원하지 않는다. `saba-core module audit`과 적합성 키트는 누락·낮은 선언을 `sdk_version`으로 알린다.

## 6. 화면 문구 (i18n)

```python
from i18n import I18n
i18n = I18n(MODULE_DIR)            # MODULE_DIR/locales/<언어>.json
i18n.t("errors.failed_to_stop", error=str(e))   # 문구 안의 {{error}}가 바뀐다
```

언어는 `SABA_LANG`(GUI 언어), 없으면 `en`. 키가 없으면 `en` 문구, 그것도 없으면 키 자체가 나온다. `locales/en.json`이 기준이고 다른 언어 파일에 en에 없는 키를 두지 않는다.

## 7. 검사

```bash
# 데몬과 같은 파서로 module.toml 검사 (실패하면 종료 코드 1)
saba-core module validate mygame

# 권한과 공용 SDK 최소 버전 선언 검사
saba-core module audit mygame

# 적합성 키트: 스키마, FUNCTIONS 표, 모르는 함수 답, 안전한 호출의 JSON 계약, 번역 키
pytest conformance --module path/to/mygame --shared-libs path/to/saba-chan/modules
```

키트는 데몬과 익스텐션 없이 함수를 부른다. 데몬에 닿지 않아도, 서버 파일이 없어도 모듈은 JSON으로 답해야 한다. 자세한 검사 목록은 [conformance/README.md](../conformance/README.md).

게임 동작은 모듈 폴더의 `test_lifecycle.py`(pytest)로 시험한다. 실제 게임 서버 없이 함수에 config를 넣고 답과 파일 변화를 본다(minecraft, palworld, zomboid의 `test_lifecycle.py` 참고). 테스트를 먼저 쓰고 실패하는 것을 확인한 뒤 구현한다.

단위 테스트와 적합성 검사는 격리 없이, 가짜 파일로 돈다. 그래서 실제 배포물, 격리 실행, 콘솔 방식, Windows에서만 생기는 문제를 보지 못한다. 아래 두 단계를 더 한다.

### 제작 환경 실측 (PR 전)

[research.md](../maker/references/research.md) §실물 확인을 끝낸 상태에서 모듈 함수를 실제 서버 폴더에 직접 부른다.

1. `install_server`로 실제 배포물을 받아 푼다. 이 OS 파일만 풀렸는지 본다.
2. `get_launch_command`가 만든 명령으로 서버를 띄운다. 준비 패턴이 맞는지 본다.
3. 명령 템플릿을 보내 서버가 받아들이는지 본다.
4. 정지 명령을 보내 저장하고 끝나는지 본다.
5. `backup_paths`와 `reset_server`의 대상이 실제로 생긴 파일과 맞는지 본다.

단위 테스트만 통과한 상태를 "실측"이라고 쓰지 않는다.

### PC 실측

Windows PC의 정규 설치 앱에서 실제 서버로 확인한다. 새 모듈은 "확인 안 됨"으로 격리 실행되므로, 격리 실행에서 생기는 문제도 여기서 드러난다.

Windows에서는 실측 모드가 아래 절차의 설치·시작·정지·백업·초기화를 진짜 데몬과 러너로 자동으로 한다. lifecycle 호출은 데몬의 실제 격리(AppContainer) 안에서 돈다. 보고서 `trial-report.md`를 PR에 붙인다(자세한 흐름은 [conformance/README.md](../conformance/README.md#실측-모드-trialpy)).

```bash
python conformance/trial.py path/to/mygame --saba-core path/to/saba-core [--extensions path/to/saba-chan-extensions] [--accept-agreement <id>]
```

실측 모드가 다루지 않는 항목(명령 응답, 설정 변경 뒤 재시작해 서버가 그 값을 쓰는지)은 아래 순서로 정규 설치 앱에서 확인한다.

1. 모듈 폴더를 데몬 데이터 폴더의 `modules\<이름>\`에 두고 `saba-chan-cli module refresh`를 실행한다.
2. `saba-chan-cli server add <서버 이름> -m <모듈>`로 설치한다.
3. 서버를 켜고 준비 표시가 나오는지 본다.
4. 명령을 보내고(`saba-chan-cli run <서버> <명령>`), 콘솔(`saba-chan-cli server console <서버> --print`)에서 답을 본다.
5. 설정을 바꾸고 재시작해 서버가 그 값을 쓰는지 본다.
6. 백업을 만들고(`saba-chan-cli backup create <서버>`) 담긴 파일을 본다.
7. 서버를 끄고 정상 종료로 기록됐는지, 세이브가 남았는지 본다.
8. 월드 초기화 뒤 지운 파일과 남은 파일을 본다.

`[module.dependencies] saba-core`가 아직 발행되지 않은 버전이면 정식 설치는 그 모듈을 거절한다. 이때는 PC 실측을 그 버전이 발행된 뒤로 미루고 보고에 적는다. 의존 버전을 낮춰 우회하지 않는다.

PC 실측을 위해 설치된 데몬 파일을 바꿔 넣었다면, 바꾸기 직전에 실제로 설치돼 있던 파일을 백업하고 그 파일로 되돌린다. 그사이 자동 업데이트가 들어왔을 수 있다.

### 격리 없이 개발 복사본 실행하기

확인되지 않은 모듈은 격리를 요구한다. Windows는 AppContainer를, Linux는 bubblewrap(`bwrap`)을 쓴다. `bwrap`이 없거나 쓸 수 없는 Linux와 macOS는 격리가 없으므로 현재 파일 지문에 동의하지 않으면 `action_required: "sandbox_unavailable"`, `error_code: "isolation_unsupported"`로 실행을 거부한다. Windows에서는 격리 시험에 비격리 동의를 자동으로 넣지 않는다.

개발 복사본을 격리 없이 실행하려면 이 PC에서 코드를 확인한 뒤 다음 절차를 따른다.

1. 데몬이 모듈을 발견하도록 `mygame` 폴더를 배치한다.
2. 이 PC의 CLI에서 `saba-chan-cli sandbox allow module-mygame`을 실행하고 동의 질문에 답한다.
3. `saba-chan-cli sandbox list`로 동의가 현재 파일에 맞는지 확인한다.
4. 파일을 바꾸면 코드를 다시 확인하고 `sandbox allow module-mygame`을 다시 실행한다.
5. 동의를 철회하려면 `saba-chan-cli sandbox revoke module-mygame`을 실행한다.

데몬은 `config.json`의 `sandbox.unisolated`에 상대 경로와 sha256으로 만든 지문을 기록한다. `__pycache__` 안을 포함한 모든 실파일이 지문에 든다. Python 시험이 만든 캐시도 지문을 바꿀 수 있다. 데몬의 정상 Python 캐시는 구성요소 밖에 둔다. 설치·활성화만으로 동의가 생기지는 않는다.

격리 없이 import할 익스텐션도 확인된 상태이거나 자기 지문에 동의가 있어야 한다. 예를 들어 SteamCMD 개발 복사본은 `saba-chan-cli sandbox allow ext-steamcmd`로 따로 동의한다. 모듈 동의는 익스텐션을 승인하지 않는다. 이 동의는 Python 실행에 관한 것이며 게임 서버 프로세스는 격리하지 않는다.

## 8. 체크리스트

- [ ] `RESEARCH.md` 조사 표가 있고, 항목마다 출처와 "문서/실측" 구별이 있다 (research.md)
- [ ] 배포물 목록과 동봉 기본 파일의 원래 바이트를 확인했다 (research.md §실물 확인)
- [ ] 서버를 실제로 띄워 준비·정상 종료 원문, `help` 출력, 저장 뒤 생긴 파일을 기록했다 (research.md §실물 확인)
- [ ] `console_template`과 구버전 `rcon_template`, `console_heads`의 모든 이름과 정지 명령을 `help` 출력과 대조했다. 도움말에 없는 이름은 [해당 빌드의 등록 자료](../conformance/README.md#등록-자료)로 확인했다. 실제 실행 결과는 조사 표에 기록했다.
- [ ] 파이프로 보낸 명령에 서버가 답한다. 아니면 `[launch] console = "pty"`
- [ ] 콘솔 패턴이 실측 원문이고, 프롬프트 접두와 언어별 번역을 받는다
- [ ] 실행 전제가 고정 판 포터블이고, 받은 파일을 검증한다
- [ ] 설치가 이 OS 폴더만 푼다
- [ ] 설정 파일을 읽은 인코딩·줄바꿈 그대로 왕복한다
- [ ] 초기화가 회전 백업까지 포함한 서버 생성 파일만 지운다
- [ ] 격리 실행에서 쓸 수 없는 것(msiexec, 서비스, `mkdtemp` 폴더, 루프백 직접 연결)을 쓰지 않는다
- [ ] 제작 환경 실측과 PC 실측을 했거나, 못 한 항목을 보고에 적었다 (§7)
- [ ] 폴더 이름 = `[module] name`, `schema_version = 1`, `saba-core module validate` 통과
- [ ] `get_launch_command`가 진짜 서버 exe를 돌려준다(곧바로 끝나는 런처 exe가 아니라). 실행 파일이 없으면 `action_required: "executable_not_found"`
- [ ] `FUNCTIONS`에 만든 함수가 다 있고, 모든 실패가 종료 코드 0 + `success: false` + 이유
- [ ] `python lifecycle.py functions`가 FUNCTIONS 표의 이름을 돌려준다(`run_lifecycle`이면 자동)
- [ ] 로그는 stderr로만
- [ ] REST가 있으면 `supported`에 `"rcon"`이 없다. 콘솔 게임이 RCON도 받으면 `supported = ["stdin", "rcon"]`과 `rcon_port`를 적고, 관리형 시작이면 실행 전에 RCON을 끈다. RCON만 받는 게임이면 `supported = ["rcon"]`, `rcon_port`, 데몬이 준 `rcon_port`·`rcon_password`를 게임 설정에 쓰고 127.0.0.1에서만 받는다
- [ ] 콘솔이 있으면 `stop_command`를 선언했다. `managed: true`의 `stop`은 저장·종료 요청 뒤 바로 반환한다. non-managed만 데몬이 준 시간만큼 기다린 뒤 필요하면 강제 종료한다
- [ ] 정상 종료를 요청할 길이 없으면 죽이지 않고 `graceful_stop_unavailable`로 답한다. 프로세스는 데몬이 준 `pid`만 다룬다
- [ ] 사용자 이름 조각은 `safe_join`으로 경로에 붙인다. 넓은 예외 처리에서도 `PathOutside`를 다시 던진다
- [ ] 서버 폴더 밖 데이터는 `data_roots`에 선언했다. 첫 설치의 설정 기록 실패는 `settings_write_failed`로 답한다
- [ ] 명령은 `console` / `rest` 선언으로 되는 것은 선언으로, `risk`와 `description`을 적었다
- [ ] 크래시 흔적(`crash_artifacts`)과 정상 종료 문구(`graceful_exit_patterns`)를 적었다
- [ ] 익스텐션이 없을 때 `extension_required`로 답한다
- [ ] 훅(`[backup]`·`[commands]`)을 켰거나 `[[queries]]`·`[status]`가 가리킨 함수가 `FUNCTIONS`에 있다
- [ ] 코드가 쓰는 능력을 `[permissions]`에 선언했다(`saba-core module audit`)
- [ ] SDK import 중 가장 높은 `SINCE` 버전 이상을 `[module.dependencies] saba-core`에 선언했다
- [ ] `pytest conformance --module ...` 통과
- [ ] `conformance/trial.py` 실측 보고서에 실패가 없고, 경고는 PR에 이유를 적었다 (Windows에서 잰 것)
