# 모듈 적합성 키트

모듈이 데몬과의 계약(saba-chan `docs/architecture/02-modules.md`)을 지키는지 검사한다. 이 저장소의 CI가 PR마다 돌린다.

```bash
pip install pytest jsonschema
# 이 저장소의 모든 모듈 (saba-chan 저장소를 옆에 받아 두었을 때)
pytest conformance
# 다른 곳에서 만든 모듈 하나
pytest conformance --module path/to/mygame --shared-libs path/to/saba-chan/modules
```

`--shared-libs`(또는 `SABA_SHARED_LIBS`)는 `i18n.py`, `daemon_rcon.py`가 있는 saba-chan 저장소의 `modules/` 폴더다. 데몬 실행 파일도 같은 규칙으로 검사할 수 있다: `saba-core module validate <모듈 폴더>`.

| 검사 | 실패 뜻 |
|---|---|
| `test_manifest_matches_schema` | `module.toml`이 스키마(`schema/module.schema.json`, v1·v2)와 다르다 |
| `test_folder_name_is_module_name` | 폴더 이름과 `[module] name`이 다르다 |
| `test_entry_file_exists` | `[module] entry` 파일이 없다 |
| `test_highlight_rules_fit_the_daemon` | `syntax_highlight` 규칙의 색이 팔레트 토큰이 아니거나, 데몬 정규식이 지원하지 않는 lookaround를 쓴다 |
| `test_commands_declare_risk_and_description` | `[[commands.fields]]`의 명령에 `risk`나 `description`이 없다 (risk가 없으면 데몬은 조용히 caution으로 본다) |
| `test_kick_command_takes_the_joining_nickname` | `[config] kick_command`가 없는 명령이거나, 그 명령에 닉네임을 받을 입력이 없거나, `player_join_patterns`가 없다 |
| `test_command_replies_have_text_in_every_language` | `reply_pattern`이 있는 명령의 `commands.<이름>.done`이 어느 언어 파일에 없거나, 그 `{{자리}}`가 패턴의 이름 있는 그룹이 아니다 |
| `test_protocols_follow_the_priority` | `[protocols] supported`에 `rest`가 있는데 `rcon`도 선언했거나(REST는 콘솔 없이도 되므로 RCON은 쓰지 않는다), `rcon`만 선언하고 `rcon_port`가 없다 |
| `test_functions_table` | `FUNCTIONS`에 `get_launch_command`가 없거나, 데몬이 부르는 이름으로 만든 함수를 표에 안 넣었거나, 훅(`[backup]`·`[commands]` `hook = true`)이나 `[[queries]]`·`[status] players`가 가리키는 함수가 표에 없다 |
| `test_unknown_function_is_answered` | 모르는 함수에 `{"success": false, "message": "Unknown function: X"}`로 답하지 않는다 |
| `test_bad_stdin_is_answered_not_run` | 깨진 stdin JSON을 `success: false`·`message`로 거절하지 않는다 |
| `test_safe_call_or_unknown_function` | 빈 작업 폴더에서 `get_launch_command` `validate` `status` `read_properties` `diagnose_log` `get_installed_version`을 불렀을 때 30초 안에 종료 코드 0으로 끝나지 않거나, stdout 마지막 줄이 JSON 객체가 아니거나, `success`가 bool이 아니거나, 실패 이유가 없거나, `PROGRESS:` 줄이 JSON이 아니다 |
| `test_bad_settings_or_unknown_function` | 잘못된 설정에 JSON으로 답하지 않거나, 등록하지 않은 함수를 거절할 때 함수 이름과 지원 목록이 틀리다 |
| `test_functions_call_lists_the_table` | 예약 함수 `functions`가 `{"success": true, "functions": [...]}`로 `FUNCTIONS` 표의 이름을 그대로 돌려주지 않는다 (`run_lifecycle`을 쓰면 공용 파일이 답한다) |
| `test_settings_round_trip` | 새 작업 폴더에서 `configure`가 실패하거나, 설정 기본값을 바꿔(boolean 뒤집기, number ±1, select 다른 값) `configure`로 쓴 뒤 `import_settings`로 읽은 값이 다르거나(예: 숫자·불리언을 문자열로 돌려줌) 바꾼 설정을 돌려주지 않는다. 게임 파일에 두지 않는 설정(`group = "saba-chan"`)은 넣지도 비교하지도 않는다 |
| `test_supported_readers_return_setting_names` | `read_properties`·`import_settings`가 설정 이름(`[[settings.fields]] name`)이 아닌 키(게임 파일 키 등)를 돌려준다 |
| `test_plain_stop_never_kills_without_saving` | 콘솔이 없는(데몬이 닫힌) 서버에 `force: false` 정지를 했을 때, 끝냈다면서 프로세스가 살아 있거나, `graceful_stop_unavailable`라면서 프로세스를 끝냈거나 `success: false`·`message`가 없다 |
| `test_managed_stop_returns_after_an_accepted_request` | `managed: true` 정지가 정지 요청을 보낸 뒤 성공으로 돌아오지 않거나, 모듈이 직접 프로세스를 끝낸다 |
| `test_path_errors_are_not_swallowed` | `safe_join`을 부르는 경로의 넓은 예외 처리가 `PathOutside`를 다시 올리지 않는다 |
| `test_translation_keys` | 코드가 쓰는 번역 키가 `locales/en.json`에 없거나, 다른 언어 파일에 en에 없는 키가 있다. 번역 안 된 키는 경고만 한다 |
| `test_translations_not_left_in_english` | en이 아닌 언어 파일에 en과 같은 문구가 많다(번역이 빠졌다) |
| `test_sdk_minimum_covers_imports` | 선언한 SDK 최소 버전이 코드가 쓰는 공용 이름의 버전보다 낮다 (`saba_audit.py`가 있는 saba-chan일 때) |
| `test_code_uses_only_declared_permissions` | 코드가 쓰는 능력(네트워크, 프로세스 실행, 네이티브·동적 코드 등)을 `[permissions]`에 선언하지 않았다 (`saba_audit.py`가 있는 saba-chan일 때) |

키트는 먼저 익스텐션 없이 모듈을 호출한다. 필요한 익스텐션이 없으면 모듈은 `error_code: "extension_required"`와 `missing_extensions[]`를 반환해야 한다. `SABA_EXTENSIONS_DIR`가 있으면 설정 시험은 모듈이 요청한 익스텐션만 임시 폴더에 복사해 저장과 읽기를 다시 확인한다. 경로를 지정하지 않으면 해당 익스텐션이 필요한 시험만 건너뛴다.

데몬 주소에는 닫힌 포트를 쓴다. `HOME`과 `USERPROFILE`은 임시 폴더를 가리킨다.

## 실측 모드 (`trial.py`)

위 검사는 빈 작업 폴더에서 함수를 한 번씩 부른다. 실제 배포판, 실제 콘솔, 실제 격리에서만 드러나는 문제(설치 파일 이름, 의사 콘솔, 격리 안의 권한 거부, msiexec 1601 등)는 `trial.py`로 잰다. PR을 올리기 전에 돌리고 `trial-report.md`를 PR 본문에 붙인다.

```bash
python conformance/trial.py path/to/mygame --saba-core path/to/saba-core \
    [--extensions path/to/saba-chan-extensions] [--accept-agreement test_terms] [--out trial-report]
```

- 진짜 데몬(`saba-core`)을 임시 데이터 폴더로 하나 더 띄우고(설치된 사바쨩과 데이터·포트를 나누지 않는다) 데몬 API만 부른다. `saba-runner`가 `saba-core` 옆에 있어야 한다. 끝나면 임시 폴더를 지운다(`--keep`이면 남긴다).
- 모듈은 임시 모듈 폴더에 복사되어 확인되지 않은 모듈이 된다. Windows에서는 모든 lifecycle 호출이 데몬의 실제 AppContainer 격리 안에서 돈다. Windows 밖에서는 그 복사본에만 비격리 동의를 하고 돌리며 보고서에 "격리 없음"으로 적는다(Linux의 bubblewrap 격리는 이 도구가 아직 시험하지 않는다).
- 흐름: 데몬 기동과 모듈 로드 → 버전 목록 → 인스턴스 생성과 실제 배포판 설치 → 설치 버전 → 게임 파일 설정 읽기, 숫자 설정 하나 쓰고 다시 읽기, 속성 읽기 → 시작 전 점검과 시작(러너, `[launch] console`) → `ready_patterns` 준비 알림 → `--help-command`(기본 `help`) 출력과 선언한 콘솔 명령 대조 → 명령 목록, 접속자, 로그 진단 → 저장 후 정지(종료 판정 `user_stop`, `graceful_exit_patterns`, 정지 중 저장된 파일) → 백업(서버가 쓴 플레이 데이터가 백업 대상에 다 들었는지, 서버 실행 파일이 들었는지) → 초기화(지운 파일, 서버 실행 파일을 지웠는지).
- 약관(`[[agreements]]`)은 `--accept-agreement`로 준 것만 동의한다. 동의하지 않은 약관이 있으면 시작 단계부터 건너뛰고 초기화만 잰다.
- 실패한 응답이 격리 문제로 보이면(`sandbox_unavailable`, 권한 거부, 1601 등) 그 단계에 "격리 오류 의심"을 적는다.
- 정지·백업·초기화를 판정할 때 서버 폴더 바로 아래의 [프로필 캐시](https://docs.papermc.io/paper/reference/configuration/) `usercache.json`은 플레이 데이터에서 뺀다. 월드나 플러그인 폴더에 있는 같은 이름의 파일은 계속 검사한다. 실제 백업 범위는 바뀌지 않는다.
- `help`는 표준 입력을 우선한다. RCON 전용 서버에서는 요청에 대한 직접 응답을 읽는다. [명령 대조](#명령-대조)는 저장한 출력과 실측에 같은 규칙을 적용한다.
- 결과는 `<out>/trial-report.md`, `trial-report.json`, `daemon.log`다. 실패가 하나라도 있으면 종료 코드 1이다. 경고는 사람이 판단할 것(help 문구에 없는 명령, 백업 대상 밖의 데이터 등)이다.
- `pytest conformance --saba-core <saba-core>`(또는 `SABA_CORE`)를 주면 `test_trial.py`가 픽스처 모듈(`fixtures/trialgame`)로 이 흐름 전체를 돌린다. 실행하려면 `saba-core` 옆에 `saba-runner`가 있어야 한다. PATH에 JDK 17 이상의 `java`, `javac`, `jar`도 필요하다. 시험은 임시 폴더에서만 서버 JAR을 만든다. `--saba-core`를 주지 않으면 판정 규칙만 검사한다.

## 명령 대조

저장한 도움말을 대조하려면 다음 명령을 실행한다.

```sh
python maker/check.py <모듈> --help-output probe/probe-report.json --server-dir <서버-폴더> --static-only
```

`--help-output`은 서버가 답한 텍스트 파일도 받는다. 기본 도움말 명령이 다르면 `--help-command`를 지정한다. `--trial`은 실측용 설치 폴더를 사용한다. `trial.py`는 대조 오류를 경고로 기록한다. `maker/check.py`는 저장한 출력이나 실측 중 하나라도 대조에 실패하면 관문을 통과시키지 않는다.

- `console_template`, 구버전 `rcon_template`, `console_heads`와 정지 명령에서 실행 이름을 모은다. 실행 대상을 지정한 뒤 양식 이름을 실행하는 명령도 확인한다.
- 사용법과 목록에서 명령 위치만 읽는다. 입력 반향과 진단 로그는 제외한다. 모듈에 없는 서버 명령과 서버에서 확인하지 못한 모듈 명령을 따로 표시한다. 별명과 게임 안 전용 이름은 서버 목록에서 대조한다. 별명만으로 원래 명령을 확인할 수 없다.
- 도움말이 일부 이름을 생략하면 설치 파일과 [등록 자료](#등록-자료)를 함께 대조한다. 저장한 출력만 검사할 때는 `--server-dir`로 해당 빌드를 지정한다. 등록 자료를 사용하지 않으면 이 인자를 생략할 수 있다.

### 등록 자료

모듈의 `tests/command-registry.json`은 빌드별 객체의 배열이다. 모듈의 명령 양식과 독립적으로 서버가 등록한 이름 전체를 추출한다. 추출 방법은 모듈 `RESEARCH.md`에 기록한다.

| 키 | 값 |
| --- | --- |
| `artifact` | 서버 폴더 안에 있는 실행 파일이나 라이브러리의 상대 경로 |
| `sha256` | 등록 결과가 같은 파일의 SHA-256 목록. 소문자 16진수로 기록한다. |
| `commands` | 서버의 각 명령 이름과 처리 클래스 또는 등록 키의 대응표 |
| `tables` | 열이 붙어 출력되는 번역 표의 선택 자료. 표마다 `commands`와 `sha256`을 둔다. |

번역 표의 `commands`는 행 순서대로 등록 이름을 나열한다. 이름 하나에 여러 사용법이 있으면 각 행에 이름을 적는다. 표의 해시는 제목부터 마지막 행까지 계산한다. 빈 줄과 각 줄의 공백 문자를 제거한다. 줄 사이에 LF 하나를 넣고 UTF-8 바이트로 변환한다. 마지막에 LF를 붙이지 않는다. 출력이 다르면 이 자료를 적용하지 않는다.

적합성 검사는 서버 설치 없이도 등록 자료의 중복과 모듈에 없는 이름을 찾는다. 설치 파일이 다르거나 등록표와 도움말이 충돌하면 실측 대조에 실패한다. 등록 확인은 명령 이름의 근거다. 실제 적용 여부는 서버 응답이나 상태 변화로 따로 확인한다.
