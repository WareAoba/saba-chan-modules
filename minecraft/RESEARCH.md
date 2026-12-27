# Minecraft Java Edition 자료 출처

기준 배포본은 [Java Edition 26.4.1](https://www.minecraft.net/en-us/article/minecraft-java-edition-26-4-1)이다. 아래 표의 실측은 해당 배포본에서 확인한 값이다. 다른 서버 프로그램은 이름과 빌드 번호를 함께 표시했다.

## 명령

| 범위 | 근거 | 해석 |
| --- | --- | --- |
| 기본 명령 | 실측 · 전용 서버의 명령 등록표와 `help` | 대표 이름 87개와 별명 5개다. `tell`과 `w`는 `msg`, `tm`은 `teammsg`, `tp`는 `teleport`, `xp`는 `experience`를 가리킨다. |
| 양식과 원문 | 실측 · 같은 서버의 명령 해석기와 콘솔 응답 | 96개 양식에는 `save-all flush`, `whitelist`와 `time`의 하위 명령이 포함된다. 서버 콘솔에서 대상을 생략할 수 없는 명령이 있다. 하위 문법을 직접 지정할 때는 원문을 보낸다. |
| 응답 | 실측 · 26.4.1의 `assets/minecraft/lang/en_us.json`과 전용 서버 콘솔 | `help`는 등록 이름과 별명을 모두 돌려준다. `help time`은 사용법 7줄을 돌려준다. 같은 영역을 같은 블록으로 다시 채우면 변경된 블록이 없다. 같은 이름으로 팀이나 점수판 목표를 다시 만들면 서버가 거절한다. 공지와 채팅에 들어 있는 같은 문구는 판정에서 뺀다. |
| 대상과 조건 | 실측 · 로컬 시험 접속자, 데이터 팩, 비행 기록 | 접속자나 엔티티가 없으면 대상을 요구하는 명령이 거절된다. `execute if entity`는 조건이 거짓이면 실패한다. `fetchprofile entity`에는 프로필이 필요하다. `function`에는 등록된 함수가 필요하다. `jfr stop`에는 진행 중인 기록이 필요하다. |
| 조용한 명령 | [함수 반환](https://www.minecraft.net/en-us/article/minecraft-java-edition-1-20-3) · 실측 | `return 1`과 `test stop`의 반환값을 점수판에 저장해 각각 1을 확인했다. 같은 지연 시험을 세 번 시작했다. `test stop`을 보낸 두 번째만 중단됐다. `reload` 후 추가한 함수를 실행했다. 시험 클라이언트가 `teammsg`와 `tellraw`를 수신했다. `trigger`를 허용한 뒤 점수가 1로 바뀌었다. 명령이 실행될 대상을 찾지 못하면 `execute as`가 조용히 끝날 수 있다. |
| 완료와 변경 없음 | 실측 · `test run`, `posteffect` | 시험 시작 뒤에 완료 문구가 따로 나왔다. 등록하지 않은 시험은 서버가 거절했다. 후처리 효과가 없는 대상의 `clear`는 변경 없음으로 처리한다. `list`에는 단일 대상이 필요하다. |
| 서버 간 이동 | [전송 규약](https://www.minecraft.net/en-us/article/minecraft-java-edition-1-20-5) · 실측 26.4.1 | 도착 서버에서 `accepts-transfers`를 켰다. 시험 클라이언트가 `transfer`의 주소와 포트로 전송 접속을 요청했다. 접속자는 출발 서버에서 1명에서 0명으로, 도착 서버에서 0명에서 1명으로 바뀌었다. |
| 상태 전환 | 실측 · `debug`, `perf`, `ride`, `schedule` | 기록 시작·중지, 탑승·하차, 함수 예약·해제에 성공했다. 기록을 다시 시작하거나 이미 탑승한 대상에 올라타면 변경 없음으로 처리한다. |
| 날씨 | [23w03a](https://www.minecraft.net/en-us/article/minecraft-snapshot-23w03a) · 실측 26.4.1 | 1.19.4부터 단위 없는 숫자는 틱이다. 양식에서 단위를 생략하면 초로 해석한다. 10초는 `weather rain 10s`로 전송한다. |
| 게임 규칙 | [1.21.11](https://www.minecraft.net/en-us/article/minecraft-java-edition-1-21-11) · 실측 26.4.1 | 구버전 규칙과 새 규칙의 뜻이 같은 경우에만 이름을 바꾼다. 예를 들어 `keepInventory`는 `keep_inventory`에 대응한다. |
| 플러그인 | [Paper 프로파일링](https://docs.papermc.io/paper/profiling/) · [Folia 안내](https://docs.papermc.io/folia/faq/) · 실측 Paper 26.3 빌드 278, Folia 26.3 빌드 31 | Paper에서 내장 spark를 확인했다. 시험한 Folia에서는 spark와 `save-all`을 쓸 수 없었다. 파일 존재, 시작 로그의 활성 상태, 실제 명령 성공은 각각 다른 정보다. |
| 플러그인 인자 | [Citizens](https://wiki.citizensnpcs.co/Citizens_Commands) · [WorldEdit](https://worldedit.enginehub.org/en/latest/commands/#worldedit-report) · [CoreProtect](https://docs.coreprotect.net/commands/) | 전체 구매 기록 초기화, 보고서 게시, 이력 삭제처럼 선택 인자에 따라 영향이 달라지는 양식은 그 영향을 위험도에 반영한다. `plugin_catalog/`는 양식의 출처다. 설치된 모든 버전에서의 실행을 보장하지 않는다. |

## 설정과 파일

| 범위 | 근거 | 해석 |
| --- | --- | --- |
| 서버 설정 | 실측 · 공식 서버가 생성한 `server.properties`와 시작 인자 | `module.toml`에서 `file_key`가 있는 설정은 해당 속성에 대응한다. 서버 프로그램, Java, 메모리, 시작·정지 방식은 실행 환경에서 관리한다. |
| 삭제된 키 | [1.21.2](https://feedback.minecraft.net/hc/en-us/articles/31261174284557-Minecraft-Java-Edition-1-21-2-Bundles-of-Bravery) · [1.21.9](https://www.minecraft.net/en-us/article/minecraft-java-edition-1-21-9) | 1.21.2부터 `spawn-animals`와 `spawn-npcs`가 없다. 1.21.9부터 `allow-nether`, `enable-command-block`, `pvp`, `spawn-monsters`가 없다. 이전 버전용 설정은 남겨 둔다. |
| 추가된 키 | [26.2](https://www.minecraft.net/en-us/article/minecraft-java-edition-26-2) · [26.4](https://www.minecraft.net/en-us/article/minecraft-java-edition-26-4) · 실측 26.4.1의 설정 로더 | 26.2부터 채팅과 명령 도배 한도를 따로 정한다. 26.4부터 허용 연결 ID, 공개 연락처, 구버전 상태 조회와 연결 키 교체 주기를 설정한다. 공개 연락처는 상태 응답에 포함된다. |
| 서버 종류 | [Paper 설정](https://docs.papermc.io/paper/reference/server-properties/) · 실측 Vanilla 26.4.1, Paper와 Folia 26.3 | Vanilla가 만든 73개 키 중 69개는 설정 양식에, 4개는 RCON 관리 항목에 대응한다. `debug` 설정은 Bukkit 계열에서 표시한다. 같은 이름의 콘솔 명령은 별도 항목이다. |
| 포트 | 실측 · `server-port`, `query.port`, `rcon.port` | 기본 게임 포트는 TCP 25565다. 조회 기능을 켜면 기본 UDP 25565를 쓴다. RCON 기본 포트는 TCP 25575다. 관리형 서버는 표준 입력을 사용한다. |
| 파일 경로 | 실측 · 서버 작업 폴더, `level-name`, `logs/latest.log` | 기본 월드는 `world`다. 월드 이름을 바꾸면 실제 폴더를 따른다. 설정·목록 파일과 월드 외 추가 경로는 `[backup]`과 모듈의 경로 탐색 함수에서 정한다. |
| 시작과 접속 | 실측 · `Starting minecraft server version`, `Done`, `list`와 입퇴장 로그 | 시작 로그에서 버전과 준비 상태를 읽는다. 접속자 이름이 필요하면 `list` 결과를 입퇴장 로그와 대조한다. |
| 저장과 종료 | 실측 · `save-off`, `save-all flush`, `save-on`, `stop` | `Saved the game`을 확인한 뒤 복사한다. 자동 저장이 이미 꺼져 있으면 켜지 않는다. 저장을 확인할 수 없는 서버는 정지한 뒤 백업한다. |
