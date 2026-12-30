# Terraria 모듈 조사 표

2026-10-24에 처음 조사했다. 2026-12-24에 공식 서버 1.4.6.2로 명령과 저장 동작을 다시 확인했다.

출처
- [W1] Terraria 공식 위키 Server: https://terraria.wiki.gg/wiki/Server
- [W2] Terraria 공식 위키 Guide:Setting up a Terraria server: https://terraria.wiki.gg/wiki/Guide:Setting_up_a_Terraria_server
- [T1] terraria.org 서버 목록 API: https://terraria.org/api/get/dedicated-servers-names (2026-10-24 답: `["terraria-server-1458.zip","terraria-server-1458.zip"]`)
- [T2] terraria.org 내려받기: `https://terraria.org/api/download/pc-dedicated-server/<파일 이름>` (W1이 안내하는 공식 zip)
- [T3] [공식 1.4.6.2 서버 배포본](https://terraria.org/api/download/pc-dedicated-server/terraria-server-1462.zip)
- [N1] nixpkgs terraria-server 패키지(커뮤니티, zip 구조 근거): https://github.com/NixOS/nixpkgs/blob/master/pkgs/by-name/te/terraria-server/package.nix

## 서버

| 항목 | 값 | 근거 |
|---|---|---|
| 서버 실행 파일 | Windows `TerrariaServer.exe`, Linux `TerrariaServer.bin.x86_64` | W2(exe), N1(zip의 `Linux/TerrariaServer.bin.x86_64`) |
| 설치 | terraria.org 공식 zip. 1.4.5.8과 1.4.6.2를 확인했다. | W1, T1, T2, T3 |
| zip 구조 | 1.4.5.8 공식 zip에서 `1458/Linux/`(33개, Mono용 `TerrariaServer.exe` 포함), `1458/Windows/`(`TerrariaServer.exe`, `ReLogic.Native.dll`, `serverconfig.txt`, `start-server.bat`, `changelog.txt` 포함), `1458/Mac/Terraria Server.app/Contents/Resources/TerrariaServer.exe`를 확인했다. 설치는 OS 폴더 바로 아래의 해당 OS 실행 파일만 있는 폴더를 고른다 | 2026-10-24 실측 |
| 공식 체크섬 | 없음(terraria.org가 제공하지 않음). zip CRC 검사 + 실행 파일 존재로 확인, HTTPS·고정 호스트 | T1, T2 |
| 기본 포트 | TCP 7777 | W1, W2 |
| 명령 경로 | 콘솔(stdin). 게임에 REST·RCON 없음 | W1 |
| 정상 종료 | `exit` = 저장하고 종료, `exit-nosave` = 저장 없이 종료 | W1 |
| 자동 저장 | 매 새벽(24분마다) | W2 |
| 설정 파일 | Windows 폴더에 예시 `serverconfig.txt`가 있다. Windows-1252, CRLF이며 주석에 바이트 `0x92`가 들어간다. `-config <파일>`로 읽고 한 줄에 `key=value`, `#`으로 시작하면 주석 | 2026-10-24 실측, W1, W2 |
| Linux 실행 조건 | `TERM`이 xterm이 아니면 실패 → `TERM=xterm` | W2 |
| 월드 기본 위치 | Windows `Documents\My Games\Terraria\Worlds`, Linux `~/.local/share/Terraria/Worlds` | W1, W2 |
| 대화형 시작 | 설정 없이 켜면 월드 고르기 질문을 띄운다 → 모듈은 `world`·`autocreate`를 늘 쓴다 | W2 |

## 실행 인자 → 모듈

| 인자 | 어디로 | 근거 |
|---|---|---|
| `-config` | 모듈이 늘 `-config serverconfig.txt` | W1 |
| `-port`, `-players`/`-maxplayers`, `-pass`/`-password`, `-motd`, `-world`, `-autocreate`, `-worldname`, `-seed`, `-banlist`, `-secure` | 같은 값을 serverconfig.txt 키로 쓴다(비밀번호를 명령줄에 싣지 않는다, §5.1) | W1 |
| `-noupnp` | `upnp` 키로 | W1 |
| `-forcepriority` | `priority` 키로 | W1 |
| `-ip` | 설정 `ip` (사바쨩 설정, 인자) | W1 |
| `-steam` | 설정 `steam` | W1 |
| `-lobby friends|private` | 설정 `lobby` (`-steam`이 있을 때만 붙인다) | W1 |
| `-disableannouncementbox` | 설정 `disable_announcement_box` | W1 |
| `-announcementboxrange <n>` | 설정 `announcement_box_range` (-1 = 서버 전체) | W1 |

## serverconfig.txt 키 → 설정

| 키 | 설정 이름 | 형식·범위 | 기본값 | 근거 |
|---|---|---|---|---|
| `world` | (월드 폴더 + 월드 이름에서 계산) | 경로 | — | W1 |
| `worldname` | `world_name` | 이름(경로 조각, 구분자·끝 점/공백 금지) | `world` (사바쨩이 정한 이름, 게임 기본값 아님) | W1 |
| `worldpath` | `world_dir` | 경로 | `{instance_dir}/Worlds` (인스턴스 격리, §5.6) | W1 |
| `autocreate` | `autocreate` | 1 작음 / 2 중간 / 3 큼 | `2` (사바쨩 선택, 서버 생성 때 묻는다) | W1 |
| `seed` | `seed` | 문자열 | 없음 | W1 |
| `difficulty` | `difficulty` | 0 클래식 / 1 엑스퍼트 / 2 마스터 / 3 저니 | 없음(게임 기본) | W1 |
| `maxplayers` | `max_players` | 1~255 | 8 (공식 예시 설정 값) | W1, W2 |
| `port` | `port` | 포트 | 7777 | W1 |
| `password` | `password` | 문자열 | 없음 | W1 |
| `motd` | `motd` | 문자열 | 없음 | W1 |
| `banlist` | `banlist` | 서버 폴더 안 파일 이름 | `banlist.txt` | W1 |
| `secure` | `secure` | 1이면 켬 | 없음 | W1 |
| `language` | `language` | en-US, de-DE, it-IT, fr-FR, es-ES, ru-RU, zh-Hans, pt-BR, pl-PL, ja-JP, ko-KR, zh-Hant | 없음 | W1, Windows serverconfig 예시, 2026-10-24 실측 |
| `upnp` | `upnp` | 1이면 켬 | 없음 | W1 |
| `npcstream` | `npcstream` | 0 이상, 0 = 끔 | 없음(예시 60) | W1 |
| `priority` | `priority` | 0 실시간 ~ 5 유휴 | `1`(Windows 예시 파일의 유일한 비주석 줄) | 2026-10-24 실측 |
| `seed_celebration`, `seed_theconstant`, `seed_notthebees`, `seed_notraps`, `seed_fortheworthy`, `seed_remix`, `seed_drunk`, `seed_zenith` | 같은 이름 | 불리언, 0 끔 / 1 켬 | 없음 | Windows 예시 파일, 2026-10-24 실측 |
| `worldrollbackstokeep` | 같은 이름 | 0 이상의 정수 | 서버 기본값 | Windows 예시 파일, 2026-10-24 실측. 값을 주지 않으면 `.bak`와 `.bak2`, 0이면 `.bak` 생성 |
| `slowliquids` | 같은 이름 | 불리언, 0 끔 / 1 켬 | 없음 | Windows 예시 파일, 2026-10-24 실측 |
| `language` 추가 선택지 | `language` | `ja-JP`, `ko-KR`, `zh-Hant` | 없음 | 공식 파일 목록, 2026-10-24 서버 적용 실측 |
| `journeypermission_*` 15개 | 같은 이름 | 0 잠금 / 1 호스트만 / 2 모두 | 없음 | W1 |

예시 설정의 주석에는 `#motd=Please don’t cut the purple trees!`가 있으며 Windows-1252의 `0x92` 바이트를 쓴다. 설정을 바꿀 때 읽은 인코딩과 줄바꿈을 유지한다. 새 설정 파일은 UTF-8로 쓴다. 서버는 이 파일을 UTF-8로 읽는다(2026-10-26 PC 실측: UTF-8로 쓴 `motd=안녕 사바쨩`이 `motd` 명령에 그대로 나왔다). 그래서 cp1252로 담을 수 없는 값(한국어 MOTD, 한국어 사용자 이름 아래 월드 폴더)이 오면 파일 전체를 UTF-8로 다시 쓴다. 주석의 `0x92`는 같은 글자(’)로 옮겨진다.

## 콘솔 명령과 위험도

| 명령 | risk | 판단 근거 |
|---|---|---|
| `help`, `version`, `time`, `port`, `maxplayers` | safe | 읽기만 |
| `playing` | caution (`remote = false`) | 접속자 정보가 포함될 수 있다 |
| `fps` | caution (`remote = false`) | 콘솔의 프레임률 표시를 전환한다 |
| `motd [message]` | caution | 환영 메시지를 조회하거나 바꾼다 |
| `seed` | safe | 현재 월드 시드 표시, 읽기만 |
| `clear` | safe (`remote = false`) | 서버 콘솔만 지운다 |
| `save` | safe | 저장 |
| `say <message>` | safe | 공지 (`announce_command`) |
| `password [pass]` | danger (`remote = false`) | 서버 비밀번호를 조회하거나 바꾼다. 입력과 응답을 가린다 |
| `dawn`, `noon`, `dusk`, `midnight` | safe | 월드 시간을 바꾼다 |
| `settle` | caution | 월드 물 상태 변경 |
| `kick <player>` | danger | 추방 |
| `ban <player>` | danger | 밴(밴 목록 파일에 기록) |
| `exit-nosave` | danger (`remote = false`) | 저장 없이 종료 |
| `exit` | — | 데몬 정지(`stop_command`)가 쓴다 |

### 1.4.6.2 실측

외부 네트워크와 분리한 Linux 의사 콘솔에서 T3의 서버를 실행했다. `help`에 서로 다른 명령 이름 21개가 나왔다. `help` 응답은 제목과 명령 목록을 포함한다. 뒤에 이어지는 접속 정보와 채팅은 제외한다. `fps`는 도움말에 없다. 서버의 `CLI.FPS_Command` 값은 `fps`다. Linux 콘솔에는 전환 결과가 출력되지 않았다. Windows 공식 서버의 입력 처리기에 같은 명령을 두 번 전달했다. `dedServFPS`가 꺼짐에서 켜짐으로, 다시 꺼짐으로 바뀌었다.

Windows·Linux·macOS용 `TerrariaServer.exe`에서 `startDedInputCallBack`의 명령 키 23개를 대조했다. 영어 이름으로 합치면 22개다. [등록 자료](tests/command-registry.json)에 각 파일의 해시와 처리 키를 기록했다. 같은 처리기의 표 출력 순서로 `CLI.AvailableCommands`와 사용법 23행을 읽었다. 각 행은 `_Example` 또는 `_Command`와 `_Description`으로 구성한다. 12개 언어에서 원문과 비밀번호를 가린 출력을 대조했다.

- `motd`와 `password`에 새 값을 지정하고 다시 조회했다. 두 값 모두 바뀌었다. 이 명령은 실행 중인 서버에만 적용한다. 재시작 후에도 값을 유지하려면 설정에서 변경한다.
- 서버는 입력한 비밀번호와 현재 비밀번호를 모두 출력했다. 입력을 다시 표시할 때 첫 글자가 빠지기도 했다. 러너는 두 경우 모두 비밀번호를 가린다. 값이 가려진 서버 응답만 판정에 사용한다. 변경한 비밀번호로 다시 접속했다.
- `dawn`, `noon`, `dusk`, `midnight`를 보낸 뒤 `time`으로 확인한 시각은 각각 오전 4시 30분, 정오, 오후 7시 30분, 자정이었다.
- 영어와 한국어에서 `death`는 잘못된 명령이라는 응답을 받았다. 인자 없이 `kick`, `ban`, `say`를 보내면 서버는 사용법을 출력했다. 대상이 접속하지 않은 경우 `kick`과 `ban`은 응답을 보내지 않았다.
- 공백이 있는 이름으로 접속한 시험 클라이언트에서 `say`를 수신했다. `kick`과 `ban`의 응답에서 주소를 가린 뒤 두 문구를 구별했다. `kick` 뒤에는 다시 접속했다. `ban` 뒤에는 차단 목록에 이름과 주소가 기록됐고 재접속이 거절됐다.
- `save`를 보낸 뒤 월드 파일이 바뀌었다. 마지막 메시지는 `Backing up world file` 또는 `월드 파일 백업 중`이었다. 저장 완료를 알리는 메시지가 없어 백업은 서버가 정지한 상태에서만 한다. 실행 중 백업은 HTTP 409로 거절됐다. 정상 종료 후 월드를 백업하고 복원한 파일의 해시가 원본과 일치했다.
- `clear`를 보낸 뒤 의사 콘솔에서 화면 지우기 신호를 확인했다. `exit-nosave`로 종료한 뒤에는 직전에 저장한 월드 파일의 해시가 같았다.
- `exit`를 보내면 서버가 `Saving before exit...`을 출력하고 종료했다. `exit-nosave`에는 별도 종료 메시지가 없었다. 두 명령 모두 종료 코드는 0이었다.

## 옮기지 못한 것과 이유

- 밴 해제: 게임에 명령이 없다(W1). 밴 목록 파일을 고치는 모듈 명령은 공식 기능이 아니라 넣지 않았다.
- `[status] players`의 1분 갱신: 게임에 조회 API가 없고 `playing`을 1분마다 보내면 콘솔에 쌓인다. 그래서 목록을 물을 때(`players_detail`)만 `playing`을 보내고, 1분 갱신에는 최대 인원만 답한다. 수는 데몬이 접속·퇴장 줄로 센다(saba-chan 0.1.11, 02-modules §1.2 접속·퇴장).

## 2026-10-24 실측 (공식 1.4.5.8 zip)

공식 zip을 WSL에서 stdin 파이프로 실행하고 Windows 서버도 실행했다.

- 명령은 표의 `help` 출력과 같다. `death`, `pvpdeath`, `alldeath`, `allpvpdeath`는 `Invalid command.`를 반환했다.
- 준비 완료와 종료 문구는 언어별로 달라졌다. `module.toml`에는 아래 12개 언어의 문구를 줄 전체 일치 패턴으로 등록했다. 프롬프트 `: ` 접두사는 붙을 수도, 붙지 않을 수도 있다.

| 언어 | 준비 완료 | 종료 전 저장 |
|---|---|---|
| en-US | `Server started` | `Saving before exit...` |
| de-DE | `Server gestartet` | `Vor dem Verlassen speichern ...` |
| it-IT | `Server avviato` | `Salvataggio prima dell'uscita...` |
| fr-FR | `Serveur démarré` | `Enregistrement avant de quitter…` |
| es-ES | `Servidor iniciado` | `Guardando antes de salir...` |
| ru-RU | `Сервер запущен` | `Сохранение перед выходом...` |
| zh-Hans | `服务器已启动` | `正在进行退出前的保存……` |
| pt-BR | `Servidor inicializado.` | `Salvando antes de sair...` |
| pl-PL | `Serwer uruchomiony` | `Zapisywanie przed wyjściem...` |
| ja-JP | `サーバーが開始しました` | `セーブ中…` |
| ko-KR | `서버 시작` | `종료 전에 저장하는 중...` |
| zh-Hant | `伺服器已啟動` | `離開前儲存中……` |
- `exit` 저장 때 `<월드>.wld.bak`, `<월드>.wld.bak2`가 만들어졌다. `worldrollbackstokeep=0`이면 `.bak`만 남았다.
- Windows PC에 XNA Framework 4.0이 없으면 `TerrariaServer.exe`가 `System.IO.FileNotFoundException`으로 종료됐다. 참조 어셈블리는 `Microsoft.Xna.Framework` 4.0.0.0 및 `Graphics`, `Game`, `Xact`이며 zip에는 포함되지 않는다.
- PC에 XNA가 있어도 서버는 지정한 버전의 XNA를 서버 폴더에서 불러온다. 이 일은 XNA 익스텐션(`saba-chan-extensions/xna`)이 맡고, 모듈은 `[install] requires_extensions = ["xna"]`로 선언해 Windows에서만 부른다. 출처는 Microsoft 공식 [XNA Framework Redistributable 4.0 Refresh](https://www.microsoft.com/en-us/download/details.aspx?id=27598) `xnafx40_redist.msi`(7,059,456바이트, Microsoft Corporation Authenticode 서명 유효, SHA-256 `2b03c130…0a83b27`). 공식 체크섬이 없어 서명을 확인한 설치 파일과 서버에 배치할 각 파일의 SHA-256을 익스텐션에 기록했다.
- 기본 파일 7개는 XNA 어셈블리 4개(`Microsoft.Xna.Framework`, `.Game`, `.Graphics`, `.Xact`)와 `XnaNative.dll`, `msvcr100.dll`, `msvcp100.dll`이다. DirectX 보조 파일이 없는 Windows에서 1.4.6.2를 시작하려면 `d3dx9_41.dll`·`X3DAudio1_7.dll`도 필요하다. [Windows 실서버 시험](https://github.com/WareAoba/saba-chan/actions/runs/51511892697)에서 파일 조합을 비교했다.
- 격리 실행에서는 `msiexec /a`가 Windows Installer 서비스에 닿지 못해 1601로 실패한다. 그래서 익스텐션이 MSI(OLE 복합 문서)의 CAB(MSZIP 폴더 하나)을 Python으로 직접 읽는다. DirectX 파일은 MSI 안의 개별 LZX 압축 파일에 있다. Windows의 `SetupIterateCabinetW`로 서버 폴더의 임시 파일에 푼다. 외부 프로그램을 실행하지 않는다. 확인한 파일은 익스텐션 데이터 폴더에 두어 다음 인스턴스는 다시 받지 않는다. 익스텐션 0.1.6부터 실제 시작 때도 필요한 파일을 확인한다. 기존 서버에서는 빠졌거나 내용이 다른 파일만 교체한다. 미리보기에서는 파일을 바꾸지 않는다.
- Windows 서버는 stdin이 파이프면 콘솔 입력을 읽지 않았다(help·seed·exit에 답 없음, 정지가 60초 뒤 강제 종료). 의사 콘솔(`[launch] console = "pty"`)에서는 명령이 동작하고 `exit`가 저장 뒤 2초 안에 끝났다. 의사 콘솔에서는 프롬프트 `:`와 `Server started`가 다른 줄로 나왔다.
- 서버는 인스턴스 바깥의 `~/.local/share/Terraria/favorites.json`에 쓴다. Windows에서는 `Documents\\My Games\\Terraria` 아래다. 현재 모듈은 이 파일을 격리하지 않는다.

## 접속·퇴장·접속자 (2026-10-26, 서버 파일 확인)

PC 인스턴스의 공식 1.4.5.8 `TerrariaServer.exe` 안 번역 JSON(언어마다 `LegacyMultiplayer`·`CLI` 절)에서 읽었다. 실제 서버 로그에서도 같은 줄을 확인했다: 같은 엔진의 tModLoader 서버 로그 `FauleSpirit has joined.`·`FauleSpirit has left.`([S1](https://steamcommunity.com/app/1281930/discussions/0/3803904729137351688/), 로그 머리 `[시각] [스레드/INFO] [Terraria]: ` 뒤). 바닐라 서버 콘솔에는 로그 머리가 없다. 우리 PC에 게임 클라이언트가 없어 직접 접속으로는 재지 못했다.

| 언어 | 접속 (`LegacyMultiplayer.19`) | 퇴장 (`.20`) | `playing` 마지막 줄 (`CLI.NoPlayers` / `OnePlayerConnected` / `PlayersConnected`) |
|---|---|---|---|
| en-US | `{0} has joined.` | `{0} has left.` | `No players connected.` / `1 player connected.` / `{0} players connected.` |
| de-DE | `{0} ist beigetreten.` | `{0} ist gegangen.` | `Keine Spieler verbunden.` / `1 Spieler verbunden.` / `{0} Spieler verbunden.` |
| it-IT | `{0} si è unito.` | `{0} ha abbandonato.` | `Nessun giocatore connesso.` / `1 giocatore connesso.` / `{0} giocatori connessi.` |
| fr-FR | `{0} s'est connecté-e.` | `{0} est parti-e.` | `Aucun joueur connecté.` / `1 joueur connecté.` / `{0} joueurs connectés.` |
| es-ES | `{0} se ha unido.` | `{0} se ha ido.` | `No hay jugadores conectados.` / `1 jugador conectado.` / `{0} jugadores conectados.` |
| ru-RU | `Игрок {0} присоединился.` | `Игрок {0} вышел.` | `Нет подключенных игроков.` / `Подключён 1 игрок.` / `Подключено игроков: {0}.` |
| zh-Hans | `{0}已加入。` | `{0}已离开。` | `无玩家连接。` / `1个玩家已连接。` / `{0}个玩家已连接。` |
| pt-BR | `{0} entrou.` | `{0} saiu.` | `Nenhum jogador conectado.` / `1 jogador conectado.` / `{0} jogadores conectados.` |
| pl-PL | `{0} dołącza.` | `{0} odchodzi.` | `Nie przyłączyli się żadni gracze.` / `Przyłączył się 1 gracz.` / `Przyłączyła się następująca liczba graczy: {0}.` |
| ja-JP | `{0}が参加しました。` | `{0}が去りました。` | `接続中のプレイヤーはいません。` / `1人のプレイヤーが接続中です。` / `{0}人のプレイヤーが接続中です。` |
| ko-KR | `{0} 님이 참가했습니다.` | `{0} 님이 떠났습니다.` | `접속 중인 플레이어가 없음.` / `플레이어 1명 접속 중.` / `플레이어 {0}명 접속 중.` |
| zh-Hant | `{0}已加入。` | `{0}已離開。` | `沒有玩家連線。` / `已與 1 名玩家連線。` / `已與 {0} 名玩家連線。` |

- `player_join_patterns`·`player_leave_patterns`는 위 문구 줄 전체에 묶는다. 이름이 `<`로 시작하면 채팅 줄(`<이름> 말`)이라 받지 않는다.
- `playing`의 플레이어 줄 모양 `<이름> (<주소>)`은 서버 파일에 번역 문자열이 없어 확인하지 못했다. 그래서 이름 줄 수가 마지막 줄의 수와 맞을 때만 이름을 싣고, 아니면 수만 답한다.

## 아이콘

`icon.png`는 Steam이 배포하는 테라리아 공식 클라이언트 아이콘(앱 105600 `clienticon` a4ce7b16…, `https://shared.fastly.steamstatic.com/community_assets/images/apps/105600/a4ce7b163832f35ffcbf560ca40974bccd5d4cd5.ico`)의 128px 판을 512px로 최근접 확대했다. `TerrariaServer.exe`에는 아이콘 리소스가 없다(버전·매니페스트만, 2026-10-26 확인).

## 확인 못 함

- `playing` 플레이어 줄 모양과 영어 밖 언어의 접속·퇴장 줄을 실제 접속으로 재는 것(게임 클라이언트가 없음).
- `kick`·`ban`의 실제 대상 처리는 실측하지 못했다.
- serverconfig의 키 대소문자, 값 앞뒤 공백, 중복 키와 값 안의 `=`·`#` 동작은 확인하지 않았다.
- `exit` 저장 시간과 SIGTERM 저장 여부는 확인하지 않았다.

## 다른 모듈과 방식이 다른 곳

- `get_launch_command`가 시작 전에 serverconfig.txt의 `world`·`worldpath`·`worldname`·`autocreate`·`port`를 인스턴스 값으로 맞춘다(minecraft가 실행 전 RCON 정책을 쓰는 것과 같은 자리). 대화형 질문으로 멈추지 않게 하고 월드를 인스턴스 폴더에 묶기 위해서다.
- 가져온 서버에 serverconfig.txt가 없으면 월드 폴더를 공용 Documents가 아니라 인스턴스 폴더로 둔다(§5.6 격리). 기존 월드를 쓰려면 설정에서 월드 폴더를 고른다(`data_roots = ["{world_dir}"]`).
- RCON 정책: 게임에 RCON이 없어 끌 것이 없다.

## §8 점검

| 항목 | 결과 |
|---|---|
| 빈 이름이 폴더 전체를 지움(modules #51) | `config_value` + 기본 이름, 이름 검사는 `_world()` 한 곳, `safe_join`, 지우는 대상이 월드 폴더 바로 아래인지 확인 |
| 허용 목록 밖 전부 삭제(modules #52) | 월드 하나의 `.wld`, `.wld.bak`, `.wld.bak<숫자>`만 지움. 실행 파일이 없는 폴더면 거절 |
| 명령 이름 짐작 | `help`와 공식 서버의 명령 이름을 대조하고 실제 콘솔에서 확인했다. |
| 콘솔에서 필수인 인자 | `kick`·`ban`·`say`의 인자 `required = true` |
| 백업 "저장 + 몇 초" | `[backup] offline_only = true` |
| 콘솔 출력 파싱 | 서버 응답과 번역 리소스에 맞춰 명령 거절, 변경 없음, 조회 결과를 구분한다. |
| 공식 실행 정보 재해석 | 해당 없음(실행 파일 직접) |
| 인자 표기 | W1 표기 그대로(`-ip`, `-lobby` …) |
| 강제 정지 공식 API | 없음. 데몬 PID만 `force_kill` |
| 버전·적용 설정 API | 없음 |
| 체크섬 | 공식 없음(위 표) |
| 불리언 판정 | `1`/`0`만 불리언으로 읽음 |
| 기본값 세 곳 | 코드 상수는 toml 기본값과 같음(포트 7777, banlist.txt, world, 2) |
| 읽기 실패를 빈 설정으로 | 못 읽으면 쓰지 않고 실패(테스트) |
| 설정 사본으로 월드 위치 | 가져올 때 `world=` 경로에서 폴더·이름을 읽음 |
| 데몬 `log_lines` 무시 | `diagnose_log` 없음 |
| 아무 옵션 setter | 없음(위 "옮기지 못한 것") |
| 비밀번호 명령줄 | 서버 실행 인자에는 싣지 않는다. 콘솔 명령의 입력과 응답은 가린다. |
| 실행 중 인증·포트 변경 | 관리 경로가 콘솔이라 해당 없음 |
| 저장 명령 + sleep 후 종료 | `exit`만 보냄(저장 포함) |
| 공용 홈 폴더로 되돌아가기 | 월드 폴더 기본값이 인스턴스 폴더 |

## PC 실사용 점검 (2026-10-26, 정식 설치 0.1.10, 격리 실행)

모듈과 XNA 익스텐션은 "확인 안 됨"으로 AppContainer 안에서 돌았다.

| 항목 | 결과 |
|---|---|
| 인스턴스 만들기(서버 zip 내려받기, Windows 폴더만 풀기, XNA 7개 배치) | 4초. 두 번째 인스턴스는 XNA 캐시를 써서 다시 받지 않았다 |
| 기동 | 월드 자동 생성 포함 약 19초에 `Server started`, 데몬이 실행 중으로 표시 |
| 명령 22개 | help, playing, clear, save, say, version, time, port, maxplayers, motd, password, dawn·noon·dusk·midnight(time으로 바뀐 시각 확인), settle, seed, kick·ban(없는 대상: 답 없음) 모두 응답. exit-nosave는 위험 확인(`--yes`) 뒤 실행 |
| 설정 변경 뒤 재시작 | max_players 5, password, motd가 서버에 반영(`maxplayers`·`password`·`motd`로 확인) |
| 백업·복원 | 켜진 서버에서 백업 전 저장이 돌고 월드·설정이 담김. 복원 뒤 월드 시각이 백업 때로 돌아감 |
| 정상 정지 | `exit` 저장 뒤 2초, `user_stop`, 종료 코드 0 |
| 강제 종료 | 실행 70초 뒤 프로세스를 죽이면 `unknown_exit`(크래시 흔적 파일이 없다). 자동 재시작은 기본값이 꺼져 있어 하지 않음 |
| 월드 초기화 | `world.wld`, `.bak`, `.bak2`만 지우고 서버 파일·XNA·설정은 남김. 다음 시작에 새 월드 |
| 두 인스턴스 동시 실행 | 두 번째 포트가 7787로 옮겨지고 둘 다 실행 |
| 설치된 버전 | `changelog.txt` 첫 줄로 1.4.5.8 |
| XNA 익스텐션이 꺼졌을 때 | 시작 전 확인이 익스텐션이 필요하다고 막음. 서버 만들기는 데몬이 익스텐션을 켜고 진행 |

남은 한계:
- 접속자 수·목록(`[status] players`)과 접속·퇴장 패턴: 문구는 서버 파일에서 확인했지만(위 절) 게임 클라이언트로 재지는 못했다.
- 의사 콘솔에서 `help`의 명령 이름과 설명 사이 칸이 사라져 붙어 보인다(서버가 커서 이동으로 줄을 맞추고, 러너가 터미널 제어 문자를 지운다).
- 실행 직후 `exit-nosave`나 강제 종료는 데몬이 "시작 실패"로 분류한다(데몬의 시작 직후 종료 판정).
- Linux zip에는 `changelog.txt`가 없어 Linux에서는 설치된 버전을 알 수 없다.

