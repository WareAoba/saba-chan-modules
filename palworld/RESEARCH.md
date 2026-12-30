# Palworld 자료 출처

기준 배포본은 Palworld 전용 서버 1.1.1.106792다. 공식 가이드의 게임 내 명령과 REST 경로는 서로 다르다. 아래 표에서 실측은 Linux 전용 서버의 응답과 파일에서 확인한 결과다.

## 명령

| 범위 | 근거 | 해석 |
| --- | --- | --- |
| 조회 | [REST API 목록](https://docs.palworldgame.com/api/rest-api/palwold-rest-api/) · 실측 | `/v1/api` 아래의 `info`, `players`, `metrics`, `settings`를 조회한다. 게임 내 `/Info`와 `/ShowPlayers`는 각각 `info`와 `players`에 대응한다. |
| 월드 조회 | [game-data](https://docs.palworldgame.com/api/rest-api/game-data/) · 실측 | 시작 인자 `-enable-gamedata-api`를 적용한 서버에서 `GET /v1/api/game-data`를 사용한다. |
| 공지와 저장 | [게임 내 명령](https://docs.palworldgame.com/settings-and-operation/commands/) · [REST API 목록](https://docs.palworldgame.com/api/rest-api/palwold-rest-api/) | `/Broadcast`와 `/Save`는 `announce`와 `save`에 대응한다. |
| 사용자 선택 | [players](https://docs.palworldgame.com/api/rest-api/players/) · [kick](https://docs.palworldgame.com/api/rest-api/kick/) · [ban](https://docs.palworldgame.com/api/rest-api/ban/) · [unban](https://docs.palworldgame.com/api/rest-api/unban/) | 조회 응답의 `userId`를 요청 본문의 `userid`로 보낸다. 캐릭터의 `playerId`는 사용자 계정을 찾는 데만 사용한다. 이름은 한 명과 정확히 일치해야 한다. 명시한 사용자 ID로는 접속하지 않은 사용자의 차단도 해제할 수 있다. |
| 추방 거절 | 실측 · `GET /v1/api/players`와 `POST /v1/api/kick` | 접속자가 없을 때 시험 ID로 직접 호출하면 서버가 HTTP 400 `Bad Request`를 반환했다. 데몬은 HTTP 422 `command_failed`로 전달했다. 같은 ID의 차단과 해제는 성공했다. 서버가 거절 사유를 명시하지 않았다. 접속 중인 사용자의 추방은 확인하지 못했다. |
| 정상 종료와 즉시 종료 | [shutdown](https://docs.palworldgame.com/api/rest-api/shutdown/) · [stop](https://docs.palworldgame.com/api/rest-api/stop/) · 실측 | `/Shutdown`은 `shutdown`, `/DoExit`은 `force-stop` 양식에 대응한다. 즉시 종료의 실제 경로는 `/v1/api/stop`이다. HTTP 응답을 받은 뒤 프로세스 종료를 따로 확인한다. |
| 게임 안에서만 실행 | [게임 내 명령](https://docs.palworldgame.com/settings-and-operation/commands/) · [REST API 목록](https://docs.palworldgame.com/api/rest-api/palwold-rest-api/) | `AdminPassword`, `TeleportToPlayer`, `TeleportToMe`, `ToggleSpectate`, `DestroyPlayerBuilding`에 대응하는 REST 경로가 없다. 전용 서버로 전송하지 않는다. |

## 설정과 파일

| 범위 | 근거 | 해석 |
| --- | --- | --- |
| 배포본과 포트 | [전용 서버 설치](https://docs.palworldgame.com/getting-started/deploy-dedicated-server/) · 실측 | Steam 앱 2394010이다. 기본 게임 포트는 UDP 8211이다. REST 기본 포트는 TCP 8212다. 제어에는 REST를 사용한다. |
| 설정 키 | [서버 설정](https://docs.palworldgame.com/settings-and-operation/configuration/) · 실측 `DefaultPalWorldSettings.ini` | `module.toml`의 `file_key`는 `OptionSettings`의 키에 대응한다. REST 호스트, 월드 조회 인자, 관리형 시작은 별도로 관리한다. 포트는 인스턴스에 지정한 값을 쓴다. |
| 플랫폼과 생산 예약 | 실측 · 전용 서버 1.1의 기본 INI | `CrossplayPlatforms`의 기본값에는 Steam, Xbox, PS5, Mac, Epic이 포함된다. `MaxProductionReservationNum`은 1.1부터 쓴다. 기존 설정의 플랫폼 선택을 유지한다. |
| 설정 경로 | [서버 설정](https://docs.palworldgame.com/settings-and-operation/configuration/) · 실측 | `Pal/Saved/Config` 아래에서 운영체제에 따라 `WindowsServer` 또는 `LinuxServer` 폴더의 `PalWorldSettings.ini`를 읽는다. 파일이 없으면 설치본의 기본 INI를 우선한다. |
| 시작과 저장 | 실측 · 서버 콘솔과 `Pal/Saved/Logs/Pal.log` | 준비 문구는 `Running Palworld dedicated server`로 시작한다. 저장 요청을 받은 뒤 `SaveApiDiag`의 `phase=save_completed`와 `success=true`가 함께 있어야 저장을 확인한다. |
| 월드 복구 | 실측 · 새 서버에서 저장 파일을 다시 열고 월드 ID를 대조 | `Pal/Saved/SaveGames/<번호>/<월드>`에 월드가 있다. 같은 월드를 다시 열려면 `Pal/Saved/Config` 아래의 `GameUserSettings.ini`도 필요하다. |
