# Project Zomboid 자료 출처

기준 배포본은 [Build 42.23](https://projectzomboid.com/blog/news/2026/12/build-42-23-released/) 전용 서버 42.23.0이다. 실측 자료는 이 빌드의 명령 등록 정보, 공식 명령 해석기, 서버 콘솔과 설정 파일이다. B41과 다른 값은 버전 조건을 따른다.

## 명령

| 범위 | 근거 | 해석 |
| --- | --- | --- |
| 이름과 인자 | 실측 · `zombie.commands.serverCommands`의 등록 이름과 인자, `CommandBase`, `help` | 대표 이름 65개를 67개 양식으로 나눴다. 서버 콘솔로 직접 보낼 수 있는 양식은 54개다. 8개는 모듈이 대상과 선택 인자를 조립한다. 나머지 5개는 게임 안에서만 사용한다. |
| 대상과 상태 | 실측 · `godmodplayer`, `invisibleplayer`의 인자 해석과 대상 조회 응답 | B42에서 다른 사용자를 지정하면 대상 이름을 따옴표로 감싼다. 상태를 지정할 때는 `-true` 또는 `-false`를 붙인다. 서버에서 접속자를 찾지 못하면 적용을 확인할 수 없다. |
| 도움말에 없는 이름 | 실측 · `clear`, `debugplayer`, `grantadmin` | `clear`는 콘솔을 지운다. `debugplayer`는 대상 조회까지 진행했다. 접속한 사용자의 디버그 상태는 확인하지 않았다. `grantadmin`은 시험 계정의 관리 권한 부여 응답을 반환했다. 이 세 이름과 `removeadmin`을 `help`로 개별 조회하면 게임이 `null`을 반환한다. |
| 계정과 권한 | 실측 · `adduser`, `setpassword`, `setaccesslevel`, `removeuserfromwhitelist` | `removeadmin`의 원래 문법은 B42.23.0에서 권한 등급 오류를 반환했다. 이 빌드에서는 `setaccesslevel`로 등급을 `user`로 지정한다. 계정 명령의 입력과 응답에 비밀번호가 포함될 수 있다. |
| 접속 환경 | 실측 · 서버 명령의 접속자 요구 조건과 Steam 연동 조건 | `godmod-self`, `invisible-self`, `noclip`, `removeitem`, `alarm`은 게임 안에서 사용한다. `-nosteam`에서는 `checkModsNeedUpdate`, `banid`, `unbanid`, `addsteamid`, `removesteamid`도 제한한다. |
| 로그 수준 | 실측 · `GameServer`, `log General General`, `log save all` | 서버 디버그 모드를 켜야 로그 설정을 불러온다. 일반 모드에서는 로그 수준을 바꾸지 못했다. `debug_mode`는 기본으로 꺼져 있다. 이 설정을 켜고 다시 시작하면 서버 전체가 디버그 모드로 실행된다. |
| 서버 설정 변경 | 실측 · `showoptions`, `changeoption`, `ServerOptions` | 서버가 허용하는 설정 이름과 값 형식을 확인한다. `PVP`를 변경하면 서버가 설정을 다시 기록한다. |

`CommandBase.getSubClasses()`에서 비활성 클래스를 제외했다. `getCommandName`의 결과를 `findCommandCls`에 넣어 같은 클래스를 반환하는지 확인했다. [등록 자료](tests/command-registry.json)에 이름 65개와 클래스 이름을 기록했다. `help`에는 이 중 61개가 나왔다. 번역 경고와 입력 반향은 명령이 아니다.

서버가 거절한 입력 22개는 모두 `CommandBase.parseCommand()`가 해석했다. 17개는 접속 대상이 없었다. 나머지는 안전가옥 3건과 지도 위치 2건이었다. 같은 좌표의 지도를 불러오자 `addvehicle`과 `createhorde2`가 성공했다. 시험 안전가옥에서 구성원 추방과 해제도 성공했다. `addtosafehouse`는 가옥을 만든 뒤에도 접속한 초대 대상이 필요했다. 접속자에게 명령을 적용하는 단계는 확인하지 못했다.

## 배포본과 파일

| 범위 | 근거 | 해석 |
| --- | --- | --- |
| 설치 채널 | [공식 빌드 이력](https://projectzomboid.com/blog/status-and-build-history/) · [42.23 공지](https://projectzomboid.com/blog/news/2026/12/build-42-23-released/) · 실측 Steam 앱 380870 | 공개 설치 채널은 `public`과 `pre-release`다. 전환 뒤 설치된 빌드와 선택한 채널의 빌드를 대조한다. 이전 B41 월드는 자동으로 B42로 전환하지 않는다. |
| 설정 형식 | 실측 · 42.23.0의 `ServerOptions`와 `Server/<서버 이름>.ini` | 옵션 145개 중 `RCONPort`와 `RCONPassword`는 데몬이 관리한다. 나머지 143개 키는 B42용 `file_key`에 대응한다. `SteamScoreboard`는 논릿값이다. `SpeedLimit` 상한은 150이다. |
| 시작과 포트 | 실측 · `StartServer64.bat`, 시작 인자와 서버 INI | 기본 게임 포트는 UDP 16261과 16262다. Steam 관련 기본값은 8766과 8767이다. 관리형 서버는 표준 입력을 쓴다. 별도 RCON 경로의 기본값은 TCP 27015다. |
| 데이터 경로 | 실측 · `-cachedir`로 지정한 데이터 폴더 | `Server` 아래에 INI와 Lua 설정이 있다. `Saves/Multiplayer/<서버 이름>`에 월드가 있다. 기존 서버의 기본 데이터 폴더는 사용자 홈의 `Zomboid`다. |
| 시작과 접속 | 실측 · `version=`, `SERVER STARTED`와 `players` 응답 | 시작 로그에서 버전과 준비 상태를 구분한다. `players`는 접속 인원과 이름을 서로 다른 줄에 반환한다. |
| 저장과 종료 | 실측 · `save`, `quit`과 서버 로그 | `World saved` 뒤에도 저장 작업이 이어질 수 있다. `Saving finish`를 확인한 뒤 복사한다. `Shutdown handling finished`와 `Server exited`는 종료 문구다. |
