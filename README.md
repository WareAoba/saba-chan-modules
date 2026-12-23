<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/banner-ko-dark.png">
  <img src="docs/images/banner-ko-light.png" width="312" alt="사바쨩">
</picture>

### saba-chan-modules

사바쨩이 게임 서버를 다루는 게임별 설명서, 모듈

[웹사이트](https://saba-chan.online/ko) · [사용 안내](https://saba-chan.online/ko/guide) · [사바쨩](https://github.com/WareAoba/saba-chan) · [익스텐션](https://github.com/WareAoba/saba-chan-extensions)

[![License: MIT](https://img.shields.io/badge/license-MIT-7c3aed?style=flat-square)](LICENSE)

</div>

[사바쨩](https://saba-chan.online)이 게임 서버를 다룰 때 읽는 게임별 설명서, "모듈"을 모아 둔 저장소예요. 모듈 하나가 게임 하나이고, 설치 방법, 실행 명령, 설정 항목, 서버가 다 켜졌는지 알아보는 법 같은 게임마다 다른 부분이 여기에 들어 있어요. 사바쨩 본체는 [WareAoba/saba-chan](https://github.com/WareAoba/saba-chan)에 있어요.

## 지원하는 게임

| 모듈 | 게임 | 서버 설치 | 같이 쓰는 익스텐션 | CPU |
|---|---|---|---|---|
| [minecraft](minecraft/) | Minecraft (Java) | 서버 파일 내려받기 (Vanilla, Paper, Fabric, Forge 등 11종) | 없음 | x86_64, ARM64 |
| [palworld](palworld/) | Palworld | SteamCMD | steamcmd, ue4-ini | x86_64 |
| [zomboid](zomboid/) | Project Zomboid | SteamCMD | steamcmd | x86_64 |
| [terraria](terraria/) | Terraria | 서버 파일 내려받기 | xna (Windows 서버만) | x86_64 |

모듈 버전과 필요한 사바 코어·익스텐션 버전은 각 모듈의 `module.toml`(`[module].version`, `[module.dependencies]`)이 기준이에요. 같이 쓰는 익스텐션은 [saba-chan-extensions](https://github.com/WareAoba/saba-chan-extensions)에 있어요.

## 설치하고 쓰기

- **앱**: 사바 스토리지의 모듈 탭에서 원하는 게임을 설치해요. 서버 추가 창에서 게임을 고를 때도 설치할 수 있어요.
- **CLI**: `saba-chan-cli module available`로 받을 수 있는 모듈을 보고, `saba-chan-cli module install <모듈>`로 설치해요.
- 모듈을 설치하면 그 모듈이 쓰는 익스텐션도 같이 받고 켜져요. 앱을 업데이트하면서 모듈이 새 익스텐션을 필요로 하게 돼도 마찬가지예요.

서버를 추가하고 돌리는 방법은 [서버 추가 안내](https://saba-chan.online/guide/add-server)에, 모듈 구조는 [모듈 문서](https://saba-chan.online/docs/modules)에 있어요.

## 생김새

```
<게임>/
  module.toml    무엇을 할 수 있는지 (설정 항목, 명령, 지원 OS·CPU, 설치 방법)
  lifecycle.py   어떻게 하는지 (설치, 시작, 상태 확인 같은 함수)
  locales/       화면에 보일 문구 (10개 언어)
```

데몬은 필요할 때마다 `python lifecycle.py <함수 이름>`을 한 번씩 실행해요. 입력은 stdin JSON으로 주고, 결과는 stdout JSON으로 받아요.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/module-call-dark.svg">
    <img src="docs/images/module-call-light.svg" alt="데몬이 lifecycle.py의 함수를 한 번 실행하고, stdin JSON으로 입력을 주고 stdout JSON으로 결과를 받습니다.">
  </picture>
</p>

## 모듈 만들기

1. `__example/`을 복사해서 시작하거나, `python maker/new_module.py <이름> --game-name "<게임 이름>"`으로 뼈대를 만들어요.
2. [모듈 만들기 안내](docs/module-development-guide.md)를 보면서 채워요. 키와 함수 계약은 사바쨩 저장소의 [02-modules.md](https://github.com/WareAoba/saba-chan/blob/main/docs/architecture/02-modules.md)가 기준이에요.
3. `pip install -r requirements-dev.txt` 뒤 `pytest`(모듈 테스트)와 `pytest conformance`(적합성 검사)를 돌려요.

Claude Code나 Codex 같은 AI 에이전트에게 맡길 거라면 [모듈 메이커](maker/README.md)를 쓰세요. 조사부터 실제 서버 실행 확인까지 같은 절차를 따르게 해 줘요. 사용법은 [모듈 메이커 안내](https://saba-chan.online/guide/module-maker)에도 있어요.

## 검사와 발행

- PR을 열면 `Check modules`가 모듈 단위 시험과 데몬·익스텐션 적합성 시험을 실행해요. Actions 탭에서 직접 실행하면 실제 데몬으로 예제 서버도 확인해요. `trial_module`에 모듈 폴더 이름을 입력하면 임시 러너에서 해당 게임 서버를 설치하고 실행해요.
- 발행할 때만 해당 모듈의 `[module].version`을 올려 `main`에 병합해요. 사바쨩 저장소의 [모듈·익스텐션 발행 작업](https://github.com/WareAoba/saba-chan/blob/main/.github/workflows/publish-addons.yml)은 6시간마다 `main`에서 새 버전을 찾아요. 검사와 서명 승인을 거치면 `beta`로 발행해요. `stable`에는 별도로 승격해요.
- 앱과 함께 발행할 때는 [앱 발행 작업](https://github.com/WareAoba/saba-chan/blob/main/.github/workflows/publish.yml)이 지정한 커밋에서 모듈별로 `module-<이름>.zip`을 만들어요. 커밋을 지정하지 않으면 `main`을 사용해요.

---

## English

Per-game "modules" for [Saba-chan](https://saba-chan.online). Supported games: Minecraft (Java), Palworld, Project Zomboid and Terraria. Each module's version and the saba-core and extension versions it needs are in its `module.toml`. Install them from the Modules tab of Saba Storage in the app, or with `saba-chan-cli module install <module>`; the extensions a module needs are installed and turned on with it. Each module is one game: `module.toml` says what it can do, `lifecycle.py` says how, and `locales/` holds the UI text. The daemon runs `python lifecycle.py <function>` once per call, with JSON on stdin and JSON back on stdout. To write one, copy `__example/` (or run `maker/new_module.py`), follow the [development guide](docs/module-development-guide.md) (Korean), and run `pytest` plus `pytest conformance`. For AI agents there's the [module maker](maker/README.md). Modules ship with each Saba-chan app release: bump `[module].version`, merge to `main`, and the app's release workflow packs and signs them.

## 日本語

[サバちゃん](https://saba-chan.online)のゲームごとの「モジュール」です。対応ゲームは Minecraft (Java)、Palworld、Project Zomboid、Terraria です。各モジュールのバージョンと必要な saba-core・拡張機能のバージョンは `module.toml` にあります。アプリのサバ ストレージのモジュールタブか、`saba-chan-cli module install <モジュール>` でインストールします。モジュールが使う拡張機能も一緒に入ってオンになります。1 モジュールが 1 ゲームで、`module.toml` に何ができるか、`lifecycle.py` にどうやるか、`locales/` に画面の文言が入っています。デーモンは呼ぶたびに `python lifecycle.py <関数名>` を 1 回実行し、stdin の JSON で入力を渡して stdout の JSON で結果を受け取ります。作るときは `__example/` をコピーするか `maker/new_module.py` を使い、[作り方ガイド](docs/module-development-guide.md)(韓国語)を見ながら書いて `pytest` と `pytest conformance` で確かめてください。AI エージェントに任せるなら[モジュールメーカー](maker/README.md)があります。モジュールはサバちゃんアプリのリリースと一緒に配布されます。`[module].version` を上げて `main` にマージすると、アプリのリリースワークフローがまとめて署名します。
