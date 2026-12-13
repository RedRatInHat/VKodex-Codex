# VKodex-Codex

This branch is the App Server dependency for [RedRatInHat/VKodex](https://github.com/RedRatInHat/VKodex).
It follows [Codex 0.177.1](https://github.com/openai/codex/tree/68bee04c62461278e97c4b88a9b04770aaa8539b).
The upstream UI and IDE extensions remain separate installations. The fork adds an opt-in
second connection inside the App Server launched by the primary client over stdio.

## Companion protocol v1

Use the VKodex pairing and launch commands described in its README. Without a valid
`VKODEX_COMPANION_SPEC`, the additional listener stays off. The JSON value holds
`protocol` (1), `home` (absolute Codex home), `client` (exact primary initialize name),
`port` (loopback only), `tokenSha256` (hex SHA-256 of the random bearer) and
`threads` (1–64 explicit thread IDs). The raw bearer stays in the bridge's private file.
Every client instance needs its own port and capability. Use a dedicated profile for
separate accounts. Keep credentials outside the repository.

After the matching primary initializes, the server accepts an authenticated local
WebSocket with client name `vkodex-companion-v1`. All application methods use the
`vkodex/v1/` prefix. The allowed subset covers live attach, read, recent turns, unsubscribe,
text start, steer and interrupt. The primary must already subscribe to the selected thread.
The companion cannot cold-load it, create another thread, change sandbox
settings, or answer approvals. **Text input can cause the agent to perform actions under
the existing permissions of that thread.** Grant this capability only to a trusted bridge.
The stdio connection controls server lifetime.

Setting `allowModelSelection: true` in the launch spec also permits `thread/settings/update`
with exactly `threadId`, `model` and `effort`. The default is off. This changes the defaults
for future turns. A running turn keeps its settings. The primary must still own the selected
chat. The bridge reads the result from that same client before acknowledging a change.

The additional logic lives in [vkodex.rs](codex-rs/app-server/src/vkodex.rs) and a few
integration points in the app-server crate. Cargo.lock aligns workspace versions with
the release tag. Run `cargo test --locked -p codex-app-server --lib vkodex::` in
`codex-rs`, then run the VKodex companion integration test against the built CLI.
When updating, rebase these changes onto the matching CLI release and retest Desktop
before updating the pinned revision in VKodex. This is a community fork.

---

<p align="center"><strong>Codex CLI</strong> is a coding agent from OpenAI that runs locally on your computer.
<p align="center">
  <img src="https://github.com/openai/codex/blob/main/.github/codex-cli-splash.png" alt="Codex CLI splash" width="80%" />
</p>
</br>
If you want Codex in your code editor (VS Code, Cursor, Windsurf), <a href="https://developers.openai.com/codex/ide">install in your IDE.</a>
</br>If you want the desktop app experience, run <code>codex app</code> or visit <a href="https://chatgpt.com/codex?app-landing-page=true">the Codex App page</a>.
</br>If you are looking for the <em>cloud-based agent</em> from OpenAI, <strong>Codex Web</strong>, go to <a href="https://chatgpt.com/codex">chatgpt.com/codex</a>.</p>

---

## Quickstart

### Installing and running Codex CLI

Run the following on Mac or Linux to install Codex CLI:

```shell
curl -fsSL https://chatgpt.com/codex/install.sh | sh
```

Run the following on Windows to install Codex CLI:

```shell
powershell -ExecutionPolicy ByPass -c "irm https://chatgpt.com/codex/install.ps1 | iex"
```

The standalone installers download from `https://releases.openai.com/codex` by default and fall back to GitHub Releases if a metadata or asset download is unavailable. To force GitHub Releases, set `CODEX_INSTALLER_USE_RELEASES_OPENAI_COM` to `false` (`0` and `no` are also accepted):

```shell
curl -fsSL https://chatgpt.com/codex/install.sh | CODEX_INSTALLER_USE_RELEASES_OPENAI_COM=false sh
```

```powershell
$env:CODEX_INSTALLER_USE_RELEASES_OPENAI_COM='false'; irm https://chatgpt.com/codex/install.ps1 | iex
```

Codex CLI can also be installed via the following package managers:

```shell
# Install using npm
npm install -g @openai/codex
```

```shell
# Install using Homebrew
brew install --cask codex
```

Then simply run `codex` to get started.

<details>
<summary>You can also go to the <a href="https://github.com/openai/codex/releases/latest">latest GitHub Release</a> and download the appropriate binary for your platform.</summary>

Each GitHub Release contains many executables, but in practice, you likely want one of these:

- macOS
  - Apple Silicon/arm64: `codex-aarch64-apple-darwin.tar.gz`
  - x86_64 (older Mac hardware): `codex-x86_64-apple-darwin.tar.gz`
- Linux
  - x86_64: `codex-x86_64-unknown-linux-musl.tar.gz`
  - arm64: `codex-aarch64-unknown-linux-musl.tar.gz`

Each archive contains a single entry with the platform baked into the name (e.g., `codex-x86_64-unknown-linux-musl`), so you likely want to rename it to `codex` after extracting it.

</details>

### Using Codex with your ChatGPT plan

Run `codex` and select **Sign in with ChatGPT**. We recommend signing into your ChatGPT account to use Codex as part of your Plus, Pro, Business, Edu, or Enterprise plan. [Learn more about what's included in your ChatGPT plan](https://help.openai.com/en/articles/11369540-codex-in-chatgpt).

You can also use Codex with an API key, but this requires [additional setup](https://developers.openai.com/codex/auth#sign-in-with-an-api-key).

## Docs

- [**Codex Documentation**](https://developers.openai.com/codex)
- [**Contributing**](./docs/contributing.md)
- [**Installing & building**](./docs/install.md)
- [**Open source fund**](./docs/open-source-fund.md)

This repository is licensed under the [Apache-2.0 License](LICENSE).
