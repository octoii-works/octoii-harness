# Octoii Harness ACP

A Rust client for [stable ACP v1](https://agentclientprotocol.com/protocol/v1/overview)
over a local subprocess's standard input and output. The host authorizes the
executable, working directory, account profile, and scoped environment. The
client negotiates capabilities before opening a provider session.

| Dialect | Command | Profile binding |
| --- | --- | --- |
| Antigravity | `agy acp` | `GEMINI_HOME`, `--gemini-dir`, file storage |
| OpenCode | `opencode acp` | `OPENCODE_CONFIG_DIR`, XDG data |
| GitHub Copilot | `copilot --acp --stdio` | `COPILOT_HOME`, scoped token |
| Cursor | `agent acp` | `CURSOR_CONFIG_DIR`, scoped token or API key |
| Gemini | `gemini --acp` | `GEMINI_HOME`, `GEMINI_CLI_HOME` |
| Goose | `goose acp` | `GOOSE_PATH_ROOT`, file storage |
| Hermes | `hermes acp` | `HERMES_HOME` |
| Kimi | `kimi acp` | Kimi profile and data roots |
| Kiro | `kiro-cli acp` | Platform home and XDG roots |

Antigravity requires version 1.5.1 or newer and must negotiate protocol 1.
The adapter launches the official `agy acp` executable and uses the isolated
CLI profile. Interactive use relies on the account authorized in that CLI.
Keep personal OAuth out of unattended loops. Unattended runs require an explicit
API key or a native provider. See the [Antigravity ACP documentation](https://antigravity.google/docs/ide/extensions/acp).

The client uses typed session creation, `session/load` when advertised,
`session/prompt` and `session/cancel`. A prompt streams text, thoughts, tool
updates and plans, then completes with its returned stop reason. A transport
loss before that response produces an unknown outcome. The host matches each
permission request to the active session, logical turn and offered option.
Boolean responses select the corresponding one-time option or cancel if none
is offered. Mode and model changes require advertised session configuration
choices. Standard stdio MCP entries attach only when supplied by the host.

Providers apply their own tool policies and may read workspace configuration.
The host controls subprocess filesystem and keychain access.

## Verification

The Python 3 stdio fixture covers strict negotiation, expected agent versions,
streaming and completion, permission fencing, MCP attachment, advertised
configuration, history deduplication on load, cancellation, backpressure and
connection loss. Run the real AGY handshake with a fresh profile using
`cargo test -p octoii-harness-acp installed_agy_negotiates_stable_protocol -- --ignored --nocapture`.
It verifies the server identity and load capability without logging in or
sending a prompt.

## Provider references

- [OpenCode configuration](https://opencode.ai/docs/config/) and [credential storage](https://opencode.ai/docs/cli/providers/)
- [GitHub Copilot ACP](https://docs.github.com/en/copilot/reference/copilot-cli-reference/acp-server) and [credential precedence](https://docs.github.com/en/copilot/how-tos/copilot-cli/set-up-copilot-cli/authenticate-copilot-cli)
- [Cursor ACP and authentication](https://cursor.com/docs/cli/acp)
- [Gemini ACP](https://geminicli.com/docs/cli/acp-mode/), [authentication](https://geminicli.com/docs/get-started/authentication/), and [environment configuration](https://geminicli.com/docs/reference/configuration/)
- [Goose ACP](https://goose-docs.ai/docs/oi-kit/acp/) and [credential storage](https://goose-docs.ai/docs/guides/config-files/)
- [Hermes ACP](https://hermes-agent.nousresearch.com/docs/user-guide/features/acp)
- [Kimi ACP](https://moonshotai.github.io/kimi-code/en/reference/kimi-acp.html)
- [Kiro ACP](https://kiro.dev/docs/cli/reference/cli-commands/)
