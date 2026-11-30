# Octoii Harness ACP

A Rust client for [ACP v2](https://agentclientprotocol.com/protocol/v2/overview)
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

Antigravity requires provider version 1.5.1 or newer and must negotiate protocol
2. The client projects text, thinking, tools, terminals, plans, subagent
updates, permissions, and session-scoped form elicitations. The host resolves
each pending interaction by its exact session, logical turn, and request ID.
Boolean approval chooses an offered one-time option. Standalone clients can
send an offered option ID or cancel the request. Form answers can use a typed
ACP response or the host's approved answer.

Prompt acknowledgement confirms insertion. Completion requires a matching idle
update with a recognized stop reason. Transport loss before confirmation
produces an unknown outcome. The client uses typed ACP session creation and
resume, and exposes an explicit fork operation when the agent advertises it.
Mode and model changes require the session to advertise the requested choice.
Interrupt sends `session/cancel`. The tool and terminal cancellation APIs
require the corresponding item to advertise cancellation in the active turn.
Steering, wake, URL elicitation, and provider-specific extensions are
unavailable. The canonical stream emits deltas for appended text and thought
content and replacements for authoritative corrections, removals and updates
to earlier messages.

Providers apply their own tool policies and may read workspace configuration.
The host controls subprocess filesystem and keychain access.

## Verification

The test suite uses Python 3 for a temporary stdio fixture. It covers protocol
and version rejection, permission fencing, MCP attachment, model and mode
selection, resume, cancellation, overloaded event delivery, and connection loss.

The installed Antigravity 1.5.18 executable selected protocol 1 when offered
protocol 2 with an isolated temporary profile. The client rejected it before
opening a session. The remaining eight executables were absent from the
verification host. The isolated Antigravity check can be run with
`cargo test -p octoii-harness-acp installed_agy_rejects_pure_v2_without_retry -- --ignored`.
The Rust SDK exposes ACP v2 as a preview behind its protocol feature.
[SDK protocol v2 documentation](https://agentclientprotocol.github.io/rust-sdk/protocol-v2.html)

## Provider references

- [OpenCode configuration](https://opencode.ai/docs/config/) and [credential storage](https://opencode.ai/docs/cli/providers/)
- [GitHub Copilot ACP](https://docs.github.com/en/copilot/reference/copilot-cli-reference/acp-server) and [credential precedence](https://docs.github.com/en/copilot/how-tos/copilot-cli/set-up-copilot-cli/authenticate-copilot-cli)
- [Cursor ACP and authentication](https://cursor.com/docs/cli/acp)
- [Gemini ACP](https://geminicli.com/docs/cli/acp-mode/), [authentication](https://geminicli.com/docs/get-started/authentication/), and [environment configuration](https://geminicli.com/docs/reference/configuration/)
- [Goose ACP](https://goose-docs.ai/docs/oi-kit/acp/) and [credential storage](https://goose-docs.ai/docs/guides/config-files/)
- [Hermes ACP](https://hermes-agent.nousresearch.com/docs/user-guide/features/acp)
- [Kimi ACP](https://moonshotai.github.io/kimi-code/en/reference/kimi-acp.html)
- [Kiro ACP](https://kiro.dev/docs/cli/reference/cli-commands/)
