# Octoii Harness

Rust adapters for local coding agents over stdio. The host supplies the
executable, workspace, account profile and authorized environment. It owns
credential storage, durable dispatch, tool access and approval decisions.

| Crate | Role |
| --- | --- |
| `octoii-harness-core` | Adapter contract, capability negotiation, continuation planning, canonical turn events and launch environment |
| `octoii-harness-acp` | Agent Client Protocol client and executable dialects |
| `octoii-harness-codex` | Codex app-server stdio adapter |
| `octoii-harness-claude` | Claude Code stream JSON adapter |
| `octoii-harness-plugin` | Manifest-defined ACP executables |

The workspace requires Rust 1.100. Run `cargo test --workspace --all-features`
to exercise the adapter fixtures. Actual provider launches require the
configured command-line executable and an available instance account.

Licensed under either the MIT License or the Apache License, Version 2.0, at
your option.
