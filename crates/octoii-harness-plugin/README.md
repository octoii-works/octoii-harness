# Octoii Harness Plugin

Load a local ACP stdio executable from
`~/.octoii/plugins/<id>/harness.toml`. Reading a manifest does not start the
executable. The host authorizes and launches the registered command with a
specific account profile.

```toml
protocol = "acp"
transport = "stdio"
executable = "./bridge"
argv = ["acp"]
supported_versions = ">=1.5.1, <2"
protocol_versions = [2]

[environment]
required = ["BRIDGE_API_KEY"]
optional = ["BRIDGE_REGION"]

[capabilities]
permission_modes = ["plan"]
controls = ["interrupt", "stop"]
continuation = ["resume", "switch_permission_mode"]
interactions = ["approval", "question", "step_list", "exploration"]
fork = true
cancel_tool_call = true
cancel_terminal = true
```

A bare executable name resolves through the launch environment's PATH.
A relative path such as `./bridge` resolves from the manifest directory.
`supported_versions` matches the executable's ACP `agentInfo.version`.
`protocol_versions` must be exactly `[2]`. Environment entries name values the
host can inject at launch. The manifest carries capability upper bounds, and the
ACP client narrows them using supported operations and provider advertisements.
