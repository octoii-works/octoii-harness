# Octoii Harness Plugin

Load a local ACP v1 stdio executable from
`~/.octoii/plugins/<id>/harness.toml`. Reading a manifest does not start the
executable. The host authorizes and launches the registered command with a
specific account profile.

```toml
protocol = "acp"
transport = "stdio"
executable = "./bridge"
argv = ["acp"]
supported_versions = ">=1.5.1, <2"
protocol_versions = [1]

[environment]
required = ["BRIDGE_API_KEY"]
optional = ["BRIDGE_REGION"]

[capabilities]
permission_modes = ["plan"]
controls = ["interrupt", "stop"]
continuation = ["resume", "switch_permission_mode"]
interactions = ["approval", "step_list"]
```

A bare executable name resolves through the launch environment's PATH.
A relative path such as `./bridge` resolves from the manifest directory.
`supported_versions` matches the executable's ACP `agentInfo.version`.
`protocol_versions` must be exactly `[1]`. Environment entries name values the
host can inject at launch. The ACP client narrows the declared capability bounds
using supported operations and provider advertisements. Resume requires the
agent to advertise `loadSession`. ACP v1 supports permission requests and plan
updates as native approval and step list interactions.
