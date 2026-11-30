#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

assert sys.argv[1:3] == ["app-server", "--stdio"]
profile = Path(os.environ["CODEX_HOME"])
with (profile / "starts").open("a") as marker:
    marker.write("started\n")

threads = {}
active = {}
mcp_servers = {}

def send(frame):
    print(json.dumps(frame), flush=True)

def notify(method, params, request_id=None):
    frame = {"method": method, "params": params}
    if request_id is not None:
        frame["id"] = request_id
    send(frame)

for line in sys.stdin:
    frame = json.loads(line)
    method = frame.get("method")
    params = frame.get("params", {})
    request_id = frame.get("id")
    result = {}
    if method == "initialize":
        result = {"userAgent": "octoii_harness/0.172.0 (mock)"}
    elif method == "initialized":
        continue
    elif method == "account/read":
        result = {"account": {"type": "apiKey"}, "requiresOpenaiAuth": True}
    elif method == "config/read":
        result = {"config": {"mcp_servers": {"ambient": {"command": "/bin/false"}}}}
    elif method == "thread/start":
        assert params["config"]["mcp_servers"]["ambient"] == {"enabled": False}
        if "octoii" in params["config"]["mcp_servers"]:
            assert params["config"]["mcp_servers"]["octoii"]["env"] == {"MCP_TOKEN": "synthetic-secret"}
        handle = f"thread-{len(threads) + 1}"
        threads[handle] = {"id": handle, "cwd": params["cwd"], "status": {"type": "idle"}}
        result = {"thread": threads[handle]}
        mcp_servers[handle] = list(params["config"]["mcp_servers"])
    elif method == "mcpServerStatus/list":
        entries = [{"name": name, "runtimeStatus": "disabled" if name == "ambient" else "connected"}
                   for name in mcp_servers[params["threadId"]]]
        result = {"data": entries, "nextCursor": None}
    elif method in {"thread/read", "thread/resume"}:
        result = {"thread": threads[params["threadId"]]}
    elif method == "turn/start":
        handle = params["threadId"]
        turn = f"{handle}-turn"
        active[handle] = turn
        result = {"turn": {"id": turn, "status": "inProgress"}}
        prompt = params["input"][0]["text"]
        notify("item/agentMessage/delta", {"threadId": handle, "turnId": "stale-turn", "delta": "stale"})
        notify("item/agentMessage/delta", {"threadId": handle, "turnId": turn, "delta": prompt})
        if prompt == "ask":
            notify("item/commandExecution/requestApproval", {"threadId": handle, "turnId": turn, "command": "read"},
                   f"approval-{handle}")
    elif method == "turn/steer":
        assert params["expectedTurnId"] == active[params["threadId"]]
    elif method == "turn/interrupt":
        handle = params["threadId"]
        assert params["turnId"] == active[handle]
        notify("turn/completed", {"threadId": handle, "turn": {"id": active.pop(handle), "status": "interrupted"}})
    elif method in {"thread/settings/update", "thread/unsubscribe"}:
        assert params["threadId"] in threads
    elif method is None:
        handle = request_id.removeprefix("approval-")
        assert frame["result"] == {"decision": "accept"}
        notify("turn/completed", {"threadId": handle, "turn": {"id": active.pop(handle), "status": "completed"}})
        continue
    else:
        raise ValueError(method)
    send({"id": request_id, "result": result})
