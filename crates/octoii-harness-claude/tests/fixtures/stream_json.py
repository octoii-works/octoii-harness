#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

args = sys.argv[1:]
if args == ["--version"]:
    print("2.1.332 (Claude Code)")
    raise SystemExit

assert args[args.index("--input-format") + 1] == "stream-json"
assert args[args.index("--output-format") + 1] == "stream-json"
assert args[args.index("--permission-prompt-tool") + 1] == "stdio"
assert "--strict-mcp-config" in args
assert os.environ["HOME"] != os.environ["CLAUDE_CONFIG_DIR"]

flag = "--resume" if "--resume" in args else "--session-id"
session = args[args.index(flag) + 1]
profile = Path(os.environ["CLAUDE_CONFIG_DIR"])
if flag == "--resume":
    assert (profile / session).is_file()
assert "synthetic-secret" not in args
assert "MCP_TOKEN" not in os.environ
servers = {}

def send(frame_type, **fields):
    print(json.dumps({"type": frame_type, **fields}), flush=True)

def result():
    send("result", session_id=session, subtype="success", is_error=False)

for line in sys.stdin:
    frame = json.loads(line)
    if frame["type"] == "control_request":
        request_id = frame["request_id"]
        request = frame["request"]
        subtype = request["subtype"]
        response = {}
        if subtype == "initialize":
            response = {
                "claude_code_version": "2.1.332",
                "current_permission_mode": args[args.index("--permission-mode") + 1],
                "account": {"apiProvider": "firstParty", "apiKeySource": "ANTHROPIC_API_KEY"},
            }
        elif subtype == "mcp_set_servers":
            servers = request["servers"]
            assert servers["octoii"]["env"] == {"MCP_TOKEN": "synthetic-secret"}
            response = {"added": list(servers), "errors": {}}
        elif subtype == "mcp_status":
            response = {"mcpServers": [{"name": name, "status": "connected"} for name in servers]}
        send("control_response", response={"subtype": "success", "request_id": request_id, "response": response})
        if subtype == "interrupt":
            send("result", session_id=session, subtype="error_during_execution", is_error=True)
    elif frame["type"] == "user":
        assert frame["session_id"] == session
        (profile / session).touch()
        prompt = frame["message"]["content"][0]["text"]
        if prompt == "drop stream":
            break
        send("stream_event", session_id=session, event={"type": "message_start", "message": {"id": "m1"}})
        send("stream_event", session_id=session, event={"type": "content_block_delta", "delta": {"type": "text_delta", "text": prompt}})
        send("assistant", session_id=session, message={"id": "m1", "content": [{"type": "text", "text": prompt}]})
        if prompt == "ask":
            send("control_request", request_id="question",
                 request={"subtype":"can_use_tool","tool_name":"AskUserQuestion","input":{"questions":[{"question": "Pick"}]}})
    elif frame["type"] == "control_response":
        assert frame["response"] == {"subtype": "success", "request_id": "question",
                                     "response": {"behavior": "allow", "updatedInput": {"questions": [{"question": "Pick"}], "answers": {"Pick": "yes"}}}}
        result()
    else:
        raise ValueError(frame["type"])
