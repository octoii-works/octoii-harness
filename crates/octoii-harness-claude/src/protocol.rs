use std::collections::HashMap;

use octoii_harness_core::{HarnessError, TurnEventKind};
use serde_json::{Value, json};

pub(super) fn check_version(version: &str) -> Result<(), HarnessError> {
    let components: Vec<_> = version.split('.').map(str::parse::<u32>).collect();
    if !matches!(
        components.as_slice(),
        [Ok(2), Ok(1), Ok(332..)] | [Ok(2), Ok(2..), Ok(_)]
    ) {
        return Err(HarnessError::Unsupported(
            "Claude stream-json requires Claude Code 2.1.332 or a later 2.x release".into(),
        ));
    }
    Ok(())
}

pub(super) fn verify_account(initialization: &Value) -> Result<(), HarnessError> {
    let account = &initialization["account"];
    let auth = ["tokenSource", "apiKeySource"].iter().any(|field| {
        account[*field]
            .as_str()
            .is_some_and(|kind| !kind.is_empty() && kind != "none")
    });
    if !auth || account["apiProvider"].as_str() != Some("firstParty") {
        return Err(HarnessError::Unavailable(
            "Claude profile has no first-party provider credentials".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_session(frame: &Value, expected: &str) -> Result<(), HarnessError> {
    let reported = frame
        .get("session_id")
        .or_else(|| frame.pointer("/response/response/session_id"));
    if let Some(reported) = reported
        && !reported.is_null()
        && reported.as_str() != Some(expected)
    {
        return Err(HarnessError::Protocol(
            "Claude emitted a different session ID".into(),
        ));
    }
    Ok(())
}

pub(super) fn field<'a>(value: &'a Value, name: &str) -> Result<&'a str, HarnessError> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| HarnessError::Protocol(format!("Claude frame is missing {name}")))
}

pub(super) fn user_message(handle: &str, prompt: &str) -> Value {
    json!({
        "type":"user", "session_id":handle, "parent_tool_use_id":null,
        "message":{"role":"user","content":[{"type":"text","text":prompt}]}
    })
}

pub(super) fn control_request(id: &str, request: Value) -> Value {
    json!({"type":"control_request","request_id":id,"request":request})
}

pub(super) fn control_response(
    frame: &Value,
) -> Result<(&str, Result<Value, HarnessError>), HarnessError> {
    let response = &frame["response"];
    let id = field(response, "request_id")?;
    let result = match field(response, "subtype")? {
        "success" => Ok(response.get("response").cloned().unwrap_or(Value::Null)),
        "error" => Err(HarnessError::Protocol(
            "Claude rejected the stream-json control request".into(),
        )),
        _ => {
            return Err(HarnessError::Protocol(
                "unsupported Claude control response subtype".into(),
            ));
        }
    };
    Ok((id, result))
}

pub(super) fn control_error(id: &str) -> Value {
    json!({"type":"control_response","response":{
        "subtype":"error","request_id":id,"error":"No authorized Octoii handler for provider request"
    }})
}

pub(super) enum NativeRequest {
    Approval { input: Value },
    Question { input: Value },
}

impl NativeRequest {
    pub(super) fn parse(request: &Value) -> Result<Option<Self>, HarnessError> {
        if field(request, "subtype")? != "can_use_tool" {
            return Ok(None);
        }
        let input = request
            .get("input")
            .filter(|value| value.is_object())
            .ok_or_else(|| {
                HarnessError::Protocol("Claude permission request has invalid input".into())
            })?;
        let request = match field(request, "tool_name")? {
            "AskUserQuestion" => Self::Question {
                input: input.clone(),
            },
            _ => Self::Approval {
                input: input.clone(),
            },
        };
        Ok(Some(request))
    }

    pub(super) fn event(&self, request_id: String, payload: Value) -> TurnEventKind {
        match self {
            Self::Question { .. } => TurnEventKind::Question {
                request_id,
                payload,
            },
            Self::Approval { .. } => TurnEventKind::Approval {
                request_id,
                payload,
            },
        }
    }

    pub(super) fn response(&self, id: &str, response: Value) -> Result<Value, HarnessError> {
        let approved = response["approved"].as_bool().ok_or_else(|| {
            HarnessError::Protocol("Claude interaction requires an approval decision".into())
        })?;
        let result = if approved {
            let allowed_input = match self {
                Self::Approval { input } => input.clone(),
                Self::Question { input } => {
                    let mut input = input.clone();
                    let answers = question_answers(&input, field(&response, "answer")?)?;
                    input["answers"] = Value::Object(answers);
                    input
                }
            };
            json!({"behavior":"allow","updatedInput":allowed_input})
        } else {
            json!({"behavior":"deny","message":"The user declined this request."})
        };
        Ok(json!({"type":"control_response","response":{
            "subtype":"success","request_id":id,"response":result
        }}))
    }
}

fn question_answers(
    input: &Value,
    answer: &str,
) -> Result<serde_json::Map<String, Value>, HarnessError> {
    let questions = input["questions"]
        .as_array()
        .filter(|items| !items.is_empty())
        .ok_or_else(|| HarnessError::Protocol("Claude input request has no questions".into()))?;
    if let [question] = questions.as_slice() {
        return Ok([(field(question, "question")?.to_owned(), json!(answer))]
            .into_iter()
            .collect());
    }
    let submitted =
        serde_json::from_str::<serde_json::Map<String, Value>>(answer).map_err(|_| {
            HarnessError::Protocol(
                "Claude requires a JSON object for multiple question answers".into(),
            )
        })?;
    if submitted.len() != questions.len() {
        return Err(HarnessError::Protocol(
            "Claude requires an answer for each question".into(),
        ));
    }
    for question in questions {
        let text = field(question, "question")?;
        if !submitted.get(text).is_some_and(Value::is_string) {
            return Err(HarnessError::Protocol(
                "Claude question was not answered with text".into(),
            ));
        }
    }
    Ok(submitted)
}

#[derive(Default)]
pub(super) struct StreamState {
    streams: HashMap<String, MessageStream>,
    any_text: bool,
}

#[derive(Default)]
struct MessageStream {
    id: String,
    text: bool,
    thinking: bool,
}

impl StreamState {
    pub(super) fn events(
        &mut self,
        frame: &Value,
        interrupted: bool,
    ) -> Result<Vec<TurnEventKind>, HarnessError> {
        match field(frame, "type")? {
            "stream_event" => Ok(self.delta(frame)?.into_iter().collect()),
            "assistant" => self.assistant(frame),
            "user" => tool_results(frame),
            "result" => self.result(frame, interrupted),
            _ => Ok(Vec::new()),
        }
    }

    fn delta(&mut self, frame: &Value) -> Result<Option<TurnEventKind>, HarnessError> {
        let parent = parent_id(frame);
        let event = &frame["event"];
        match field(event, "type")? {
            "message_start" => {
                if self.streams.len() >= 32 && !self.streams.contains_key(parent) {
                    return Err(HarnessError::Process(
                        "Claude message stream capacity reached".into(),
                    ));
                }
                self.streams.insert(
                    parent.to_owned(),
                    MessageStream {
                        id: field(&event["message"], "id")?.to_owned(),
                        ..MessageStream::default()
                    },
                );
                Ok(None)
            }
            "content_block_delta" => {
                let Some(stream) = self.streams.get_mut(parent) else {
                    return Ok(None);
                };
                let delta = &event["delta"];
                let kind = match field(delta, "type")? {
                    "text_delta" => {
                        stream.text = true;
                        self.any_text = true;
                        TurnEventKind::TextDelta {
                            text: field(delta, "text")?.to_owned(),
                        }
                    }
                    "thinking_delta" => {
                        stream.thinking = true;
                        TurnEventKind::ThoughtDelta {
                            text: field(delta, "thinking")?.to_owned(),
                        }
                    }
                    _ => return Ok(None),
                };
                Ok(Some(kind))
            }
            _ => Ok(None),
        }
    }

    fn assistant(&mut self, frame: &Value) -> Result<Vec<TurnEventKind>, HarnessError> {
        let message = &frame["message"];
        let stream = self
            .streams
            .get(parent_id(frame))
            .filter(|stream| message["id"].as_str() == Some(&stream.id));
        let content = message["content"].as_array().ok_or_else(|| {
            HarnessError::Protocol("Claude assistant content is not an array".into())
        })?;
        let mut events = Vec::new();
        for block in content {
            match field(block, "type")? {
                "text" if !stream.is_some_and(|stream| stream.text) => {
                    if let Some(text) = block["text"].as_str().filter(|text| !text.is_empty()) {
                        self.any_text = true;
                        events.push(TurnEventKind::TextDelta {
                            text: text.to_owned(),
                        });
                    }
                }
                "thinking" if !stream.is_some_and(|stream| stream.thinking) => {
                    if let Some(text) = block["thinking"].as_str().filter(|text| !text.is_empty()) {
                        events.push(TurnEventKind::ThoughtDelta {
                            text: text.to_owned(),
                        });
                    }
                }
                "tool_use" => events.push(tool_use(block)?),
                _ => {}
            }
        }
        Ok(events)
    }

    fn result(&self, frame: &Value, interrupted: bool) -> Result<Vec<TurnEventKind>, HarnessError> {
        let subtype = field(frame, "subtype")?;
        let mut events = Vec::new();
        let kind =
            if interrupted && (subtype != "success" || frame["is_error"] == Value::Bool(true)) {
                TurnEventKind::Cancelled
            } else if subtype == "success" && frame["is_error"] == Value::Bool(false) {
                if !self.any_text
                    && let Some(text) = frame["result"].as_str().filter(|text| !text.is_empty())
                {
                    events.push(TurnEventKind::TextDelta {
                        text: text.to_owned(),
                    });
                }
                TurnEventKind::Completed
            } else {
                TurnEventKind::Failed {
                    message: "Claude reported a failed turn".into(),
                }
            };
        events.push(kind);
        Ok(events)
    }
}

fn parent_id(frame: &Value) -> &str {
    frame["parent_tool_use_id"].as_str().unwrap_or_default()
}

fn tool_use(block: &Value) -> Result<TurnEventKind, HarnessError> {
    let request_id = field(block, "id")?.to_owned();
    let name = field(block, "name")?;
    let input = block["input"].clone();
    let kind = match name {
        "TodoWrite" => TurnEventKind::StepList {
            request_id,
            payload: input,
        },
        "Agent" | "Task" if matches!(input["model"].as_str(), None | Some("inherit")) => {
            TurnEventKind::Exploration {
                request_id,
                payload: input,
            }
        }
        _ => TurnEventKind::ToolCall {
            request_id,
            name: name.to_owned(),
            input,
        },
    };
    Ok(kind)
}

fn tool_results(frame: &Value) -> Result<Vec<TurnEventKind>, HarnessError> {
    let Some(content) = frame.pointer("/message/content").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    content
        .iter()
        .filter(|block| block["type"] == "tool_result")
        .map(|block| {
            Ok(TurnEventKind::ToolUpdate {
                request_id: field(block, "tool_use_id")?.to_owned(),
                status: if block["is_error"] == Value::Bool(true) {
                    "failed"
                } else {
                    "completed"
                }
                .into(),
                output: block.get("content").cloned(),
            })
        })
        .collect()
}
