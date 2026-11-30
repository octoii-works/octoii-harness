use octoii_harness_core::{HarnessError, TurnEventKind};
use serde_json::{Value, json};

enum RequestKind {
    Question { question_ids: Vec<String> },
    Approval,
}

/// A wire ID can be an integer or string. Preserve its original JSON type.
pub(super) struct NativeRequest {
    id: Value,
    kind: RequestKind,
}

impl NativeRequest {
    pub(super) fn from_method(
        method: &str,
        id: Value,
        params: &Value,
    ) -> Result<Option<Self>, HarnessError> {
        let kind = match method {
            "item/tool/requestUserInput" => {
                let questions = params["questions"]
                    .as_array()
                    .filter(|questions| !questions.is_empty())
                    .ok_or_else(|| {
                        HarnessError::Protocol("Codex input request has no questions".into())
                    })?;
                let question_ids = questions
                    .iter()
                    .map(|question| field(question, "id").map(str::to_owned))
                    .collect::<Result<_, _>>()?;
                RequestKind::Question { question_ids }
            }
            "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
                RequestKind::Approval
            }
            _ => return Ok(None),
        };
        Ok(Some(Self { id, kind }))
    }

    pub(super) fn event(&self, request_id: String, payload: Value) -> TurnEventKind {
        match self.kind {
            RequestKind::Question { .. } => TurnEventKind::Question {
                request_id,
                payload,
            },
            RequestKind::Approval => TurnEventKind::Approval {
                request_id,
                payload,
            },
        }
    }

    pub(super) fn response(&self, result: Value) -> Result<Value, HarnessError> {
        let approved = result["approved"].as_bool().ok_or_else(|| {
            HarnessError::Protocol("Codex interaction requires an approval decision".into())
        })?;
        let result = match &self.kind {
            RequestKind::Question { question_ids } => {
                let answers = if approved {
                    question_answers(question_ids, field(&result, "answer")?)?
                } else {
                    serde_json::Map::new()
                };
                json!({"answers":answers})
            }
            RequestKind::Approval => {
                json!({"decision":if approved { "accept" } else { "decline" }})
            }
        };
        Ok(json!({"id":self.id,"result":result}))
    }
}

fn question_answers(
    ids: &[String],
    answer: &str,
) -> Result<serde_json::Map<String, Value>, HarnessError> {
    if let [id] = ids {
        return Ok([(id.clone(), json!({"answers":[answer]}))]
            .into_iter()
            .collect());
    }
    let submitted =
        serde_json::from_str::<serde_json::Map<String, Value>>(answer).map_err(|_| {
            HarnessError::Protocol(
                "Codex requires a JSON object for multiple question answers".into(),
            )
        })?;
    if submitted.len() != ids.len() {
        return Err(HarnessError::Protocol(
            "Codex requires an answer for each question ID".into(),
        ));
    }
    ids.iter()
        .map(|id| {
            let answer = submitted.get(id).ok_or_else(|| {
                HarnessError::Protocol("Codex question ID was not answered".into())
            })?;
            let answers = if answer.is_string() {
                vec![answer.clone()]
            } else {
                answer
                    .as_array()
                    .filter(|values| !values.is_empty() && values.iter().all(Value::is_string))
                    .cloned()
                    .ok_or_else(|| {
                        HarnessError::Protocol(
                            "Codex answers must be strings or lists of strings".into(),
                        )
                    })?
            };
            Ok((id.clone(), json!({"answers":answers})))
        })
        .collect()
}

pub(super) fn field<'a>(value: &'a Value, name: &str) -> Result<&'a str, HarnessError> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| HarnessError::Protocol(format!("Codex frame is missing {name}")))
}

pub(super) fn text_input(prompt: &str) -> Value {
    json!([{"type":"text","text":prompt,"textElements":[]}])
}

pub(super) fn sandbox_policy(mode: &str) -> Result<Value, HarnessError> {
    match mode {
        "read-only" => Ok(json!({"type":"readOnly","networkAccess":false})),
        "workspace-write" => Ok(
            json!({"type":"workspaceWrite","networkAccess":false,"writableRoots":[],"excludeTmpdirEnvVar":true,"excludeSlashTmp":true}),
        ),
        _ => Err(HarnessError::Unsupported(
            "unknown Codex sandbox policy".into(),
        )),
    }
}

pub(super) fn notification(
    method: &str,
    params: &Value,
) -> Result<Option<TurnEventKind>, HarnessError> {
    let kind = match method {
        "item/agentMessage/delta" => TurnEventKind::TextDelta {
            text: delta(params)?,
        },
        "item/reasoning/summaryTextDelta" | "item/reasoning/textDelta" => {
            TurnEventKind::ThoughtDelta {
                text: delta(params)?,
            }
        }
        "turn/plan/updated" => TurnEventKind::StepList {
            request_id: field(params, "turnId")?.to_owned(),
            payload: params.clone(),
        },
        "item/started" | "item/completed" => {
            return item(&params["item"], method == "item/started");
        }
        "item/commandExecution/outputDelta"
        | "item/fileChange/outputDelta"
        | "item/mcpToolCall/progress" => TurnEventKind::ToolUpdate {
            request_id: field(params, "itemId")?.to_owned(),
            status: "in_progress".into(),
            output: params
                .get("delta")
                .or_else(|| params.get("message"))
                .cloned(),
        },
        "turn/completed" => match field(&params["turn"], "status")? {
            "completed" => TurnEventKind::Completed,
            "interrupted" => TurnEventKind::Cancelled,
            "failed" => TurnEventKind::Failed {
                message: "Codex reported a failed turn".into(),
            },
            _ => {
                return Err(HarnessError::Protocol(
                    "invalid Codex terminal turn status".into(),
                ));
            }
        },
        _ => return Ok(None),
    };
    Ok(Some(kind))
}

fn delta(params: &Value) -> Result<String, HarnessError> {
    params["delta"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| HarnessError::Protocol("Codex delta is missing text".into()))
}

fn item(item: &Value, started: bool) -> Result<Option<TurnEventKind>, HarnessError> {
    let item_type = field(item, "type")?;
    let id = || field(item, "id").map(str::to_owned);
    if matches!(item_type, "collabAgentToolCall" | "subAgentActivity") {
        return Ok(Some(TurnEventKind::Exploration {
            request_id: id()?,
            payload: item.clone(),
        }));
    }
    let name = match item_type {
        "mcpToolCall" | "dynamicToolCall" => field(item, "tool")?,
        "commandExecution" | "fileChange" | "webSearch" | "imageView" | "imageGeneration" => {
            item_type
        }
        _ => return Ok(None),
    };
    let kind = if started {
        TurnEventKind::ToolCall {
            request_id: id()?,
            name: name.to_owned(),
            input: item.clone(),
        }
    } else {
        TurnEventKind::ToolUpdate {
            request_id: id()?,
            status: item["status"].as_str().unwrap_or("completed").to_owned(),
            output: Some(item.clone()),
        }
    };
    Ok(Some(kind))
}
