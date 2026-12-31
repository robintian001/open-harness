
use super::*;
use crate::checkpoint::Checkpoint;
use crate::config::RetryConfig;
use crate::ids::{ContentRef, SessionId};
use crate::skill::SkillRegistry;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

struct ScriptedLlm {
    turns: Mutex<Vec<Vec<ChatChunk>>>,
}
#[async_trait]
impl LlmAdapter for ScriptedLlm {
    fn name(&self) -> &'static str {
        "scripted"
    }
    async fn chat_stream(
        &self,
        _req: ChatRequest,
    ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
        let turn = self.turns.lock().unwrap().remove(0);
        Ok(Box::pin(futures::stream::iter(turn.into_iter().map(Ok))))
    }
}

struct FixedTools;
#[async_trait]
impl ToolInvoker for FixedTools {
    fn tool_specs(&self) -> Vec<ToolSpec> {
        vec![ToolSpec {
            name: "fs.read".into(),
            description: "read".into(),
            parameters: JsonValue::Object(JsonMap::new()),
        }]
    }
    fn has_tool(&self, name: &str) -> bool {
        name == "fs.read"
    }
    async fn invoke(&self, _name: &str, _args: JsonValue) -> InvokeOutcome {
        InvokeOutcome {
            status: InvokeStatus::Ok,
            content: "hello from fs.read".into(),
            truncated: false,
            duration_ms: 1,
            error: None,
            changes: Vec::new(),
        }
    }
}

/// A session on the in-memory reference backend; the loop is agnostic to
/// which `SessionPersistence` it runs on.
async fn session() -> Session {
    Session::open(
        Arc::new(crate::persist::InMemoryPersistence::new()),
        SessionId::new(),
        crate::ids::ScopeId::default_local(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn plain_text_reply_completes_without_tools() {
    let session = session().await;
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![vec![
            ChatChunk::TextDelta("ok".into()),
            ChatChunk::Done,
        ]]),
    });
    let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
    let out = loop_engine.run_turn(&session, "ping").await.unwrap();
    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.final_text, "ok");
    assert_eq!(out.steps, 1);
    let kinds: Vec<&str> = out
        .events
        .iter()
        .map(|e| match &e.payload {
            EventPayload::UserMessage(_) => "user/message@1",
            EventPayload::TurnStart(_) => "turn/start@1",
            EventPayload::StepStart(_) => "step/start@1",
            EventPayload::RequestContext(_) => "request/context@1",
            EventPayload::RequestHeader(_) => "request/header@1",
            EventPayload::AssistantMessage(_) => "assistant/message@1",
            EventPayload::StepEnd(_) => "step/end@1",
            EventPayload::TurnEnd(_) => "turn/end@1",
            _ => "other",
        })
        .collect();
    assert!(kinds.contains(&"turn/end@1"));
}

/// §18: a turn's token accounting leaves the loop through the sink the host
/// injected — the billed tokens the provider reported and the window still
/// available after the derived history, measured the same way §12 measures it.
#[tokio::test]
async fn the_turn_hands_its_usage_to_the_injected_sink() {
    #[derive(Default)]
    struct Recording(Mutex<Vec<(u64, u64, i64)>>);
    impl crate::observability::UsageSink for Recording {
        fn record_turn_usage(&self, input: u64, output: u64, remaining: i64) {
            self.0.lock().unwrap().push((input, output, remaining));
        }
    }
    let sink = Arc::new(Recording::default());
    let session = session().await;
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![vec![
            ChatChunk::Usage {
                input_tokens: 11,
                output_tokens: 4,
            },
            ChatChunk::TextDelta("ok".into()),
            ChatChunk::Done,
        ]]),
    });
    let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default())
        .with_usage_sink(sink.clone());
    loop_engine.run_turn(&session, "ping").await.unwrap();

    let seen = sink.0.lock().unwrap().clone();
    assert_eq!(seen.len(), 1, "one reading per completed turn");
    assert_eq!(
        (seen[0].0, seen[0].1),
        (11, 4),
        "billed tokens reach the sink"
    );
    assert!(
        seen[0].2 > 0,
        "the window left is a budget, not zero: {seen:?}"
    );
}

#[tokio::test]
async fn tool_call_round_trip_emits_call_and_result() {
    let session = session().await;
    let tcid = ToolCallId::new();
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![
            vec![
                ChatChunk::ToolCallStart {
                    tool_call_id: tcid,
                    name: "fs.read".into(),
                },
                ChatChunk::ToolCallArgsDelta {
                    tool_call_id: tcid,
                    delta: "{\"path\":\"x.txt\"}".into(),
                },
                ChatChunk::ToolCallEnd { tool_call_id: tcid },
                ChatChunk::Done,
            ],
            vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
        ]),
    });
    let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
    let out = loop_engine.run_turn(&session, "read x.txt").await.unwrap();
    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.final_text, "done");
    let tool_calls: Vec<_> = out
        .events
        .iter()
        .filter(|e| matches!(e.payload, EventPayload::ToolCall(_)))
        .collect();
    let tool_results: Vec<_> = out
        .events
        .iter()
        .filter(|e| matches!(e.payload, EventPayload::ToolResult(_)))
        .collect();
    assert_eq!(tool_calls.len(), 1);
    assert_eq!(tool_results.len(), 1);
    assert_eq!(out.steps, 2);
}

/// §11 / M7 B3: an invoker that serves a tool named after a skill, standing in
/// for the `harness-tools` `SkillTool` (which core cannot depend on).
struct SkillNamedTools;
#[async_trait]
impl ToolInvoker for SkillNamedTools {
    fn tool_specs(&self) -> Vec<ToolSpec> {
        vec![ToolSpec {
            name: "polish".into(),
            description: "polish skill".into(),
            parameters: JsonValue::Object(JsonMap::new()),
        }]
    }
    fn has_tool(&self, name: &str) -> bool {
        name == "polish"
    }
    async fn invoke(&self, _name: &str, _args: JsonValue) -> InvokeOutcome {
        InvokeOutcome {
            status: InvokeStatus::Ok,
            content: "POLISH BODY".into(),
            truncated: false,
            duration_ms: 1,
            error: None,
            changes: Vec::new(),
        }
    }
}

fn skill_named(name: &str, desc: &str, enabled: bool) -> crate::skill::Skill {
    let mut s = crate::skill::Skill::from_filesystem(
        crate::skill::SkillMeta {
            name: name.into(),
            description: desc.into(),
            ..Default::default()
        },
        "SECRET BODY",
        std::path::PathBuf::from("/p"),
        crate::ids::ScopeId::default_local(),
    );
    s.enabled = enabled;
    s
}

/// §11 / M7 B3: the enabled-skill summaries ride a dedicated system turn; a
/// disabled skill and the skill body stay out, and a loop with no skills is
/// byte-for-byte the pre-B3 prompt.
#[test]
fn build_messages_injects_enabled_skill_summaries_as_a_system_turn() {
    let mut reg = SkillRegistry::new();
    reg.insert(skill_named("polish", "refine prose", true));
    reg.insert(skill_named("hidden", "d", false));
    let engine = AgentLoop::new(
        Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![]),
        }),
        Arc::new(FixedTools),
        &LlmConfig::default(),
    )
    .with_system_prompt("BASE")
    .with_skills(crate::skill::shared_skill_registry(reg));
    let msgs = engine.build_messages(&[ChatMessage::user("hi")]);
    // base system + skills system + user
    assert_eq!(msgs.len(), 3);
    assert!(matches!(msgs[0].role, crate::chat::Role::System));
    assert_eq!(msgs[0].content.as_text(), Some("BASE"));
    assert!(matches!(msgs[1].role, crate::chat::Role::System));
    let injected = msgs[1].content.as_text().unwrap();
    assert!(injected.contains("polish: refine prose"));
    assert!(
        !injected.contains("SECRET BODY"),
        "only the summary is always-present"
    );
    assert!(
        !injected.contains("hidden"),
        "a disabled skill is not advertised"
    );
    assert!(matches!(msgs[2].role, crate::chat::Role::User));

    // No skills wired: the pre-B3 shape is untouched (system + user only).
    let bare = AgentLoop::new(
        Arc::new(ScriptedLlm {
            turns: Mutex::new(vec![]),
        }),
        Arc::new(FixedTools),
        &LlmConfig::default(),
    )
    .with_system_prompt("BASE");
    assert_eq!(bare.build_messages(&[ChatMessage::user("hi")]).len(), 2);
}

/// §11 / M7 B3: a completed `SkillTool` call appends `skill/invoked@1` under the
/// turn, carrying the skill id, the hashing of the arguments and the call id, so a
/// reader attributes the turn's later changes back to the skill (§32).
#[tokio::test]
async fn a_skill_tool_call_appends_skill_invoked_under_the_turn() {
    let session = session().await;
    let tcid = ToolCallId::new();
    let mut reg = SkillRegistry::new();
    let skill = skill_named("polish", "refine", true);
    let sid = skill.id;
    reg.insert(skill);
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![
            vec![
                ChatChunk::ToolCallStart {
                    tool_call_id: tcid,
                    name: "polish".into(),
                },
                ChatChunk::ToolCallArgsDelta {
                    tool_call_id: tcid,
                    delta: "{}".into(),
                },
                ChatChunk::ToolCallEnd { tool_call_id: tcid },
                ChatChunk::Done,
            ],
            vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
        ]),
    });
    let engine = AgentLoop::new(llm, Arc::new(SkillNamedTools), &LlmConfig::default())
        .with_skills(crate::skill::shared_skill_registry(reg));
    let out = engine.run_turn(&session, "polish this").await.unwrap();
    assert_eq!(out.status, TurnStatus::Completed);

    let invoked: Vec<_> = out
        .events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::SkillInvoked(p) => Some(p.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(invoked.len(), 1, "one skill/invoked per skill tool call");
    assert_eq!(invoked[0].skill_id, sid);
    assert_eq!(invoked[0].tool_call_ids, vec![tcid]);
    assert_eq!(invoked[0].turn_id, out.turn_id, "tagged to this turn");
    assert_eq!(invoked[0].args_hash.len(), 64, "hex sha-256");
    // It lands after the tool/result it annotates, not before the call.
    let kinds = kinds(&out.events);
    let ri = kinds.iter().position(|k| *k == "tool/result@1").unwrap();
    let si = kinds.iter().position(|k| *k == "skill/invoked@1").unwrap();
    assert!(si > ri, "skill/invoked follows the tool/result");
}

/// §11 / M7 B3: a disabled skill is never recognised as an invocation target, so a
/// call to it yields no `skill/invoked@1` even if the model somehow asks.
#[tokio::test]
async fn a_disabled_skill_call_emits_no_invoked_event() {
    let session = session().await;
    let tcid = ToolCallId::new();
    let mut reg = SkillRegistry::new();
    reg.insert(skill_named("polish", "refine", false));
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![
            vec![
                ChatChunk::ToolCallStart {
                    tool_call_id: tcid,
                    name: "polish".into(),
                },
                ChatChunk::ToolCallArgsDelta {
                    tool_call_id: tcid,
                    delta: "{}".into(),
                },
                ChatChunk::ToolCallEnd { tool_call_id: tcid },
                ChatChunk::Done,
            ],
            vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
        ]),
    });
    let engine = AgentLoop::new(llm, Arc::new(SkillNamedTools), &LlmConfig::default())
        .with_skills(crate::skill::shared_skill_registry(reg));
    let out = engine.run_turn(&session, "polish this").await.unwrap();
    assert!(
        !kinds(&out.events).contains(&"skill/invoked@1"),
        "a disabled skill must not be tagged as invoked"
    );
}

fn kinds(ev: &[SessionEvent]) -> Vec<&'static str> {
    ev.iter().map(|e| e.payload.kind()).collect()
}

/// An invoker whose call rewrote line 2 of `src/note.rs` (§32's producer side, which
/// `harness-tools` fills from its `post_process` diff).
struct WritingTools;
#[async_trait]
impl ToolInvoker for WritingTools {
    fn tool_specs(&self) -> Vec<ToolSpec> {
        vec![ToolSpec {
            name: "fs.write".into(),
            description: "write".into(),
            parameters: JsonValue::Object(JsonMap::new()),
        }]
    }
    fn has_tool(&self, name: &str) -> bool {
        name == "fs.write"
    }
    async fn invoke(&self, _name: &str, _args: JsonValue) -> InvokeOutcome {
        InvokeOutcome {
            status: InvokeStatus::Ok,
            content: "wrote".into(),
            truncated: false,
            duration_ms: 1,
            error: None,
            changes: vec![crate::attribution::ChangeHunk {
                file: std::path::PathBuf::from("src/note.rs"),
                old_range: crate::attribution::LineRange::new(2, 2),
                new_range: crate::attribution::LineRange::new(2, 3),
            }],
        }
    }
}

/// §32: the hunks a call reports become `file/change@1` events directly under the
/// `tool/result@1` that carried them, and the session's index answers for the lines
/// they own — which is the whole "who changed this line" chain in one turn.
#[tokio::test]
async fn a_write_lands_a_file_change_event_and_an_index_entry() {
    let session = session().await;
    let tcid = ToolCallId::new();
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![
            vec![
                ChatChunk::ToolCallStart {
                    tool_call_id: tcid,
                    name: "fs.write".into(),
                },
                ChatChunk::ToolCallArgsDelta {
                    tool_call_id: tcid,
                    delta: "{\"path\":\"src/note.rs\"}".into(),
                },
                ChatChunk::ToolCallEnd { tool_call_id: tcid },
                ChatChunk::Done,
            ],
            vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
        ]),
    });
    let loop_engine = AgentLoop::new(llm, Arc::new(WritingTools), &LlmConfig::default());
    let out = loop_engine.run_turn(&session, "edit it").await.unwrap();
    assert_eq!(out.status, TurnStatus::Completed);

    let changes: Vec<_> = out
        .events
        .iter()
        .filter(|e| matches!(e.payload, EventPayload::FileChange(_)))
        .collect();
    assert_eq!(changes.len(), 1, "{:?}", kinds(&out.events));
    let result_at = out
        .events
        .iter()
        .position(|e| matches!(e.payload, EventPayload::ToolResult(_)))
        .expect("a tool result");
    let change_at = out
        .events
        .iter()
        .position(|e| matches!(e.payload, EventPayload::FileChange(_)))
        .expect("a file change");
    assert_eq!(change_at, result_at + 1, "the change follows its result");
    // §17.1: it is not an orphan — its parent is the result it came from.
    let ev = &out.events[change_at];
    assert_eq!(ev.parent_event_id, out.events[result_at].event_id, "{ev:?}");

    let chain = session
        .attribution_lookup(std::path::Path::new("src/note.rs"), 2)
        .await
        .unwrap();
    assert_eq!(chain.len(), 1, "current → original: {chain:?}");
    assert_eq!(chain[0].event_id, ev.event_id.unwrap());
    assert_eq!(chain[0].new_range, crate::attribution::LineRange::new(2, 3));
    // The line the change added is attributed too, and a line nobody wrote is the
    // 1012 case (§24.2) rather than an empty answer.
    assert!(session
        .attribution_lookup(std::path::Path::new("src/note.rs"), 3)
        .await
        .is_ok());
    let miss = session
        .attribution_lookup(std::path::Path::new("src/note.rs"), 9)
        .await
        .unwrap_err();
    assert!(
        matches!(miss, crate::error::CoreError::AttributionMiss(_)),
        "{miss}"
    );
}

/// §17.2 `system/message@1` with reason `policy`: the step cap is a configured
/// limit, so the log has to say so on the harness's own channel — a reader of the
/// next request (or of a replay) must be able to tell "the harness stopped this"
/// from "the model stopped talking".
#[tokio::test]
async fn a_turn_cut_off_by_the_step_budget_says_so_on_the_system_channel() {
    let session = session().await;
    let tcid = ToolCallId::new();
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![vec![
            ChatChunk::ToolCallStart {
                tool_call_id: tcid,
                name: "fs.read".into(),
            },
            ChatChunk::ToolCallArgsDelta {
                tool_call_id: tcid,
                delta: "{\"path\":\"x.txt\"}".into(),
            },
            ChatChunk::ToolCallEnd { tool_call_id: tcid },
            ChatChunk::Done,
        ]]),
    });
    let loop_engine =
        AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default()).with_max_steps(1);
    let out = loop_engine
        .run_turn(&session, "read forever")
        .await
        .unwrap();
    assert_eq!(out.status, TurnStatus::Error);
    let err = out.events.iter().find_map(|e| match &e.payload {
        EventPayload::TurnEnd(p) => p.error.clone(),
        _ => None,
    });
    assert_eq!(
        err.map(|e| e.code),
        Some(crate::error::codes::BUDGET_EXCEEDED)
    );

    let notes: Vec<&SessionEvent> = out
        .events
        .iter()
        .filter(|e| matches!(e.payload, EventPayload::SystemMessage(_)))
        .collect();
    assert_eq!(
        notes.len(),
        1,
        "one cap, one notice: {:?}",
        kinds(&out.events)
    );
    let EventPayload::SystemMessage(note) = &notes[0].payload else {
        unreachable!()
    };
    assert_eq!(note.reason, SystemMessageReason::Policy);
    let body = note.content.as_text().unwrap_or_default();
    assert!(body.contains("step budget of 1"), "{body}");
    // The notice is conversation, not tracing: a derived history carries it.
    let history = session.derive_history().await.unwrap();
    assert!(history
        .iter()
        .any(|m| { m.role == crate::chat::Role::System && m.content.as_text() == Some(body) }));
}

/// `LlmConfig.max_steps_per_turn` (not just `with_max_steps`) drives the
/// budget, so an operator can raise the conversation cap with
/// `--set llm.max_steps_per_turn=N` and no code change; the default 8 keeps
/// every existing engine behaving as before.
#[tokio::test]
async fn the_llm_config_step_budget_caps_the_turn_without_the_builder() {
    let session = session().await;
    let tcid = ToolCallId::new();
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![vec![
            ChatChunk::ToolCallStart {
                tool_call_id: tcid,
                name: "fs.read".into(),
            },
            ChatChunk::ToolCallArgsDelta {
                tool_call_id: tcid,
                delta: "{\"path\":\"x.txt\"}".into(),
            },
            ChatChunk::ToolCallEnd { tool_call_id: tcid },
            ChatChunk::Done,
        ]]),
    });
    let cfg = LlmConfig {
        max_steps_per_turn: 1,
        ..LlmConfig::default()
    };
    // No `.with_max_steps` here: the budget must come from the config.
    let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &cfg);
    let out = loop_engine
        .run_turn(&session, "read forever")
        .await
        .unwrap();
    assert_eq!(out.status, TurnStatus::Error);
    let err = out.events.iter().find_map(|e| match &e.payload {
        EventPayload::TurnEnd(p) => p.error.clone(),
        _ => None,
    });
    assert_eq!(
        err.as_ref().map(|e| e.code),
        Some(crate::error::codes::BUDGET_EXCEEDED)
    );
    assert!(
        err.map(|e| e.message.contains("(1)")).unwrap_or(false),
        "the configured cap shows up in the message"
    );
}

/// An adapter that keeps calling tools for as long as any are offered, and
/// only writes a text answer once the request carries no tools — a stand-in
/// for the weak model that, in the real `review the whole project` run,
/// explored until `BUDGET_EXCEEDED` and never produced a report. It lets us
/// prove the reserved-final-step synthesis: the loop must withhold tools on
/// the last step, so the model's only move is to answer, and the turn closes
/// on that answer instead of the budget error.
struct ObedientUntilToolless;
#[async_trait]
impl LlmAdapter for ObedientUntilToolless {
    fn name(&self) -> &'static str {
        "obedient"
    }
    async fn chat_stream(
        &self,
        req: ChatRequest,
    ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
        let turn = if req.tools.is_empty() {
            assert!(
                req.messages.last().is_some_and(|m| m
                    .content
                    .as_text()
                    .unwrap_or_default()
                    .contains("step budget reached")),
                "the tool-less final request must carry the synthesis directive"
            );
            vec![
                ChatChunk::TextDelta("SYNTHESIZED REPORT".into()),
                ChatChunk::Done,
            ]
        } else {
            let id = ToolCallId::new();
            vec![
                ChatChunk::ToolCallStart {
                    tool_call_id: id,
                    name: "fs.read".into(),
                },
                ChatChunk::ToolCallArgsDelta {
                    tool_call_id: id,
                    delta: "{\"path\":\"x.txt\"}".into(),
                },
                ChatChunk::ToolCallEnd { tool_call_id: id },
                ChatChunk::Done,
            ]
        };
        Ok(Box::pin(futures::stream::iter(turn.into_iter().map(Ok))))
    }
}

#[tokio::test]
async fn the_reserved_final_step_forces_a_report_instead_of_the_budget_error() {
    let session = session().await;
    let llm = Arc::new(ObedientUntilToolless);
    let cfg = LlmConfig {
        max_steps_per_turn: 3,
        ..LlmConfig::default()
    };
    let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &cfg);
    let out = loop_engine
        .run_turn(&session, "review the whole project")
        .await
        .unwrap();
    // Steps 1-2 offered tools (the model explored); step 3 was reserved as a
    // tool-less synthesis, so the model answered and the turn completed on a
    // report — the outcome the bare loop failed to reach at 1006.
    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.final_text, "SYNTHESIZED REPORT");
    assert!(
        !out.events.iter().any(|e| matches!(
            &e.payload,
            EventPayload::TurnEnd(p)
                if p.error.as_ref().map(|x| x.code)
                    == Some(crate::error::codes::BUDGET_EXCEEDED)
        )),
        "the budget error must not fire once the final step forces synthesis"
    );
}

#[tokio::test]
async fn disabling_the_reserve_restores_the_budget_error() {
    let session = session().await;
    let llm = Arc::new(ObedientUntilToolless);
    let cfg = LlmConfig {
        max_steps_per_turn: 3,
        final_step_synthesis: false,
        ..LlmConfig::default()
    };
    let loop_engine = AgentLoop::new(llm, Arc::new(FixedTools), &cfg);
    let out = loop_engine
        .run_turn(&session, "review the whole project")
        .await
        .unwrap();
    // With the reserve off, all three budgeted steps offer tools, the model
    // keeps calling one, and the turn overruns to the historical 1006 with no
    // invented report — the exact behaviour the reserve was added to replace.
    assert_eq!(out.status, TurnStatus::Error);
    assert!(out.final_text.is_empty());
    assert!(
        out.events.iter().any(|e| matches!(
            &e.payload,
            EventPayload::TurnEnd(p)
                if p.error.as_ref().map(|x| x.code)
                    == Some(crate::error::codes::BUDGET_EXCEEDED)
        )),
        "disabling the reserve must let BUDGET_EXCEEDED fire again"
    );
}

/// A model that obeys the loop's structural brakes so the planner's wiring can
/// be proven without a real provider: a tool-less request carrying the planning
/// directive answers with a plan, one carrying the synthesis directive answers
/// with a report, and any request that offers tools acts on the plan (here by
/// answering once). Each request's shape is recorded so a test can assert the
/// plan was forced first and then carried into the acting step through the log.
struct ObeyingPlanner {
    requests: Mutex<Vec<PlannerRequest>>,
}
struct PlannerRequest {
    tools_offered: bool,
    texts: Vec<String>,
}
#[async_trait]
impl LlmAdapter for ObeyingPlanner {
    fn name(&self) -> &'static str {
        "obeying-planner"
    }
    async fn chat_stream(
        &self,
        req: ChatRequest,
    ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
        let tools_offered = !req.tools.is_empty();
        let texts: Vec<String> = req
            .messages
            .iter()
            .map(|m| m.content.as_text().unwrap_or_default().to_string())
            .collect();
        let last = texts.last().cloned().unwrap_or_default();
        self.requests.lock().unwrap().push(PlannerRequest {
            tools_offered,
            texts,
        });
        let chunks = if last.contains("[planning step]") {
            assert!(!tools_offered, "the planning step must withhold every tool");
            vec![
                ChatChunk::TextDelta("PLAN: read main.rs then report".into()),
                ChatChunk::Done,
            ]
        } else if last.contains("step budget reached") {
            vec![ChatChunk::TextDelta("REPORT".into()), ChatChunk::Done]
        } else {
            vec![
                ChatChunk::TextDelta("ACTED: per the plan I read main.rs".into()),
                ChatChunk::Done,
            ]
        };
        Ok(Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))))
    }
}

#[tokio::test]
async fn the_first_step_is_asked_for_a_plan_when_planner_enabled() {
    let session = session().await;
    let llm = Arc::new(ObeyingPlanner {
        requests: Mutex::new(vec![]),
    });
    let cfg = LlmConfig {
        max_steps_per_turn: 4,
        planner_enabled: true,
        ..LlmConfig::default()
    };
    let loop_engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &cfg);
    let out = loop_engine
        .run_turn(&session, "review the project")
        .await
        .unwrap();
    let reqs = llm.requests.lock().unwrap();
    // Step one was the forced planning step: no tools, carrying the directive.
    assert!(
        !reqs[0].tools_offered,
        "the first step must withhold tools to force a plan"
    );
    assert!(
        reqs[0].texts.last().unwrap().contains("[planning step]"),
        "the first request must carry the planning directive"
    );
    // The plan did not end the turn: an acting step followed, tools were offered
    // again, and it could see the plan the previous step wrote (carried through
    // the event log, not hidden state).
    assert_eq!(
        reqs.len(),
        2,
        "planning must be followed by an acting step, not a turn end"
    );
    assert!(
        reqs[1].tools_offered,
        "the acting step may use tools again after planning"
    );
    assert!(
        reqs[1]
            .texts
            .iter()
            .any(|t| t.contains("PLAN: read main.rs")),
        "the plan written on step one must reach the acting step"
    );
    drop(reqs);
    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.final_text, "ACTED: per the plan I read main.rs");
}

#[tokio::test]
async fn disabling_the_planner_leaves_step_one_unchanged() {
    let session = session().await;
    let llm = Arc::new(ObeyingPlanner {
        requests: Mutex::new(vec![]),
    });
    // planner_enabled defaults to false.
    let cfg = LlmConfig {
        max_steps_per_turn: 4,
        ..LlmConfig::default()
    };
    let loop_engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &cfg);
    let out = loop_engine
        .run_turn(&session, "review the project")
        .await
        .unwrap();
    let reqs = llm.requests.lock().unwrap();
    // No forced planning: the very first step already offers tools and carries no
    // planning directive — the pre-planner behaviour, unchanged.
    assert_eq!(reqs.len(), 1, "the turn should not gain a planning step");
    assert!(
        reqs[0].tools_offered,
        "step one must still offer tools when the planner is off"
    );
    assert!(
        reqs[0].texts.iter().all(|t| !t.contains("[planning step]")),
        "no planning directive may appear when the planner is off"
    );
    assert!(
        reqs.iter()
            .all(|r| r.texts.iter().all(|t| !t.contains("[execute the plan]"))),
        "the plan-repush directive must never appear when the planner is off"
    );
    drop(reqs);
    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.final_text, "ACTED: per the plan I read main.rs");
    assert_eq!(out.steps, 1);
}

/// A model that obeys the planning step but then answers every acting step with
/// an empty message. This is the exact shape DeepSeek produced for a synthesis
/// sub-agent in the planner A/B: it wrote the plan, then considered itself done
/// and returned nothing on the follow-up. It proves the loop's output contract
/// stays *faithful* even with the plan→blank repush in place: the loop spends
/// exactly one extra genuine request carrying the execute-the-plan directive, and
/// when the model still blanks the turn closes empty — the plan is never laundered
/// into `final_text` (which would masquerade a plan as a deliverable and corrupt
/// any downstream quality metric). Records each request's last message so a test
/// can assert the directive fired exactly once.
struct BlanksAfterPlanning {
    requests: Mutex<Vec<String>>,
}
#[async_trait]
impl LlmAdapter for BlanksAfterPlanning {
    fn name(&self) -> &'static str {
        "blanks-after-planning"
    }
    async fn chat_stream(
        &self,
        req: ChatRequest,
    ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
        let last = req
            .messages
            .last()
            .map(|m| m.content.as_text().unwrap_or_default().to_string())
            .unwrap_or_default();
        self.requests.lock().unwrap().push(last.clone());
        let chunks = if last.contains("[planning step]") {
            vec![
                ChatChunk::TextDelta("PLAN: synthesize the upstream reports".into()),
                ChatChunk::Done,
            ]
        } else {
            // Acting step and the repush alike: no text, no tool call.
            vec![ChatChunk::Done]
        };
        Ok(Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))))
    }
}

#[tokio::test]
async fn a_blank_acting_step_after_a_plan_does_not_fabricate_output() {
    let session = session().await;
    let llm = Arc::new(BlanksAfterPlanning {
        requests: Mutex::new(vec![]),
    });
    let cfg = LlmConfig {
        max_steps_per_turn: 4,
        planner_enabled: true,
        ..LlmConfig::default()
    };
    let loop_engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &cfg);
    let out = loop_engine.run_turn(&session, "compose").await.unwrap();
    let reqs = llm.requests.lock().unwrap();
    // The repush fired exactly once — one request carried the execute-the-plan
    // directive, and it did not spiral into repeated nudges.
    let repushes = reqs
        .iter()
        .filter(|t| t.contains("[execute the plan]"))
        .count();
    assert_eq!(
        repushes, 1,
        "a plan followed by a blank acting step must trigger exactly one repush"
    );
    drop(reqs);
    // The turn still completes honestly with an empty deliverable: the plan stays
    // on the log (reachable via the session) but is NOT laundered into final_text.
    assert_eq!(out.status, TurnStatus::Completed);
    assert!(
        out.final_text.is_empty(),
        "a still-blank repush must not fabricate a final answer, got: {:?}",
        out.final_text
    );
    // The plan itself is preserved in the event log so the run stays auditable.
    assert!(out.events.iter().any(|e| matches!(
        &e.payload,
        EventPayload::AssistantMessage(p)
            if p.content.as_text().map(|t| t.contains("PLAN:")).unwrap_or(false)
    )));
}

/// A model that blanks the first acting step after planning but produces a real
/// deliverable once nudged with the execute-the-plan directive. This is the happy
/// path the repush exists to rescue: the second *genuine* attempt becomes the
/// turn output, proving the mechanism recovers real work rather than inventing it.
struct BlanksThenAnswers {
    requests: Mutex<Vec<String>>,
}
#[async_trait]
impl LlmAdapter for BlanksThenAnswers {
    fn name(&self) -> &'static str {
        "blanks-then-answers"
    }
    async fn chat_stream(
        &self,
        req: ChatRequest,
    ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
        let last = req
            .messages
            .last()
            .map(|m| m.content.as_text().unwrap_or_default().to_string())
            .unwrap_or_default();
        self.requests.lock().unwrap().push(last.clone());
        let chunks = if last.contains("[planning step]") {
            vec![
                ChatChunk::TextDelta("PLAN: synthesize the upstream reports".into()),
                ChatChunk::Done,
            ]
        } else if last.contains("[execute the plan]") {
            vec![
                ChatChunk::TextDelta("REPORT: the real synthesized deliverable".into()),
                ChatChunk::Done,
            ]
        } else {
            // First acting step: blank, exactly the DeepSeek failure shape.
            vec![ChatChunk::Done]
        };
        Ok(Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))))
    }
}

#[tokio::test]
async fn the_second_genuine_attempt_after_a_blank_plan_step_is_used() {
    let session = session().await;
    let llm = Arc::new(BlanksThenAnswers {
        requests: Mutex::new(vec![]),
    });
    let cfg = LlmConfig {
        max_steps_per_turn: 4,
        planner_enabled: true,
        ..LlmConfig::default()
    };
    let loop_engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &cfg);
    let out = loop_engine.run_turn(&session, "compose").await.unwrap();
    let reqs = llm.requests.lock().unwrap();
    let repushes = reqs
        .iter()
        .filter(|t| t.contains("[execute the plan]"))
        .count();
    assert_eq!(repushes, 1, "the blank acting step must earn one repush");
    drop(reqs);
    // The rescued answer — not the plan, not an empty string — becomes the output.
    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(
        out.final_text, "REPORT: the real synthesized deliverable",
        "the second genuine attempt must be adopted as final_text"
    );
}

/// The nth event of one kind, by wire name (§17.2).
fn event_at<'a>(ev: &'a [SessionEvent], kind: &str, n: usize) -> &'a SessionEvent {
    ev.iter()
        .filter(|e| e.payload.kind() == kind)
        .nth(n)
        .unwrap_or_else(|| panic!("no {kind} #{n} in {:?}", kinds(ev)))
}

/// §17.1: the loop is the only producer of DAG parents, so a real tool turn has
/// to land every row of the rule table — including the second step hanging off
/// the first `step/end@1` and a `tool/result@1` answering its own call.
#[tokio::test]
async fn dag_parents_follow_the_rule_table() {
    let session = session().await;
    let tcid = ToolCallId::new();
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![
            vec![
                ChatChunk::ToolCallStart {
                    tool_call_id: tcid,
                    name: "fs.read".into(),
                },
                ChatChunk::ToolCallArgsDelta {
                    tool_call_id: tcid,
                    delta: "{\"path\":\"x.txt\"}".into(),
                },
                ChatChunk::ToolCallEnd { tool_call_id: tcid },
                ChatChunk::Done,
            ],
            vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
        ]),
    });
    let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
    let out = engine.run_turn(&session, "read x.txt").await.unwrap();
    let ev = out.events.as_slice();

    // Parenting needs an identity on every row, and it must not have cost the
    // dense seq space anything (§17.1).
    assert!(
        ev.iter().all(|e| e.event_id.is_some()),
        "a backend-appended event always carries an id"
    );
    assert_eq!(
        ev.iter().map(|e| e.seq).collect::<Vec<u64>>(),
        (1..=ev.len() as u64).collect::<Vec<u64>>()
    );
    let id = |kind: &str, n: usize| event_at(ev, kind, n).event_id.expect("id checked above");
    let parent = |kind: &str, n: usize| event_at(ev, kind, n).parent_event_id;

    assert_eq!(parent("user/message@1", 0), None, "the turn root");
    assert_eq!(parent("turn/start@1", 0), Some(id("user/message@1", 0)));
    assert_eq!(
        parent("step/start@1", 0),
        Some(id("turn/start@1", 0)),
        "the first step hangs off turn/start"
    );
    assert_eq!(
        parent("step/start@1", 1),
        Some(id("step/end@1", 0)),
        "a later step hangs off the previous step/end"
    );
    assert_eq!(parent("request/context@1", 0), Some(id("step/start@1", 0)));
    assert_eq!(parent("request/header@1", 0), Some(id("step/start@1", 0)));
    assert_eq!(
        parent("assistant/message@1", 0),
        Some(id("step/start@1", 0))
    );
    assert_eq!(parent("tool/call@1", 0), Some(id("assistant/message@1", 0)));
    assert_eq!(parent("tool/result@1", 0), Some(id("tool/call@1", 0)));
    assert_eq!(parent("step/end@1", 0), Some(id("step/start@1", 0)));
    assert_eq!(parent("step/end@1", 1), Some(id("step/start@1", 1)));
    assert_eq!(parent("turn/end@1", 0), Some(id("turn/start@1", 0)));

    // Every parent is an event of the same session written earlier, so the log
    // is a history rather than a forecast (§17.1) and nothing dangles.
    for e in ev {
        let Some(p) = e.parent_event_id else { continue };
        let pe = ev
            .iter()
            .find(|c| c.event_id == Some(p))
            .unwrap_or_else(|| panic!("parent {p} of seq {} is not in the turn", e.seq));
        assert_eq!(pe.session_id, e.session_id);
        assert!(pe.seq < e.seq, "parent of seq {} sits at {}", e.seq, pe.seq);
    }
    // The recorder reported exactly what the log holds.
    assert_eq!(session.read_all().await.unwrap().len(), ev.len());
}

/// §17.1: retries are parallel sub-events sharing one parent, so every
/// `assistant/attempt@1` of a step is a sibling under that step's
/// `request/header@1` — chaining them would rewrite a retry into serial history.
#[tokio::test]
async fn retried_attempts_are_siblings_under_the_request_header() {
    let s = session().await;
    let errs = (0..3)
        .map(|_| LlmError::Provider("HTTP 503: unavailable".into()))
        .collect();
    let llm = Arc::new(FailingLlm::many(errs, "never"));
    let engine =
        AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default()).with_retry(fast_retry());
    let out = engine.run_turn(&s, "ping").await.unwrap();
    let ev = out.events.as_slice();

    let header = event_at(ev, "request/header@1", 0)
        .event_id
        .expect("appended through a backend");
    let tried: Vec<_> = ev
        .iter()
        .filter(|e| e.payload.kind() == "assistant/attempt@1")
        .collect();
    assert_eq!(tried.len(), 3);
    assert!(
        tried.iter().all(|e| e.parent_event_id == Some(header)),
        "every attempt shares the one request header parent"
    );
    assert_eq!(
        event_at(ev, "step/end@1", 0).parent_event_id,
        event_at(ev, "step/start@1", 0).event_id,
        "the step still closes under its own start"
    );
}

/// The rows a scripted turn cannot reach on its own — a fold and a checkpoint
/// hit — asserted against the same table, plus the fallback that keeps an
/// unmodelled kind connected instead of orphaned.
#[test]
fn the_anchor_table_covers_every_row() {
    let (user, start, step, header, msg, end, last) = (
        EventId::new(),
        EventId::new(),
        EventId::new(),
        EventId::new(),
        EventId::new(),
        EventId::new(),
        EventId::new(),
    );
    let anchors = TurnAnchors {
        user_msg: Some(user),
        turn_start: Some(start),
        step_start: Some(step),
        request_header: Some(header),
        assistant_msg: Some(msg),
        step_end: Some(end),
        tool_calls: HashMap::new(),
        last: Some(last),
    };
    let compaction = EventPayload::CompactionApply(CompactionApplyPayload {
        compaction_id: CompactionId::new("cmp_0_1"),
        strategy: crate::event::payload::CompactionStrategy::Basic,
        range: (1, 2),
        summary_ref: ContentRef::new("cmp"),
        saved_tokens: 10,
    });
    assert_eq!(anchors.parent_for(&compaction), Some(start));
    let hit = EventPayload::CheckpointHit(CheckpointHitPayload {
        checkpoint_id: crate::ids::CheckpointId::new(),
        at_event_id: last,
        transition: CheckpointTransition::Hit,
        actor: crate::ids::ActorId::new(),
        next: Some(CheckpointNext::Hold),
    });
    // A hit is filed by `park_if_armed` with an explicit parent (the anchor),
    // so the table only has to keep it connected if that is ever relaxed.
    assert_eq!(anchors.parent_for(&hit), Some(last));
    let task = EventPayload::TaskState(crate::event::payload::TaskStatePayload {
        task_id: crate::ids::TaskId::new(),
        from: crate::event::payload::TaskStatus::Pending,
        to: crate::event::payload::TaskStatus::Running,
        reason: None,
        actor: crate::ids::ActorId::new(),
    });
    assert_eq!(anchors.parent_for(&task), Some(last));
    // The roots of a fresh turn stay roots even once anchors exist.
    let user_row = EventPayload::UserMessage(UserMessagePayload {
        message_id: MessageId::new(),
        content: Content::text("x"),
        attachments: Vec::new(),
    });
    assert_eq!(anchors.parent_for(&user_row), None);
}

/// Stateless adapter that echoes back the newest user message. Lets a test
/// tell which session produced which reply.
struct EchoLlm;
#[async_trait]
impl LlmAdapter for EchoLlm {
    fn name(&self) -> &'static str {
        "echo"
    }
    async fn chat_stream(
        &self,
        req: ChatRequest,
    ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
        let text = req
            .messages
            .iter()
            .rev()
            .find(|m| m.role == crate::chat::Role::User)
            .and_then(|m| m.content.as_text())
            .unwrap_or_default()
            .to_string();
        Ok(Box::pin(futures::stream::iter(vec![
            Ok(ChatChunk::TextDelta(text)),
            Ok(ChatChunk::Done),
        ])))
    }
}

/// Regression guard for the M1 defect where emitted events lived on
/// `AgentLoop` itself: two turns driven by the same loop must not observe
/// each other's events.
#[tokio::test]
async fn concurrent_turns_on_one_loop_keep_their_events_separate() {
    let sid_a = SessionId::new();
    let sid_b = SessionId::new();
    let store = Arc::new(crate::persist::InMemoryPersistence::new());
    let log_a = Session::open(store.clone(), sid_a, crate::ids::ScopeId::default_local())
        .await
        .unwrap();
    let log_b = Session::open(store.clone(), sid_b, crate::ids::ScopeId::default_local())
        .await
        .unwrap();

    let engine = AgentLoop::new(
        Arc::new(EchoLlm),
        Arc::new(FixedTools),
        &LlmConfig::default(),
    );
    let (ra, rb) = tokio::join!(
        engine.run_turn(&log_a, "alpha"),
        engine.run_turn(&log_b, "beta")
    );
    let a = ra.unwrap();
    let b = rb.unwrap();

    assert_eq!(a.final_text, "alpha");
    assert_eq!(b.final_text, "beta");
    assert!(a.events.iter().all(|e| e.session_id == sid_a));
    assert!(b.events.iter().all(|e| e.session_id == sid_b));
    assert_eq!(a.events.len(), 8);
    assert_eq!(b.events.len(), 8);
    // Each session log holds only its own turn.
    assert_eq!(log_a.read_all().await.unwrap().len(), 8);
    assert_eq!(log_b.read_all().await.unwrap().len(), 8);
    // Both starts the seq space at 1 — no cross-session counter leak.
    assert_eq!(a.events.first().unwrap().seq, 1);
    assert_eq!(b.events.first().unwrap().seq, 1);
    // One shared backend still accounts 16 events across two sessions.
    assert_eq!(store.event_count(), 16);
}

/// The history the loop sends must be what a replay of the log yields,
/// so a restart reproduces the same context (§5.1).
#[tokio::test]
async fn derived_history_matches_the_persisted_log() {
    let session = session().await;
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![vec![
            ChatChunk::TextDelta("ok".into()),
            ChatChunk::Done,
        ]]),
    });
    let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
    engine.run_turn(&session, "ping").await.unwrap();
    let replay = session.rebuild_projection().await.unwrap();
    let cached = session.derive_history().await.unwrap();
    assert_eq!(replay, cached);
    // user input + the assistant reply are both in the log.
    assert_eq!(replay.len(), 2);
    assert_eq!(replay[0].content.as_text(), Some("ping"));
    assert_eq!(replay[1].content.as_text(), Some("ok"));
}

fn script(text: &[&str]) -> Arc<ScriptedLlm> {
    Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![text
            .iter()
            .map(|t| ChatChunk::TextDelta((*t).to_string()))
            .chain(std::iter::once(ChatChunk::Done))
            .collect()]),
    })
}

/// Streaming is additive: the text deltas rebuild the final answer and every
/// `TurnUpdate::Event` mirrors, in order, the event that hit the log.
#[tokio::test]
async fn start_turn_streams_deltas_and_event_copies() {
    let session = Arc::new(session().await);
    let engine = AgentLoop::new(
        script(&["hel", "lo ", "world"]),
        Arc::new(FixedTools),
        &LlmConfig::default(),
    );
    let mut handle = engine.start_turn(&session, "ping");

    let mut text = String::new();
    let mut streamed: Vec<SessionEvent> = Vec::new();
    while let Some(update) = handle.updates.recv().await {
        match update {
            TurnUpdate::TextDelta { delta, .. } => text.push_str(&delta),
            TurnUpdate::Event(ev) => streamed.push(ev),
            TurnUpdate::ToolCallDelta { .. } => {}
        }
    }
    let out = handle.join().await.unwrap();

    assert_eq!(text, "hello world");
    assert_eq!(text, out.final_text);
    assert_eq!(streamed.len(), out.events.len());
    for (live, logged) in streamed.iter().zip(out.events.iter()) {
        assert_eq!(live.seq, logged.seq);
        assert_eq!(live.payload, logged.payload);
    }
}

/// Tool argument fragments surface as `ToolCallDelta` while the persisted
/// `tool/call@1` still carries the whole arguments object (§17.2).
#[tokio::test]
async fn tool_call_arguments_stream_as_deltas() {
    let session = Arc::new(session().await);
    let tcid = ToolCallId::new();
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![
            vec![
                ChatChunk::ToolCallStart {
                    tool_call_id: tcid,
                    name: "fs.read".into(),
                },
                ChatChunk::ToolCallArgsDelta {
                    tool_call_id: tcid,
                    delta: "{\"path\":".into(),
                },
                ChatChunk::ToolCallArgsDelta {
                    tool_call_id: tcid,
                    delta: "\"x.txt\"}".into(),
                },
                ChatChunk::ToolCallEnd { tool_call_id: tcid },
                ChatChunk::Done,
            ],
            vec![ChatChunk::TextDelta("done".into()), ChatChunk::Done],
        ]),
    });
    let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
    let mut handle = engine.start_turn(&session, "read x.txt");

    let mut arg_feed = String::new();
    let mut ids = Vec::new();
    while let Some(update) = handle.updates.recv().await {
        if let TurnUpdate::ToolCallDelta {
            tool_call_id,
            delta,
        } = update
        {
            ids.push(tool_call_id);
            arg_feed.push_str(&delta);
        }
    }
    let out = handle.join().await.unwrap();

    assert_eq!(arg_feed, "{\"path\":\"x.txt\"}");
    assert!(ids.iter().all(|id| *id == tcid));
    assert_eq!(out.status, TurnStatus::Completed);
    let called = out
        .events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::ToolCall(p) => Some(p),
            _ => None,
        })
        .next()
        .unwrap();
    assert_eq!(
        called.arguments.get("path").and_then(|v| v.as_str()),
        Some("x.txt")
    );
}

/// The same script must land the same durable sequence whether or not
/// somebody was watching it live — the stream never invents events.
#[tokio::test]
async fn streamed_and_plain_turns_persist_the_same_log() {
    let chunks = vec![
        ChatChunk::TextDelta("a".into()),
        ChatChunk::TextDelta("b".into()),
        ChatChunk::Done,
    ];
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![chunks.clone(), chunks]),
    });
    let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default());
    let plain = Arc::new(session().await);
    let live = Arc::new(session().await);

    let out_plain = engine.run_turn(&plain, "ping").await.unwrap();
    let mut handle = engine.start_turn(&live, "ping");
    while handle.updates.recv().await.is_some() {}
    let out_live = handle.join().await.unwrap();

    // Ids are freshly generated per turn, so compare the event kinds and
    // seq space — that is what a replay depends on.
    let shape = |evs: &[SessionEvent]| -> Vec<(u64, String)> {
        evs.iter()
            .map(|e| {
                let kind = serde_json::to_value(&e.payload)
                    .unwrap()
                    .get("kind")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
                (e.seq, kind)
            })
            .collect()
    };
    assert_eq!(shape(&out_plain.events), shape(&out_live.events));
    assert_eq!(out_plain.final_text, out_live.final_text);
    assert_eq!(
        plain.read_all().await.unwrap().len(),
        live.read_all().await.unwrap().len()
    );
}

/// The log, not the feed, is the source of truth: a viewer that hangs up
/// mid-turn must not stall or truncate the turn itself.
#[tokio::test]
async fn a_closed_update_channel_does_not_stall_the_turn() {
    let session = Arc::new(session().await);
    let engine = AgentLoop::new(script(&["ok"]), Arc::new(FixedTools), &LlmConfig::default());
    let mut handle = engine.start_turn(&session, "ping");
    handle.updates.close();

    let out = handle.join().await.unwrap();
    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.final_text, "ok");
    assert_eq!(session.read_all().await.unwrap().len(), out.events.len());
}

// --- PR-7: failure, retry, cancellation --------------------------------

/// Fails the first `errors.len()` requests with those errors, then answers.
/// `mid_stream` delivers the error after some text instead of up front.
struct FailingLlm {
    errors: Mutex<VecDeque<LlmError>>,
    reply: String,
    mid_stream: bool,
    requests: AtomicUsize,
}

impl FailingLlm {
    fn up_front(err: LlmError, reply: &str) -> Self {
        Self {
            errors: Mutex::new(VecDeque::from([err])),
            reply: reply.into(),
            mid_stream: false,
            requests: AtomicUsize::new(0),
        }
    }

    fn many(errs: Vec<LlmError>, reply: &str) -> Self {
        Self {
            errors: Mutex::new(VecDeque::from(errs)),
            reply: reply.into(),
            mid_stream: false,
            requests: AtomicUsize::new(0),
        }
    }

    fn in_stream(err: LlmError, reply: &str) -> Self {
        Self {
            errors: Mutex::new(VecDeque::from([err])),
            reply: reply.into(),
            mid_stream: true,
            requests: AtomicUsize::new(0),
        }
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl LlmAdapter for FailingLlm {
    fn name(&self) -> &'static str {
        "failing"
    }
    async fn chat_stream(
        &self,
        _req: ChatRequest,
    ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let err = self.errors.lock().unwrap().pop_front();
        let chunks: Vec<Result<ChatChunk, LlmError>> = match err {
            Some(e) if self.mid_stream => {
                vec![Ok(ChatChunk::TextDelta("partial ".into())), Err(e)]
            }
            Some(e) => return Err(e),
            None => vec![
                Ok(ChatChunk::TextDelta(self.reply.clone())),
                Ok(ChatChunk::Done),
            ],
        };
        Ok(Box::pin(futures::stream::iter(chunks)))
    }
}

/// Streams a first delta immediately, then stalls — the window a test
/// cancels inside.
struct SlowLlm;
#[async_trait]
impl LlmAdapter for SlowLlm {
    fn name(&self) -> &'static str {
        "slow"
    }
    async fn chat_stream(
        &self,
        _req: ChatRequest,
    ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
        Ok(Box::pin(futures::stream::unfold(0u32, |i| async move {
            match i {
                0 => Some((Ok(ChatChunk::TextDelta("he".into())), 1)),
                1 => {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    Some((Ok(ChatChunk::TextDelta("llo".into())), 2))
                }
                2 => Some((Ok(ChatChunk::Done), 3)),
                _ => None,
            }
        })))
    }
}

/// Tools that never return in time, so a cancel has to interrupt dispatch.
struct SleepingTools;
#[async_trait]
impl ToolInvoker for SleepingTools {
    fn tool_specs(&self) -> Vec<ToolSpec> {
        vec![ToolSpec {
            name: "fs.read".into(),
            description: "read".into(),
            parameters: JsonValue::Object(JsonMap::new()),
        }]
    }
    fn has_tool(&self, name: &str) -> bool {
        name == "fs.read"
    }
    async fn invoke(&self, _name: &str, _args: JsonValue) -> InvokeOutcome {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        InvokeOutcome {
            status: InvokeStatus::Ok,
            content: "too late".into(),
            truncated: false,
            duration_ms: 500,
            error: None,
            changes: Vec::new(),
        }
    }
}

fn fast_retry() -> RetryConfig {
    RetryConfig {
        max_retries: 2,
        backoff_ms: 1,
        backoff_factor: 1.0,
    }
}

fn attempts(out: &TurnOutcome) -> Vec<crate::event::payload::AssistantAttemptPayload> {
    out.events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::AssistantAttempt(p) => Some(p.clone()),
            _ => None,
        })
        .collect()
}

fn last_two(out: &TurnOutcome) -> (Option<StepStatus>, Option<TurnStatus>) {
    let step = out.events.iter().rev().find_map(|e| match &e.payload {
        EventPayload::StepEnd(p) => Some(p.status),
        _ => None,
    });
    let turn = out.events.iter().rev().find_map(|e| match &e.payload {
        EventPayload::TurnEnd(p) => Some(p.status),
        _ => None,
    });
    (step, turn)
}

fn engine_for(llm: Arc<ScriptedLlm>) -> AgentLoop {
    AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default())
}

#[tokio::test]
async fn retryable_failure_retries_and_then_succeeds() {
    let s = session().await;
    let llm = Arc::new(FailingLlm::up_front(
        LlmError::Http("connection reset".into()),
        "recovered",
    ));
    let engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &LlmConfig::default())
        .with_retry(fast_retry());
    let out = engine.run_turn(&s, "ping").await.unwrap();

    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.final_text, "recovered");
    assert_eq!(llm.requests(), 2);
    let attempts = attempts(&out);
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].status, AttemptStatus::Retry);
    assert_eq!(attempts[0].attempt_no, 1);
    assert!(attempts[0].error.as_ref().unwrap().retryable);
}

#[tokio::test]
async fn retry_budget_is_bounded_and_the_turn_reports_error() {
    let s = session().await;
    let errs = (0..5)
        .map(|_| LlmError::Provider("HTTP 503: unavailable".into()))
        .collect();
    let llm = Arc::new(FailingLlm::many(errs, "never"));
    let engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &LlmConfig::default())
        .with_retry(fast_retry());
    let out = engine.run_turn(&s, "ping").await.unwrap();

    // 1 try + 2 retries.
    assert_eq!(llm.requests(), 3);
    let attempts = attempts(&out);
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0].status, AttemptStatus::Retry);
    assert_eq!(attempts[1].attempt_no, 2);
    assert_eq!(attempts[2].status, AttemptStatus::Error);
    assert_eq!(out.status, TurnStatus::Error);
    assert_eq!(
        out.error.as_ref().unwrap().code,
        crate::error::codes::LLM_PROVIDER
    );
    // A failed step ends with step/end(error) and a committed turn/end, so
    // §15.2 recovery never has to close a dangling turn.
    assert_eq!(
        last_two(&out),
        (Some(StepStatus::Error), Some(TurnStatus::Error))
    );
    // Nothing was invented into the history.
    assert_eq!(s.derive_history().await.unwrap().len(), 1);
}

#[tokio::test]
async fn non_retryable_failure_is_not_retried() {
    let s = session().await;
    let llm = Arc::new(FailingLlm::up_front(
        LlmError::MissingApiKey("OPENAI_API_KEY".into()),
        "never",
    ));
    let engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &LlmConfig::default())
        .with_retry(fast_retry());
    let out = engine.run_turn(&s, "ping").await.unwrap();

    assert_eq!(llm.requests(), 1);
    let attempts = attempts(&out);
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].status, AttemptStatus::Error);
    assert!(!attempts[0].error.as_ref().unwrap().retryable);
    assert_eq!(out.status, TurnStatus::Error);
}

#[tokio::test]
async fn a_stream_that_fails_after_text_retries_the_step() {
    let s = session().await;
    let llm = Arc::new(FailingLlm::in_stream(
        LlmError::Http("connection reset".into()),
        "whole answer",
    ));
    let engine = AgentLoop::new(llm.clone(), Arc::new(FixedTools), &LlmConfig::default())
        .with_retry(fast_retry());
    let out = engine.run_turn(&s, "ping").await.unwrap();

    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.final_text, "whole answer");
    let attempts = attempts(&out);
    assert_eq!(attempts.len(), 1);
    // The half-received text is on the attempt, not in the history (§22).
    assert_eq!(
        attempts[0].partial.as_ref().and_then(|c| c.as_text()),
        Some("partial ")
    );
    let history = s.derive_history().await.unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[1].content.as_text(), Some("whole answer"));
}

#[tokio::test]
async fn cancelling_a_streaming_turn_closes_it_as_interrupted() {
    let s = Arc::new(session().await);
    let engine = AgentLoop::new(
        Arc::new(SlowLlm),
        Arc::new(FixedTools),
        &LlmConfig::default(),
    );
    let mut handle = engine.start_turn(&s, "ping");

    // Wait until real output arrived, then stop the turn.
    while let Some(update) = handle.updates.recv().await {
        if matches!(update, TurnUpdate::TextDelta { .. }) {
            break;
        }
    }
    handle.cancel();
    while handle.updates.recv().await.is_some() {}
    let out = handle.join().await.unwrap();

    assert_eq!(out.status, TurnStatus::Interrupted);
    assert_eq!(
        out.error.as_ref().unwrap().code,
        crate::error::codes::TURN_CANCELLED
    );
    let kinds: Vec<&str> = out
        .events
        .iter()
        .map(|e| match &e.payload {
            EventPayload::AssistantAttempt(_) => "assistant/attempt@1",
            EventPayload::AssistantMessage(_) => "assistant/message@1",
            EventPayload::StepEnd(_) => "step/end@1",
            EventPayload::TurnEnd(_) => "turn/end@1",
            _ => "other",
        })
        .collect();
    let n = kinds.len();
    assert_eq!(
        &kinds[n - 3..],
        ["assistant/attempt@1", "step/end@1", "turn/end@1"]
    );
    assert!(!kinds.contains(&"assistant/message@1"));
    assert_eq!(
        last_two(&out),
        (Some(StepStatus::Cancelled), Some(TurnStatus::Interrupted))
    );
    let attempts = attempts(&out);
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].status, AttemptStatus::Cancelled);
    assert_eq!(
        attempts[0].partial.as_ref().and_then(|c| c.as_text()),
        Some("he")
    );
    // The derived history holds the user input and nothing made up.
    let history = s.derive_history().await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].content.as_text(), Some("ping"));
    // The slot was released, so the session is usable again.
    assert!(s.try_begin_turn().is_some());
}

#[tokio::test]
async fn cancelling_during_tool_execution_answers_every_call() {
    let s = Arc::new(session().await);
    let tcid = ToolCallId::new();
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![vec![
            ChatChunk::ToolCallStart {
                tool_call_id: tcid,
                name: "fs.read".into(),
            },
            ChatChunk::ToolCallEnd { tool_call_id: tcid },
            ChatChunk::Done,
        ]]),
    });
    let engine = AgentLoop::new(llm, Arc::new(SleepingTools), &LlmConfig::default());
    let mut handle = engine.start_turn(&s, "read x");
    // Cancel once the call is on the log but before the tool returns, so
    // the interrupt lands in the dispatch phase.
    while let Some(update) = handle.updates.recv().await {
        if matches!(update, TurnUpdate::Event(ev)
                if matches!(ev.payload, EventPayload::ToolCall(_)))
        {
            break;
        }
    }
    handle.cancel();
    while handle.updates.recv().await.is_some() {}
    let out = handle.join().await.unwrap();

    assert_eq!(out.status, TurnStatus::Interrupted);
    let called: Vec<ToolCallId> = out
        .events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::ToolCall(p) => Some(p.tool_call_id),
            _ => None,
        })
        .collect();
    let results: Vec<(ToolCallId, ToolResultStatus)> = out
        .events
        .iter()
        .filter_map(|e| match &e.payload {
            EventPayload::ToolResult(p) => Some((p.tool_call_id, p.status)),
            _ => None,
        })
        .collect();
    // No `tool/call@1` is left dangling (§15).
    assert_eq!(called, vec![tcid]);
    assert_eq!(results, vec![(tcid, ToolResultStatus::Cancelled)]);
    assert_eq!(
        last_two(&out),
        (Some(StepStatus::Cancelled), Some(TurnStatus::Interrupted))
    );
    // A cancelled tool result still answers the call in the derived
    // history: user, the assistant tool call, the cancellation.
    let history = s.derive_history().await.unwrap();
    assert_eq!(history.len(), 3);
    assert_eq!(history[2].role, crate::chat::Role::Tool);
}

#[tokio::test]
async fn session_cancel_reaches_the_turn_that_is_running() {
    let s = Arc::new(session().await);
    // Idle: nobody to stop.
    assert!(!s.cancel());
    let engine = AgentLoop::new(
        Arc::new(SlowLlm),
        Arc::new(FixedTools),
        &LlmConfig::default(),
    );
    let session = s.clone();
    let run = tokio::spawn(async move {
        // Give the turn a chance to claim the slot and publish its token.
        while !session.is_turn_active() {
            tokio::task::yield_now().await;
        }
        assert!(session.cancel());
        session.cancel()
    });
    let out = engine.run_turn(&s, "ping").await.unwrap();
    assert!(run.await.unwrap(), "second cancel found a live turn");
    assert_eq!(out.status, TurnStatus::Interrupted);
    assert_eq!(attempts(&out)[0].status, AttemptStatus::Cancelled);
}

#[tokio::test]
async fn an_unchanged_retry_policy_leaves_a_clean_turn_shape() {
    // Guards the golden sequence: a turn that never fails emits no attempt
    // event at all, however many retries are configured.
    let s = session().await;
    let engine = engine_for(Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![vec![
            ChatChunk::TextDelta("ok".into()),
            ChatChunk::Done,
        ]]),
    }))
    .with_retry(RetryConfig {
        max_retries: 9,
        backoff_ms: 1,
        backoff_factor: 1.0,
    });
    let out = engine.run_turn(&s, "ping").await.unwrap();
    assert!(attempts(&out).is_empty());
    assert_eq!(out.events.len(), 8);
}

/// A hook that halts the loop before any step runs (§22 `agent/pre-step`).
struct HaltPreStep;
#[async_trait]
impl crate::hooks::Hook for HaltPreStep {
    fn point(&self) -> HookPoint {
        HookPoint::AgentPreStep
    }
    async fn intercept(&self, _ctx: &crate::hooks::HookContext) -> HookOutcome {
        HookOutcome::Reject("stopped before the step".into())
    }
}

/// §22 / §25: a pre-step rejection skips the step yet closes the turn
/// normally — no `step/start@1`, no invented assistant message.
#[tokio::test]
async fn pre_step_hook_reject_skips_step_but_ends_turn() {
    let s = session().await;
    let llm = Arc::new(ScriptedLlm {
        turns: Mutex::new(vec![vec![
            ChatChunk::TextDelta("should not run".into()),
            ChatChunk::Done,
        ]]),
    });
    let mut registry = crate::hooks::HookRegistry::new();
    registry.register(Arc::new(HaltPreStep));
    let engine = AgentLoop::new(llm, Arc::new(FixedTools), &LlmConfig::default())
        .with_hooks(Arc::new(registry));
    let out = engine.run_turn(&s, "ping").await.unwrap();

    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.steps, 0);
    // Only the user message, turn/start and turn/end are on the log.
    assert!(!out
        .events
        .iter()
        .any(|e| matches!(e.payload, EventPayload::StepStart(_))));
    assert!(!out
        .events
        .iter()
        .any(|e| matches!(e.payload, EventPayload::AssistantMessage(_))));
    assert!(matches!(
        out.events.last().unwrap().payload,
        EventPayload::TurnEnd(_)
    ));
}

// ---------------------------------------------------------------------------
// §22.1 checkpoint_wait
// ---------------------------------------------------------------------------

/// An adapter whose stream does not start until the test opens the gate, so the
/// turn is provably mid-flight while a checkpoint gets armed.
struct GatedLlm {
    gate: tokio::sync::watch::Receiver<bool>,
}

#[async_trait]
impl LlmAdapter for GatedLlm {
    fn name(&self) -> &'static str {
        "gated"
    }
    async fn chat_stream(
        &self,
        _req: ChatRequest,
    ) -> Result<crate::llm::ChunkStream<'static>, LlmError> {
        let gate = self.gate.clone();
        Ok(Box::pin(futures::stream::unfold(0u32, move |i| {
            let mut gate = gate.clone();
            async move {
                match i {
                    0 => {
                        if !*gate.borrow_and_update() && gate.changed().await.is_err() {
                            return None;
                        }
                        Some((Ok(ChatChunk::TextDelta("after the gate".into())), 1))
                    }
                    1 => Some((Ok(ChatChunk::Done), 2)),
                    _ => None,
                }
            }
        })))
    }
}

fn hit_transition(ev: &SessionEvent) -> Option<CheckpointTransition> {
    match &ev.payload {
        EventPayload::CheckpointHit(p) => Some(p.transition),
        _ => None,
    }
}

/// A turn parked on a checkpoint naming its own `request/header@1`. The anchor is
/// written before the parking happens, which is all a random id can name (§22.1 /
/// D6); the turn then holds its slot and cancel token while it waits (§22.1 / D7).
struct Parked {
    session: Arc<Session>,
    watch: Arc<CheckpointWatch>,
    handle: Option<TurnHandle>,
    anchor: EventId,
    checkpoint: crate::ids::CheckpointId,
}

impl Parked {
    async fn arm(
        hooks: Option<Arc<crate::hooks::HookRegistry>>,
        timeout: Option<Duration>,
    ) -> Parked {
        let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
        let mut engine = AgentLoop::new(
            Arc::new(GatedLlm { gate: gate_rx }),
            Arc::new(FixedTools),
            &LlmConfig::default(),
        );
        if let Some(reg) = hooks {
            engine = engine.with_hooks(reg);
        }
        let session = Arc::new(session().await);
        let watch = Arc::new(CheckpointWatch::new());
        let mut handle = engine.start_turn_opts(
            &session,
            "ping",
            TurnOptions::default().with_checkpoints(watch.clone(), timeout),
        );
        // Read as far as the anchor, arm on it, then let the request finish: the
        // next append is where the run has to stop.
        let anchor = loop {
            let up = handle.updates.recv().await.expect("turn ended early");
            if let TurnUpdate::Event(ev) = up {
                if ev.payload.kind() == "request/header@1" {
                    break ev.event_id.expect("the backend mints ids");
                }
            }
        };
        let cp = Checkpoint::armed(session.id(), anchor, crate::ids::ActorId::new());
        let checkpoint = cp.id;
        watch.arm(cp);
        let _ = gate_tx.send(true);
        // Wait until the suspension is on the log, so a release cannot overtake
        // the park.
        loop {
            let up = handle.updates.recv().await.expect("turn ended early");
            if let TurnUpdate::Event(ev) = up {
                if ev.payload.kind() == "checkpoint/hit@1" {
                    break;
                }
            }
        }
        // Whether the turn is still parked once this returns depends on who
        // answers: a `agent/pre-checkpoint` decision resolves the wait before the
        // hit event is even observed here, so the release-based helpers assert on
        // the slot themselves.
        Self {
            session,
            watch,
            handle: Some(handle),
            anchor,
            checkpoint,
        }
    }

    fn take_handle(&mut self) -> TurnHandle {
        self.handle.take().expect("the turn was already joined")
    }

    async fn release(mut self, directive: ReleaseDirective) -> TurnOutcome {
        assert!(
            self.watch.release(self.checkpoint, directive),
            "a turn is parked on this checkpoint"
        );
        let handle = self.take_handle();
        drain_and_join(handle).await
    }

    /// The turn resolves on its own: a hook answered it, or the wait expires.
    async fn resolve(mut self) -> TurnOutcome {
        let handle = self.take_handle();
        drain_and_join(handle).await
    }

    async fn cancel(mut self) -> TurnOutcome {
        let handle = self.take_handle();
        handle.cancel();
        drain_and_join(handle).await
    }
}

async fn drain_and_join(mut handle: TurnHandle) -> TurnOutcome {
    while handle.updates.recv().await.is_some() {}
    handle.join().await.expect("the turn task failed")
}

/// §22.1: a release with `next = insert` continues the *same* turn — the parked
/// step is not closed and restarted — and files the instruction as one
/// `user/message@1` under the anchor, between `hit` and `released`.
#[tokio::test]
async fn checkpoint_release_with_insert_continues_the_original_turn() {
    let parked = Parked::arm(None, None).await;
    let anchor = parked.anchor;
    let session = parked.session.clone();
    let out = parked
        .release(ReleaseDirective::Advance {
            text: Some("use the shorter path".into()),
        })
        .await;

    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.final_text, "after the gate");
    assert_eq!(out.steps, 1, "the parked turn finished the step it was in");
    let ev = out.events.as_slice();
    let hits: Vec<_> = ev
        .iter()
        .filter(|e| e.payload.kind() == "checkpoint/hit@1")
        .collect();
    assert_eq!(hits.len(), 2, "hit then released, both under the anchor");
    assert_eq!(
        hits.iter().map(|e| hit_transition(e)).collect::<Vec<_>>(),
        vec![
            Some(CheckpointTransition::Hit),
            Some(CheckpointTransition::Released)
        ]
    );
    assert!(hits.iter().all(|e| e.parent_event_id == Some(anchor)));
    // The instruction landed as a user message hanging off the anchor, and it is
    // not the turn's root: `turn/start@1` still points at the original input.
    assert_eq!(event_count(ev, "user/message@1"), 2);
    let inserted = event_at(ev, "user/message@1", 1);
    assert_eq!(inserted.parent_event_id, Some(anchor));
    assert_eq!(
        inserted.payload.kind(),
        "user/message@1",
        "the release text is on the log"
    );
    assert_eq!(
        event_at(ev, "turn/start@1", 0).parent_event_id,
        event_at(ev, "user/message@1", 0).event_id
    );
    // Nothing was skipped: the assistant answer that the park delayed still came,
    // after the release rather than before it.
    let assistant = event_at(ev, "assistant/message@1", 0);
    assert!(
        assistant.seq > event_at(ev, "checkpoint/hit@1", 1).seq,
        "the parked event is written after the release"
    );
    assert_eq!(session.read_all().await.unwrap().len(), ev.len());
    assert_eq!(
        ev.iter().map(|e| e.seq).collect::<Vec<u64>>(),
        (1..=ev.len() as u64).collect::<Vec<u64>>()
    );
}

fn event_count(ev: &[SessionEvent], kind: &str) -> usize {
    ev.iter().filter(|e| e.payload.kind() == kind).count()
}

/// §22.1: `next = stop` ends the turn as `stopped` without writing the event the
/// turn was about to append, and closes the open step (§15.2).
#[tokio::test]
async fn checkpoint_release_with_stop_ends_the_turn_stopped() {
    let parked = Parked::arm(None, None).await;
    let out = parked.release(ReleaseDirective::Stop).await;

    let ev = out.events.as_slice();
    assert_eq!(out.status, TurnStatus::Stopped);
    assert_eq!(
        out.error.as_ref().unwrap().code,
        crate::error::codes::TURN_CANCELLED
    );
    assert_eq!(out.final_text, "");
    // The suspended write never happened; the step was closed instead.
    assert_eq!(event_count(ev, "assistant/message@1"), 0);
    assert_eq!(
        hit_transition(event_at(ev, "checkpoint/hit@1", 1)),
        Some(CheckpointTransition::Released),
        "a human answered, with stop"
    );
    assert_eq!(
        last_two(&out),
        (Some(StepStatus::Cancelled), Some(TurnStatus::Stopped))
    );
}

/// §14.3 / D7: nobody released it in time, so the conservative branch is taken —
/// the checkpoint is cleared and the turn ends `interrupted` on 1011 rather than
/// quietly running past a human gate.
#[tokio::test]
async fn checkpoint_wait_timeout_interrupts_with_1011() {
    let parked = Parked::arm(None, Some(Duration::from_millis(30))).await;
    let watch = parked.watch.clone();
    let out = parked.resolve().await;

    assert_eq!(out.status, TurnStatus::Interrupted);
    let err = out.error.as_ref().expect("an interrupted turn says why");
    assert_eq!(err.code, crate::error::codes::CHECKPOINT_WAITING);
    assert!(err.retryable, "the caller can send again");
    let ev = out.events.as_slice();
    assert_eq!(
        hit_transition(event_at(ev, "checkpoint/hit@1", 1)),
        Some(CheckpointTransition::Cleared)
    );
    assert!(
        !watch.is_waiting(),
        "the cleared checkpoint freed the session's wait slot"
    );
    assert!(
        watch.waiting_on().is_none(),
        "and a later event cannot be parked on it again"
    );
}

/// §7-2 / §22.1: cancelling while parked still closes the turn — `turn/end@1`
/// exists, the checkpoint is cleared, and the code is the cancellation one.
#[tokio::test]
async fn cancelling_a_turn_parked_on_a_checkpoint_closes_it() {
    let parked = Parked::arm(None, None).await;
    let out = parked.cancel().await;

    assert_eq!(out.status, TurnStatus::Interrupted);
    assert_eq!(
        out.error.as_ref().unwrap().code,
        crate::error::codes::TURN_CANCELLED
    );
    let ev = out.events.as_slice();
    assert_eq!(
        hit_transition(event_at(ev, "checkpoint/hit@1", 1)),
        Some(CheckpointTransition::Cleared)
    );
    assert!(matches!(
        ev.last().unwrap().payload,
        EventPayload::TurnEnd(_)
    ));
}

/// §22: `agent/pre-checkpoint` is a real interception point now. A rejection
/// downgrades the suspension to a stop without ever asking a human.
struct VetoCheckpoint;
#[async_trait]
impl crate::hooks::Hook for VetoCheckpoint {
    fn point(&self) -> HookPoint {
        HookPoint::AgentPreCheckpoint
    }
    async fn intercept(&self, _ctx: &crate::hooks::HookContext) -> HookOutcome {
        HookOutcome::Reject("policy will not let this through".into())
    }
}

#[tokio::test]
async fn pre_checkpoint_hook_reject_stops_the_turn_without_asking() {
    let mut registry = crate::hooks::HookRegistry::new();
    registry.register(Arc::new(VetoCheckpoint));
    let parked = Parked::arm(Some(Arc::new(registry)), None).await;
    // Nothing is released: the hook decided, so the turn resolves on its own.
    let out = parked.resolve().await;

    assert_eq!(out.status, TurnStatus::Stopped);
    let ev = out.events.as_slice();
    assert_eq!(
        hit_transition(event_at(ev, "checkpoint/hit@1", 1)),
        Some(CheckpointTransition::Cleared),
        "a veto is not a human release"
    );
    assert_eq!(event_count(ev, "assistant/message@1"), 0);
}

/// A hook may also answer the checkpoint instead of vetoing it: `Modified` with
/// `next = advance` continues the run without a release RPC, and its `text` is
/// the instruction filed on the log (§22.1).
struct AdvanceCheckpointHook;
#[async_trait]
impl crate::hooks::Hook for AdvanceCheckpointHook {
    fn point(&self) -> HookPoint {
        HookPoint::AgentPreCheckpoint
    }
    async fn intercept(&self, _ctx: &crate::hooks::HookContext) -> HookOutcome {
        HookOutcome::Modified(json!({"next": "advance", "text": "carry on"}))
    }
}

#[tokio::test]
async fn pre_checkpoint_hook_modify_can_advance_the_turn() {
    let mut registry = crate::hooks::HookRegistry::new();
    registry.register(Arc::new(AdvanceCheckpointHook));
    let parked = Parked::arm(Some(Arc::new(registry)), None).await;
    let session = parked.session.clone();
    let out = parked.resolve().await;

    assert_eq!(out.status, TurnStatus::Completed);
    let ev = out.events.as_slice();
    assert_eq!(
        hit_transition(event_at(ev, "checkpoint/hit@1", 1)),
        Some(CheckpointTransition::Released)
    );
    assert_eq!(event_count(ev, "user/message@1"), 2);
    assert_eq!(session.read_all().await.unwrap().len(), ev.len());
}

/// A turn with no checkpoint machinery attached must not pay for it: same shape,
/// no `checkpoint/hit@1`, and an armed anchor for another session is inert.
#[tokio::test]
async fn a_turn_without_a_watch_is_unaffected_by_armed_checkpoints() {
    let s = session().await;
    let watch = Arc::new(CheckpointWatch::new());
    watch.arm(Checkpoint::armed(
        s.id(),
        EventId::new(),
        crate::ids::ActorId::new(),
    ));
    let engine = engine_for(script(&["fine"]));
    let out = engine.run_turn(&s, "ping").await.unwrap();

    assert_eq!(out.status, TurnStatus::Completed);
    assert_eq!(out.events.len(), 8);
    assert_eq!(event_count(&out.events, "checkpoint/hit@1"), 0);
    assert!(!watch.is_waiting());
}
