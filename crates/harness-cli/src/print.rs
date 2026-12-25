//! Human-readable rendering of turn outcomes.

use std::io::{self, Write};

use harness_core::event::EventPayload;
use harness_core::event::SessionEvent;
use harness_core::loop_engine::TurnOutcome;
use harness_core::session::Session;

/// Progress line for a live event during a streamed turn.
///
/// Assistant text is already on its way out through the delta channel, so the
/// `assistant/message@1` line only closes that paragraph; tool activity is what
/// is worth narrating while the turn runs.
pub fn render_stream_event(ev: &SessionEvent, w: &mut impl Write) {
    match &ev.payload {
        EventPayload::AssistantMessage(_) => {
            let _ = writeln!(w);
        }
        EventPayload::ToolCall(_) | EventPayload::ToolResult(_) => {
            let _ = writeln!(w, "  {:>3}  {}", ev.seq, summarize(&ev.payload));
        }
        _ => {}
    }
}

/// Closing summary of a streamed turn. The reply body has already been printed
/// incrementally, so it is deliberately not repeated here.
pub fn render_stream_tail(out: &TurnOutcome, session: &Session) {
    let stdout = io::stdout();
    let mut w = stdout.lock();
    let _ = writeln!(w);
    let _ = writeln!(w, "session : {}", session.session_id());
    let _ = writeln!(w, "store   : {}", session.location());
    let _ = writeln!(
        w,
        "turn    : {}  status={:?}  steps={}",
        out.turn_id, out.status, out.steps
    );
    render_usage(&mut w, out);
    if let Some(err) = &out.error {
        let _ = writeln!(w, "error   : {err:?}");
    }
}

pub fn render_turn(out: &TurnOutcome, session: &Session) {
    let stdout = io::stdout();
    let mut w = stdout.lock();
    let _ = writeln!(&mut w, "session : {}", session.session_id());
    let _ = writeln!(&mut w, "store   : {}", session.location());
    let _ = writeln!(
        &mut w,
        "turn    : {}  status={:?}  steps={}",
        out.turn_id, out.status, out.steps
    );
    render_usage(&mut w, out);
    for ev in &out.events {
        let summary = summarize(&ev.payload);
        let _ = writeln!(&mut w, "  {:>3}  {}", ev.seq, summary);
    }
    let _ = writeln!(&mut w, "\nfinal reply:\n{}", out.final_text);
}

/// §12 metering: what the provider reported, plus the folds this turn wrote.
/// An all-zero line means the provider stayed silent and the estimate in
/// `request/context@1` is the only figure on offer.
fn render_usage(w: &mut impl Write, out: &TurnOutcome) {
    let folds = out
        .events
        .iter()
        .filter(|e| matches!(e.payload, EventPayload::CompactionApply(_)))
        .count();
    let _ = writeln!(
        w,
        "usage   : in={} out={} total={}{}",
        out.usage.input_tokens,
        out.usage.output_tokens,
        out.usage.total(),
        if folds > 0 {
            format!("  compactions={folds}")
        } else {
            String::new()
        }
    );
}

fn summarize(payload: &EventPayload) -> String {
    match payload {
        EventPayload::UserMessage(p) => {
            format!(
                "user/message@1  {}",
                truncate(p.content.as_text().unwrap_or(""), 60)
            )
        }
        EventPayload::TurnStart(p) => {
            format!("turn/start@1    cause={:?} turn={}", p.cause, p.turn_id)
        }
        EventPayload::StepStart(p) => {
            format!("step/start@1    step={} model={}", p.step_id, p.model)
        }
        EventPayload::RequestHeader(p) => {
            format!(
                "request/header@1 provider={} max_tokens={}",
                p.provider, p.max_tokens
            )
        }
        EventPayload::RequestContext(p) => {
            format!(
                "request/context@1 hash={} messages={} tokens={}",
                p.context_hash,
                p.messages.len(),
                p.tokens
            )
        }
        EventPayload::AssistantMessage(p) => format!(
            "assistant/message@1 finish={:?} tool_calls={} text={}",
            p.finish_reason,
            p.tool_calls.len(),
            truncate(p.content.as_text().unwrap_or(""), 60)
        ),
        EventPayload::AssistantAttempt(p) => format!(
            "assistant/attempt@1 attempt={} status={:?}",
            p.attempt_no, p.status
        ),
        EventPayload::ToolCall(p) => format!(
            "tool/call@1       name={} args={}",
            p.tool_name,
            truncate(&p.arguments.to_string(), 60)
        ),
        EventPayload::ToolResult(p) => format!(
            "tool/result@1     status={:?} truncated={} bytes={} ms={} out={}",
            p.status,
            p.truncated,
            p.output.as_text().map(|s| s.len()).unwrap_or(0),
            p.duration_ms,
            truncate(p.output.as_text().unwrap_or(""), 60)
        ),
        EventPayload::StepEnd(p) => format!(
            "step/end@1        tool_calls={} status={:?}",
            p.tool_calls, p.status
        ),
        EventPayload::TurnEnd(p) => format!("turn/end@1        status={:?}", p.status),
        EventPayload::CompactionApply(p) => format!(
            "compaction/apply@1  strategy={} range={}..{} saved={}",
            p.strategy.as_str(),
            p.range.0,
            p.range.1,
            p.saved_tokens
        ),
        EventPayload::ApprovalRequest(p) => format!(
            "approval/request@1  tool={} policy={}",
            p.tool_call_id, p.policy
        ),
        EventPayload::ApprovalDecision(p) => format!(
            "approval/decision@1 verdict={:?} actor={:?}",
            p.verdict, p.actor
        ),
        EventPayload::SubagentSpawn(p) => format!(
            "subagent/spawn@1    sub={} parent={} mode={:?}",
            p.subagent_id, p.parent_id, p.mode
        ),
        EventPayload::SubagentResult(p) => format!(
            "subagent/result@1   sub={} status={:?}",
            p.subagent_id, p.status
        ),
        EventPayload::TeamAssign(p) => format!(
            "team/assign@1       team={} member={} role={}",
            p.team_id, p.member_id, p.role
        ),
        EventPayload::WorkflowPhase(p) => format!(
            "workflow/phase@1    wf={} phase={} {:?}",
            p.workflow_id, p.phase, p.status
        ),
        EventPayload::TaskState(p) => format!(
            "task/state@1        task={} {:?}->{:?}",
            p.task_id, p.from, p.to
        ),
        EventPayload::IntentVersioned(p) => format!(
            "intent/version@1    intent={} version={}",
            p.intent_id, p.version
        ),
        EventPayload::CheckpointHit(p) => format!(
            "checkpoint/hit@1    ckpt={} {:?}",
            p.checkpoint_id, p.transition
        ),
        EventPayload::GoalState(p) => {
            format!(
                "goal/state@1        goal={} {:?}->{:?}",
                p.goal_id, p.from, p.to
            )
        }
    }
}

fn truncate(s: &str, n: usize) -> String {
    let t = s.replace('\n', " ");
    if t.chars().count() <= n {
        t
    } else {
        let mut head: String = t.chars().take(n - 1).collect();
        head.push('…');
        head
    }
}
