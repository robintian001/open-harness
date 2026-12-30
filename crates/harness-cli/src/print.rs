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
        EventPayload::UnitOutput(p) => format!(
            "workflow/unit-output@1 wf={} {}/{} chars={}",
            p.workflow_id,
            p.phase,
            p.unit,
            p.text.chars().count()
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
            "checkpoint/hit@1    ckpt={} {} anchor={}",
            p.checkpoint_id,
            checkpoint_transition_label(p.transition, p.next),
            p.at_event_id,
        ),
        EventPayload::GoalState(p) => {
            format!(
                "goal/state@1        goal={} {:?}->{:?}",
                p.goal_id, p.from, p.to
            )
        }
        // §17.2: the two kinds this round adds, rendered so a terminal reader can see
        // the system channel and the history boundary instead of guessing from a gap.
        EventPayload::SystemMessage(p) => format!(
            "system/message@1    reason={} {}",
            p.reason.as_str(),
            truncate(p.content.as_text().unwrap_or(""), 60)
        ),
        // §32: the attribution record. `old=` empty means a pure insertion, `new=`
        // empty a pure deletion, which is exactly what a reader needs to see to know
        // whether the lines below it moved.
        EventPayload::FileChange(p) => format!(
            "file/change@1     file={} new={}..{} old={}..{} change={}",
            p.file.as_str(),
            p.new_range.start,
            p.new_range.end,
            p.old_range.start,
            p.old_range.end,
            p.change_id,
        ),
        // §33: a gate verdict. The failure count goes on its own so a reader can tell
        // `failed` (something ran and said no) from `skipped` (nothing was configured) —
        // showing only the verdict collapses the two readings §33 insists on keeping apart.
        EventPayload::GateResult(p) => format!(
            "gate/result@1     level={} kind={} {}{} in {}ms run={}",
            p.level.as_str(),
            p.kind.as_str(),
            p.verdict.as_str(),
            if p.failures.is_empty() {
                String::new()
            } else {
                format!(" failures={}", p.failures.len())
            },
            p.duration_ms,
            p.verification_id,
        ),
        // §34: a branch joining the trunk. The seq window is the line a reader needs — the
        // branch's own events stay on their `branch` value, so the promotion is the only frame
        // that says which range became trunk history.
        EventPayload::BranchPromoted(p) => format!(
            "session/branch_promoted@1 branch={} seq {}..{} ({} events){} run={}",
            p.branch.as_str(),
            p.fork_seq,
            p.through_seq,
            p.branch_events,
            if p.superseded.is_empty() {
                String::new()
            } else {
                format!(" supersedes={}", p.superseded.len())
            },
            p.replay_id,
        ),
        EventPayload::SessionEndSeed(p) => format!(
            "session/end-seed@1  {} last_seq={}{}",
            p.seed_ref.reason.as_str(),
            p.seed_ref.last_seq,
            p.seed_ref
                .context_hash
                .as_deref()
                .map(|h| format!(" hash={}", truncate(h, 12)))
                .unwrap_or_default()
        ),
        // §17.2 (M7 A2): a plugin's tools entering or leaving the registry. The count
        // is what a reader scans for; the names ride along for a hot-replace audit.
        EventPayload::PluginLoaded(p) => format!(
            "plugin/loaded@1     plugin={}{} tools={} [{}]",
            p.plugin_id,
            p.version
                .as_deref()
                .map(|v| format!(" v{v}"))
                .unwrap_or_default(),
            p.tools.len(),
            p.tools.join(","),
        ),
        EventPayload::PluginUnloaded(p) => format!(
            "plugin/unloaded@1   plugin={} tools={} [{}]",
            p.plugin_id,
            p.tools.len(),
            p.tools.join(","),
        ),
        // §11 / §17.2 (M7 B1): the skill lifecycle. Loaded names the source so a
        // reader tells a scanned SKILL.md from a shipped one; invoked carries the
        // arg hash and tool-call count rather than the prompt itself.
        EventPayload::SkillLoaded(p) => format!(
            "skill/loaded@1      skill={} name={} source={}{}{}",
            p.skill_id,
            p.name,
            p.source,
            p.version
                .as_deref()
                .map(|v| format!(" v{v}"))
                .unwrap_or_default(),
            if p.replaced { " (replaced)" } else { "" },
        ),
        EventPayload::SkillUnloaded(p) => {
            format!("skill/unloaded@1    skill={} name={}", p.skill_id, p.name)
        }
        EventPayload::SkillInvoked(p) => format!(
            "skill/invoked@1     skill={} turn={} args_hash={} tools={}",
            p.skill_id,
            p.turn_id,
            p.args_hash,
            p.tool_call_ids.len(),
        ),
        EventPayload::SkillToggle(p) => format!(
            "skill/toggle@1      skill={} name={} enabled={}",
            p.skill_id, p.name, p.enabled
        ),
        EventPayload::UpdateCheck(p) => format!(
            "update/check@1      channel={} current={}{}",
            p.channel,
            p.current_version,
            p.available_version
                .as_deref()
                .map(|v| format!(" available={v}"))
                .unwrap_or_default(),
        ),
        EventPayload::UpdateApply(p) => format!(
            "update/apply@1      target={} version={} manifest={}{}",
            p.target,
            p.version,
            p.manifest_id,
            p.backup_path
                .as_deref()
                .map(|b| format!(" backup={b}"))
                .unwrap_or_default(),
        ),
        EventPayload::UpdateAbort(p) => format!(
            "update/abort@1      manifest={} turns={} reason={}",
            p.manifest_id,
            p.turn_ids.len(),
            p.reason,
        ),
        EventPayload::UpdateRollback(p) => format!(
            "update/rollback@1   target={} manifest={}{}{}",
            p.target,
            p.manifest_id,
            p.to_version
                .as_deref()
                .map(|v| format!(" to_version={v}"))
                .unwrap_or_default(),
            p.backup_path
                .as_deref()
                .map(|b| format!(" displaced={b}"))
                .unwrap_or_default(),
        ),
    }
}

/// One line per §22.1 transition, so a terminal reader can tell the three states
/// apart without knowing the enum: the gate waiting, the gate answered, the gate
/// dropped without letting the run through.
fn checkpoint_transition_label(
    transition: harness_core::event::payload::CheckpointTransition,
    next: Option<harness_core::event::payload::CheckpointNext>,
) -> String {
    use harness_core::event::payload::{CheckpointNext, CheckpointTransition};
    match transition {
        CheckpointTransition::Hit => "HIT — awaiting release".to_string(),
        CheckpointTransition::Released => match next {
            Some(CheckpointNext::Advance) => "RELEASED → advance".to_string(),
            Some(CheckpointNext::Hold) => "RELEASED → hold".to_string(),
            None => "RELEASED".to_string(),
        },
        CheckpointTransition::Cleared => match next {
            Some(CheckpointNext::Advance) => "CLEARED → advance".to_string(),
            Some(CheckpointNext::Hold) => "CLEARED (run not let through)".to_string(),
            None => "CLEARED (gate dropped)".to_string(),
        },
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

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::event::payload::{
        BranchPromotedPayload, CheckpointHitPayload, CheckpointNext, CheckpointTransition,
        GateResultPayload, GateVerdict,
    };
    use harness_core::gate::{GateKind, GateLevel, TestFailure};
    use harness_core::ids::{
        ActorId, BranchId, CheckpointId, EventId, ReplayId, TaskId, VerificationId,
    };

    fn hit(transition: CheckpointTransition, next: Option<CheckpointNext>) -> String {
        summarize(&EventPayload::CheckpointHit(CheckpointHitPayload {
            checkpoint_id: CheckpointId::new(),
            at_event_id: EventId::new(),
            transition,
            actor: ActorId::new(),
            next,
        }))
    }

    /// §22.1: the three states of one kind have to be readable without knowing the enum.
    #[test]
    fn a_checkpoint_line_tells_parked_from_released_from_dropped() {
        let parked = hit(CheckpointTransition::Hit, Some(CheckpointNext::Hold));
        assert!(parked.starts_with("checkpoint/hit@1    ckpt="), "{parked}");
        assert!(parked.contains("HIT — awaiting release"), "{parked}");
        assert!(parked.contains("anchor="), "{parked}");

        let advanced = hit(
            CheckpointTransition::Released,
            Some(CheckpointNext::Advance),
        );
        assert!(advanced.contains("RELEASED → advance"), "{advanced}");
        assert!(
            hit(CheckpointTransition::Released, Some(CheckpointNext::Hold))
                .contains("RELEASED → hold")
        );
        let bare = hit(CheckpointTransition::Released, None);
        assert!(bare.contains("RELEASED anchor="), "{bare}");

        let stopped = hit(CheckpointTransition::Cleared, Some(CheckpointNext::Hold));
        assert!(
            stopped.contains("CLEARED (run not let through)"),
            "a stop is not a resume: {stopped}"
        );
        assert!(hit(CheckpointTransition::Cleared, None).contains("CLEARED (gate dropped)"));
    }

    fn gate(verdict: GateVerdict, failures: Vec<TestFailure>) -> String {
        summarize(&EventPayload::GateResult(GateResultPayload {
            verification_id: VerificationId::new(),
            task_id: TaskId::new(),
            level: GateLevel::L1,
            kind: GateKind::Unit,
            verdict,
            failures,
            regression_of: None,
            duration_ms: 12,
        }))
    }

    /// §33: `skipped` and `failed` must not print with the same shape — the reader needs
    /// to see whether a command ran at all before deciding what to do about the bar.
    #[test]
    fn a_gate_line_tells_red_from_skipped_from_green() {
        let red = gate(
            GateVerdict::Failed,
            vec![TestFailure::new("keeps_the_ledger", "assertion failed")],
        );
        assert!(
            red.starts_with("gate/result@1     level=l1 kind=unit"),
            "{red}"
        );
        assert!(red.contains("failed failures=1"), "{red}");
        assert!(red.contains("in 12ms run=ver"), "{red}");

        let skipped = gate(GateVerdict::Skipped, vec![]);
        assert!(skipped.contains("skipped in 12ms"), "{skipped}");
        assert!(
            !skipped.contains("failures="),
            "a skipped run must not claim a failure count: {skipped}"
        );
        assert!(gate(GateVerdict::Passed, vec![]).contains("passed in 12ms"));
    }

    /// §34: a promotion line has to state the window it absorbed and whether anything was
    /// archived, because those are the two facts a reader cannot recover from the branch's own
    /// rows — those keep their `branch` value after the merge.
    #[test]
    fn a_promotion_line_states_what_joined_the_trunk() {
        let line = summarize(&EventPayload::BranchPromoted(BranchPromotedPayload {
            replay_id: ReplayId::new(),
            branch: BranchId::replay(2),
            from_event_id: EventId::new(),
            fork_seq: 7,
            through_seq: 19,
            branch_events: 12,
            superseded: vec![BranchId::replay(1)],
        }));
        assert!(
            line.starts_with("session/branch_promoted@1 branch=branch_2 seq 7..19"),
            "{line}"
        );
        assert!(line.contains("(12 events)"), "{line}");
        assert!(line.contains("supersedes=1"), "{line}");
        assert!(line.contains(" run=rpl"), "{line}");

        let alone = summarize(&EventPayload::BranchPromoted(BranchPromotedPayload {
            replay_id: ReplayId::new(),
            branch: BranchId::replay(1),
            from_event_id: EventId::new(),
            fork_seq: 3,
            through_seq: 5,
            branch_events: 2,
            superseded: vec![],
        }));
        assert!(
            !alone.contains("supersedes="),
            "a branch that joined alone must not report an archive: {alone}"
        );
    }
}
