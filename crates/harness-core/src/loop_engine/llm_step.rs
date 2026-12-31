//! LLM step execution & retry for a single turn (§7-2).
//!
//! Split from `loop_engine.rs` (stage 2): the `impl AgentLoop` block here drives
//! one model request through the retry policy; the outcome enums feed
//! `run_turn_recorded` in the parent module.
use super::*;

impl AgentLoop {
    /// Issue one request, retrying only transient failures (§7-2).
    ///
    /// Each attempt that does not produce the answer becomes an
    /// `assistant/attempt@1`: `retry` while the budget lasts, `error` when it
    /// does not or when the failure is deterministic, `cancelled` when the
    /// caller stopped the turn. The backoff sleep is itself interruptible, so a
    /// cancel is never delayed by the retry policy.
    pub(crate) async fn run_step(
        &self,
        req: &ChatRequest,
        step_id: StepId,
        rec: &mut TurnRecorder<'_>,
        cancel: &CancellationToken,
        usage: &mut UsageTracker,
    ) -> Result<StepOutcome, LoopError> {
        let max_attempts = self.retry.max_attempts().max(1);
        let mut attempt_no: u32 = 0;
        loop {
            attempt_no += 1;
            // §18: one `llm.request` per attempt, including its streamed
            // segments, so a retry storm is visible rather than averaged away.
            let request_span = tracing::info_span!(
                "llm.request",
                llm.model = %req.model,
                llm.attempt = attempt_no as i64,
                step.id = %step_id,
            );
            match self
                .try_attempt(req, step_id, rec, cancel, usage)
                .instrument(request_span)
                .await
            {
                AttemptOutcome::Ok {
                    text,
                    tool_calls,
                    finish,
                } => {
                    return Ok(StepOutcome::Answer {
                        text,
                        tool_calls,
                        finish,
                    })
                }
                AttemptOutcome::Cancelled { partial } => {
                    self.emit_attempt(rec, attempt_no, AttemptStatus::Cancelled, &partial, None)
                        .await?;
                    return Ok(StepOutcome::Cancelled);
                }
                AttemptOutcome::Failed {
                    error,
                    partial,
                    retryable,
                } => {
                    let will_retry = retryable && attempt_no < max_attempts;
                    let status = if will_retry {
                        AttemptStatus::Retry
                    } else {
                        AttemptStatus::Error
                    };
                    self.emit_attempt(rec, attempt_no, status, &partial, Some(&error))
                        .await?;
                    if !will_retry {
                        return Ok(StepOutcome::Failed { error });
                    }
                    let backoff = self.retry.backoff_for(attempt_no);
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Ok(StepOutcome::Cancelled),
                        _ = tokio::time::sleep(backoff) => {}
                    }
                }
            }
        }
    }

    /// A single request + stream read. Errors and cancellation are returned as
    /// values rather than propagated with `?`, which is what lets the loop
    /// always reach a `turn/end@1` (§15.2: no dangling turn on a failed step).
    async fn try_attempt(
        &self,
        req: &ChatRequest,
        step_id: StepId,
        rec: &mut TurnRecorder<'_>,
        cancel: &CancellationToken,
        usage: &mut UsageTracker,
    ) -> AttemptOutcome {
        if cancel.is_cancelled() {
            return AttemptOutcome::Cancelled {
                partial: String::new(),
            };
        }
        let mut stream = match self.llm.chat_stream(req.clone()).await {
            Ok(s) => s,
            Err(e) => {
                let retryable = e.retryable();
                return AttemptOutcome::Failed {
                    error: llm_error_info(&e, retryable),
                    partial: String::new(),
                    retryable,
                };
            }
        };

        let mut text = String::new();
        // (tool_call_id, name, accumulated arguments)
        let mut calls: Vec<(ToolCallId, String, String)> = Vec::new();
        let mut finish: Option<FinishReason> = None;
        let mut failed: Option<LlmError> = None;

        loop {
            if finish.is_some() || failed.is_some() {
                break;
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return AttemptOutcome::Cancelled { partial: text };
                }
                chunk = stream.next() => match chunk {
                    None => break,
                    Some(Err(e)) => {
                        failed = Some(e);
                    }
                    Some(Ok(ChatChunk::TextDelta(d))) => {
                        text.push_str(&d);
                        rec.publish(TurnUpdate::TextDelta { step_id, delta: d })
                            .await;
                    }
                    Some(Ok(ChatChunk::ToolCallStart { tool_call_id, name })) => {
                        calls.push((tool_call_id, name, String::new()));
                    }
                    Some(Ok(ChatChunk::ToolCallArgsDelta {
                        tool_call_id,
                        delta,
                    })) => {
                        if let Some(last) = calls.iter_mut().rev().find(|c| c.0 == tool_call_id) {
                            last.2.push_str(&delta);
                        }
                        rec.publish(TurnUpdate::ToolCallDelta {
                            tool_call_id,
                            delta,
                        })
                        .await;
                    }
                    Some(Ok(ChatChunk::ToolCallEnd { .. })) => {}
                    // Providers that report usage win over the estimate: these
                    // are the real billed tokens and go straight into the
                    // session counters (§12).
                    Some(Ok(ChatChunk::Usage {
                        input_tokens,
                        output_tokens,
                    })) => {
                        usage.add(input_tokens as u64, output_tokens as u64);
                    }
                    Some(Ok(ChatChunk::Done)) => {
                        finish = Some(if calls.is_empty() {
                            FinishReason::Stop
                        } else {
                            FinishReason::ToolCalls
                        });
                    }
                },
            }
        }

        if let Some(e) = failed {
            let retryable = e.retryable();
            return AttemptOutcome::Failed {
                error: llm_error_info(&e, retryable),
                partial: text,
                retryable,
            };
        }

        let tool_calls = calls
            .into_iter()
            .map(|(tool_call_id, name, args)| ToolCallRef {
                tool_call_id,
                name,
                arguments: parse_args_loose(&args),
            })
            .collect();
        AttemptOutcome::Ok {
            text,
            tool_calls,
            finish: finish.unwrap_or(FinishReason::Stop),
        }
    }

    async fn emit_attempt(
        &self,
        rec: &mut TurnRecorder<'_>,
        attempt_no: u32,
        status: AttemptStatus,
        partial: &str,
        error: Option<&ErrorInfo>,
    ) -> Result<(), LoopError> {
        rec.emit(EventPayload::AssistantAttempt(AssistantAttemptPayload {
            message_id: MessageId::new(),
            attempt_no,
            status,
            // Only text that really streamed in is recorded, and never as an
            // assistant message (§22 "不虚构历史").
            partial: (!partial.is_empty()).then(|| Content::text(partial.to_string())),
            error: error.cloned(),
        }))
        .await?;
        Ok(())
    }
}

/// How the LLM part of a step ended, after the retry policy was applied.
pub(crate) enum StepOutcome {
    Answer {
        text: String,
        tool_calls: Vec<ToolCallRef>,
        finish: FinishReason,
    },
    /// The caller cancelled; an `assistant/attempt@1(cancelled)` is already in
    /// the log for whatever partial output existed.
    Cancelled,
    /// The model failed and no retry is left.
    Failed { error: ErrorInfo },
}

/// Result of a single request to the adapter, before the retry decision.
enum AttemptOutcome {
    Ok {
        text: String,
        tool_calls: Vec<ToolCallRef>,
        finish: FinishReason,
    },
    Failed {
        error: ErrorInfo,
        partial: String,
        retryable: bool,
    },
    Cancelled {
        partial: String,
    },
}
