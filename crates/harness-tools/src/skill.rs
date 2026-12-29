//! Skills → tools bridge (§11 / M7 B3): every enabled skill is offered to the
//! model as a `SkillTool` whose only job is to hand back the skill's Markdown
//! body. It writes nothing, so it needs no sandbox, declares no diff targets and
//! is never dangerous.
//!
//! The skill's authority is *not* this tool. Invoking it runs through the same
//! §23 pipeline as any other tool (so §13 approval applies under a
//! `RequireConfirm` policy), and the actual side effects the skill wants happen
//! when the model, having read the returned instructions, calls its own
//! authorised tools — which flow through the pipeline and the §32 attribution
//! chain unchanged. `SkillMeta::allowed_tools` bounds which tools a skill may
//! drive; that comparison is the caller's capability gate, and the loop tags the
//! invocation with `skill/invoked@1` so a reader can attribute the turn's later
//! changes back to the skill.

use std::sync::Arc;

use async_trait::async_trait;
use harness_core::skill::Skill;
use serde_json::{json, Value as JsonValue};

use crate::registry::{ToolName, ToolRegistry};
use crate::tool::{Tool, ToolContext, ToolOutput, ToolResult, ToolSchema};

/// A skill surfaced as an invocable tool. `run` returns the body verbatim.
#[derive(Debug, Clone)]
pub struct SkillTool {
    skill: Skill,
}

impl SkillTool {
    pub fn new(skill: Skill) -> Self {
        Self { skill }
    }

    /// The skill this tool stands for (id, name, frontmatter), so a caller can
    /// correlate a returned body with the registry entry it came from.
    pub fn skill(&self) -> &Skill {
        &self.skill
    }
}

#[async_trait]
impl Tool for SkillTool {
    fn schema(&self) -> ToolSchema {
        let description = if self.skill.description.trim().is_empty() {
            format!("Load the '{}' skill instructions", self.skill.name)
        } else {
            self.skill.description.clone()
        };
        ToolSchema {
            name: ToolName::new(self.skill.name.clone()),
            description,
            // Invoking the skill *is* the request; it takes no arguments.
            parameters: json!({"type": "object", "properties": {}, "additionalProperties": false}),
            // A skill only returns text: it never executes, so no sandbox and no
            // dangerous flag — the capability stage lets it through by default and
            // the pipeline's approval stage is what a `RequireConfirm` policy acts on.
            dangerous: false,
            needs_sandbox: false,
            network: false,
        }
    }

    async fn run(&self, _ctx: &ToolContext<'_>, _args: JsonValue) -> ToolResult {
        Ok(ToolOutput::text(self.skill.body.clone(), false))
    }
}

/// Register one [`SkillTool`] per *enabled* skill from `skills` into `tools`.
///
/// A skill whose name already belongs to a registered tool is skipped (warned),
/// never allowed to shadow a built-in: name is how the model and the loop's
/// `skill/invoked@1` tagging address a skill, so two tools on one name would be
/// ambiguous. Returns the names actually added, in registry (id) order.
pub fn register_skill_tools(
    tools: &mut ToolRegistry,
    skills: &harness_core::skill::SharedSkillRegistry,
) -> Vec<ToolName> {
    // Short synchronous read lock, cloned out before any use: the guard never
    // crosses an `await` (`ToolRegistry::register` is sync), mirroring the
    // `SharedRegistry` discipline elsewhere in this crate.
    let guard = skills.read().unwrap_or_else(|e| e.into_inner());
    let mut added = Vec::new();
    for skill in guard.enabled() {
        let name = ToolName::new(skill.name.clone());
        if tools.get(&name).is_some() {
            tracing::warn!(
                tool = %name,
                skill = %skill.id,
                "a skill shadowed an existing tool name; it was not registered (§11 B3)"
            );
            continue;
        }
        let tool: Arc<dyn Tool> = Arc::new(SkillTool::new(skill.clone()));
        if tools.register(tool).is_ok() {
            added.push(name);
        }
    }
    added
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::{run as run_pipeline, Pipeline, ToolStatus};
    use crate::registry::shared_registry;
    use harness_core::ids::ScopeId;
    use harness_core::loop_engine::ToolInvoker;
    use harness_core::skill::{shared_skill_registry, SkillMeta, SkillRegistry};
    use serde_json::json;
    use std::path::PathBuf;

    fn skill(name: &str, body: &str, enabled: bool) -> Skill {
        let mut s = Skill::from_filesystem(
            SkillMeta {
                name: name.into(),
                description: format!("{name} skill"),
                ..Default::default()
            },
            body,
            PathBuf::from("/skill"),
            ScopeId::default_local(),
        );
        s.enabled = enabled;
        s
    }

    #[test]
    fn the_tool_takes_the_skill_name_and_returns_its_body() {
        let tool = SkillTool::new(skill("polish", "STEP 1: refine", true));
        let schema = tool.schema();
        assert_eq!(schema.name.as_str(), "polish");
        assert_eq!(schema.description, "polish skill");
        // A text-only tool must not force the caller through a sandbox.
        assert!(!schema.dangerous && !schema.needs_sandbox);
    }

    #[test]
    fn an_empty_description_falls_back_to_a_load_hint() {
        let s = Skill::from_filesystem(
            SkillMeta {
                name: "bare".into(),
                description: "   ".into(),
                ..Default::default()
            },
            "body",
            PathBuf::from("/bare"),
            ScopeId::default_local(),
        );
        let schema = SkillTool::new(s).schema();
        assert!(schema.description.contains("Load the 'bare' skill"));
    }

    #[tokio::test]
    async fn a_skill_tool_runs_through_the_pipeline_and_returns_its_body() {
        let mut registry = ToolRegistry::new();
        registry
            .register(Arc::new(SkillTool::new(skill(
                "polish",
                "STEP 1: refine",
                true,
            ))))
            .unwrap();
        let pipeline = Pipeline::new(std::env::temp_dir());
        let rec = run_pipeline(&registry, &pipeline, &ToolName::new("polish"), json!({}))
            .await
            .expect("a non-dangerous skill tool passes capability by default");
        assert_eq!(rec.status, ToolStatus::Ok);
        assert_eq!(rec.output.as_str(), "STEP 1: refine");
    }

    #[tokio::test]
    async fn an_invoker_dispatches_a_skill_tool_like_any_other() {
        let mut registry = ToolRegistry::new();
        registry
            .register(Arc::new(SkillTool::new(skill(
                "summarize",
                "SUMMARY INSTRUCTIONS",
                true,
            ))))
            .unwrap();
        let inv = crate::invoker::RegistryInvoker::new(
            shared_registry(registry),
            std::env::temp_dir(),
            None,
        );
        assert!(inv.has_tool("summarize"));
        let out = inv.invoke("summarize", json!({})).await;
        assert_eq!(out.content, "SUMMARY INSTRUCTIONS");
    }

    #[test]
    fn registration_offers_only_enabled_skills_and_never_shadows_a_builtin() {
        let mut skills = SkillRegistry::new();
        skills.insert(skill("polish", "b1", true));
        skills.insert(skill("hidden", "b2", false));
        // A skill named like a built-in must not displace the real tool.
        skills.insert(skill("fs.read", "b3", true));
        let shared = shared_skill_registry(skills);

        let mut tools = crate::default_registry();
        let added = register_skill_tools(&mut tools, &shared);

        assert_eq!(
            added.iter().map(|n| n.to_string()).collect::<Vec<_>>(),
            vec!["polish".to_string()],
            "only the newly-addable enabled skill is registered"
        );
        assert!(tools.get(&ToolName::new("polish")).is_some());
        assert!(
            tools.get(&ToolName::new("hidden")).is_none(),
            "a disabled skill contributes no tool"
        );
        // fs.read is still the built-in, not the skill's body.
        let fs_read = tools.get(&ToolName::new("fs.read")).unwrap();
        assert!(
            !fs_read.schema().description.contains("fs.read skill"),
            "the shadowing skill was skipped, the built-in survived"
        );
    }
}
