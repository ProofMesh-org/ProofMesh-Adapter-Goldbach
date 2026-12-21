//! Deterministic synthetic replay. No wall clock, randomness, or network is used.

use crate::adapter::{
    Adapter, AdapterConfig, AdapterError, Effect, EventEnvelope, EventReceipt, GatewayFact,
    ProjectGrant, Writer,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub writer: Writer,
    #[serde(default)]
    pub config: Option<AdapterConfig>,
    pub steps: Vec<ScenarioStep>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ScenarioStep {
    Authorize { at_ms: u64, grant: ProjectGrant },
    Ingest { at_ms: u64, envelope: EventEnvelope },
    Fact { at_ms: u64, fact: GatewayFact },
    Takeover { at_ms: u64, next: Writer },
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum StepOutput {
    Authorize { at_ms: u64 },
    Ingest { receipt: EventReceipt },
    Fact { effect: Effect },
    Takeover { at_ms: u64, writer: Writer },
}

#[derive(Clone, Debug, Serialize)]
pub struct ReplayReport {
    pub outputs: Vec<StepOutput>,
    pub state: Adapter,
}

pub fn run_scenario(scenario: Scenario) -> Result<ReplayReport, AdapterError> {
    let mut actor = scenario.writer.clone();
    let mut adapter = Adapter::new(actor.id.clone(), actor.epoch)?;
    if let Some(config) = scenario.config {
        adapter = adapter.try_with_config(config)?;
    }
    let mut outputs = Vec::with_capacity(scenario.steps.len());
    for step in scenario.steps {
        match step {
            ScenarioStep::Authorize { at_ms, grant } => {
                adapter.authorize_project(&actor, grant, at_ms)?;
                outputs.push(StepOutput::Authorize { at_ms });
            }
            ScenarioStep::Ingest { at_ms, envelope } => {
                let receipt = adapter.ingest(&actor, envelope, at_ms)?;
                outputs.push(StepOutput::Ingest { receipt });
            }
            ScenarioStep::Fact { at_ms, fact } => {
                let effect = adapter.record_fact(&actor, fact, at_ms)?;
                outputs.push(StepOutput::Fact { effect });
            }
            ScenarioStep::Takeover { at_ms, next } => {
                adapter.takeover(&actor, next.clone(), at_ms)?;
                actor = next.clone();
                outputs.push(StepOutput::Takeover {
                    at_ms,
                    writer: next,
                });
            }
        }
    }
    Ok(ReplayReport {
        outputs,
        state: adapter,
    })
}
