//! Worker programs describe choices without implementing workflow semantics.
//! Upstream commands retain their complete wire shape; wait/cancel choices belong
//! to the worker and are never added to a server request.
use crate::rpc::{RpcRequest, from_proto_json, proto_json};
use prost::Message;
use serde::{Deserialize, Serialize, de::Error as _, ser::Error as _};
use tokeira_proto::{
    common, failure,
    public::temporal::api::{command::v1::Command, protocol::v1::Message as ProtocolMessage},
};

/// A protobuf type whose descriptor name is explicit at the serialization boundary.
pub trait NamedMessage: Message + Default {
    /// Fully qualified upstream message name.
    const NAME: &'static str;
}
macro_rules! named {
    ($ty:ty, $name:literal) => {
        impl NamedMessage for $ty {
            const NAME: &'static str = $name;
        }
    };
}
named!(Command, "temporal.api.command.v1.Command");
named!(ProtocolMessage, "temporal.api.protocol.v1.Message");
named!(common::Payloads, "temporal.api.common.v1.Payloads");
named!(failure::Failure, "temporal.api.failure.v1.Failure");

/// Strict protobuf JSON around an unchanged upstream message type.
#[derive(Clone, Debug, PartialEq)]
pub struct Proto<T>(
    /// The original typed wire message.
    pub T,
);
impl<T: NamedMessage> Serialize for Proto<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        proto_json(&self.0, T::NAME)
            .map_err(S::Error::custom)?
            .serialize(serializer)
    }
}
impl<'de, T: NamedMessage> Deserialize<'de> for Proto<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        from_proto_json(serde_json::Value::deserialize(deserializer)?, T::NAME)
            .map(Self)
            .map_err(D::Error::custom)
    }
}

/// Interpreted worker instructions, retained without execution by the record layer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Program {
    /// Instructions in deterministic worker order.
    pub instructions: Vec<Instruction>,
}

/// Worker-side waiting and cancellation timing for every command kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommandMode {
    /// Wait for the lifecycle's terminal result.
    WaitCompletion,
    /// Wait only for the server-recorded start.
    WaitStart,
    /// Continue while retaining the lifecycle for late events.
    Abandon,
    /// Cancel before the server-recorded start.
    CancelBeforeStart,
    /// Cancel after start.
    CancelAfterStart,
    /// Exercise cancellation after completion.
    CancelAfterCompletion,
}

/// Cancellation policy is worker state, separate from command wire fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CancellationMode {
    /// Send a request without waiting for completion.
    TryCancel,
    /// Wait for terminal cancellation/completion.
    WaitCompletion,
    /// Retain the lifecycle without sending cancellation.
    Abandon,
    /// Child workflows may wait for the cancel-requested event.
    WaitCancelRequested,
}

/// A command with its independent worker choices and attempt program.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProgramCommand {
    /// Logical command identity, usable by a later wait.
    pub key: String,
    /// Activities, timers, children/parent-close policy, external signals/cancels,
    /// Nexus, upserts, memo, markers, continue-as-new and all closures use upstream commands.
    pub command: Proto<Command>,
    /// Waiting or cancellation timing.
    pub mode: CommandMode,
    /// Activity/child cancellation policy.
    pub cancellation: CancellationMode,
    /// Explicit activity attempt outcomes in order.
    pub attempts: Vec<ActivityAttempt>,
    /// Nexus handler calls: start/signal/update/query/signal-with-start or activity start.
    pub nexus_handler: Vec<RpcRequest>,
}

/// An activity attempt may deliberately remain unanswered.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum ActivityAttempt {
    /// Return success payloads.
    Complete {
        /// Result payloads.
        result: Proto<common::Payloads>,
    },
    /// Fail with explicit retryability and optional next retry delay.
    Fail {
        /// Upstream failure, including application details.
        failure: Box<Proto<failure::Failure>>,
        /// Worker requests a non-retryable failure.
        non_retryable: bool,
        /// Override in nanoseconds when supplied.
        next_retry_delay_ns: Option<u64>,
    },
    /// Persist heartbeat details and cease responding.
    HeartbeatThenStop {
        /// Ordered heartbeat payloads.
        heartbeats: Vec<Proto<common::Payloads>>,
    },
    /// Continue an attempt despite a cancellation response.
    IgnoreCancellation {
        /// Outcome after ignoring cancellation.
        outcome: Box<ActivityAttempt>,
    },
    /// Hold until its finite scenario lifetime ends.
    NeverAnswer {},
}

/// Programs can emit a batch in one workflow task, wait, and answer protocol inputs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum Instruction {
    /// Emit several commands at one workflow-task boundary.
    Commands {
        /// Ordered command batch.
        commands: Vec<ProgramCommand>,
    },
    /// Wait for a named external signal.
    WaitSignal {
        /// Upstream signal name.
        name: String,
    },
    /// Wait for all named outstanding commands, including abandoned lifecycles.
    WaitAll {
        /// Previously declared command keys.
        commands: Vec<String>,
    },
    /// Accept, reject or complete an update with explicit protocol message data.
    Update {
        /// Protocol responses in order.
        messages: Vec<Proto<ProtocolMessage>>,
    },
    /// Query response chosen from the program's replayed state.
    Query {
        /// Query type/name.
        name: String,
        /// Constant data or a value selected from replayed state.
        result: QueryValue,
    },
}

/// Query data can select replayed results without embedding executable code.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum QueryValue {
    /// A constant response, independent of execution progress.
    Literal {
        /// Upstream result payloads.
        payloads: Proto<common::Payloads>,
    },
    /// The result retained for a completed command in replayed state.
    CommandResult {
        /// Logical command key from the program.
        command: String,
    },
    /// The most recently replayed payloads for a named signal.
    LastSignal {
        /// Signal name from workflow history.
        name: String,
    },
}
