//! What workers have answered to workflow tasks, and what others can have heard because of it.
//!
//! An answer is noted when it is sent, with each server that it is sent to. A worker that fails
//! its task or never answers leaves nothing here, whatever it had in mind. So nobody can have
//! heard of the end of an update that no worker has sent, and no child can go by a close policy
//! that no worker has asked for.

use tokeira_kernel::{ParentClosePolicy, UpdateProtocolBody, WorkflowCommand};
use tokeira_types::{LogicalTaskSeq, RunKey, WorkflowTaskToken};

use super::history::{has_done, mistake_of, runs, task_of_child, waits_until};
use crate::testing::truth::{Version, Workflow};

/// A worker's answer to a workflow task: that it has done it.
#[derive(Debug)]
pub(super) struct Answered {
    pub(super) token: WorkflowTaskToken,
    given: Given,
    pub(super) commands: Vec<WorkflowCommand>,
    /// The numbers of the servers that it was sent to.
    servers: Vec<u64>,
}

/// The updates that a worker was given with its task. Another server doesn't know that it has
/// them.
#[derive(Clone, Debug)]
pub(super) struct Given {
    /// The number of the server that has given them.
    pub(super) by: u64,
    pub(super) updates: Vec<String>,
}

/// The call of a client that waits for an update.
#[derive(Clone, Copy, Debug)]
pub(super) struct Asked {
    /// The number of the server that was called.
    pub(super) of: u64,
    /// How many changes the store had when the call was sent. What a worker has said before that
    /// is no reason for its answer, for then the update had to come once more.
    pub(super) since: usize,
}

/// All answers.
#[derive(Debug, Default)]
pub(super) struct Answers(Vec<Answered>);

impl Answered {
    /// What it says of the update `id`.
    fn of_update(&self, id: &str) -> impl Iterator<Item = &UpdateProtocolBody> {
        let bodies = self.commands.iter().filter_map(|command| match command {
            WorkflowCommand::ProtocolMessage { body, .. } => Some(body),
            _ => None,
        });
        bodies.filter(move |body| match body {
            UpdateProtocolBody::Accepted { update_id, .. }
            | UpdateProtocolBody::Completed { update_id, .. }
            | UpdateProtocolBody::Rejected { update_id, .. } => update_id == id,
            body => panic!("no worker of a workload sends {body:?}"),
        })
    }

    /// Whether it ends the update `id` as `is_so` says.
    fn ends(&self, id: &str, is_so: impl Fn(&UpdateProtocolBody) -> bool) -> bool {
        self.of_update(id).any(is_so)
    }

    /// Whether the worker was given the update `id` and has nothing to say of it.
    fn ignores(&self, id: &str) -> bool {
        self.given.has(id) && self.of_update(id).next().is_none()
    }
}

impl Given {
    fn has(&self, id: &str) -> bool {
        self.updates.iter().any(|given| given == id)
    }
}

impl Answers {
    /// A worker sends an answer to the server number `to`.
    pub(super) fn add(
        &mut self,
        to: u64,
        token: &WorkflowTaskToken,
        given: &Given,
        commands: &[WorkflowCommand],
    ) {
        if let Some(again) = self.0.iter_mut().find(|it| it.token == *token) {
            again.servers.push(to);
            return;
        }
        self.0.push(Answered {
            token: token.clone(),
            given: given.clone(),
            commands: commands.to_vec(),
            servers: vec![to],
        });
    }

    /// Those to tasks of `run`.
    fn of(&self, run: RunKey) -> impl Iterator<Item = &Answered> {
        self.0.iter().filter(move |it| it.token.run_key == run)
    }

    /// Whether a worker has ended the update `id` of `run` as `is_so` says.
    pub(super) fn has_ended(
        &self,
        run: RunKey,
        id: &str,
        is_so: impl Fn(&UpdateProtocolBody) -> bool,
    ) -> bool {
        self.of(run).any(|it| it.ends(id, &is_so))
    }

    /// Whether the client that has `asked` for the update `id` can hear at `version` of `it` that a
    /// worker has refused it, and that `is_so`. History never hears of that, so only the server
    /// knows it that has had the answer.
    pub(super) fn has_refused(
        &self,
        (it, version): (&Workflow, &Version),
        asked: Asked,
        id: &str,
        is_so: impl Fn(&UpdateProtocolBody) -> bool,
    ) -> bool {
        self.taken((it, version), asked, id)
            .any(|answer| answer.ends(id, &is_so))
    }

    /// Whether the client that has `asked` for the update `id` can hear at `version` of `it` that a
    /// worker had it and has said nothing of it.
    pub(super) fn has_ignored(
        &self,
        (it, version): (&Workflow, &Version),
        asked: Asked,
        id: &str,
    ) -> bool {
        self.taken((it, version), asked, id)
            .any(|answer| answer.ignores(id))
    }

    /// The answers to tasks of `it` that the server has taken by the time of `version`, if each has
    /// ended the wait of the update `id` that was `asked` for.
    fn taken<'a>(
        &'a self,
        (it, version): (&'a Workflow, &'a Version),
        asked: Asked,
        id: &'a str,
    ) -> impl Iterator<Item = &'a Answered> {
        let during = asked.since + 1..=version.order;
        self.of(it.state().run_key).filter(move |answer| {
            answer.servers.contains(&asked.of)
                && !runs(&version.state, &answer.token)
                && has_done(it, version, &answer.token, &answer.commands)
                && waits_until(it, &during, &answer.token, id)
        })
    }

    /// Whether the server has let go of the update `id` of `it`, which was `asked` for, because it
    /// couldn't take a worker's answer. `was_given` says whether it had given that worker the
    /// update. If it hadn't, the update was there while the worker had the task.
    ///
    /// v1.32.0 drops both, and only the client of the second one sends it again
    /// (`respondworkflowtaskcompleted/api.go:486-492`, `update/abort_reason.go:86-103` @
    /// v1.32.0). No other end of a task touches its updates.
    pub(super) fn has_let_go(
        &self,
        it: &Workflow,
        asked: Asked,
        id: &str,
        was_given: bool,
    ) -> bool {
        let during = asked.since + 1..=it.now().order;
        let mut answers = self.of(it.state().run_key);
        answers.any(|answer| {
            answer.servers.contains(&asked.of)
                && mistake_of(it, &answer.token, &answer.commands).is_some()
                && (answer.given.by == asked.of && answer.given.has(id)) == was_given
                && waits_until(it, &during, &answer.token, id)
        })
    }

    /// Whether a worker has said what has come of the task `task` of `it`.
    pub(super) fn explain(&self, it: &Workflow, task: LogicalTaskSeq) -> bool {
        self.to(it, task)
            .is_some_and(|answer| has_done(it, it.now(), &answer.token, &answer.commands))
    }

    /// The answer to the task `task` of `it`. Each attempt is a task of its own here.
    fn to(&self, it: &Workflow, task: LogicalTaskSeq) -> Option<&Answered> {
        let mut answers = self.of(it.state().run_key);
        answers.find(|answer| answer.token.logical_seq == task)
    }

    /// What a worker has asked to become of the child that `it` starts with its event `asked`, once
    /// `it` closes. `None` if no worker has asked for that child.
    pub(super) fn policy(&self, it: &Workflow, asked: i64) -> Option<ParentClosePolicy> {
        // The events of an answer are in the order of its commands.
        let (task, nth) = task_of_child(it, asked)?;
        let commands = &self.to(it, task)?.commands;
        let mut policies = commands.iter().filter_map(|command| match command {
            WorkflowCommand::StartChildWorkflow {
                parent_close_policy,
                ..
            } => Some(*parent_close_policy),
            _ => None,
        });
        policies.nth(nth)
    }
}
