//! Daemon-only storage commands extend the shared server CLI without adding
//! options to a server configuration or the deployment tools.

use std::path::PathBuf;

use clap::{Args, CommandFactory, FromArgMatches, Subcommand};
use tokeira_config::Cli;
use tokeira_engine::VisibilityCommand;

#[derive(Debug, Args)]
pub(super) struct VisibilityUpgrade {
    /// Ordinary DSQL server configuration locator.
    #[arg(long)]
    config: String,
    #[command(subcommand)]
    command: Action,
}

#[derive(Debug, Subcommand)]
enum Action {
    /// Print as JSON whether the upgrade is complete and which runs it couldn't restore.
    Status,
    /// Repair runs that the upgrade couldn't restore, once their data is back.
    Repair {
        #[command(subcommand)]
        command: Repair,
    },
}

#[derive(Debug, Subcommand)]
enum Repair {
    /// Print as JSON what a repair would do, and its digest. Writes nothing.
    Plan {
        /// JSON array of runs, as status prints them.
        #[arg(long)]
        runs: PathBuf,
    },
    /// Do a planned repair.
    Apply {
        /// The file that was planned.
        #[arg(long)]
        runs: PathBuf,
        /// Exact digest printed by plan.
        #[arg(long)]
        plan_digest: String,
    },
}

impl From<Action> for VisibilityCommand {
    fn from(action: Action) -> Self {
        match action {
            Action::Status => Self::Status,
            Action::Repair {
                command: Repair::Plan { runs },
            } => Self::PlanRepair { runs },
            Action::Repair {
                command: Repair::Apply { runs, plan_digest },
            } => Self::ApplyRepair { runs, plan_digest },
        }
    }
}

fn command() -> clap::Command {
    Cli::command().subcommand(
        clap::Command::new("storage")
            .about("Inspect and repair durable storage")
            .subcommand_required(true)
            .subcommand(VisibilityUpgrade::augment_args(
                clap::Command::new("visibility-upgrade")
                    .about("Watch the visibility upgrade and repair what it couldn't restore"),
            )),
    )
}

pub(super) fn parse() -> Result<Cli, VisibilityUpgrade> {
    let matches = command().get_matches();
    if let Some(upgrade) = matches
        .subcommand_matches("storage")
        .and_then(|storage| storage.subcommand_matches("visibility-upgrade"))
    {
        return Err(VisibilityUpgrade::from_arg_matches(upgrade).unwrap_or_else(|e| e.exit()));
    }
    Ok(Cli::from_arg_matches(&matches).unwrap_or_else(|e| e.exit()))
}

impl VisibilityUpgrade {
    pub(super) async fn run(self) -> anyhow::Result<()> {
        tokeira_engine::run_visibility_upgrade(&self.config, self.command.into()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(args: &[&str]) -> Result<VisibilityUpgrade, clap::Error> {
        let prefix = [
            "tokeirad",
            "storage",
            "visibility-upgrade",
            "--config",
            "file:maintenance.toml",
        ];
        let matches =
            command().try_get_matches_from(prefix.into_iter().chain(args.iter().copied()))?;
        VisibilityUpgrade::from_arg_matches(
            matches
                .subcommand_matches("storage")
                .unwrap()
                .subcommand_matches("visibility-upgrade")
                .unwrap(),
        )
    }

    #[test]
    fn a_repair_needs_its_runs_and_an_apply_the_digest() {
        for args in [
            &[][..],
            &["repair"],
            &["repair", "plan"],
            &["repair", "apply", "--runs", "runs.json"],
            &["repair", "apply", "--plan-digest", "x"],
            // The upgrade itself is no command: nodes run it while they serve.
            &["plan"],
            &["apply", "--plan-digest", "x"],
        ] {
            assert!(parsed(args).is_err(), "{args:?}");
        }
        let runs = || PathBuf::from("runs.json");
        for (args, expected) in [
            (&["status"][..], VisibilityCommand::Status),
            (
                &["repair", "plan", "--runs", "runs.json"],
                VisibilityCommand::PlanRepair { runs: runs() },
            ),
            (
                &[
                    "repair",
                    "apply",
                    "--runs",
                    "runs.json",
                    "--plan-digest",
                    "x",
                ],
                VisibilityCommand::ApplyRepair {
                    runs: runs(),
                    plan_digest: "x".into(),
                },
            ),
        ] {
            let upgrade = parsed(args).unwrap();
            assert_eq!(upgrade.config, "file:maintenance.toml");
            assert_eq!(VisibilityCommand::from(upgrade.command), expected);
        }
    }

    #[test]
    fn the_retired_storage_command_is_unknown() {
        let error = command()
            .try_get_matches_from(["tokeirad", "storage", "outbound-recovery", "plan"])
            .unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::InvalidSubcommand);
    }
}
