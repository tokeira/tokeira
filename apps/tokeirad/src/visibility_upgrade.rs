//! Daemon-only storage commands extend the shared server CLI without adding
//! options to a server configuration or the deployment tools.

use clap::{Args, CommandFactory, FromArgMatches, Subcommand};
use tokeira_config::Cli;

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
    /// Print the read-only inventory and review digest as JSON.
    Plan,
    /// Resume or apply the reviewed plan, with every writer stopped.
    Apply {
        /// Exact digest printed by plan.
        #[arg(long)]
        plan_digest: String,
        /// Every writer, including embedded processes, has been stopped.
        #[arg(long, required = true)]
        confirm_stopped_writers: bool,
    },
}

fn command() -> clap::Command {
    Cli::command().mut_subcommand("storage", |storage| {
        storage.subcommand(VisibilityUpgrade::augment_args(
            clap::Command::new("visibility-upgrade")
                .about("Upgrade visibility attributes and restore Text from authoritative state"),
        ))
    })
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
        let approval = match self.command {
            Action::Plan => None,
            Action::Apply {
                plan_digest,
                confirm_stopped_writers,
            } => Some((plan_digest, confirm_stopped_writers)),
        };
        tokeira_engine::run_visibility_upgrade(&self.config, approval).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn visibility_apply_requires_digest_and_explicit_shutdown() {
        let prefix = [
            "tokeirad",
            "storage",
            "visibility-upgrade",
            "--config",
            "file:maintenance.toml",
        ];
        for args in [
            vec!["apply"],
            vec!["apply", "--plan-digest", "x"],
            vec!["apply", "--confirm-stopped-writers"],
        ] {
            assert!(
                command()
                    .try_get_matches_from(prefix.into_iter().chain(args))
                    .is_err()
            );
        }
        for args in [
            vec!["plan"],
            vec!["apply", "--plan-digest", "x", "--confirm-stopped-writers"],
        ] {
            let matches = command()
                .try_get_matches_from(prefix.into_iter().chain(args))
                .unwrap();
            let upgrade = matches
                .subcommand_matches("storage")
                .unwrap()
                .subcommand_matches("visibility-upgrade")
                .unwrap();
            assert_eq!(
                VisibilityUpgrade::from_arg_matches(upgrade).unwrap().config,
                "file:maintenance.toml"
            );
        }
        let args = command()
            .try_get_matches_from(["tokeirad", "storage", "outbound-recovery", "plan"])
            .unwrap();
        Cli::from_arg_matches(&args).unwrap();
    }
}
