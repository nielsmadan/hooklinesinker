use crate::protocol::Agent;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "hooklinesinker",
    version,
    about = "Own agent status hooks and serve normalized session state"
)]
pub(super) struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub(super) enum Command {
    #[command(about = "Ingest one agent hook event from stdin")]
    Ingest {
        #[arg(long, help = "Agent that emitted the hook")]
        agent: Agent,
        #[arg(long, help = "Native agent event name")]
        event: String,
    },
    #[command(
        about = "List running sessions, refresh tmux terminals, retain one, or delete every session record"
    )]
    Sessions {
        #[arg(long, global = true, help = "Emit the versioned JSON envelope")]
        json: bool,
        #[command(subcommand)]
        command: Option<SessionsCommand>,
    },
    #[command(about = "List registered consumers")]
    Consumers {
        #[arg(long, help = "Emit the versioned JSON envelope")]
        json: bool,
    },
    #[command(about = "Check installation, hook, and state health")]
    Doctor {
        #[arg(long, help = "Emit the versioned JSON envelope")]
        json: bool,
    },
    #[command(about = "Print binary and protocol versions")]
    Version {
        #[arg(long, help = "Emit the versioned JSON envelope")]
        json: bool,
    },
    #[command(about = "Register a consumer and activate this binary")]
    Install {
        #[arg(long, help = "Consumer name")]
        consumer: String,
        #[arg(
            long,
            value_name = "URL",
            conflicts_with = "no_sink",
            help = "HTTP(S) event sink; omit to keep the registered one"
        )]
        sink: Option<String>,
        #[arg(long, help = "Clear the registered event sink")]
        no_sink: bool,
        #[arg(
            long,
            value_name = "PATH",
            conflicts_with = "no_executable",
            help = "Use this deployed binary as the active executable instead of a private copy; omit to keep the declared one"
        )]
        executable: Option<std::path::PathBuf>,
        #[arg(
            long,
            help = "Drop the declared executable and activate this binary as a private copy"
        )]
        no_executable: bool,
    },
    #[command(about = "Remove a registered consumer")]
    Uninstall {
        #[arg(long, help = "Registered consumer name")]
        consumer: String,
    },
    #[command(about = "Install, inspect, or remove agent hooks")]
    Hooks {
        #[command(subcommand)]
        command: HooksCommand,
    },
}

#[derive(Clone, Subcommand)]
pub(super) enum SessionsCommand {
    #[command(
        about = "Delete every session record, live, dead or retired; hooks and consumer registrations are kept"
    )]
    Reset,
    #[command(
        about = "Keep one live parallel Codex or Antigravity root past the age sweep until it ends, its process exits, or a competing root is recorded"
    )]
    Retain {
        #[arg(help = "Binding ID the launcher verified at worker readiness")]
        binding_id: String,
    },
    #[command(
        about = "Re-send live sessions on one tmux server to registered sinks with current terminal identity"
    )]
    RefreshTmux {
        #[arg(long, value_name = "PATH", help = "Exact tmux server socket path")]
        socket: String,
    },
}

#[derive(Clone, Copy, Subcommand)]
pub(super) enum HooksCommand {
    #[command(about = "Install canonical hooks for one agent")]
    Install {
        #[arg(long, help = "Agent whose hooks to install")]
        agent: Agent,
    },
    #[command(about = "Inspect hooks for one agent")]
    Status {
        #[arg(long, help = "Agent whose hooks to inspect")]
        agent: Agent,
        #[arg(long, help = "Emit the versioned JSON envelope")]
        json: bool,
    },
    #[command(about = "Remove owned hooks for one agent")]
    Uninstall {
        #[arg(long, help = "Agent whose hooks to remove")]
        agent: Agent,
    },
}
