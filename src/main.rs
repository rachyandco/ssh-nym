mod client;
mod protocol;
mod server;
mod tunnel;

use std::path::PathBuf;

use anyhow::Context;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "ssh-nym",
    about = "SSH over the Nym mixnet — privacy-preserving SSH tunnelling",
    version
)]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the server: expose a local sshd through a Nym mixnet address.
    Server {
        /// Address of the local SSH daemon to forward connections to.
        #[arg(long, default_value = "127.0.0.1:22")]
        sshd_addr: String,

        /// Directory for storing the persistent Nym identity.
        /// Defaults to $XDG_DATA_HOME/ssh-nym (or ~/.local/share/ssh-nym).
        #[arg(long)]
        storage_dir: Option<PathBuf>,
    },

    /// Connect: open a Nym tunnel to a server and proxy stdin/stdout.
    ///
    /// Use this as a ProxyCommand in your SSH config:
    ///
    ///   Host my-server
    ///       ProxyCommand ssh-nym connect <SERVER_NYM_ADDRESS>
    Connect {
        /// The server's Nym address (printed when you start the server).
        server_addr: String,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialise logging.  Set RUST_LOG=debug for verbose output.
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_writer(std::io::stderr) // don't pollute stdout (used by ProxyCommand)
        .init();

    let cli = Cli::parse();

    match cli.command {
        Cmd::Server {
            sshd_addr,
            storage_dir,
        } => {
            let dir = match storage_dir {
                Some(d) => d,
                None => default_storage_dir()?,
            };
            std::fs::create_dir_all(&dir)
                .with_context(|| format!("Cannot create storage dir {}", dir.display()))?;
            server::run(&sshd_addr, dir).await
        }

        Cmd::Connect { server_addr } => client::run(&server_addr).await,
    }
}

fn default_storage_dir() -> anyhow::Result<PathBuf> {
    let base = dirs::data_local_dir()
        .or_else(|| dirs::home_dir().map(|h| h.join(".local").join("share")))
        .context("Cannot determine data directory")?;
    Ok(base.join("ssh-nym"))
}
