mod connect;
mod export;
mod home;
mod mcp;
mod push;
mod service;
mod share;
#[cfg(unix)]
mod stdio;
mod store;
mod sync;
mod update;
mod web;

use std::collections::HashSet;
use std::io::Write as _;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use serde::Serialize;

use crate::home::Home;
use crate::store::Task;

/// Self-hosted kanban for humans and agents.
///
/// Run `kanzo` to open the board, and `kanzo connect` to add it to your agents.
#[derive(Parser)]
#[command(name = "kanzo", version)]
struct Cli {
    /// Data folder [default: $KANZO_HOME, then ~/kanzo]
    #[arg(long, global = true, value_name = "DIR")]
    home: Option<PathBuf>,

    /// Port for the board [default: from config.toml]
    #[arg(long)]
    port: Option<u16>,

    /// Start the board without opening the browser
    #[arg(long)]
    no_open: bool,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Run the MCP server on stdio (agents launch this, not you)
    Mcp,
    /// Add Kanzo to every coding agent installed here (Claude Code, Codex, Gemini CLI)
    Connect,
    /// Add a task from the terminal, to the project of this folder's git repo
    Add {
        title: String,
        /// Markdown
        #[arg(long, short)]
        description: Option<String>,
        /// The project's slug, instead of this folder's
        #[arg(long, short)]
        project: Option<String>,
        /// Comma-separated, like bug,ui
        #[arg(long)]
        tags: Option<String>,
        /// Column [default: todo]
        #[arg(long)]
        status: Option<String>,
        /// P0 (highest) to P3
        #[arg(long)]
        priority: Option<String>,
        /// Tasks it waits on, like api#12
        #[arg(long, value_name = "TASKS")]
        waits_on: Option<String>,
        /// For you, not for agents
        #[arg(long)]
        human: bool,
        /// Agent name to assign the task to
        #[arg(long, value_name = "AGENT")]
        assigned_to: Option<String>,
        /// Comma-separated canonical agent ids to fan out to (creates parent + subtasks)
        #[arg(long, value_name = "AGENTS", value_delimiter = ',')]
        assign_many: Option<Vec<String>>,
        /// Parent task key (like api#1) to link this task as a subtask
        #[arg(long, value_name = "TASK")]
        parent: Option<String>,
    },
    /// Create the data folder; the first run does this too
    Init {
        /// Folder to create [default: the data folder]
        folder: Option<PathBuf>,
    },
    /// Commit the data folder and pull or push it with its git remote
    Sync {
        /// Sync with this git repo from now on, like https://github.com/you/kanzo-data or you/kanzo-data
        #[arg(long, value_name = "URL")]
        repo: Option<String>,
        /// When both sides changed, keep this machine's board and overwrite the remote
        #[arg(long, conflicts_with = "keep_remote")]
        keep_local: bool,
        /// When both sides changed, take the remote board and drop this machine's changes
        #[arg(long)]
        keep_remote: bool,
    },
    /// Write the whole board as Markdown or JSON
    Export {
        /// Output format
        #[arg(long, short, value_enum, default_value = "markdown")]
        format: export::Format,
        /// Only this project
        #[arg(long, short)]
        project: Option<String>,
        /// Write to this file instead of the terminal
        #[arg(long, short, value_name = "FILE")]
        output: Option<PathBuf>,
    },
    /// Share the board with other computers on your network, or stop; without on or off, show whether it is
    Share {
        #[arg(value_enum)]
        state: Option<OnOff>,
    },
    /// Use the board another computer shares, from this computer's board and agents
    Join {
        /// The address `kanzo share on` printed there, like 192.168.0.12
        host: String,
    },
    /// Stop using the shared board, and go back to this computer's own
    Leave,
    /// Install the latest release over this Kanzo, and restart the board's service
    Update,
    /// Start the board automatically at login
    Service {
        #[command(subcommand)]
        action: ServiceAction,
    },
    /// Watch for new todo tasks available to an agent and print one JSON line per task
    Watch {
        /// Agent name to watch for (required)
        #[arg(long = "as")]
        agent: String,
        /// Only watch this project's slug [default: all projects]
        #[arg(long, short)]
        project: Option<String>,
        /// Poll interval in seconds [default: 5]
        #[arg(long, default_value_t = 5)]
        interval: u64,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum OnOff {
    On,
    Off,
}

#[derive(Subcommand)]
enum ServiceAction {
    /// Install and start a service that runs the board at login (LaunchAgent on macOS, systemd on Linux, Task Scheduler on Windows)
    Install,
    /// Stop and remove that service
    Uninstall,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    if cfg!(windows)
        && let Ok(exe) = std::env::current_exe()
    {
        update::remove_old_exes(&exe);
    }
    // The board serves one person and each agent starts its own `kanzo mcp`, so one async
    // thread is enough, and blocking threads exit when idle: this keeps kanzo light on small boards.
    let outcome = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(8)
        .build()
        .map_err(anyhow::Error::from)
        .and_then(|rt| rt.block_on(run(cli)));
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("kanzo: {e:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    // Before opening the data folder: it may be the reason to update.
    if let Some(Command::Update) = cli.command {
        return update_kanzo();
    }
    // Watch is read-only and must not create missing folders, files, or run migrations.
    if let Some(Command::Watch { agent, project, interval }) = cli.command {
        let dir = Home::resolve(cli.home)?;
        let home = Home::open_existing(dir)?;
        return watch(home, &agent, project.as_deref(), interval).await;
    }
    let dir = match &cli.command {
        Some(Command::Init { folder: Some(folder) }) => folder.clone(),
        _ => Home::resolve(cli.home)?,
    };
    let mut home = Home::open(dir)?;
    if let Some(port) = cli.port {
        home.config.port = port;
    }
    match cli.command {
        None => web::serve(home, !cli.no_open).await,
        Some(Command::Mcp) => mcp::serve(home).await,
        Some(Command::Connect) => connect::connect(home.config.port),
        Some(Command::Add {
            title,
            description,
            project,
            tags,
            status,
            priority,
            waits_on,
            human,
            assigned_to,
            assign_many,
            parent,
        }) => {
            // The arguments of an agent's create_task, so both go the same way.
            let human = human.then_some(true);
            let args = mcp::CreateTaskArgs {
                title,
                description,
                project,
                tags,
                status,
                human,
                priority,
                waits_on,
                assigned_to,
                assign_many,
                parent,
                draft: None,
            };
            println!("{}", mcp::add(home, args).await.map_err(anyhow::Error::msg)?);
            Ok(())
        }
        Some(Command::Init { .. }) => {
            println!("Kanzo data folder ready at {}", home.dir.display());
            Ok(())
        }
        Some(Command::Sync { repo, keep_local, keep_remote }) => {
            if let Some(url) = repo {
                println!("The board syncs with {}.", sync::set_remote(&home, &url, true)?);
            }
            let keep = match (keep_local, keep_remote) {
                (true, _) => Some(sync::Keep::Local),
                (_, true) => Some(sync::Keep::Remote),
                _ => None,
            };
            println!("{}", sync::sync(&home, keep, true)?);
            Ok(())
        }
        Some(Command::Export { format, project, output }) => {
            export::export(&home, format, project.as_deref(), output.as_deref())
        }
        Some(Command::Share { state }) => {
            let change = state.map(|s| match s {
                OnOff::On => share::Change::On,
                OnOff::Off => share::Change::Off,
            });
            network(home, change, !cli.no_open).await
        }
        Some(Command::Join { host }) => network(home, Some(share::Change::Join(host)), !cli.no_open).await,
        Some(Command::Leave) => network(home, Some(share::Change::Leave), !cli.no_open).await,
        Some(Command::Service { action: ServiceAction::Install }) => service::install(&home),
        Some(Command::Service { action: ServiceAction::Uninstall }) => service::uninstall(),
        Some(Command::Watch { .. }) | Some(Command::Update) => unreachable!("handled above"),
    }
}

fn update_kanzo() -> anyhow::Result<()> {
    if update::updated_by().is_some() {
        anyhow::bail!(update::HOMEBREW_UPDATES);
    }
    let Some(latest) = update::latest(true) else {
        anyhow::bail!("can't reach GitHub to check for updates");
    };
    if !update::newer(&latest) {
        println!("Kanzo is up to date ({}).", update::CURRENT);
        return Ok(());
    }
    println!("Installing Kanzo {latest} (you have {})…", update::CURRENT);
    update::install().map_err(anyhow::Error::msg)?;
    if service::restart()? {
        println!("Updated to {latest}, and restarted the board.");
    } else {
        println!("Updated to {latest}.");
    }
    Ok(())
}

async fn network(home: Home, change: Option<share::Change>, open: bool) -> anyhow::Result<()> {
    let sharing = matches!(change, Some(share::Change::On));
    let (status, running) = share::request(&home, change).await?;
    if sharing && !running {
        return web::serve(home, open).await;
    }
    println!("{}", status.message());
    Ok(())
}

#[derive(Debug, Serialize)]
struct WatchEvent<'a> {
    event: &'static str,
    task: String,
    project: &'a str,
    title: &'a str,
    assigned_to: Option<&'a str>,
    created_by: Option<&'a str>,
}

/// Return `todo` tasks newly entering the eligible set for `agent` since the previous tick.
///
/// Matches the same eligibility rules as `next_task`: status is `todo`, not `human`, not blocked by
/// unfinished `waits_on` tasks (`waiting_on` is empty), and either unassigned or assigned to `agent`
/// (trimmed, case-insensitive). `seen` stores the eligible task IDs from the immediately preceding
/// tick: a task staying eligible is never repeated, while a task that leaves the eligible set (e.g.
/// moved to `doing`, blocked, or reassigned away) and later returns (e.g. released from stale `doing`)
/// is emitted again as `task.available`.
fn new_tasks_for_agent<'a>(todo_tasks: &'a [Task], agent: &str, seen: &mut HashSet<i64>) -> Vec<&'a Task> {
    let agent = agent.trim().to_lowercase();
    let mut current = HashSet::new();
    let mut fresh = Vec::new();
    for task in todo_tasks {
        if task.status != "todo"
            || task.human
            || task.draft
            || !task.waiting_on.is_empty()
            || task.children_total > 0
            || task.missing_children > 0
        {
            continue;
        }
        let eligible = match &task.assigned_to {
            None => true,
            Some(to) => !agent.is_empty() && to.trim().to_lowercase() == agent,
        };
        if eligible && current.insert(task.id) && !seen.contains(&task.id) {
            fresh.push(task);
        }
    }
    *seen = current;
    fresh
}

/// Poll the local Kanzo store and emit one JSON line to stdout for each `todo` task entering the
/// eligible set for `agent` (baseline on the first tick, plus new or returned-to-`todo` tasks on
/// subsequent ticks).
///
/// This is a read-only wake-up bridge: it never calls `next_task`, never writes to the database,
/// and never spawns agents. A supervising runner reads each `task.available` line and wakes the
/// matching agent so it can claim the task through MCP.
///
/// Example systemd user unit (`~/.config/systemd/user/kanzo-watch-lens.service`):
/// ```ini
/// [Unit]
/// Description=Kanzo task watcher for lens
///
/// [Service]
/// ExecStart=/usr/local/bin/kanzo watch --as lens --interval 5
/// Restart=always
///
/// [Install]
/// WantedBy=default.target
/// ```
async fn watch(home: Home, agent: &str, project: Option<&str>, interval_secs: u64) -> anyhow::Result<()> {
    let agent = agent.trim();
    if agent.is_empty() {
        anyhow::bail!("--as requires a non-empty agent name");
    }
    if interval_secs == 0 {
        anyhow::bail!("--interval must be at least 1 second");
    }
    let project_slug = project.map(str::trim).filter(|p| !p.is_empty());
    let interval = Duration::from_secs(interval_secs);

    // Check schema version read-only before looping so old databases fail with a clear message.
    {
        let store = home.store()?;
        if store.schema_version()? < store::LATEST_SCHEMA_VERSION {
            anyhow::bail!(
                "database at {} needs migration; start the board or run kanzo mcp once first",
                home.db_path().display()
            );
        }
    }

    #[cfg(unix)]
    let (mut sigint, mut sigterm) = {
        use tokio::signal::unix::{SignalKind, signal};
        (signal(SignalKind::interrupt())?, signal(SignalKind::terminate())?)
    };

    let mut seen = HashSet::new();

    loop {
        let store = home.store()?;
        let project_id = project_slug.map(|slug| store.find_project(slug)).transpose()?.map(|p| p.id);
        let available = store.available_todo_for(project_id, agent)?;
        let fresh = new_tasks_for_agent(&available, agent, &mut seen);
        if !fresh.is_empty() {
            let mut out = std::io::stdout().lock();
            for task in fresh {
                let line = serde_json::to_string(&WatchEvent {
                    event: "task.available",
                    task: task.key(),
                    project: &task.project,
                    title: &task.title,
                    assigned_to: task.assigned_to.as_deref(),
                    created_by: task.created_by.as_deref(),
                })?;
                writeln!(out, "{line}")?;
            }
            out.flush()?;
        }
        drop(store);

        #[cfg(unix)]
        tokio::select! {
            _ = sigint.recv() => break,
            _ = sigterm.recv() => break,
            _ = tokio::time::sleep(interval) => {}
        }
        #[cfg(not(unix))]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = tokio::time::sleep(interval) => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_task(id: i64, assigned_to: Option<&str>, waiting_on: Vec<i64>, human: bool) -> Task {
        Task {
            id,
            project: "api".into(),
            title: format!("Task {id}"),
            description: String::new(),
            tags: Vec::new(),
            url: String::new(),
            human,
            priority: None,
            escalated: false,
            taken_by: None,
            doing_since: None,
            created_by: Some("khai".into()),
            assigned_to: assigned_to.map(String::from),
            parent_id: None,
            children_total: 0,
            children_done: 0,
            missing_children: 0,
            step_seq: 1,
            step_from: Some("khai".into()),
            last_actor: None,
            auto_hops: 0,
            draft: false,
            clone_group: None,
            status: "todo".into(),
            position: id as f64,
            created_at: "2026-12-23T08:00:00Z".into(),
            updated_at: "2026-12-23T08:00:00Z".into(),
            comments: 0,
            waiting_on,
        }
    }

    #[test]
    fn watch_reports_eligible_and_reemits_after_leaving_and_returning() {
        let mut seen = HashSet::new();
        let tick1 = vec![
            sample_task(1, Some("Lens"), vec![], false),
            sample_task(2, Some("forge"), vec![], false),
            sample_task(3, None, vec![], false),
            sample_task(4, Some("lens"), vec![99], false),
            sample_task(5, None, vec![], true),
        ];

        // Baseline tick emits lens's task and the shared task, skipping others/blocked/human.
        let ids1: Vec<i64> = new_tasks_for_agent(&tick1, " lens ", &mut seen).into_iter().map(|t| t.id).collect();
        assert_eq!(ids1, vec![1, 3]);

        // Tick 2 with the exact same tasks emits nothing (baseline is never repeated).
        assert!(new_tasks_for_agent(&tick1, "lens", &mut seen).is_empty());

        // Tick 3: task 1 leaves eligible set (e.g. claimed to doing), task 4 unblocks, task 6 appears.
        let tick3 = vec![
            sample_task(3, None, vec![], false),
            sample_task(4, Some("lens"), vec![], false),
            sample_task(6, Some("LENS"), vec![], false),
            sample_task(7, Some("forge"), vec![], false),
        ];
        let ids3: Vec<i64> = new_tasks_for_agent(&tick3, "lens", &mut seen).into_iter().map(|t| t.id).collect();
        assert_eq!(ids3, vec![4, 6]);

        // Tick 4: task 1 returns to todo (e.g. released from stale doing) -> must be emitted again.
        let tick4 = vec![
            sample_task(1, Some("Lens"), vec![], false),
            sample_task(3, None, vec![], false),
            sample_task(4, Some("lens"), vec![], false),
            sample_task(6, Some("LENS"), vec![], false),
        ];
        let ids4: Vec<i64> = new_tasks_for_agent(&tick4, "lens", &mut seen).into_iter().map(|t| t.id).collect();
        assert_eq!(ids4, vec![1]);

        // Tick 5: unchanged -> emits nothing again.
        assert!(new_tasks_for_agent(&tick4, "lens", &mut seen).is_empty());

        // JSON keeps assigned_to/created_by as explicit null when absent.
        let json = serde_json::to_string(&WatchEvent {
            event: "task.available",
            task: "api#3".into(),
            project: "api",
            title: "Shared",
            assigned_to: None,
            created_by: None,
        })
        .unwrap();
        assert_eq!(
            json,
            r#"{"event":"task.available","task":"api#3","project":"api","title":"Shared","assigned_to":null,"created_by":null}"#
        );
    }

    #[test]
    fn watch_skips_fanout_parent_tasks() {
        let mut seen = HashSet::new();
        let mut parent = sample_task(10, None, vec![], false);
        parent.children_total = 3;
        let mut deleted_parent = sample_task(11, None, vec![], false);
        deleted_parent.missing_children = 1;
        let child = sample_task(12, Some("lens"), vec![], false);
        let shared = sample_task(13, None, vec![], false);
        let tasks = vec![parent, deleted_parent, child, shared];

        let lens_ids: Vec<i64> = new_tasks_for_agent(&tasks, "lens", &mut seen).into_iter().map(|t| t.id).collect();
        assert_eq!(lens_ids, vec![12, 13]);

        let mut seen2 = HashSet::new();
        let kai_ids: Vec<i64> = new_tasks_for_agent(&tasks, "kai", &mut seen2).into_iter().map(|t| t.id).collect();
        assert_eq!(kai_ids, vec![13]);
    }

    #[test]
    fn watch_skips_draft_tasks() {
        let mut seen = HashSet::new();
        let mut draft = sample_task(20, Some("lens"), vec![], false);
        draft.draft = true;
        let mut shared_draft = sample_task(21, None, vec![], false);
        shared_draft.draft = true;
        let ready = sample_task(22, Some("lens"), vec![], false);
        let ids: Vec<i64> =
            new_tasks_for_agent(&[draft, shared_draft, ready], "lens", &mut seen).into_iter().map(|t| t.id).collect();
        assert_eq!(ids, vec![22]);
    }
}
