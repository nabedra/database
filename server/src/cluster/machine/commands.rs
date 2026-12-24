//! `nabedra-db machine ...`: what `nabedra database serve`, `invite`, `join`, `machines` and
//! `leave` run, the same for the CLIs of both languages.
use super::{
    Failure, Outcome,
    files::{self, Files},
    host::{ANSWERS, Silence, ask},
    identity::Identity,
    join,
    members::{self, Invite, Machine, Members},
    serve,
    tls::{Expect, Service},
    token::{self, Token},
};
use crate::{
    cluster::member::NodeState,
    storage::{RuntimeStore, Storage},
};
use futures_util::StreamExt;
use nabedra_rt::time;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{IsTerminal, Read},
    net::SocketAddr,
    path::PathBuf,
    pin::pin,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

const MINUTE_MS: u64 = 60_000;
const DAY_MS: u64 = 24 * 60 * MINUTE_MS;

#[derive(Debug, clap::Args)]
pub struct Config {
    /// The configuration of this machine. Its key and the tokens of the database are next to it.
    #[arg(long, default_value = "nabedra-database.json")]
    config: PathBuf,
}

#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Run this machine: it takes queries, works on them and lets others in.
    #[command(override_usage = "nabedra database serve [OPTIONS]")]
    Serve {
        #[command(flatten)]
        config: Config,
        #[arg(long)]
        cluster_name: Option<String>,
        /// Begin again although some machines did not say that they stopped. What they had
        /// accepted and not finished is lost.
        #[arg(long)]
        cold_start: bool,
    },
    /// Print the two lines that add a new machine.
    #[command(override_usage = "nabedra database invite [OPTIONS]")]
    Invite {
        #[command(flatten)]
        config: Config,
        /// Let any number of machines in with one token, until --until.
        #[arg(long, requires = "until")]
        reusable: bool,
        /// When the token ends, in UTC: 2027-01-31 or 2027-01-31T18:00Z. Without it, in 15 minutes.
        #[arg(long)]
        until: Option<String>,
        /// End a token before its time, by the name that came with it.
        #[arg(long, value_name = "NAME", conflicts_with_all = ["reusable", "until"])]
        revoke: Option<String>,
    },
    /// Add this machine to a database.
    #[command(override_usage = "nabedra database join [OPTIONS] <MACHINE> --token-stdin")]
    Join {
        /// A machine of the database, such as 10.0.1.10:8000.
        machine: String,
        #[command(flatten)]
        config: Config,
        /// Read the token from the standard input, where no other program can see it.
        #[arg(long)]
        token_stdin: bool,
        /// Where the others reach this machine, if it is not the address it uses itself.
        #[arg(long)]
        address: Option<SocketAddr>,
    },
    /// Show the machines of the database.
    #[command(override_usage = "nabedra database machines [OPTIONS]")]
    Machines {
        #[command(flatten)]
        config: Config,
        #[arg(long)]
        json: bool,
    },
    /// Finish the work of this machine and take it out of the database.
    #[command(override_usage = "nabedra database leave [OPTIONS]")]
    Leave {
        #[command(flatten)]
        config: Config,
        /// Take out another machine, which may be gone for good.
        #[arg(long, value_name = "ID")]
        machine: Option<String>,
    },
}

pub async fn run(command: Command) -> ExitCode {
    let result = match command {
        Command::Serve {
            config,
            cluster_name,
            cold_start,
        } => serve::serve(&config.config, cluster_name, cold_start).await,
        Command::Invite {
            config,
            reusable,
            until,
            revoke,
        } => invite(&config, reusable, until, revoke).await,
        Command::Join {
            machine,
            config,
            token_stdin,
            address,
        } => join(&config, &machine, token_stdin, address).await,
        Command::Machines { config, json } => machines(&config, json).await,
        Command::Leave { config, machine } => leave(&config, machine).await,
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => {
            eprintln!("nabedra: {failure}");
            ExitCode::FAILURE
        }
    }
}

/// This machine as its command line sees it.
struct Here {
    files: Files,
    identity: Identity,
    bucket: Arc<Storage<RuntimeStore>>,
    list: Members,
}

impl Here {
    async fn new(config: &Config) -> Outcome<Self> {
        let files = Files::new(&config.config)?;
        let (prepared, _) = files.prepare()?;
        let not_yet = || {
            Failure::new(
                "This machine has not run yet. Start it first with nabedra database serve.",
            )
        };
        let identity = Identity::read(&files.key)?.ok_or_else(not_yet)?;
        let bucket = files::storage(&prepared.input.value.template, &prepared.backend).await?;
        let (list, _) = members::load(&bucket).await?.ok_or_else(not_yet)?;
        Ok(Self {
            files,
            identity,
            bucket,
            list,
        })
    }

    fn me(&self) -> Outcome<&Machine> {
        self.list
            .machine(self.identity.id)
            .ok_or_else(|| Failure::new(serve::TAKEN_OUT))
    }

    async fn ask(
        &self,
        machine: &Machine,
        path: &str,
        question: Option<&Value>,
        within: Duration,
    ) -> Result<Value, Silence> {
        let key = machine
            .key()
            .ok_or_else(|| Silence::Refused("The machine has no key.".into()))?;
        ask(
            &self.identity,
            Service::Machine,
            Expect::Key(key),
            machine.address,
            path,
            question,
            time::now() + within,
        )
        .await
    }
}

async fn invite(
    config: &Config,
    reusable: bool,
    until: Option<String>,
    revoke: Option<String>,
) -> Outcome<()> {
    let here = Here::new(config).await?;
    let me = here.me()?;
    let end = time::now() + Duration::from_secs(20);
    if let Some(name) = revoke {
        members::change(&here.bucket, end, |list| list.revoke(&name)).await?;
        eprintln!("The token {name} no longer works. Machines that joined with it stay.");
        return Ok(());
    }
    if me.address.ip().is_loopback() {
        eprintln!(
            "This machine is at {}, which only programs on it can reach. For others, set bind in \
             its configuration to 0.0.0.0:{} and start it again.",
            me.address,
            me.address.port()
        );
    }
    here.ask(me, "/machines", None, Duration::from_secs(5))
        .await
        .map_err(|_| {
            Failure(format!(
                "This machine does not answer at {}, so a new one could not join. Start it with \
                 nabedra database serve.",
                me.address
            ))
        })?;
    let now = time::unix_ms();
    let until_ms = match until {
        Some(text) => parse_utc(&text)
            .filter(|until| *until > now)
            .ok_or_else(|| {
                Failure(format!(
                    "--until {text} is not a time in the future. Write it in UTC, like {}.",
                    utc(now + DAY_MS)
                ))
            })?,
        None => now + 15 * MINUTE_MS,
    };
    let token = Token::new(&here.identity.public, me.address)?;
    let invite = Invite::new(token::hash(&token.secret), until_ms, reusable);
    let name = invite.name().to_owned();
    members::change(&here.bucket, end, |list| list.invite(invite.clone())).await?;
    println!(
        "printf %s '{}' | nabedra database join {} --token-stdin\nnabedra database serve",
        token.encode(),
        me.address
    );
    eprintln!(
        "\nRun these two lines on the new machine. The token works {} until {}. To end it before: \
         nabedra database invite --revoke {name}",
        if reusable {
            "for any number of machines"
        } else {
            "once,"
        },
        utc(until_ms)
    );
    Ok(())
}

async fn join(
    config: &Config,
    machine: &str,
    token_stdin: bool,
    address: Option<SocketAddr>,
) -> Outcome<()> {
    if !token_stdin {
        return Err(Failure::new(
            "The token comes through the standard input, where no other program can see it. Use \
             the line that nabedra database invite printed: it ends in --token-stdin.",
        ));
    }
    if std::io::stdin().is_terminal() {
        eprintln!("Paste the token and press Enter.");
    }
    let mut token = String::new();
    let mut input = std::io::stdin().lock().take(4_096);
    if std::io::stdin().is_terminal() {
        std::io::BufRead::read_line(&mut input, &mut token)
    } else {
        input.read_to_string(&mut token)
    }
    .map_err(|_| Failure::new("Cannot read the token from the standard input."))?;
    drop(input);
    let files = Files::new(&config.config)?;
    println!("{}", join::join(&files, machine, &token, address).await?);
    Ok(())
}

async fn machines(config: &Config, as_json: bool) -> Outcome<()> {
    let here = Here::new(config).await?;
    // Any machine that runs knows who answers. How wrong its clock is, only each one knows.
    let mut asked: futures_util::stream::FuturesUnordered<_> = here
        .list
        .machines
        .iter()
        .map(|machine| async {
            let answer = here.ask(machine, "/machines", None, Duration::from_secs(3));
            (machine.id, answer.await.ok())
        })
        .collect();
    let mut states = Value::Null;
    let mut clocks = BTreeMap::new();
    let mut waits = pin!(time::sleep(Duration::from_secs(3)));
    loop {
        let (id, answer) = tokio::select! {
            Some(answer) = asked.next() => answer,
            () = &mut waits => break,
            else => break,
        };
        let Some(mut answer) = answer else { continue };
        if let Some(ahead) = answer["clock_ahead_ms"].as_i64() {
            clocks.insert(id, ahead);
        }
        if states.is_null() || id == here.identity.id {
            states = answer["states"].take();
        }
        // The others that run answer about as fast. One that doesn't run keeps nobody waiting.
        let soon = time::now() + Duration::from_secs(1);
        if waits.deadline() > soon {
            waits.as_mut().reset(soon);
        }
    }
    // Who answers is known from the machines, who takes work from the bucket.
    let end = time::now() + Duration::from_secs(5);
    let control = here.bucket.load_control(end).await.ok();
    let state = |machine: &Machine| {
        let node = control.as_ref().and_then(|control| {
            control
                .root()
                .nodes
                .iter()
                .find(|n| n.node_id == machine.id)
        });
        match (states[machine.id.to_string()].as_str(), node) {
            (Some(ANSWERS), Some(node)) => match node.state {
                NodeState::Ready => "works",
                NodeState::Draining => "finishes its work",
                _ => "starts",
            },
            (Some(ANSWERS), None) => "starts",
            (state, _) => state.unwrap_or("unknown"),
        }
    };
    if as_json {
        let list: Vec<_> = here
            .list
            .machines
            .iter()
            .map(|machine| {
                json!({
                    "id": machine.id,
                    "address": machine.address,
                    "state": state(machine),
                    "clock_ahead_ms": clocks.get(&machine.id),
                    "this": machine.id == here.identity.id,
                    "version": machine.version,
                    "threads": machine.threads,
                    "memory_bytes": machine.memory_bytes,
                    "joined_at": utc(machine.joined_at_ms),
                })
            })
            .collect();
        println!("{}", json!({ "machines": list }));
        return Ok(());
    }
    println!(
        "{:<10}{:<24}{:<19}{:>7}{:>9}  JOINED",
        "ID", "ADDRESS", "STATE", "THREADS", "MEMORY"
    );
    for machine in &here.list.machines {
        println!(
            "{:<10}{:<24}{:<19}{:>7}{:>5} GiB  {}{}",
            &machine.id.to_string()[..8],
            machine.address.to_string(),
            state(machine),
            machine.threads,
            machine.memory_bytes >> 30,
            utc(machine.joined_at_ms),
            if machine.id == here.identity.id {
                "  this machine"
            } else {
                ""
            }
        );
    }
    for (id, ahead) in clocks {
        println!(
            "\nThe clock of {} is {} the bucket's. Until it is right, that machine deletes no old \
             files and starts no queries. Set it, for example with: timedatectl set-ntp true",
            &id.to_string()[..8],
            crate::storage::apart(ahead)
        );
    }
    Ok(())
}

async fn leave(config: &Config, other: Option<String>) -> Outcome<()> {
    let here = Here::new(config).await?;
    let machine = match &other {
        None => here.me()?,
        Some(name) => {
            let mut named = here
                .list
                .machines
                .iter()
                .filter(|m| name.len() >= 8 && m.id.to_string().starts_with(name.as_str()));
            match (named.next(), named.next()) {
                (Some(machine), None) => machine,
                _ => {
                    return Err(Failure(format!(
                        "There is no machine {name}. nabedra database machines shows them."
                    )));
                }
            }
        }
    };
    eprintln!("Waiting until the machine has finished its work.");
    match here
        .ask(
            machine,
            "/leave",
            Some(&json!({})),
            Duration::from_secs(900),
        )
        .await
    {
        Ok(_) => {}
        Err(Silence::Refused(reason)) => return Err(Failure(reason)),
        Err(_) if here.list.machines.len() == 1 => {
            return Err(Failure::new(
                "This is the last machine of the database, so it stays on the list.",
            ));
        }
        // It does not run, or it stopped before it could answer. The list says which.
        Err(_) => {
            let id = machine.id;
            members::change(
                &here.bucket,
                time::now() + Duration::from_secs(20),
                |list| {
                    list.machines.retain(|machine| machine.id != id);
                    Ok(())
                },
            )
            .await?;
        }
    }
    if machine.id == here.identity.id {
        let _ = std::fs::remove_file(&here.files.key);
        crate::node::data_dir::forget(&here.files.config, here.identity.id);
        println!(
            "This machine is no longer part of the database. Its configuration and the tokens of \
             the database are still in {} and {}; delete them if you do not need them.",
            here.files.config.display(),
            here.files.auth.display()
        );
    } else {
        println!(
            "{} at {} is no longer part of the database.",
            machine.id, machine.address
        );
    }
    Ok(())
}

/// `2027-01-31T18:00Z`.
fn utc(ms: u64) -> String {
    let minutes = ms / MINUTE_MS;
    let (hour, minute) = (minutes / 60 % 24, minutes % 60);
    // Days since the first of March of the year 0, when leap days come last.
    let days = ms / DAY_MS + 719_468;
    let era = days / 146_097;
    let day = days % 146_097;
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let date = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = era * 400 + year + u64::from(month <= 2);
    format!("{year:04}-{month:02}-{date:02}T{hour:02}:{minute:02}Z")
}

fn parse_utc(text: &str) -> Option<u64> {
    let (date, clock) = text.split_once('T').unwrap_or((text, "00:00Z"));
    let mut date = date.split('-').map(|part| part.parse::<u64>().ok());
    let (year, month, day) = (date.next()??, date.next()??, date.next()??);
    let mut clock = clock.strip_suffix('Z')?.split(':');
    let mut next = |most: u64| match clock.next() {
        Some(part) => part.parse::<u64>().ok().filter(|value| *value <= most),
        None => Some(0),
    };
    let (hour, minute, second) = (next(23)?, next(59)?, next(59)?);
    if date.next().is_some() || !(1970..=9999).contains(&year) || !(1..=12).contains(&month) {
        return None;
    }
    let (y, m) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let days = 365 * y + y / 4 - y / 100 + y / 400 + (153 * m + 2) / 5 + day - 1;
    let ms = days.checked_sub(719_468)? * DAY_MS + ((hour * 60 + minute) * 60 + second) * 1_000;
    // A day the month does not have would come back as another date.
    (day > 0 && utc(ms).starts_with(&format!("{year:04}-{month:02}-{day:02}"))).then_some(ms)
}
