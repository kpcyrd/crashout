pub mod args;
pub mod config;
pub mod errors;
pub mod health;
pub mod net;
pub mod throttle;
pub mod tls;

use crate::args::Args;
use crate::config::Config;
use crate::errors::*;
use crate::health::Health;
use clap::Parser;
use colored::{Color, Colorize};
use crossterm::event::{KeyCode, KeyModifiers};
use futures_util::StreamExt;
use std::fmt::NumBuffer;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinSet;
use tokio::time::{self, Duration};
use tokio_rustls::rustls;

pub struct Context {
    target: SocketAddr,
    config: Config,
    limit: u64,
    paused: AtomicBool,
    syn: AtomicU64,
    established: AtomicU64,
    rejected: AtomicU32,
    closed: AtomicU32,
    tls: rustls::ClientConfig,
    notify_unpause: Notify,
}

impl Context {
    fn new(args: &Args, config: Config) -> Result<Self> {
        let tls = tls::setup()?;

        Ok(Self {
            target: args.target,
            config,
            limit: args.limit,
            paused: Default::default(),
            syn: Default::default(),
            established: Default::default(),
            rejected: Default::default(),
            closed: Default::default(),
            tls,
            notify_unpause: Notify::new(),
        })
    }

    fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    fn toggle_paused(&self) {
        let old_value = self.paused.fetch_xor(true, Ordering::Relaxed);
        if old_value {
            // We are unpausing
            self.notify_unpause.notify_waiters();
        }
    }

    pub fn has_capacity<T>(&self, tasks: &JoinSet<T>) -> bool {
        !self.is_paused() && (tasks.len() as u64) < self.limit
    }

    pub async fn wait_unpause(&self) {
        self.notify_unpause.notified().await;
    }

    fn syn(&self) -> u64 {
        self.syn.load(Ordering::Relaxed)
    }

    fn estab(&self) -> u64 {
        self.established.load(Ordering::Relaxed)
    }

    fn incr_syn(&self) {
        self.syn.fetch_add(1, Ordering::Relaxed);
    }

    fn decr_syn(&self) {
        self.syn.fetch_sub(1, Ordering::Relaxed);
    }

    fn incr_estab(&self) {
        self.established.fetch_add(1, Ordering::Relaxed);
    }

    fn decr_estab(&self) {
        self.established.fetch_sub(1, Ordering::Relaxed);
    }

    fn incr_closed(&self) {
        self.closed.fetch_add(1, Ordering::Relaxed);
    }

    fn incr_rejected(&self) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
    }
}

fn render_status_line(ctx: &Context, health: &Health) {
    let mut buf = NumBuffer::new();
    let syn = ctx.syn().format_into(&mut buf);

    let mut buf = NumBuffer::new();
    let established = ctx.estab().format_into(&mut buf);

    let mut buf = NumBuffer::new();
    let health = health.stats();
    let health_color = match health {
        0..20 => Color::Green,
        20..50 => Color::Yellow,
        _ => Color::Red,
    };
    let health = health.format_into(&mut buf);

    let mut extra = String::new();
    let closed = ctx.closed.swap(0, Ordering::Relaxed);
    if closed > 0 {
        extra.push_str(": ");
        extra.push_str(&"closed=".bold().to_string());
        let mut buf = NumBuffer::new();
        let closed = closed.format_into(&mut buf);
        extra.push_str(&closed.yellow().bold().to_string());
    }

    let rejected = ctx.rejected.swap(0, Ordering::Relaxed);
    if rejected > 0 {
        if extra.is_empty() {
            extra.push_str(": ");
        } else {
            extra.push_str(", ");
        }
        extra.push_str(&"rejected=".bold().to_string());
        let mut buf = NumBuffer::new();
        let rejected = rejected.format_into(&mut buf);
        extra.push_str(&rejected.yellow().bold().to_string());
    }

    println!(
        "{} {}{}, {}{}, {}{}{}{}\r",
        if ctx.is_paused() {
            "[p]aused>".color(Color::Cyan).bold()
        } else {
            "[p]ause>".color(Color::BrightBlack).bold()
        },
        "syn=".bold(),
        syn.yellow().bold(),
        "estab=".bold(),
        established.green().bold(),
        "down=".bold(),
        health.color(health_color).bold(),
        "%".bold(),
        extra
    );
}

async fn run(ctx: &Arc<Context>) -> Result<()> {
    let mut interval = time::interval(Duration::from_millis(500));
    let mut key_events = crossterm::event::EventStream::new();

    let mut health = Health::default();
    let (health_tx, mut health_rx) = mpsc::unbounded_channel::<net::Exit>();

    let net = net::run(ctx, health_tx);
    tokio::pin!(net);

    loop {
        tokio::select! {
            _ = interval.tick() => {
                render_status_line(ctx, &health);
            },
            _ = &mut net => break,
            _ = health.tick() => {
                health.advance_slot();
            },
            Some(exit) = health_rx.recv() => {
                health.add(exit);
            }
            Some(Ok(event)) = key_events.next() => match event {
                crossterm::event::Event::Key(key) if key.code == KeyCode::Char('q') => {
                    break;
                }
                crossterm::event::Event::Key(key) if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) => {
                    break;
                }
                crossterm::event::Event::Key(key) if key.code == KeyCode::Char('p') => {
                    ctx.toggle_paused();
                    interval.reset_immediately();
                }
                crossterm::event::Event::Key(key) if key.code == KeyCode::Char(' ') => {
                    interval.reset_immediately();
                }
                crossterm::event::Event::Key(key) if key.code == KeyCode::Enter => {
                    println!();
                }
                crossterm::event::Event::Key(key) => {
                    println!("Key event: {:?}\r", key);
                }
                _ => (),
            },
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = args::Args::parse();

    // Raise the limit as far as possible
    if let Err(err) = rlimit::increase_nofile_limit(u64::MAX) {
        eprintln!("Failed to increase nofile limit: {err:#}");
    }

    let config = if let Some(config) = &args.config {
        Config::load_from(config).await?
    } else {
        Config::default_with_args(&args)
    };

    let ctx = Arc::new(Context::new(&args, config)?);

    crossterm::terminal::enable_raw_mode()?;
    let ret = run(&ctx).await;
    crossterm::terminal::disable_raw_mode().ok();
    ret
}
