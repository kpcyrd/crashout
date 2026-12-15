use crate::Context;
use std::mem::DropGuard;
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::{JoinSet, yield_now};
use tokio::time::{self, Duration, timeout};

const SPAWN_RATE: Duration = Duration::from_millis(1);
// The host is considered alive if the connection didn't get closed during this time
// If a server ran out of file descriptors, it may SYN-ACK, then immediately close the connection
const ALIVENESS_CUTOFF: Duration = Duration::from_millis(150);

pub enum Exit {
    Rejected,
    Accepted,
}

async fn task_connected(socket: &mut TcpStream, ctx: Arc<Context>) {
    for _step in &ctx.config.steps {
        // TODO: do something with steps
    }

    // Slowly read from the socket to check if we got disconnected
    let mut buf = [0u8; 16];
    loop {
        match socket.read(&mut buf).await {
            Ok(0) => break,
            Ok(_) => continue,
            Err(_) => break,
        }
    }
}

async fn task(ctx: Arc<Context>, health_tx: mpsc::UnboundedSender<Exit>) -> Option<Exit> {
    // We have already checked if we are paused before starting the task
    // No need to check again before actually writing data
    ctx.incr_syn();
    let socket = TcpStream::connect(&ctx.target).await;
    ctx.decr_syn();
    let Ok(socket) = socket else {
        return Some(Exit::Rejected);
    };
    ctx.incr_estab();
    let mut socket = {
        let ctx = ctx.clone();
        DropGuard::new(socket, move |_| {
            ctx.decr_estab();
        })
    };

    let task = task_connected(&mut socket, ctx);
    tokio::pin!(task);

    // If the task completes before the aliveness cutoff, the host is considered rejected
    if timeout(ALIVENESS_CUTOFF, &mut task).await.is_ok() {
        return Some(Exit::Rejected);
    }

    // If the task is still around, report it as accepted
    health_tx.send(Exit::Accepted).ok();

    // Let the task complete
    task.await;

    // We already reported the status
    None
}

pub async fn run(ctx: &Arc<Context>, health_tx: mpsc::UnboundedSender<Exit>) -> ! {
    let mut tasks = JoinSet::new();

    loop {
        // Always make sure the UI task gets a chance to quit
        yield_now().await;

        if ctx.has_capacity(&tasks) {
            tasks.spawn(task(ctx.clone(), health_tx.clone()));
        }

        tokio::select! {
            Some(exit) = tasks.join_next() => {
                // If an exit value is returned, send it to the health channel
                // If there's no exit value, the task has already reported itself
                match exit {
                    Ok(Some(exit)) => {
                        health_tx.send(exit).ok();
                    }
                    Ok(None) => {
                        // Task has already reported itself, nothing to do
                    }
                    Err(_) => {
                        // A task has panicked, ignore
                    }
                }
            }
            _ = time::sleep(SPAWN_RATE), if ctx.has_capacity(&tasks) => {
                continue;
            }
            else => {
                // Slight delay to prevent busy looping
                // TODO: this should be an actual wakeup mechanism instead of polling with sleep
                time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}
