use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use crate::{PoolHandle, ThreadPool};

pub struct SumResult {
    pub completed: u64,
    pub total: u64,
    pub expected: u64,
    pub rejected: u64,
    pub elapsed: Duration,
}

pub fn sum(workers: usize, tasks: u64) -> io::Result<SumResult> {
    let mut pool = ThreadPool::new(workers)?;
    let total = Arc::new(AtomicU64::new(0));
    let mut rejected = 0;
    let started = Instant::now();
    for _ in 0..tasks {
        let total = Arc::clone(&total);
        if !pool.submit(move |_| {
            total.fetch_add(1, Ordering::Relaxed);
        }) {
            rejected += 1;
        }
    }

    pool.shutdown(true);
    let elapsed = started.elapsed();
    let total = total.load(Ordering::Relaxed);
    Ok(SumResult {
        completed: total,
        total,
        expected: tasks,
        rejected,
        elapsed,
    })
}

pub struct FutureResult {
    pub sum: u128,
    pub expected: u128,
    pub abandoned: u64,
}

pub fn futures(workers: usize, tasks: u64) -> io::Result<FutureResult> {
    let mut pool = ThreadPool::new(workers)?;
    let futures: Vec<_> = (1..=tasks)
        .map(|value| pool.submit_value(move |_| value))
        .collect();
    pool.shutdown(true);
    let mut sum = 0;
    let mut abandoned = 0;
    for future in futures {
        match future.get() {
            Ok(value) => sum += u128::from(value),
            Err(_) => abandoned += 1,
        }
    }
    let tasks = u128::from(tasks);
    Ok(FutureResult {
        sum,
        expected: tasks * (tasks + 1) / 2,
        abandoned,
    })
}

pub struct ShutdownResult {
    pub submitted: u64,
    pub completed: u64,
    pub elapsed: Duration,
}

pub fn shutdown(
    workers: usize,
    tasks: u64,
    task_time: Duration,
    wait: bool,
) -> io::Result<ShutdownResult> {
    let mut pool = ThreadPool::new(workers)?;
    let completed = Arc::new(AtomicU64::new(0));
    let mut submitted = 0;
    for _ in 0..tasks {
        let completed = Arc::clone(&completed);
        if pool.submit(move |token| {
            let started = Instant::now();
            let interval = Duration::from_millis(1);
            while !token.is_cancelled() {
                let remaining = task_time.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    completed.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                thread::sleep(remaining.min(interval));
            }
        }) {
            submitted += 1;
        }
    }

    let started = Instant::now();
    pool.shutdown(wait);
    Ok(ShutdownResult {
        submitted,
        completed: completed.load(Ordering::Relaxed),
        elapsed: started.elapsed(),
    })
}

pub fn reject(workers: usize) -> io::Result<(u64, u64, u64)> {
    let mut pool = ThreadPool::new(workers)?;
    let accepted_before = pool.submit(|_| {});
    pool.shutdown(true);
    let accepted_after = pool.submit(|_| {});
    Ok((
        u64::from(accepted_before),
        u64::from(accepted_after),
        u64::from(!accepted_after),
    ))
}

pub fn nested(workers: usize, depth: u32) -> io::Result<(u64, u64)> {
    let expected = 1_u64
        .checked_shl(depth)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "слишком большая глубина"))?
        - 1;
    let mut pool = ThreadPool::new(workers)?;
    if expected == 0 {
        return Ok((0, 0));
    }

    let finished = Arc::new(AtomicU64::new(0));
    let (sender, receiver) = mpsc::channel();
    if !submit_node(
        &pool.handle(),
        depth,
        expected,
        Arc::clone(&finished),
        sender,
    ) {
        return Err(io::Error::other("не удалось отправить корневую задачу"));
    }
    receiver
        .recv()
        .map_err(|_| io::Error::other("дерево задач выполнено не полностью"))?;
    pool.shutdown(true);
    Ok((finished.load(Ordering::Relaxed), expected))
}

fn submit_node(
    handle: &PoolHandle,
    depth: u32,
    expected: u64,
    finished: Arc<AtomicU64>,
    sender: mpsc::Sender<()>,
) -> bool {
    let children = handle.clone();
    handle.submit(move |_| {
        if depth > 1 {
            for _ in 0..2 {
                if !submit_node(
                    &children,
                    depth - 1,
                    expected,
                    Arc::clone(&finished),
                    sender.clone(),
                ) {
                    return;
                }
            }
        }
        if finished.fetch_add(1, Ordering::Relaxed) + 1 == expected {
            let _ = sender.send(());
        }
    })
}
