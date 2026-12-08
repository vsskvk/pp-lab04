use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use pp_lab::{FutureError, ThreadPool, scenarios};

#[test]
fn pool_executes_tasks_for_different_worker_counts() {
    for workers in [1, 2, 8, 17] {
        let result = scenarios::sum(workers, 3000).unwrap();
        assert_eq!(result.completed, 3000);
        assert_eq!(result.total, result.expected);
        assert_eq!(result.rejected, 0);
    }
    assert_eq!(scenarios::sum(2, 0).unwrap().completed, 0);
    assert!(ThreadPool::new(0).is_err());
}

#[test]
fn futures_return_values_and_report_panics() {
    let mut pool = ThreadPool::new(1).unwrap();
    let panic = pool.submit_value::<usize>(|_| panic!("сбой для теста"));
    let value = pool.submit_value(|_| 42);
    assert_eq!(panic.get(), Err(FutureError::Panicked));
    assert_eq!(value.get(), Ok(42));
    pool.shutdown(true);
    assert_eq!(pool.submit_value(|_| 17).get(), Err(FutureError::Abandoned));

    let result = scenarios::futures(4, 1500).unwrap();
    assert_eq!(result.sum, result.expected);
    assert_eq!(result.abandoned, 0);
}

#[test]
fn drop_drains_the_queue_and_handles_reject_new_tasks() {
    let completed = Arc::new(AtomicU64::new(0));
    let handle;
    {
        let pool = ThreadPool::new(2).unwrap();
        handle = pool.handle();
        for _ in 0..300 {
            let completed = Arc::clone(&completed);
            assert!(handle.submit(move |_| {
                completed.fetch_add(1, Ordering::Relaxed);
            }));
        }
    }

    assert_eq!(completed.load(Ordering::Relaxed), 300);
    assert!(!handle.submit(|_| {}));
    assert_eq!(scenarios::reject(2).unwrap(), (1, 0, 1));
}

#[test]
fn hard_shutdown_settles_active_and_queued_futures_before_join() {
    let mut pool = ThreadPool::new(1).unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let active = pool.submit_value(move |_| {
        started_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        1
    });
    let queued = pool.submit_value(|_| 2);
    started_rx.recv_timeout(Duration::from_secs(3)).unwrap();

    let stopping = thread::spawn(move || {
        pool.shutdown(false);
        pool.shutdown(true);
    });
    let (done_tx, done_rx) = mpsc::channel();
    let waiting = thread::spawn(move || {
        done_tx.send((active.get(), queued.get())).unwrap();
    });

    let results = done_rx.recv_timeout(Duration::from_secs(3));
    release_tx.send(()).unwrap();
    stopping.join().unwrap();
    waiting.join().unwrap();
    assert_eq!(
        results.unwrap(),
        (Err(FutureError::Abandoned), Err(FutureError::Abandoned))
    );
}

#[test]
fn graceful_shutdown_drains_and_cooperative_cancellation_is_prompt() {
    let graceful = scenarios::shutdown(3, 12, Duration::from_millis(2), true).unwrap();
    assert_eq!(graceful.submitted, 12);
    assert_eq!(graceful.completed, 12);

    let cancelled = scenarios::shutdown(4, 400, Duration::from_millis(300), false).unwrap();
    assert_eq!(cancelled.submitted, 400);
    assert!(cancelled.completed < 400);
    assert!(cancelled.elapsed < Duration::from_secs(2));
}

#[test]
fn nested_submissions_work_even_with_one_worker() {
    for workers in [1, 4, 8] {
        assert_eq!(scenarios::nested(workers, 14).unwrap(), (16_383, 16_383));
    }
    assert_eq!(scenarios::nested(1, 0).unwrap(), (0, 0));
}
