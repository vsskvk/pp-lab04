use std::collections::{HashMap, VecDeque};
use std::io;
use std::mem;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use crate::future::{Completion, Future, FutureError};

#[derive(Clone)]
pub struct CancelToken {
    cancelled: Arc<AtomicBool>,
}

impl CancelToken {
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

type Task = Box<dyn FnOnce(&CancelToken) + Send + 'static>;
type Abandon = Box<dyn FnOnce() + Send + 'static>;

struct Job {
    task: Task,
    future_id: Option<u64>,
}

struct State {
    accepting: bool,
    queue: VecDeque<Job>,
    pending: HashMap<u64, Abandon>,
    next_id: u64,
}

struct Shared {
    state: Mutex<State>,
    jobs: Condvar,
    token: CancelToken,
}

#[derive(Clone)]
pub struct PoolHandle {
    shared: Arc<Shared>,
}

pub struct ThreadPool {
    handle: PoolHandle,
    workers: Vec<JoinHandle<()>>,
}

impl ThreadPool {
    pub fn new(workers: usize) -> io::Result<Self> {
        if workers == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "пулу нужен хотя бы один рабочий поток",
            ));
        }

        let mut pool = Self {
            handle: PoolHandle {
                shared: Arc::new(Shared {
                    state: Mutex::new(State {
                        accepting: true,
                        queue: VecDeque::new(),
                        pending: HashMap::new(),
                        next_id: 0,
                    }),
                    jobs: Condvar::new(),
                    token: CancelToken {
                        cancelled: Arc::new(AtomicBool::new(false)),
                    },
                }),
            },
            workers: Vec::new(),
        };
        for _ in 0..workers {
            let shared = Arc::clone(&pool.handle.shared);
            let worker = thread::Builder::new().spawn(move || shared.run())?;
            pool.workers.push(worker);
        }
        Ok(pool)
    }

    pub fn handle(&self) -> PoolHandle {
        self.handle.clone()
    }

    pub fn submit(&self, task: impl FnOnce(&CancelToken) + Send + 'static) -> bool {
        self.handle.submit(task)
    }

    pub fn submit_value<T: Send + 'static>(
        &self,
        task: impl FnOnce(&CancelToken) -> T + Send + 'static,
    ) -> Future<T> {
        self.handle.submit_value(task)
    }

    pub fn shutdown(&mut self, wait_for_tasks: bool) {
        if self.workers.is_empty() {
            return;
        }

        let shared = &self.handle.shared;
        let abandoned = {
            let mut state = shared.state.lock().expect("сбой блокировки очереди");
            state.accepting = false;
            if wait_for_tasks {
                None
            } else {
                shared.token.cancelled.store(true, Ordering::Release);
                Some((mem::take(&mut state.queue), mem::take(&mut state.pending)))
            }
        };
        shared.jobs.notify_all();

        if let Some((queue, pending)) = abandoned {
            // Отпускаем ожидающих результат до освобождения захваченных задачами данных и join.
            for abandon in pending.into_values() {
                abandon();
            }
            drop(queue);
        }

        for worker in self.workers.drain(..) {
            worker.join().expect("сбой рабочего потока");
        }
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        self.shutdown(true);
    }
}

impl PoolHandle {
    pub fn submit(&self, task: impl FnOnce(&CancelToken) + Send + 'static) -> bool {
        self.enqueue(Box::new(task), None)
    }

    pub fn submit_value<T: Send + 'static>(
        &self,
        task: impl FnOnce(&CancelToken) -> T + Send + 'static,
    ) -> Future<T> {
        let completion = Completion::new();
        let promise = Arc::clone(&completion);
        let pending = Arc::clone(&completion);
        let task = Box::new(move |token: &CancelToken| {
            if token.is_cancelled() {
                promise.settle(Err(FutureError::Abandoned));
                return;
            }
            let result =
                catch_unwind(AssertUnwindSafe(|| task(token))).map_err(|_| FutureError::Panicked);
            if token.is_cancelled() {
                promise.settle(Err(FutureError::Abandoned));
            } else {
                promise.settle(result);
            }
        });
        let abandon = Box::new(move || pending.settle(Err(FutureError::Abandoned)));
        if !self.enqueue(task, Some(abandon)) {
            completion.settle(Err(FutureError::Abandoned));
        }
        Future::new(completion)
    }

    fn enqueue(&self, task: Task, abandon: Option<Abandon>) -> bool {
        let mut state = self.shared.state.lock().expect("сбой блокировки очереди");
        if !state.accepting {
            return false;
        }
        let future_id = abandon.map(|abandon| {
            let id = state.next_id;
            state.next_id = id.checked_add(1).expect("исчерпаны идентификаторы задач");
            state.pending.insert(id, abandon);
            id
        });
        state.queue.push_back(Job { task, future_id });
        drop(state);
        self.shared.jobs.notify_one();
        true
    }
}

impl Shared {
    fn take_job(&self) -> Option<Job> {
        let state = self.state.lock().expect("сбой блокировки очереди");
        let mut state = self
            .jobs
            .wait_while(state, |state| state.queue.is_empty() && state.accepting)
            .expect("сбой ожидания задач");
        state.queue.pop_front()
    }

    fn run(&self) {
        while let Some(Job { task, future_id }) = self.take_job() {
            let result = catch_unwind(AssertUnwindSafe(|| task(&self.token)));
            if let Some(id) = future_id {
                let abandon = self
                    .state
                    .lock()
                    .expect("сбой блокировки очереди")
                    .pending
                    .remove(&id);
                if let Err(_panic) = result {
                    if let Some(abandon) = abandon {
                        abandon();
                    }
                }
            }
        }
    }
}
