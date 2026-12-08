use std::mem;
use std::sync::{Arc, Condvar, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FutureError {
    Abandoned,
    Panicked,
}

enum State<T> {
    Pending,
    Finished(Result<T, FutureError>),
    Taken,
}

pub(crate) struct Completion<T> {
    state: Mutex<State<T>>,
    finished: Condvar,
}

pub struct Future<T> {
    completion: Arc<Completion<T>>,
}

impl<T> Completion<T> {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State::Pending),
            finished: Condvar::new(),
        })
    }

    pub(crate) fn settle(&self, result: Result<T, FutureError>) {
        let mut state = self.state.lock().expect("сбой блокировки результата");
        if matches!(*state, State::Pending) {
            *state = State::Finished(result);
            drop(state);
            self.finished.notify_all();
        }
    }
}

impl<T> Future<T> {
    pub(crate) fn new(completion: Arc<Completion<T>>) -> Self {
        Self { completion }
    }

    pub fn get(self) -> Result<T, FutureError> {
        let state = self
            .completion
            .state
            .lock()
            .expect("сбой блокировки результата");
        let mut state = self
            .completion
            .finished
            .wait_while(state, |state| matches!(state, State::Pending))
            .expect("сбой ожидания результата");
        match mem::replace(&mut *state, State::Taken) {
            State::Finished(result) => result,
            _ => unreachable!("результат ещё не готов или уже получен"),
        }
    }
}
