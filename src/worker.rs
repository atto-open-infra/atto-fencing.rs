//! Trusted host adapter. Provider calls execute on one dedicated thread.
//! Dropping a pending future cancels queued work. A running call may commit.
use crate::{
    authority::{Error, Guard, Record},
    transaction::{self, Transaction},
};
use atto_object_store::ObjectStore;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        mpsc::{self, SyncSender, TrySendError},
        Arc, Mutex,
    },
    task::{Context, Poll, Waker},
    thread,
};

#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    Full,
    Closed,
    Cancelled,
    Unknown,
    Authority(Error),
}
type Reply<T> = Result<T, Failure>;
enum State<T> {
    Queued,
    Running,
    Complete(Reply<T>),
    Gone,
}
struct Slot<T> {
    state: State<T>,
    wake: Option<Waker>,
}
#[must_use = "dropping the reply cancels queued work only"]
pub struct Pending<T>(Arc<Mutex<Slot<T>>>);
impl<T> Pending<T> {
    /// True only when cancellation won before dispatch.
    pub fn cancel(&self) -> bool {
        let mut s = self.0.lock().unwrap();
        if !matches!(s.state, State::Queued) {
            return false;
        }
        s.state = State::Complete(Err(Failure::Cancelled));
        let wake = s.wake.take();
        drop(s);
        if let Some(w) = wake {
            w.wake()
        }
        true
    }
}
impl<T> Drop for Pending<T> {
    fn drop(&mut self) {
        let mut s = self.0.lock().unwrap();
        s.state = State::Gone;
        s.wake = None;
    }
}
impl<T> Future for Pending<T> {
    type Output = Reply<T>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut s = self.0.lock().unwrap();
        if matches!(s.state, State::Complete(_)) {
            if let State::Complete(r) = std::mem::replace(&mut s.state, State::Gone) {
                return Poll::Ready(r);
            }
        }
        s.wake = Some(cx.waker().clone());
        Poll::Pending
    }
}
// If the worker panics, dropping the queued closure settles its caller too.
struct Sender<T>(Arc<Mutex<Slot<T>>>);
impl<T> Sender<T> {
    fn finish(&self, result: Reply<T>) {
        let mut s = self.0.lock().unwrap();
        if !matches!(s.state, State::Running | State::Queued) {
            return;
        }
        s.state = State::Complete(result);
        let wake = s.wake.take();
        drop(s);
        if let Some(w) = wake {
            w.wake()
        }
    }
}
impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        self.finish(Err(Failure::Unknown))
    }
}
type Job<S> = Box<dyn FnOnce(&mut S) + Send>;
pub struct Worker<S>(SyncSender<Job<S>>, Arc<()>);
/// An in-flight snapshot cannot be submitted to another worker or store.
pub struct Session(Arc<()>, Transaction);
impl Session {
    pub fn read(&mut self, key: u64) -> Result<Option<i64>, Error> {
        self.1.read(key)
    }
    pub fn stage(&mut self, key: u64, value: Option<i64>) -> Result<(), Error> {
        self.1.stage(key, value)
    }
    pub fn abort(self) {
        self.1.abort()
    }
}
impl<S: ObjectStore + Send + 'static> Worker<S> {
    pub fn start(mut store: S, capacity: usize) -> std::io::Result<(Self, thread::JoinHandle<()>)> {
        if !(1..=1024).contains(&capacity) {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        let (tx, rx) = mpsc::sync_channel::<Job<S>>(capacity);
        let handle = thread::Builder::new()
            .name("atto-fencing".into())
            .spawn(move || {
                for job in rx {
                    job(&mut store)
                }
            })?;
        Ok((Self(tx, Arc::new(())), handle))
    }
    fn submit<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut S) -> Result<T, Error> + Send + 'static,
    ) -> Reply<Pending<T>> {
        let p = Pending(Arc::new(Mutex::new(Slot {
            state: State::Queued,
            wake: None,
        })));
        let sender = Sender(p.0.clone());
        self.0
            .try_send(Box::new(move |store| {
                let mut s = sender.0.lock().unwrap();
                if !matches!(s.state, State::Queued) {
                    return;
                }
                s.state = State::Running;
                drop(s);
                sender.finish(f(store).map_err(Failure::Authority));
            }))
            .map_err(|e| match e {
                TrySendError::Full(_) => Failure::Full,
                TrySendError::Disconnected(_) => Failure::Closed,
            })?;
        Ok(p)
    }
    pub fn begin(&self, actor: String, guard: Guard) -> Reply<Pending<Session>> {
        if actor.len() > 128 {
            return Err(Failure::Authority(Error::Invalid));
        }
        let scope = self.1.clone();
        self.submit(move |store| {
            transaction::begin(store, &actor, &guard).map(|tx| Session(scope, tx))
        })
    }
    pub fn commit(&self, tx: Session) -> Reply<Pending<Record>> {
        if !Arc::ptr_eq(&self.1, &tx.0) {
            return Err(Failure::Authority(Error::Stale));
        }
        self.submit(move |store| tx.1.commit(store))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authority;
    use atto_object_store::MemoryStore;
    use std::{task::Wake, time::Duration};
    struct Signal(thread::Thread);
    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.0.unpark()
        }
    }
    fn wait<T>(mut p: Pending<T>) -> Reply<T> {
        let wake = Waker::from(Arc::new(Signal(thread::current())));
        let mut cx = Context::from_waker(&wake);
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        loop {
            if let Poll::Ready(v) = Pin::new(&mut p).poll(&mut cx) {
                return v;
            }
            assert!(std::time::Instant::now() < deadline);
            thread::park_timeout(Duration::from_millis(100));
        }
    }
    #[test]
    fn queue_and_cancel() {
        let mut s = MemoryStore::default();
        let g = authority::create(&mut s, "a", "node", vec![])
            .unwrap()
            .guard();
        let (w, handle) = Worker::start(s, 1).unwrap();
        let mut tx = wait(w.begin("a".into(), g.clone()).unwrap()).unwrap();
        tx.stage(8, Some(9)).unwrap();
        let (started, rx) = mpsc::channel();
        let (go, gate) = mpsc::channel();
        let running = w
            .submit(move |_| {
                started.send(()).unwrap();
                gate.recv().unwrap();
                Ok(())
            })
            .unwrap();
        rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(!running.cancel());
        let queued = w.commit(tx).unwrap();
        assert!(matches!(w.begin("a".into(), g.clone()), Err(Failure::Full)));
        assert!(queued.cancel());
        assert_eq!(wait(queued), Err(Failure::Cancelled));
        go.send(()).unwrap();
        wait(running).unwrap();
        // A cancelled entry consumes capacity only until dequeued.
        let check = loop {
            match w.begin("a".into(), g.clone()) {
                Ok(p) => break p,
                Err(Failure::Full) => thread::yield_now(),
                _ => panic!(),
            }
        };
        assert_eq!(wait(check).unwrap().read(8), Ok(None));
        drop(w);
        handle.join().unwrap();
    }
    #[test]
    fn worker_commits_and_recovers() {
        let mut s = MemoryStore::default();
        let g = authority::create(&mut s, "a", "node", vec![])
            .unwrap()
            .guard();
        let (w, h) = Worker::start(s, 2).unwrap();
        let mut tx = wait(w.begin("a".into(), g.clone()).unwrap()).unwrap();
        tx.stage(3, Some(20)).unwrap();
        let next = wait(w.commit(tx).unwrap()).unwrap();
        assert!(matches!(
            wait(w.begin("a".into(), g).unwrap()),
            Err(Failure::Authority(Error::Stale))
        ));
        let mut tx = wait(w.begin("a".into(), next.guard()).unwrap()).unwrap();
        assert_eq!(tx.read(3), Ok(Some(20)));
        let (other, join) = Worker::start(MemoryStore::default(), 1).unwrap();
        assert!(matches!(
            other.commit(tx),
            Err(Failure::Authority(Error::Stale))
        ));
        drop(other);
        join.join().unwrap();
        drop(w);
        h.join().unwrap();
    }
}
