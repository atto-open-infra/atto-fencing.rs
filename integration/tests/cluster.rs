#![cfg(feature = "etcd")]
use atto_consensus::etcd::EtcdStore;
use atto_fencing::{
    authority, transaction,
    worker::{Failure, Pending, Worker},
};
use std::{
    env, fs,
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

struct Signal(thread::Thread);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.unpark()
    }
}

// Only the test driver parks. The host worker performs all provider I/O.
fn wait<T>(mut op: Pending<T>) -> Result<T, Failure> {
    let waker = Waker::from(Arc::new(Signal(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        if let Poll::Ready(r) = Pin::new(&mut op).poll(&mut cx) {
            return r;
        }
        let now = Instant::now();
        assert!(now < until, "worker timeout");
        thread::park_timeout(until - now);
    }
}

#[test]
#[ignore = "ephemeral cluster only"]
fn cluster() {
    let root = PathBuf::from(env::var("ATTO_FIXTURES").unwrap());
    let read = |n: &str| fs::read(root.join(n)).unwrap();
    let node = env::var("ATTO_NODE").unwrap();
    let phase = env::var("ATTO_PHASE").unwrap();
    let cluster = env::var("ATTO_CLUSTER_ID").unwrap().parse().unwrap();
    let connect = || {
        EtcdStore::connect(
            &[format!("https://127.0.0.1:1237{node}")],
            cluster,
            "qualification",
            &read("client-ca.pem"),
            &read("probe.pem"),
            &read("probe.key"),
        )
    };
    if phase == "minority" {
        assert!(connect().is_err(), "minority served linearizable reads");
        return;
    }
    let mut store = connect().unwrap();
    let actor = "accounts";
    match phase.as_str() {
        "create" => {
            let r = authority::create(&mut store, actor, "first", vec![]).unwrap();
            let (worker, join) = Worker::start(store, 4).unwrap();
            let mut session = wait(worker.begin(actor.into(), r.guard()).unwrap()).unwrap();
            session.stage(1, Some(80)).unwrap();
            session.stage(2, Some(20)).unwrap();
            assert_eq!(wait(worker.commit(session).unwrap()).unwrap().revision, 1);
            drop(worker);
            join.join().unwrap();
        }
        "majority" => {
            let r = authority::read(&store, actor).unwrap();
            let mut delayed = transaction::begin(&store, actor, &r.guard()).unwrap();
            delayed.stage(1, Some(999)).unwrap();
            let next = authority::transfer(&mut store, actor, &r.guard(), "second").unwrap();
            assert_eq!(delayed.commit(&mut store), Err(authority::Error::Stale));
            let (worker, join) = Worker::start(store, 4).unwrap();
            let mut session = wait(worker.begin(actor.into(), next.guard()).unwrap()).unwrap();
            assert_eq!(
                (session.read(1).unwrap(), session.read(2).unwrap()),
                (Some(80), Some(20))
            );
            session.stage(1, Some(65)).unwrap();
            session.stage(2, Some(35)).unwrap();
            assert_eq!(wait(worker.commit(session).unwrap()).unwrap().revision, 2);
            drop(worker);
            join.join().unwrap();
        }
        "recover" => {
            let r = authority::read(&store, actor).unwrap();
            assert_eq!((r.owner.as_str(), r.epoch, r.revision), ("second", 2, 2));
            let mut tx = transaction::begin(&store, actor, &r.guard()).unwrap();
            assert_eq!(
                (tx.read(1).unwrap(), tx.read(2).unwrap()),
                (Some(65), Some(35))
            );
        }
        _ => panic!("unknown phase"),
    }
    println!("verified {phase} on member {node}");
}
