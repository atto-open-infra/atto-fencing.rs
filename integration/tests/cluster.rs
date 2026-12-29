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
    // Each child connects through a different cluster member. Only definite
    // precondition failures permit automatic retry.
    let counter = "shared-counter";
    if phase == "contend" {
        for _ in 0..5 {
            let until = Instant::now() + Duration::from_secs(15);
            loop {
                assert!(Instant::now() < until, "contention did not settle");
                let r = authority::read(&store, counter).unwrap();
                let t = transaction::begin(&store, counter, &r.guard());
                if matches!(t, Err(authority::Error::Stale)) {
                    continue;
                }
                let mut tx = t.unwrap();
                let value = tx.read(1).unwrap().unwrap_or(0);
                tx.stage(1, Some(value + 1)).unwrap();
                match tx.commit(&mut store) {
                    Ok(_) => break,
                    Err(
                        authority::Error::Stale
                        | authority::Error::Storage(atto_object_store::Error::PreconditionFailed),
                    ) => continue,
                    Err(e) => panic!("ambiguous transaction: {e:?}"),
                }
            }
        }
        return;
    }
    if phase == "create" {
        authority::create(&mut store, counter, "shared", vec![]).unwrap();
        let children: Vec<_> = (1..=3)
            .map(|member| {
                std::process::Command::new(env::current_exe().unwrap())
                    .args(["--exact", "cluster", "--ignored", "--nocapture"])
                    .env("ATTO_PHASE", "contend")
                    .env("ATTO_NODE", member.to_string())
                    .spawn()
                    .unwrap()
            })
            .collect();
        for mut child in children {
            assert!(child.wait().unwrap().success())
        }
    }
    let observed = authority::read(&store, counter).unwrap();
    let mut check = transaction::begin(&store, counter, &observed.guard()).unwrap();
    assert_eq!((observed.revision, check.read(1).unwrap()), (15, Some(15)));
    println!("15 contended increments preserved during {phase}");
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
