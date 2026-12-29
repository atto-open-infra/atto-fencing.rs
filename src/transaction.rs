//! Snapshot transactions over one dedicated authority record. The host must
//! keep each record in one non-rollback store and exclude raw payload writers.
use crate::authority::{self, Error, Guard, Phase, Record};
use atto_object_store::ObjectStore;
use std::collections::{BTreeMap, BTreeSet};

const LIMIT: usize = 256;
// Tombstones retain versions, including after a key returns to absence.
type Rows = BTreeMap<u64, (u64, Option<i64>)>;
type Result<T> = std::result::Result<T, Error>;

fn rows(record: &Record) -> Result<Rows> {
    if record.phase != Phase::Active {
        return Err(Error::WrongPhase);
    }
    if record.payload.is_empty() && record.revision == 0 {
        return Ok(Rows::new());
    }
    if record.payload.len() > 32768 {
        return Err(Error::Invalid);
    }
    let rows: Rows = serde_json::from_slice(&record.payload).map_err(|_| Error::Invalid)?;
    if rows.len() > LIMIT
        || rows.values().any(|(v, _)| *v == 0 || *v > record.revision)
        || serde_json::to_vec(&rows).map_err(|_| Error::Invalid)? != record.payload
    {
        return Err(Error::Invalid);
    }
    Ok(rows)
}

/// Non-cloneable. Reads include staged writes. Point keys only, no scans.
#[derive(Debug)]
pub struct Transaction {
    actor: String,
    guard: Guard,
    snapshot: Rows,
    accessed: BTreeSet<u64>,
    writes: BTreeMap<u64, Option<i64>>,
}

pub fn begin(store: &impl ObjectStore, actor: &str, guard: &Guard) -> Result<Transaction> {
    let record = authority::read(store, actor)?;
    if record.guard() != *guard {
        return Err(Error::Stale);
    }
    Ok(Transaction {
        actor: actor.into(),
        guard: guard.clone(),
        snapshot: rows(&record)?,
        accessed: BTreeSet::new(),
        writes: BTreeMap::new(),
    })
}

impl Transaction {
    fn touch(&mut self, key: u64) -> Result<()> {
        if self.accessed.len() == LIMIT && !self.accessed.contains(&key) {
            return Err(Error::Exhausted);
        }
        self.accessed.insert(key);
        Ok(())
    }
    pub fn read(&mut self, key: u64) -> Result<Option<i64>> {
        self.touch(key)?;
        Ok(self
            .writes
            .get(&key)
            .copied()
            .unwrap_or_else(|| self.snapshot.get(&key).and_then(|row| row.1)))
    }
    pub fn stage(&mut self, key: u64, value: Option<i64>) -> Result<()> {
        self.touch(key)?;
        self.writes.insert(key, value);
        Ok(())
    }
    pub fn abort(self) {}
    /// Serialize against the latest record and publish with its exact guard.
    /// The final conditional write also rejects races after read validation.
    pub fn commit(self, store: &mut impl ObjectStore) -> Result<Record> {
        let record = authority::read(store, &self.actor)?;
        if record.owner != self.guard.owner
            || record.epoch != self.guard.epoch
            || record.revision < self.guard.revision
        {
            return Err(Error::Stale);
        }
        let mut live = rows(&record)?;
        if self
            .accessed
            .iter()
            .any(|k| self.snapshot.get(k) != live.get(k))
        {
            return Err(Error::Stale);
        }
        if self.writes.is_empty() {
            return Ok(record);
        }
        let version = record.revision.checked_add(1).ok_or(Error::Exhausted)?;
        for (key, value) in self.writes {
            live.insert(key, (version, value));
        }
        if live.len() > LIMIT {
            return Err(Error::Exhausted);
        }
        let payload = serde_json::to_vec(&live).map_err(|_| Error::Invalid)?;
        authority::commit(store, &self.actor, &record.guard(), payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use atto_object_store::MemoryStore;
    fn setup() -> (MemoryStore, Guard) {
        let mut s = MemoryStore::default();
        let g = authority::create(&mut s, "actor", "node", vec![])
            .unwrap()
            .guard();
        (s, g)
    }
    #[test]
    fn scope_and_migration() {
        let (mut s, g) = setup();
        authority::create(&mut s, "other", "node", vec![]).unwrap();
        assert_eq!(
            authority::commit(&mut s, "other", &g, vec![5]),
            Err(Error::Stale)
        );
        let tx = begin(&s, "actor", &g).unwrap();
        let asleep = authority::hibernate(&mut s, "actor", &g).unwrap();
        assert!(matches!(begin(&s, "actor", &g), Err(Error::WrongPhase)));
        authority::reactivate(&mut s, "actor", &asleep.guard(), "next").unwrap();
        assert_eq!(tx.commit(&mut s), Err(Error::Stale));
    }
    #[test]
    fn write_skew_and_disjoint_rebase() {
        let (mut s, g) = setup();
        let mut a = begin(&s, "actor", &g).unwrap();
        let mut b = begin(&s, "actor", &g).unwrap();
        let mut c = begin(&s, "actor", &g).unwrap();
        a.read(2).unwrap();
        b.read(1).unwrap();
        a.stage(1, Some(5)).unwrap();
        a.stage(3, Some(-5)).unwrap();
        assert_eq!(a.read(1), Ok(Some(5)));
        b.stage(2, Some(4)).unwrap();
        c.stage(7, Some(3)).unwrap();
        a.commit(&mut s).unwrap();
        assert_eq!(b.commit(&mut s), Err(Error::Stale));
        let g = c.commit(&mut s).unwrap().guard();
        let mut t = begin(&s, "actor", &g).unwrap();
        assert_eq!(
            [t.read(1), t.read(2), t.read(3), t.read(7)],
            [Ok(Some(5)), Ok(None), Ok(Some(-5)), Ok(Some(3))]
        );
    }
    #[test]
    fn absent_insert_delete_conflicts() {
        let (mut s, g) = setup();
        let mut old = begin(&s, "actor", &g).unwrap();
        assert_eq!(old.read(1), Ok(None));
        let mut g = g;
        for value in [Some(10), None] {
            let mut t = begin(&s, "actor", &g).unwrap();
            t.stage(1, value).unwrap();
            g = t.commit(&mut s).unwrap().guard();
        }
        assert_eq!(old.commit(&mut s), Err(Error::Stale));
    }
    #[test]
    fn bounded_abort() {
        let (mut s, g) = setup();
        let mut t = begin(&s, "actor", &g).unwrap();
        for key in 0..256 {
            t.stage(key, Some(1)).unwrap();
        }
        assert_eq!(t.stage(256, None), Err(Error::Exhausted));
        t.abort();
        assert_eq!(authority::read(&s, "actor").unwrap().guard(), g);
        let mut tx = begin(&s, "actor", &g).unwrap();
        authority::transfer(&mut s, "actor", &g, "elsewhere").unwrap();
        tx.stage(3, Some(5)).unwrap();
        assert_eq!(tx.commit(&mut s), Err(Error::Stale));
    }
}

#[cfg(all(test, feature = "quorum"))]
mod partitions {
    use super::*;
    use crate::authority::quorum;
    use atto_consensus::Membership;
    use atto_object_store::MemoryStore;
    use ed25519_dalek::SigningKey;

    // Exhaust every nontrivial bipartition. Each signer retains its own journal.
    // This simulates connectivity by restricting delivery, without a network.
    #[test]
    fn minority_cannot_transfer_or_replay_after_heal() {
        let keys = [1u8, 2, 3].map(|n| SigningKey::from_bytes(&[n; 32]));
        let group = Membership::new([7; 32], keys.each_ref().map(|k| k.verifying_key())).unwrap();
        for isolated in 0..3 {
            let mut store = MemoryStore::default();
            let mut logs: [MemoryStore; 3] = std::array::from_fn(|_| MemoryStore::default());
            let guard = authority::create(&mut store, "a", "origin", vec![])
                .unwrap()
                .guard();
            let mut pending = begin(&store, "a", &guard).unwrap();
            pending.stage(1, Some(8)).unwrap();
            let left = quorum::propose(&store, "a", &guard, "minority").unwrap();
            let right = quorum::propose(&store, "a", &guard, "majority").unwrap();
            let minority = [group
                .vote(
                    &mut logs[isolated],
                    &keys[isolated],
                    guard.epoch,
                    &left.parent,
                    &left.transition,
                )
                .unwrap()];
            assert_eq!(
                quorum::transfer(&mut store, "a", &guard, "minority", &group, &minority),
                Err(Error::Invalid)
            );
            let mut majority = Vec::new();
            for (i, key) in keys.iter().enumerate() {
                if i == isolated {
                    continue;
                }
                majority.push(
                    group
                        .vote(
                            &mut logs[i],
                            key,
                            guard.epoch,
                            &right.parent,
                            &right.transition,
                        )
                        .unwrap(),
                );
                assert!(group
                    .vote(
                        &mut logs[i],
                        key,
                        guard.epoch,
                        &left.parent,
                        &left.transition
                    )
                    .is_err());
            }
            let next =
                quorum::transfer(&mut store, "a", &guard, "majority", &group, &majority).unwrap();
            assert_eq!(pending.commit(&mut store), Err(Error::Stale));
            assert_eq!(
                quorum::transfer(&mut store, "a", &guard, "minority", &group, &minority),
                Err(Error::Stale)
            );
            assert_eq!(authority::read(&store, "a").unwrap(), next);
            let mut tx = begin(&store, "a", &next.guard()).unwrap();
            assert_eq!(tx.read(1), Ok(None));
            tx.stage(1, Some(9)).unwrap();
            tx.commit(&mut store).unwrap();
        }
    }
}
