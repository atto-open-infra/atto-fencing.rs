//! Conditional-store fencing authority. The whole ownership/state record is the
//! linearization unit; a separate lease check followed by an unguarded write is unsafe.
use atto_object_store::{Condition, Error as StorageError, ObjectStore, Version};
use serde::{Deserialize, Serialize};
use std::fmt::Write;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Active,
    Hibernated,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    schema: u32,
    pub actor: String,
    pub owner: String,
    pub epoch: u64,
    pub revision: u64,
    pub phase: Phase,
    pub payload: Vec<u8>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Guard {
    actor: String,
    pub owner: String,
    pub epoch: u64,
    pub revision: u64,
}
impl Record {
    pub fn guard(&self) -> Guard {
        Guard {
            actor: self.actor.clone(),
            owner: self.owner.clone(),
            epoch: self.epoch,
            revision: self.revision,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Storage(StorageError),
    Missing,
    Stale,
    WrongPhase,
    Invalid,
    Exhausted,
}
impl From<StorageError> for Error {
    fn from(x: StorageError) -> Self {
        Self::Storage(x)
    }
}
type Result<T> = std::result::Result<T, Error>;
fn valid_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128
}
fn key(actor: &str) -> Result<String> {
    if !valid_id(actor) {
        return Err(Error::Invalid);
    }
    let mut s = String::from("authority/");
    for b in actor.as_bytes() {
        write!(&mut s, "{b:02x}").map_err(|_| Error::Invalid)?;
    }
    Ok(s)
}
fn decode(actor: &str, bytes: &[u8]) -> Result<Record> {
    let r: Record = serde_json::from_slice(bytes).map_err(|_| Error::Invalid)?;
    if r.schema != 1 || r.actor != actor || !valid_id(&r.owner) || r.epoch == 0 {
        return Err(Error::Invalid);
    }
    Ok(r)
}
fn write_record(store: &mut impl ObjectStore, record: &Record, condition: Condition) -> Result<()> {
    let bytes = serde_json::to_vec(record).map_err(|_| Error::Invalid)?;
    store.put(&key(&record.actor)?, bytes, condition)?;
    Ok(())
}
fn current(store: &impl ObjectStore, actor: &str) -> Result<(Record, Version)> {
    let o = store.get(&key(actor)?)?.ok_or(Error::Missing)?;
    Ok((decode(actor, &o.bytes)?, o.version))
}
pub fn read(store: &impl ObjectStore, actor: &str) -> Result<Record> {
    Ok(current(store, actor)?.0)
}
/// Requires caller authorization. Does not use a local clock or expiring lease.
pub fn create(
    store: &mut impl ObjectStore,
    actor: &str,
    owner: &str,
    payload: Vec<u8>,
) -> Result<Record> {
    if !valid_id(owner) {
        return Err(Error::Invalid);
    }
    let r = Record {
        schema: 1,
        actor: actor.into(),
        owner: owner.into(),
        epoch: 1,
        revision: 0,
        phase: Phase::Active,
        payload,
    };
    write_record(store, &r, Condition::Absent)?;
    Ok(r)
}
fn checked(
    store: &impl ObjectStore,
    actor: &str,
    guard: &Guard,
    phase: Phase,
) -> Result<(Record, Version)> {
    let (r, v) = current(store, actor)?;
    if r.guard() != *guard {
        return Err(Error::Stale);
    }
    if r.phase != phase {
        return Err(Error::WrongPhase);
    }
    Ok((r, v))
}
/// Every authoritative payload mutation validates the guard and uses one CAS.
pub fn commit(
    store: &mut impl ObjectStore,
    actor: &str,
    guard: &Guard,
    payload: Vec<u8>,
) -> Result<Record> {
    let (mut r, v) = checked(store, actor, guard, Phase::Active)?;
    r.revision = r.revision.checked_add(1).ok_or(Error::Exhausted)?;
    r.payload = payload;
    write_record(store, &r, Condition::Match(v))?;
    Ok(r)
}
/// Authorized coordinator only; must separately drain any in-flight external effects.
pub fn transfer(
    store: &mut impl ObjectStore,
    actor: &str,
    guard: &Guard,
    new_owner: &str,
) -> Result<Record> {
    change_owner(store, actor, guard, new_owner, Phase::Active)
}
fn change_owner(
    store: &mut impl ObjectStore,
    actor: &str,
    guard: &Guard,
    new_owner: &str,
    phase: Phase,
) -> Result<Record> {
    if !valid_id(new_owner) {
        return Err(Error::Invalid);
    }
    let (mut r, v) = checked(store, actor, guard, phase)?;
    r.epoch = r.epoch.checked_add(1).ok_or(Error::Exhausted)?;
    r.owner = new_owner.into();
    r.phase = Phase::Active;
    write_record(store, &r, Condition::Match(v))?;
    Ok(r)
}
/// Call only after the runtime has drained mailbox/effects and captured state.
pub fn hibernate(store: &mut impl ObjectStore, actor: &str, guard: &Guard) -> Result<Record> {
    let (mut r, v) = checked(store, actor, guard, Phase::Active)?;
    r.phase = Phase::Hibernated;
    write_record(store, &r, Condition::Match(v))?;
    Ok(r)
}
pub fn reactivate(
    store: &mut impl ObjectStore,
    actor: &str,
    guard: &Guard,
    new_owner: &str,
) -> Result<Record> {
    change_owner(store, actor, guard, new_owner, Phase::Hibernated)
}
/// Optional trusted-coordinator profile. Restrict authority writes to this
/// interface for protected transfers. Legacy transfer APIs remain available.
#[cfg(feature = "quorum")]
pub mod quorum {
    use super::*;
    use atto_consensus::{Membership, Transition, Vote};
    use sha2::{Digest, Sha256};
    pub struct Proposal {
        pub transition: Transition,
        pub parent: Vec<u8>,
        replacement: Vec<u8>,
        next: Record,
        version: Version,
    }
    /// Each authorized signer independently reconstructs this proposal from its
    /// trusted store and checks placement policy before reserving a durable vote.
    pub fn propose(
        store: &impl ObjectStore,
        actor: &str,
        guard: &Guard,
        destination: &str,
    ) -> Result<Proposal> {
        if !valid_id(destination) || destination == guard.owner {
            return Err(Error::Invalid);
        }
        let (mut next, version) = checked(store, actor, guard, Phase::Active)?;
        let parent = serde_json::to_vec(&next).map_err(|_| Error::Invalid)?;
        next.owner = destination.into();
        next.epoch = next.epoch.checked_add(1).ok_or(Error::Exhausted)?;
        let replacement = serde_json::to_vec(&next).map_err(|_| Error::Invalid)?;
        let transition = Transition {
            actor: actor.into(),
            owner: destination.into(),
            next_epoch: next.epoch,
            parent: Sha256::digest(&parent).into(),
            replacement: Sha256::digest(&replacement).into(),
        };
        Ok(Proposal {
            transition,
            parent,
            replacement,
            next,
            version,
        })
    }
    /// Reconstruct the proposed successor at commit time and write only if the
    /// exact version observed during validation still holds.
    pub fn transfer(
        store: &mut impl ObjectStore,
        actor: &str,
        guard: &Guard,
        destination: &str,
        config: &Membership,
        votes: &[Vote],
    ) -> Result<Record> {
        let proposal = propose(store, actor, guard, destination)?;
        config
            .verify(
                &proposal.transition,
                votes,
                guard.epoch,
                &proposal.parent,
                &proposal.replacement,
            )
            .map_err(|_| Error::Invalid)?;
        write_record(store, &proposal.next, Condition::Match(proposal.version))?;
        Ok(proposal.next)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use atto_object_store::MemoryStore;
    #[test]
    fn transfer_fences_old_owner_and_preserves_committed_state() {
        let mut s = MemoryStore::default();
        let a = create(&mut s, "actor", "n1", vec![1]).unwrap();
        let a = commit(&mut s, "actor", &a.guard(), vec![2]).unwrap();
        let b = transfer(&mut s, "actor", &a.guard(), "n2").unwrap();
        assert_eq!(b.epoch, 2);
        assert_eq!(b.payload, vec![2]);
        assert_eq!(
            commit(&mut s, "actor", &a.guard(), vec![9]),
            Err(Error::Stale)
        );
        assert_eq!(
            commit(&mut s, "actor", &b.guard(), vec![3])
                .unwrap()
                .revision,
            2
        );
    }
    #[test]
    fn sleep_blocks_writes_and_wake_changes_epoch() {
        let mut s = MemoryStore::default();
        let a = create(&mut s, "x", "n1", vec![42]).unwrap();
        let h = hibernate(&mut s, "x", &a.guard()).unwrap();
        assert_eq!(
            commit(&mut s, "x", &a.guard(), vec![]),
            Err(Error::WrongPhase)
        );
        let b = reactivate(&mut s, "x", &h.guard(), "n3").unwrap();
        assert_eq!(b.epoch, 2);
        assert_eq!(b.payload, vec![42]);
        assert_eq!(reactivate(&mut s, "x", &h.guard(), "n2"), Err(Error::Stale));
    }
    struct Race {
        inner: MemoryStore,
        compete: bool,
    }
    impl ObjectStore for Race {
        fn get(
            &self,
            key: &str,
        ) -> std::result::Result<Option<atto_object_store::Object>, StorageError> {
            self.inner.get(key)
        }
        fn put(
            &mut self,
            key: &str,
            bytes: Vec<u8>,
            condition: Condition,
        ) -> std::result::Result<Version, StorageError> {
            if self.compete {
                self.compete = false;
                let prior = self.inner.get(key)?.unwrap();
                let mut winner: Record = serde_json::from_slice(&prior.bytes).unwrap();
                winner.epoch += 1;
                winner.owner = "winner".into();
                self.inner.put(
                    key,
                    serde_json::to_vec(&winner).unwrap(),
                    Condition::Match(prior.version),
                )?;
            }
            self.inner.put(key, bytes, condition)
        }
    }
    #[test]
    fn race_between_validation_and_write_is_fenced() {
        let mut s = Race {
            inner: MemoryStore::default(),
            compete: false,
        };
        let a = create(&mut s, "x", "n1", vec![1]).unwrap();
        s.compete = true;
        assert_eq!(
            commit(&mut s, "x", &a.guard(), vec![9]),
            Err(Error::Storage(StorageError::PreconditionFailed))
        );
        let b = read(&s, "x").unwrap();
        assert_eq!(b.owner, "winner");
        assert_eq!(b.payload, vec![1]);
    }

    #[cfg(feature = "quorum")]
    #[test]
    fn two_votes_fence_a_transfer_and_still_require_cas() {
        use atto_consensus::Membership;
        use ed25519_dalek::SigningKey;
        let keys = [1u8, 2, 3].map(|n| SigningKey::from_bytes(&[n; 32]));
        let config = Membership::new([0; 32], keys.each_ref().map(|k| k.verifying_key())).unwrap();
        let mut s = Race {
            inner: MemoryStore::default(),
            compete: false,
        };
        let guard = create(&mut s, "x", "old", vec![1]).unwrap().guard();
        let p = quorum::propose(&s, "x", &guard, "next").unwrap();
        let mut journal = MemoryStore::default();
        let votes = keys[..2]
            .iter()
            .map(|k| {
                config
                    .vote(&mut journal, k, guard.epoch, &p.parent, &p.transition)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            quorum::transfer(&mut s, "x", &guard, "other", &config, &votes),
            Err(Error::Invalid)
        );
        assert_eq!(
            quorum::transfer(&mut s, "x", &guard, "next", &config, &votes[..1]),
            Err(Error::Invalid)
        );
        let mut race = Race {
            inner: MemoryStore::default(),
            compete: false,
        };
        create(&mut race, "x", "old", vec![1]).unwrap();
        race.compete = true;
        assert_eq!(
            quorum::transfer(&mut race, "x", &guard, "next", &config, &votes),
            Err(Error::Storage(StorageError::PreconditionFailed))
        );
        let updated = quorum::transfer(&mut s, "x", &guard, "next", &config, &votes).unwrap();
        assert_eq!((updated.owner.as_str(), updated.epoch), ("next", 2));
        assert_eq!(
            quorum::transfer(&mut s, "x", &guard, "next", &config, &votes),
            Err(Error::Stale)
        );
    }
}
