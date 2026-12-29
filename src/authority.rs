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
    pub owner: String,
    pub epoch: u64,
    pub revision: u64,
}
impl Record {
    pub fn guard(&self) -> Guard {
        Guard {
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
}
