//! In-memory reference model, not a distributed fencing authority.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Stale,
    Exhausted,
}
#[derive(Default)]
pub struct Fence {
    epoch: u64,
}
impl Fence {
    pub fn acquire(&mut self) -> Result<u64, Error> {
        self.epoch = self.epoch.checked_add(1).ok_or(Error::Exhausted)?;
        Ok(self.epoch)
    }
    pub fn validate(&self, epoch: u64) -> Result<(), Error> {
        if epoch != 0 && epoch == self.epoch {
            Ok(())
        } else {
            Err(Error::Stale)
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stale_writer_rejected() {
        let mut f = Fence::default();
        assert_eq!(f.validate(0), Err(Error::Stale));
        let old = f.acquire().unwrap();
        let new = f.acquire().unwrap();
        assert_eq!(f.validate(old), Err(Error::Stale));
        assert_eq!(f.validate(new), Ok(()));
    }
    #[test]
    fn overflow_fails_closed() {
        let mut f = Fence { epoch: u64::MAX };
        assert_eq!(f.acquire(), Err(Error::Exhausted));
    }
}

pub mod authority;
pub mod transaction;
pub mod worker;
