// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The memory a compressed batch's staged records are charged against.
//!
//! Rust-only, with no Java counterpart (DoD #7). Java's codec stream compresses each record into
//! the batch's pooled buffer as it is appended, so the records never sit uncompressed outside
//! `buffer.memory`. For every codec (`cpu_pool::stages`), the Rust builder stages them
//! uncompressed until the batch is closed for appends and they are compressed as one block
//! (`PendingCompression`), on the CPU pool for gzip and zstd and by the Sender's drain for snappy
//! and lz4; a
//! [`StagingCharge`] reserves those staged bytes from a [`StagingBudget`] (the producer's
//! `BufferPool`) in steps, and gives them back when it is dropped, which happens when the staged
//! bytes go away: once compressed, on the pool thread or on the caller, or discarded.
//!
//! The budget is a trait so this module does not depend on the producer.

use std::sync::Arc;

/// Memory a [`StagingCharge`] reserves from and releases to.
pub(crate) trait StagingBudget: Send + Sync {
    /// Reserves `bytes` if they are available now, without waiting.
    ///
    /// # Returns
    ///
    /// Whether the bytes were reserved.
    fn try_reserve_staging(&self, bytes: usize) -> bool;

    /// Gives back `bytes` reserved by [`Self::try_reserve_staging`].
    fn release_staging(&self, bytes: usize);
}

/// The bytes reserved for one batch's staged records, released on drop.
pub(crate) struct StagingCharge {
    budget: Arc<dyn StagingBudget>,
    step: usize,
    reserved: usize,
}

impl StagingCharge {
    /// A charge that reserves from `budget` in multiples of `step` bytes, holding nothing yet.
    pub(crate) fn new(budget: Arc<dyn StagingBudget>, step: usize) -> Self {
        Self::with_reserved(budget, step, 0)
    }

    /// A charge that takes over `reserved` bytes already reserved from `budget` (the first step,
    /// reserved together with the batch's buffer), and reserves more in multiples of `step`.
    pub(crate) fn with_reserved(budget: Arc<dyn StagingBudget>, step: usize, reserved: usize) -> Self {
        Self { budget, step: step.max(1), reserved }
    }

    /// Makes the charge cover `bytes` staged bytes, reserving the missing bytes, rounded up to a
    /// multiple of the step, when it does not yet.
    ///
    /// # Returns
    ///
    /// Whether the charge covers `bytes`. On `false` nothing more was reserved.
    #[inline]
    pub(crate) fn cover(&mut self, bytes: usize) -> bool {
        if bytes <= self.reserved {
            return true;
        }
        let missing = (bytes - self.reserved).div_ceil(self.step) * self.step;
        if !self.budget.try_reserve_staging(missing) {
            return false;
        }
        self.reserved += missing;
        true
    }

    /// The bytes reserved.
    pub(crate) fn reserved(&self) -> usize {
        self.reserved
    }
}

impl Drop for StagingCharge {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.budget.release_staging(self.reserved);
        }
    }
}

impl std::fmt::Debug for StagingCharge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagingCharge")
            .field("step", &self.step)
            .field("reserved", &self.reserved)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// A budget of `available` bytes.
    struct Budget(Mutex<usize>);

    impl StagingBudget for Budget {
        fn try_reserve_staging(&self, bytes: usize) -> bool {
            let mut available = self.0.lock().unwrap();
            if *available < bytes {
                return false;
            }
            *available -= bytes;
            true
        }

        fn release_staging(&self, bytes: usize) {
            *self.0.lock().unwrap() += bytes;
        }
    }

    #[test]
    fn test_cover_reserves_in_steps_and_drop_releases() {
        let budget = Arc::new(Budget(Mutex::new(250)));
        let mut charge = StagingCharge::new(Arc::clone(&budget) as Arc<dyn StagingBudget>, 100);
        assert!(charge.cover(0));
        assert_eq!(0, charge.reserved());
        assert!(charge.cover(1));
        assert_eq!(100, charge.reserved());
        assert!(charge.cover(100));
        assert_eq!(100, charge.reserved(), "covered: no reservation");
        assert!(charge.cover(150));
        assert_eq!(200, charge.reserved());
        assert_eq!(50, *budget.0.lock().unwrap());
        assert!(!charge.cover(201), "the budget has 50 bytes, the step is 100");
        assert_eq!(200, charge.reserved(), "nothing reserved on failure");
        assert_eq!(50, *budget.0.lock().unwrap());
        drop(charge);
        assert_eq!(250, *budget.0.lock().unwrap());
    }

    #[test]
    fn test_with_reserved_takes_over_the_bytes() {
        let budget = Arc::new(Budget(Mutex::new(150)));
        // 100 bytes reserved elsewhere from a budget of 250.
        let mut charge = StagingCharge::with_reserved(Arc::clone(&budget) as Arc<dyn StagingBudget>, 100, 100);
        assert!(charge.cover(100));
        assert_eq!(150, *budget.0.lock().unwrap(), "covered by the bytes taken over");
        assert!(charge.cover(101));
        assert_eq!(200, charge.reserved());
        drop(charge);
        assert_eq!(250, *budget.0.lock().unwrap(), "the bytes taken over are released too");
    }
}
