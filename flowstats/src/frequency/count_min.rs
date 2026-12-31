// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025 flowstats Contributors
// SPDX-FileContributor: https://github.com/vnvo/flowstats/blob/v0.1.2/src/frequency/count_min.rs

//! Count-Min Sketch frequency estimator
//!
//! The Count-Min Sketch is a probabilistic data structure for estimating
//! the frequency of elements in a data stream.

use crate::error::{AddError, MergeError};
use crate::math;
use xxhash_rust::xxh3::xxh3_64_with_seed;

#[cfg(feature = "std")]
use std::vec::Vec;

#[cfg(not(feature = "std"))]
extern crate alloc;
#[cfg(not(feature = "std"))]
use alloc::{format, vec, vec::Vec};

/// Count-Min Sketch for frequency estimation
///
/// The Count-Min Sketch provides frequency estimates with the following guarantees:
/// - Point query: `actual_count <= estimate <= actual_count + ε * N`
/// - Where ε = e/width and N is the total count
/// - Probability of exceeding the error bound: δ = 1/2^depth
///
/// # Example
///
/// ```
/// use flowstats::frequency::CountMinSketch;
///
/// // Create with 1% error rate and 0.1% failure probability
/// let mut cms = CountMinSketch::new(0.01, 0.001);
///
/// // Add items
/// cms.add(b"apple", 5);
/// cms.add(b"banana", 3);
/// cms.add(b"apple", 2);
///
/// // Query frequency
/// let apple_count = cms.estimate(b"apple"); // ~7
/// let banana_count = cms.estimate(b"banana"); // ~3
/// ```
#[derive(Clone, Debug)]
pub struct CountMinSketch {
    /// Width of each row
    width: usize,
    /// Number of rows (hash functions)
    depth: usize,
    /// Counter table
    table: Vec<Vec<u64>>,
    /// Total count of all items
    total_count: u64,
    /// Seeds for hash functions
    seeds: Vec<u64>,
}

impl CountMinSketch {
    /// Create a new Count-Min Sketch with the given error parameters
    ///
    /// # Arguments
    ///
    /// * `epsilon` - Maximum overcount as a fraction of total (e.g., 0.01 for 1%)
    /// * `delta` - Probability of exceeding the error bound (e.g., 0.001 for 0.1%)
    ///
    /// # Panics
    ///
    /// Panics if epsilon or delta are not in (0, 1)
    pub fn new(epsilon: f64, delta: f64) -> Self {
        assert!(epsilon > 0.0 && epsilon < 1.0, "epsilon must be in (0, 1)");
        assert!(delta > 0.0 && delta < 1.0, "delta must be in (0, 1)");

        let (width, depth) = Self::dimensions_for(epsilon, delta);
        Self::with_dimensions(width, depth)
    }

    /// The `(width, depth)` that `new(epsilon, delta)` would allocate, without allocating.
    /// A width too large for `usize` saturates to `usize::MAX`.
    pub fn dimensions_for(epsilon: f64, delta: f64) -> (usize, usize) {
        // width = ceil(e / epsilon)
        // depth = ceil(ln(1/delta))
        let width = math::ceil(core::f64::consts::E / epsilon) as usize;
        let depth = math::ceil(math::ln(1.0 / delta)) as usize;
        (width, depth)
    }

    /// The `size_bytes()` a sketch of these dimensions will report, without allocating.
    /// Returns `None` if the size does not fit in `usize`.
    pub fn size_bytes_for(width: usize, depth: usize) -> Option<usize> {
        let counters = width
            .checked_mul(depth)?
            .checked_mul(core::mem::size_of::<u64>())?;
        let row_headers = depth.checked_mul(core::mem::size_of::<Vec<u64>>())?;
        let seeds = depth.checked_mul(core::mem::size_of::<u64>())?;
        core::mem::size_of::<Self>()
            .checked_add(row_headers)?
            .checked_add(counters)?
            .checked_add(seeds)
    }

    /// Create a Count-Min Sketch with specific dimensions
    ///
    /// # Arguments
    ///
    /// * `width` - Width of each row (larger = lower error)
    /// * `depth` - Number of rows (larger = lower failure probability)
    pub fn with_dimensions(width: usize, depth: usize) -> Self {
        assert!(width > 0, "width must be positive");
        assert!(depth > 0, "depth must be positive");

        // Generate random seeds for hash functions
        let seeds: Vec<u64> = (0..depth)
            .map(|i| (i as u64).wrapping_mul(0x9e3779b97f4a7c15))
            .collect();

        Self {
            width,
            depth,
            table: vec![vec![0u64; width]; depth],
            total_count: 0,
            seeds,
        }
    }

    /// Get the width of the sketch
    pub fn width(&self) -> usize {
        self.width
    }

    /// Get the depth of the sketch
    pub fn depth(&self) -> usize {
        self.depth
    }

    /// Get the total count of all items
    pub fn total_count(&self) -> u64 {
        self.total_count
    }

    /// Add count to an item
    pub fn add(&mut self, item: &[u8], count: u64) -> Result<(), AddError> {
        self.add_and_estimate(item, count).map(|_| ())
    }

    /// Add count to an item and return its new estimate, hashing the item once per row.
    ///
    /// Every counter is checked before any is written, so a failed add leaves the sketch unchanged.
    pub fn add_and_estimate(&mut self, item: &[u8], count: u64) -> Result<u64, AddError> {
        // shortcut: columns for up to 16 rows live on the stack; deeper sketches allocate.
        const STACK_ROWS: usize = 16;
        let total = Self::weighted_add(self.total_count, count, 1).ok_or(AddError::Overflow)?;
        let mut stack_cols = [0usize; STACK_ROWS];
        let mut heap_cols;
        let cols: &mut [usize] = if self.depth <= STACK_ROWS {
            &mut stack_cols[..self.depth]
        } else {
            heap_cols = vec![0usize; self.depth];
            &mut heap_cols
        };
        for ((col, &seed), row) in cols.iter_mut().zip(&self.seeds).zip(&self.table) {
            let hash = xxh3_64_with_seed(item, seed);
            *col = (hash as usize) % self.width;
            Self::weighted_add(row[*col], count, 1).ok_or(AddError::Overflow)?;
        }
        let mut min_count = u64::MAX;
        for (&col, row) in cols.iter().zip(self.table.iter_mut()) {
            row[col] += count;
            min_count = min_count.min(row[col]);
        }
        self.total_count = total;
        Ok(min_count)
    }

    /// Estimate the frequency of an item
    pub fn estimate(&self, item: &[u8]) -> u64 {
        let mut min_count = u64::MAX;

        for (row, &seed) in self.seeds.iter().enumerate() {
            let hash = xxh3_64_with_seed(item, seed);
            let col = (hash as usize) % self.width;
            min_count = min_count.min(self.table[row][col]);
        }

        min_count
    }

    //Checked weighting where being above i64::MAX would fail the CMS.INFO call because of a cast.
    /// Returns None if the weighted sum would exceed i64::MAX.
    fn weighted_add(a: u64, b: u64, weight: u64) -> Option<u64> {
        let product = b.checked_mul(weight)?;
        let sum = a.checked_add(product)?;
        if sum > i64::MAX as u64 {
            return None;
        }
        Some(sum)
    }

    /// Merge another sketch into this one by adding its counters element-wise
    ///
    /// Returns an error if the two sketches do not have the same width and depth.
    /// Returns an error if the counter goes above MAX::i64
    pub fn merge(&mut self, other: &Self, weight: u64) -> Result<(), MergeError> {
        if self.width != other.width || self.depth != other.depth {
            return Err(MergeError::IncompatibleConfig {
                expected: format!("{}x{}", self.width, self.depth),
                found: format!("{}x{}", other.width, other.depth,),
            });
        }

        //Sketches should be the same seeding as to be equivalent to merge.
        if self.seeds != other.seeds {
            return Err(MergeError::NotEqualSeeds);
        }

        //Weight total count and add them together.  Checked on i64::MAX because of casting in CMS.INFO
        let sum = Self::weighted_add(self.total_count, other.total_count, weight)
            .ok_or(MergeError::Overflow)?;

        for row in 0..self.depth {
            for col in 0..self.width {
                let resulting_count =
                    Self::weighted_add(self.table[row][col], other.table[row][col], weight)
                        .ok_or(MergeError::Overflow)?;
                self.table[row][col] = resulting_count;
            }
        }

        self.total_count = sum;

        Ok(())
    }

    /// Heap + inline memory footprint of the sketch in bytes: the struct, the row headers,
    /// every row's counters and the seeds, by allocated capacity.
    pub fn size_bytes(&self) -> usize {
        core::mem::size_of::<Self>()
            + self.table.capacity() * core::mem::size_of::<Vec<u64>>()
            + self.table.iter().map(Vec::capacity).sum::<usize>() * core::mem::size_of::<u64>()
            + self.seeds.capacity() * core::mem::size_of::<u64>()
    }

    /// The counters as little-endian bytes, row by row.
    pub fn table_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.depth * self.width * 8);
        for row in &self.table {
            for counter in row {
                bytes.extend_from_slice(&counter.to_le_bytes());
            }
        }
        bytes
    }

    /// The row seeds as little-endian bytes.
    pub fn seed_bytes(&self) -> Vec<u8> {
        self.seeds
            .iter()
            .flat_map(|seed| seed.to_le_bytes())
            .collect()
    }

    /// Rebuild a sketch from its dimensions, total count, `seed_bytes` and `table_bytes` output.
    ///
    /// Returns `None` if a dimension is zero, `seeds` is not `depth * 8` bytes or `table` is
    /// not `depth * width * 8` bytes.
    pub fn from_parts(
        width: usize,
        depth: usize,
        total_count: u64,
        seeds: &[u8],
        table: &[u8],
    ) -> Option<Self> {
        if width == 0 || depth == 0 {
            return None;
        }
        if depth.checked_mul(8)? != seeds.len() {
            return None;
        }
        if depth.checked_mul(width)?.checked_mul(8)? != table.len() {
            return None;
        }

        let mut sketch = Self::with_dimensions(width, depth);
        sketch.total_count = total_count;
        for (seed, bytes) in sketch.seeds.iter_mut().zip(seeds.chunks_exact(8)) {
            *seed = u64::from_le_bytes(bytes.try_into().unwrap());
        }
        for (row, row_bytes) in sketch.table.iter_mut().zip(table.chunks_exact(width * 8)) {
            for (counter, bytes) in row.iter_mut().zip(row_bytes.chunks_exact(8)) {
                *counter = u64::from_le_bytes(bytes.try_into().unwrap());
            }
        }
        Some(sketch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic() {
        let mut cms = CountMinSketch::new(0.01, 0.01);

        let _ = cms.add(b"apple", 5);
        let _ = cms.add(b"banana", 3);
        let _ = cms.add(b"cherry", 1);
        let _ = cms.add(b"apple", 2);

        // Estimates should be at least the true count
        assert!(cms.estimate(b"apple") >= 7);
        assert!(cms.estimate(b"banana") >= 3);
        assert!(cms.estimate(b"cherry") >= 1);
    }

    #[test]
    fn test_empty() {
        let cms = CountMinSketch::new(0.01, 0.01);
        assert_eq!(cms.estimate(b"anything"), 0);
        assert_eq!(cms.total_count(), 0);
    }

    #[test]
    fn test_merge() {
        let mut cms1 = CountMinSketch::with_dimensions(1000, 5);
        let mut cms2 = CountMinSketch::with_dimensions(1000, 5);

        let _ = cms1.add(b"apple", 5);
        let _ = cms2.add(b"banana", 3);

        cms1.merge(&cms2, 1).unwrap();

        assert!(cms1.estimate(b"apple") >= 5);
        assert!(cms1.estimate(b"banana") >= 3);
        assert_eq!(cms1.total_count(), 8);
    }

    #[test]
    fn test_merge_incompatible() {
        let mut cms1 = CountMinSketch::with_dimensions(1000, 5);
        let cms2 = CountMinSketch::with_dimensions(2000, 5);

        assert!(cms1.merge(&cms2, 1).is_err());
    }

    #[test]
    fn test_dimensions() {
        let cms = CountMinSketch::with_dimensions(1000, 5);
        assert_eq!(cms.width(), 1000);
        assert_eq!(cms.depth(), 5);
    }

    #[test]
    fn test_heavy_usage() {
        let mut cms = CountMinSketch::new(0.01, 0.001);

        // Add 100,000 items
        for i in 0..100_000 {
            let item = format!("user_{}", i % 1000); // 1000 unique items
            let _ = cms.add(item.as_bytes(), 1);
        }

        // Each item should have been added ~100 times
        // With 1% error, we allow some slack
        for i in 0..10 {
            let item = format!("user_{}", i);
            let estimate = cms.estimate(item.as_bytes());
            // Should be at least 100, and not more than 100 + error_bound
            assert!(estimate >= 100, "item {} estimate {} < 100", i, estimate);
        }
    }

    #[test]
    fn test_fail_merge_with_overflow_total_count() {
        let mut dest = CountMinSketch::with_dimensions(1000, 5);
        let mut cms1 = CountMinSketch::with_dimensions(1000, 5);
        let mut cms2 = CountMinSketch::with_dimensions(1000, 5);
        let _ = cms1.add("a".as_bytes(), 10);
        let _ = cms2.add("dfasdf".as_bytes(), i64::MAX as u64 - 9);
        let result = dest.merge(&cms1, 1);
        let result2 = dest.merge(&cms2, 1);
        assert_eq!(result, Ok(()));
        //Overflows from total_count i64::MAX + 1
        assert_eq!(result2, Err(MergeError::Overflow));
    }

    #[test]
    fn test_fail_add_with_overflow() {
        let mut cms1 = CountMinSketch::with_dimensions(1000, 5);
        let r = cms1.add("a".as_bytes(), i64::MAX as u64);
        //Adding max i64 is fine.  One more will overflow.
        assert!(r.is_ok());
        let r2 = cms1.add("a".as_bytes(), 1);
        assert_eq!(r2.unwrap_err(), AddError::Overflow);
    }

    #[test]
    fn test_fail_add_with_overflow_from_total_count_across_items() {
        // Each item's count is a quarter of i64::MAX, so no single counter can overflow.
        // Four of them sum to i64::MAX - 3, and the fifth overflows total_count.
        let quarter = i64::MAX as u64 / 4;
        let mut cms = CountMinSketch::with_dimensions(1000, 5);

        for item in ["a", "b", "c", "d"] {
            assert!(cms.add(item.as_bytes(), quarter).is_ok());
        }
        assert_eq!(cms.total_count(), 4 * quarter);

        let r = cms.add("e".as_bytes(), quarter);
        assert_eq!(r.unwrap_err(), AddError::Overflow);

        // A failed add leaves the sketch unchanged.
        assert_eq!(cms.total_count(), 4 * quarter);
        assert_eq!(cms.estimate("e".as_bytes()), 0);
    }

    #[test]
    fn test_parts_round_trip() {
        let mut cms = CountMinSketch::with_dimensions(100, 4);
        // A seed that is not the default for its row must survive the round trip.
        cms.seeds[1] = 12345;
        let _ = cms.add(b"apple", 5);
        let _ = cms.add(b"banana", 3);
        let _ = cms.add(b"cherry", 10);

        let seeds = cms.seed_bytes();
        let table = cms.table_bytes();
        let restored =
            CountMinSketch::from_parts(100, 4, cms.total_count(), &seeds, &table).unwrap();

        assert_eq!(restored.total_count(), cms.total_count());
        assert_eq!(restored.estimate(b"apple"), cms.estimate(b"apple"));
        assert_eq!(restored.estimate(b"banana"), cms.estimate(b"banana"));
        assert_eq!(restored.estimate(b"cherry"), cms.estimate(b"cherry"));

        // Wrong seeds or table length and zero dimensions are rejected.
        assert!(CountMinSketch::from_parts(100, 4, 0, &seeds[8..], &table).is_none());
        assert!(CountMinSketch::from_parts(101, 4, 0, &seeds, &table).is_none());
        assert!(CountMinSketch::from_parts(0, 4, 0, &[], &[]).is_none());
        assert!(CountMinSketch::from_parts(usize::MAX, 4, 0, &seeds, &table).is_none());
    }

    #[test]
    fn test_size_bytes_counts_every_allocation() {
        let mut cms = CountMinSketch::with_dimensions(2000, 5);
        let expected = core::mem::size_of::<CountMinSketch>()
            + 5 * core::mem::size_of::<Vec<u64>>()
            + 2000 * 5 * 8
            + 5 * 8;
        assert_eq!(cms.size_bytes(), expected);
        assert_eq!(CountMinSketch::size_bytes_for(2000, 5), Some(expected));
        // Adding items does not change the size.
        let _ = cms.add(b"apple", 5);
        assert_eq!(cms.size_bytes(), expected);
        // A restored sketch reports the same size.
        let restored = CountMinSketch::from_parts(
            2000,
            5,
            cms.total_count(),
            &cms.seed_bytes(),
            &cms.table_bytes(),
        )
        .unwrap();
        assert_eq!(restored.size_bytes(), expected);
    }

    #[test]
    fn test_size_bytes_for_matches_allocation_and_rejects_overflow() {
        for (width, depth) in [(1, 1), (2000, 5), (2719, 7)] {
            let cms = CountMinSketch::with_dimensions(width, depth);
            assert_eq!(
                CountMinSketch::size_bytes_for(width, depth),
                Some(cms.size_bytes())
            );
        }
        assert_eq!(CountMinSketch::size_bytes_for(usize::MAX, 2), None);
        assert_eq!(CountMinSketch::size_bytes_for(usize::MAX / 8 + 1, 1), None);
        assert_eq!(CountMinSketch::size_bytes_for(1, usize::MAX), None);
    }

    #[test]
    fn test_dimensions_for_matches_new() {
        let cms = CountMinSketch::new(0.001, 0.001);
        assert_eq!(
            CountMinSketch::dimensions_for(0.001, 0.001),
            (cms.width(), cms.depth())
        );
        // A tiny epsilon saturates the width instead of wrapping.
        assert_eq!(CountMinSketch::dimensions_for(1e-300, 0.5).0, usize::MAX);
    }
}
