// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025 flowstats Contributors
// SPDX-FileContributor: https://github.com/vnvo/flowstats/blob/v0.1.2/src/lib.rs

//! # Flowstats
//!
//! Streaming algorithms for Rust.
//!
//! Currently provides a Count-Min Sketch for approximate item frequency estimation.
//!
//! ## Quick Start
//!
//! ```rust
//! use flowstats::CountMinSketch;
//!
//! // 1% error, 0.1% failure probability
//! let mut cms = CountMinSketch::new(0.01, 0.001);
//! cms.add(b"apple", 5);
//! cms.add(b"apple", 2);
//! println!("apple: ~{}", cms.estimate(b"apple"));
//! ```
//!
//! ## Feature Flags
//!
//! - `frequency` (default): Count-Min Sketch
//! - `std` (default): Standard library support

#![cfg_attr(not(feature = "std"), no_std)]
#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(not(feature = "std"))]
extern crate alloc;

mod error;
mod math;

pub use error::{AddError, MergeError};

#[cfg(feature = "frequency")]
#[cfg_attr(docsrs, doc(cfg(feature = "frequency")))]
pub mod frequency;

#[cfg(feature = "frequency")]
pub use frequency::CountMinSketch;
