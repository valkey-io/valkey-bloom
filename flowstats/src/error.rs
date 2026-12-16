// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2025 flowstats Contributors
// SPDX-FileContributor: https://github.com/vnvo/flowstats/blob/v0.1.2/src/traits.rs

//! Error types returned by sketch operations

#[cfg(not(feature = "std"))]
use alloc::string::String;

/// Error during sketch merge operation
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeError {
    /// Sketches have incompatible configurations
    IncompatibleConfig {
        expected: String,
        found: String,
    },
    Overflow,
    NotEqualSeeds,
}

impl core::fmt::Display for MergeError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            MergeError::IncompatibleConfig { expected, found } => {
                write!(
                    f,
                    "incompatible config: expected {}, found {}",
                    expected, found
                )
            }
            MergeError::Overflow => {
                write!(f, "during merge counter(s) went above i64::MAX")
            }
            MergeError::NotEqualSeeds => {
                write!(f, "during merge sketches had not-equal seeds")
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddError {
    Overflow,
}

impl core::fmt::Display for AddError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            AddError::Overflow => write!(f, "during add/increment went above i64::MAX"),
        }
    }
}

#[cfg(feature = "std")]
impl std::error::Error for MergeError {}
#[cfg(feature = "std")]
impl std::error::Error for AddError {}
