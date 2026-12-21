use flowstats::CountMinSketch;
use flowstats::{AddError, MergeError};

/// Client Errors
pub const ERROR: &str = "ERROR";
pub const NOT_FOUND: &str = "ERR not found";
pub const ITEM_EXISTS: &str = "ERR item exists";
pub const BAD_WIDTH: &str = "ERR bad width";
pub const BAD_DEPTH: &str = "ERR bad depth";
pub const BAD_ERROR_RATE: &str = "ERR bad error rate";
pub const ERROR_RATE_RANGE: &str = "ERR error rate should be between 0 and 1";
pub const BAD_PROBABILITY: &str = "ERR bad probability";
pub const PROBABILITY_RANGE: &str = "ERR probability rate should be between 0 and 1";
pub const KEY_EXISTS: &str = "ERR Target key name already exists.";
pub const BAD_INCREMENT: &str = "ERR bad increment";
pub const INVALID_INFO_VALUE: &str = "ERR invalid information value";
pub const MERGE_FAILURE: &str = "ERR width / depth is not equal across sketches";
pub const FAILED_WITH_OVERFLOW: &str = "ERR counter or total_count overflowed max size";
pub const MERGE_FAILED_NOT_EQUAL_SEEDS: &str = "ERR seeds not equal across sketches";

pub const INCRBY_ADD_OVERFLOW: &str = "CMS: INCRBY overflow";

///Keyspace Notification Events
pub const INITBYPROB_EVENT: &str = "countminsketch.initbyprob";
pub const INITBYDIM_EVENT: &str = "countminsketch.initbydim";
pub const INCR_EVENT: &str = "countminsketch.incrby";
pub const MERGE_EVENT: &str = "countminsketch.merge";

#[derive(Debug, PartialEq)]
pub enum CMSError {
    InvalidWidth,
    InvalidDepth,
    InvalidErrorRate,
    InvalidProbability,
    MergeFailed,
    MergedFailedWithOverflow,
    MergeFailedNotEqualSeeds,
    AddFailedOverflow,
}

impl CMSError {
    pub fn as_str(&self) -> &'static str {
        match self {
            CMSError::InvalidWidth => BAD_WIDTH,
            CMSError::InvalidDepth => BAD_DEPTH,
            CMSError::InvalidErrorRate => ERROR_RATE_RANGE,
            CMSError::InvalidProbability => PROBABILITY_RANGE,
            CMSError::MergeFailed => MERGE_FAILURE,
            CMSError::MergedFailedWithOverflow => FAILED_WITH_OVERFLOW,
            CMSError::MergeFailedNotEqualSeeds => MERGE_FAILED_NOT_EQUAL_SEEDS,
            CMSError::AddFailedOverflow => INCRBY_ADD_OVERFLOW,
        }
    }
}

#[derive(Clone)]
pub struct CMSObject {
    pub width: u64,
    pub depth: u64,
    cms: CMS,
}

impl CMSObject {
    //TODO: Are there any MAX ranges that we should have for configuration?
    /// Create a new CMSObject based on the size requirements given.
    pub fn new_by_dimension(width: u64, depth: u64) -> Result<CMSObject, CMSError> {
        if width < 1 {
            return Err(CMSError::InvalidWidth);
        }

        if depth < 1 {
            return Err(CMSError::InvalidDepth);
        }

        let cms = CMS::new_by_dimensions(width as usize, depth as usize)?;
        let obj = CMSObject { width, depth, cms };

        Ok(obj)
    }

    /// Create a new CMSObject based on the error tolerance, max variance of the count,
    /// and probabiilty, probability of false positive rates, the caller is okay with.
    pub fn new_by_probability(
        error_tolerance: f64,
        probability: f64,
    ) -> Result<CMSObject, CMSError> {
        if error_tolerance <= 0.0 || error_tolerance >= 1.0 {
            return Err(CMSError::InvalidErrorRate);
        }
        if probability <= 0.0 || probability >= 1.0 {
            return Err(CMSError::InvalidProbability);
        }

        let cms = CMS::new_by_probability(error_tolerance, probability)?;
        let obj = CMSObject {
            width: cms.sketch.width() as u64,
            depth: cms.sketch.depth() as u64,
            cms,
        };

        Ok(obj)
    }

    pub fn total(&self) -> u64 {
        self.cms.sketch.total_count()
    }

    /// Increases the count for the item given by the amount of the increment.
    pub fn increment_by(&mut self, item: &[u8], increment: u64) -> Result<u64, CMSError> {
        self.cms
            .increment_item(item, increment)
            .map_err(|_| CMSError::AddFailedOverflow)
    }

    /// Gives back the estimated count, or frequency, for the given item.
    pub fn estimate(&self, item: &[u8]) -> u64 {
        self.cms.estimate_item(item)
    }

    /// Merges the current CMS structure with a list of others as well as their weights.
    /// The values in each index of each of the K arrays internally then are added together into a single CMS structure.  
    pub fn merge(&mut self, sketches_and_weights: &[(&CMSObject, u64)]) -> Result<(), CMSError> {
        //Pre-check this so dest is the same size as the others.
        if sketches_and_weights
            .iter()
            .any(|sketch| sketch.0.width != self.width || sketch.0.depth != self.depth)
        {
            return Err(CMSError::MergeFailed);
        }

        let mut starting_sketch =
            CountMinSketch::with_dimensions(self.width as usize, self.depth as usize);

        for (cms, weight) in sketches_and_weights {
            starting_sketch
                .merge(&cms.cms.sketch, weight.to_owned())
                .map_err(|e| match e {
                    MergeError::IncompatibleConfig { .. } => CMSError::MergeFailed,
                    MergeError::Overflow => CMSError::MergedFailedWithOverflow,
                    MergeError::NotEqualSeeds => CMSError::MergeFailedNotEqualSeeds,
                })?;
        }

        self.cms = CMS {
            sketch: starting_sketch,
        };

        Ok(())
    }

    pub fn from_existing(cms: CountMinSketch) -> CMSObject {
        CMSObject {
            width: cms.width() as u64,
            depth: cms.depth() as u64,
            cms: CMS { sketch: cms },
        }
    }

    pub fn cms(&self) -> &CountMinSketch {
        &self.cms.sketch
    }

    /// Bytes held by this object: the struct itself plus the sketch's allocations.
    /// Used by the MEMORY USAGE callback.
    pub fn memory_usage(&self) -> usize {
        std::mem::size_of::<CMSObject>() - std::mem::size_of::<CountMinSketch>()
            + self.cms.sketch.size_bytes()
    }
}

#[allow(clippy::upper_case_acronyms)]
#[derive(Clone)]
struct CMS {
    sketch: CountMinSketch,
}

impl CMS {
    pub fn new_by_probability(epsilon: f64, probability: f64) -> Result<CMS, CMSError> {
        // epsilon: Maximum overcount as a fraction of total (e.g., 0.01 for 1%)
        // delta (probability): Probability of exceeding the error bound (e.g., 0.001 for 0.1%)
        let cms = CountMinSketch::new(epsilon, probability);
        Ok(CMS { sketch: cms })
    }

    pub fn new_by_dimensions(width: usize, depth: usize) -> Result<CMS, CMSError> {
        let cms = CountMinSketch::with_dimensions(width, depth);
        Ok(CMS { sketch: cms })
    }

    pub fn increment_item(&mut self, item: &[u8], increment: u64) -> Result<u64, AddError> {
        self.sketch.add_and_estimate(item, increment)
    }

    pub fn estimate_item(&self, item: &[u8]) -> u64 {
        self.sketch.estimate(item)
    }
}
