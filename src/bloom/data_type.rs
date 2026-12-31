use crate::bloom::utils::BloomFilter;
use crate::bloom::utils::BloomObject;
use crate::configs;
use crate::configs::{
    BLOOM_FP_RATE_MAX, BLOOM_FP_RATE_MIN, BLOOM_TIGHTENING_RATIO_MAX, BLOOM_TIGHTENING_RATIO_MIN,
};
use crate::wrapper::bloom_callback;
use crate::MODULE_NAME;
use std::os::raw::c_int;
use valkey_module::digest::Digest;
use valkey_module::native_types::ValkeyType;
use valkey_module::{logging, raw};

/// Used for decoding and encoding `BloomObject`. Currently used in AOF Rewrite.
/// This value must increased when `BloomObject` struct change.
pub const BLOOM_OBJECT_VERSION: u8 = 1;

/// Bloom Module data type RDB encoding version.
const BLOOM_TYPE_ENCODING_VERSION: i32 = 1;

pub static BLOOM_TYPE: ValkeyType = ValkeyType::new(
    "bloomfltr",
    BLOOM_TYPE_ENCODING_VERSION,
    raw::RedisModuleTypeMethods {
        version: raw::REDISMODULE_TYPE_METHOD_VERSION as u64,
        rdb_load: Some(bloom_callback::bloom_rdb_load),
        rdb_save: Some(bloom_callback::bloom_rdb_save),
        aof_rewrite: Some(bloom_callback::bloom_aof_rewrite),
        digest: Some(bloom_callback::bloom_digest),

        mem_usage: Some(bloom_callback::bloom_mem_usage),
        free: Some(bloom_callback::bloom_free),

        aux_load: Some(bloom_callback::bloom_aux_load),
        // Callback not needed as there is no AUX (out of keyspace) data to be saved.
        aux_save: None,
        aux_save2: None,
        aux_save_triggers: raw::Aux::Before as i32,

        free_effort: Some(bloom_callback::bloom_free_effort),
        // Callback not needed as it just notifies us when a bloom item is about to be freed.
        unlink: None,
        copy: Some(bloom_callback::bloom_copy),
        defrag: Some(bloom_callback::bloom_defrag),

        // The callbacks below are not needed since the version 1 variants are used when implemented.
        mem_usage2: None,
        free_effort2: None,
        unlink2: None,
        copy2: None,
    },
);

pub trait ValkeyDataType {
    fn load_from_rdb(rdb: *mut raw::RedisModuleIO, encver: i32) -> Option<BloomObject>;
    fn debug_digest(&self, dig: Digest);
}

impl ValkeyDataType for BloomObject {
    /// Callback to load and parse RDB data of a bloom item and create it.
    fn load_from_rdb(rdb: *mut raw::RedisModuleIO, encver: i32) -> Option<BloomObject> {
        if encver > BLOOM_TYPE_ENCODING_VERSION {
            logging::log_warning(format!("{}: Cannot load bloomfltr data type of version {} because it is greater than the loaded module's bloomfltr supported version {}", MODULE_NAME, encver, BLOOM_TYPE_ENCODING_VERSION).as_str());
            return None;
        }
        let Ok(num_filters) = raw::load_unsigned(rdb) else {
            return None;
        };
        let Ok(expansion) = raw::load_unsigned(rdb) else {
            return None;
        };
        let Ok(fp_rate) = raw::load_double(rdb) else {
            return None;
        };
        if !(fp_rate > BLOOM_FP_RATE_MIN && fp_rate < BLOOM_FP_RATE_MAX) {
            logging::log_warning(
                "Failed to restore bloom object: false positive rate out of range",
            );
            return None;
        }
        let Ok(tightening_ratio) = raw::load_double(rdb) else {
            return None;
        };
        if !(tightening_ratio > BLOOM_TIGHTENING_RATIO_MIN
            && tightening_ratio < BLOOM_TIGHTENING_RATIO_MAX)
        {
            logging::log_warning("Failed to restore bloom object: tightening ratio out of range");
            return None;
        }
        let Ok(is_seed_random_u64) = raw::load_unsigned(rdb) else {
            return None;
        };
        let is_seed_random = is_seed_random_u64 == 1;
        // Validate num_filters to prevent crashes from corrupt RDB data
        if num_filters == 0 {
            logging::log_warning("Failed to restore bloom object: num_filters must be at least 1");
            return None;
        }
        // We start off with capacity as 1 to match the same expansion of the vector that would have occurred during bloom
        // object creation and scaling as a result of BF.* operations.
        let mut filters = Vec::with_capacity(1);
        // Calculate the memory usage of the BloomFilter/s by summing up BloomFilter sizes as they are de-serialized.
        let mut filters_memory_usage = 0;
        for i in 0..num_filters {
            let Ok(capacity) = raw::load_unsigned(rdb) else {
                return None;
            };
            // Validate capacity to prevent crashes from corrupt RDB data
            if capacity == 0 {
                logging::log_warning("Failed to restore bloom object: capacity must be at least 1");
                return None;
            }
            let new_fp_rate = match Self::calculate_fp_rate(fp_rate, i as i32, tightening_ratio) {
                Ok(rate) => rate,
                Err(_) => {
                    logging::log_warning(
                        "Failed to restore bloom object: False positive degrades to 0 on scale out",
                    );
                    return None;
                }
            };
            let curr_filter_size = BloomFilter::compute_size(capacity as i64, new_fp_rate);
            let curr_object_size = BloomObject::compute_size(filters.capacity())
                + filters_memory_usage
                + curr_filter_size;
            if !BloomObject::validate_size(curr_object_size) {
                logging::log_warning(
                    "Failed to restore bloom object: Object larger than the allowed memory limit.",
                );
                return None;
            }
            filters_memory_usage += curr_filter_size;
            // Only load num_items when it's the last filter
            let num_items = if i == num_filters - 1 {
                match raw::load_unsigned(rdb) {
                    Ok(num_items) => num_items,
                    Err(_) => return None,
                }
            } else {
                capacity
            };
            // Validate num_items to prevent crashes from corrupt RDB data
            if num_items > capacity {
                logging::log_warning(
                    "Failed to restore bloom object: num_items cannot exceed capacity",
                );
                return None;
            }
            let Ok(bitmap) = raw::load_string_buffer(rdb) else {
                return None;
            };
            // Reject malformed bitmaps instead of panicking across rdb_load.
            let filter = match BloomFilter::from_existing(
                bitmap.as_ref(),
                num_items as i64,
                capacity as i64,
            ) {
                Some(f) => f,
                None => {
                    logging::log_warning(
                        "Failed to restore bloom object: invalid bitmap header in bloom filter",
                    );
                    return None;
                }
            };
            if !is_seed_random && filter.seed() != configs::FIXED_SEED {
                logging::log_warning("Failed to restore bloom object: Object in fixed seed mode, but seed does not match FIXED_SEED.");
                return None;
            }
            filters.push(Box::new(filter));
        }
        let item = BloomObject::from_existing(
            expansion as u32,
            fp_rate,
            tightening_ratio,
            is_seed_random,
            filters,
        );
        Some(item)
    }

    /// Function that is used to generate a digest on the Bloom Object.
    fn debug_digest(&self, mut dig: Digest) {
        dig.add_long_long(self.expansion() as i64);
        dig.add_string_buffer(&self.fp_rate().to_le_bytes());
        dig.add_string_buffer(&self.tightening_ratio().to_le_bytes());
        let is_seed_random = if self.is_seed_random() { 1 } else { 0 };
        dig.add_long_long(is_seed_random);
        for filter in self.filters() {
            dig.add_string_buffer(filter.raw_bloom().as_slice());
            dig.add_long_long(filter.num_items());
            dig.add_long_long(filter.capacity());
        }
        dig.end_sequence();
    }
}

/// Load the auxiliary data outside of the regular keyspace from the RDB file
pub fn bloom_rdb_aux_load(_rdb: *mut raw::RedisModuleIO) -> c_int {
    logging::log_notice("Ignoring AUX fields during RDB load.");
    raw::Status::Ok as i32
}
