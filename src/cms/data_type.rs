use crate::cms::utils::CMSObject;
use crate::wrapper::cms_callback::{self, cms_free};
use crate::MODULE_NAME;
use flowstats::CountMinSketch;
use valkey_module::digest::Digest;
use valkey_module::native_types::ValkeyType;
use valkey_module::{logging, raw};

const CMS_TYPE_ENCODING_VERSION: i32 = 1;

pub static CMS_TYPE: ValkeyType = ValkeyType::new(
    "cntmnskch",
    CMS_TYPE_ENCODING_VERSION,
    raw::RedisModuleTypeMethods {
        version: raw::REDISMODULE_TYPE_METHOD_VERSION as u64,
        rdb_load: Some(cms_callback::cms_rdb_load),
        rdb_save: Some(cms_callback::cms_rdb_save),
        aof_rewrite: None,
        digest: Some(cms_callback::cms_digest),

        mem_usage: Some(cms_callback::cms_mem_usage),
        free: Some(cms_free),

        aux_load: None,

        aux_save: None,
        aux_save2: None,
        aux_save_triggers: raw::Aux::Before as i32,

        free_effort: Some(cms_callback::cms_free_effort),
        unlink: None,
        copy: Some(cms_callback::cms_copy),
        defrag: None,

        mem_usage2: None,
        free_effort2: None,
        unlink2: None,
        copy2: None,
    },
);

pub trait ValkeyDataType {
    fn load_from_rdb(rdb: *mut raw::RedisModuleIO, encver: i32) -> Option<CMSObject>;
    fn debug_digest(&self, dig: Digest);
}

impl ValkeyDataType for CMSObject {
    fn load_from_rdb(rdb: *mut raw::RedisModuleIO, encver: i32) -> Option<CMSObject> {
        if encver > CMS_TYPE_ENCODING_VERSION {
            logging::log_warning(format!("{}: Cannot load cntmnskch data type of version {} because it is greater than the loaded module's cntmnskch supported version {}", MODULE_NAME, encver, CMS_TYPE_ENCODING_VERSION).as_str());
            return None;
        }

        let Ok(width) = raw::load_unsigned(rdb) else {
            return None;
        };
        let Ok(depth) = raw::load_unsigned(rdb) else {
            return None;
        };
        // Check the size before reading the table.
        if !CMSObject::validate_size_before_create(width, depth) {
            logging::log_warning(
                "Failed to restore cms object: Object larger than the allowed memory limit.",
            );
            return None;
        }
        let Ok(total_count) = raw::load_unsigned(rdb) else {
            return None;
        };
        let Ok(seeds) = raw::load_string_buffer(rdb) else {
            return None;
        };
        let Ok(table) = raw::load_string_buffer(rdb) else {
            return None;
        };

        let cms = CountMinSketch::from_parts(
            usize::try_from(width).ok()?,
            usize::try_from(depth).ok()?,
            total_count,
            seeds.as_ref(),
            table.as_ref(),
        )?;
        Some(CMSObject::from_existing(cms))
    }

    fn debug_digest(&self, mut dig: Digest) {
        dig.add_long_long(self.width as i64);
        dig.add_long_long(self.depth as i64);
        dig.add_long_long(self.total() as i64);
        dig.add_string_buffer(&self.cms().seed_bytes());
        dig.add_string_buffer(&self.cms().table_bytes());
        dig.end_sequence();
    }
}
