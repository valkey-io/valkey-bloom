use crate::cms::data_type::ValkeyDataType;
use crate::cms::utils::CMSObject;
use std::os::raw::{c_int, c_void};
use std::ptr::null_mut;
use valkey_module::digest::Digest;
use valkey_module::logging;
use valkey_module::raw;

/// # Safety
/// Frees a CMS object. Called by the server when a CMS key is deleted or flushed.
pub unsafe extern "C" fn cms_free(value: *mut c_void) {
    drop(Box::from_raw(value.cast::<CMSObject>()));
}

/// # Safety
/// Raw handler for the CMS RDB save callback
pub unsafe extern "C" fn cms_rdb_save(rdb: *mut raw::RedisModuleIO, value: *mut c_void) {
    let v = &*value.cast::<CMSObject>();
    raw::save_unsigned(rdb, v.width);
    raw::save_unsigned(rdb, v.depth);
    raw::save_unsigned(rdb, v.total());
    raw::save_slice(rdb, &v.cms().seed_bytes());
    raw::save_slice(rdb, &v.cms().table_bytes());
}

/// # Safety
/// Memory used by a CMS object, for MEMORY USAGE.
pub unsafe extern "C" fn cms_mem_usage(value: *const c_void) -> usize {
    (*value.cast::<CMSObject>()).memory_usage()
}

/// # Safety
/// Raw handler for the COPY command. The copy owns its own table.
pub unsafe extern "C" fn cms_copy(
    _from_key: *mut raw::RedisModuleString,
    _to_key: *mut raw::RedisModuleString,
    value: *const c_void,
) -> *mut c_void {
    let copy = (*value.cast::<CMSObject>()).clone();
    Box::into_raw(Box::new(copy)).cast::<libc::c_void>()
}

/// # Safety
/// Raw handler for the CMS object's free_effort callback.
pub unsafe extern "C" fn cms_free_effort(
    _from_key: *mut raw::RedisModuleString,
    value: *const c_void,
) -> usize {
    (*value.cast::<CMSObject>()).free_effort()
}

/// # Safety
pub unsafe extern "C" fn cms_rdb_load(rdb: *mut raw::RedisModuleIO, encver: c_int) -> *mut c_void {
    if let Some(item) = <CMSObject as ValkeyDataType>::load_from_rdb(rdb, encver) {
        let bb = Box::new(item);
        Box::into_raw(bb).cast::<libc::c_void>()
    } else {
        logging::log_warning("Failed to restore cms object.");
        null_mut()
    }
}

/// # Safety
/// Raw handler for the CMS digest callback
pub unsafe extern "C" fn cms_digest(md: *mut raw::RedisModuleDigest, value: *mut c_void) {
    let dig = Digest::new(md);
    let val = &*(value.cast::<CMSObject>());
    val.debug_digest(dig);
}
