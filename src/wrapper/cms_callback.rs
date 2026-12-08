use crate::cms::utils::CMSObject;
use std::os::raw::{c_void, c_char, c_int};
use flowstats::CountMinSketch;
use valkey_module::raw;
use crate::cms::data_type::ValkeyDataType;
use valkey_module::digest::Digest;
use valkey_module::logging;
use std::ptr::null_mut;


/// # Safety
/// Frees a CMS object. Called by the server when a CMS key is deleted or flushed.
pub unsafe extern "C" fn cms_free(value: *mut c_void) {
    drop(Box::from_raw(value.cast::<CMSObject>()));
}


pub unsafe extern "C" fn cms_rdb_save(rdb: *mut raw::RedisModuleIO, value: *mut c_void) {
     let v = &*value.cast::<CountMinSketch>();
     let bits = v.clone().into_bytes();
         raw::RedisModule_SaveStringBuffer.unwrap()(
             rdb,
             bits.as_ptr().cast::<c_char>(),
             bits.len(),
         );
     }

 /// # Safety
 pub unsafe extern "C" fn cms_rdb_load(
     rdb: *mut raw::RedisModuleIO,
     encver: c_int,
 ) -> *mut c_void {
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
