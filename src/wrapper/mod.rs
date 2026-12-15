use valkey_module::Context;

pub mod bloom_callback;
pub mod cuckoo_callback;

/// Wrapper for the ValkeyModule_MustObeyClient function.
/// Takes in an Context and returns true if the if commands are arriving
/// from the primary client or AOF client and should never be rejected.
/// False otherwise.
pub fn must_obey_client(ctx: &Context) -> bool {
    #[cfg(not(feature = "valkey_8_0"))]
    {
        // ValkeyModule_MustObeyClient exists since Valkey 8.1, so we use this as it is a more performant check.
        let ctx_raw = ctx.get_raw() as *mut valkey_module::ValkeyModuleCtx;

        let status = unsafe { valkey_module::raw::ValkeyModule_MustObeyClient.unwrap()(ctx_raw) };
        match status {
            1 => true,
            0 => false,
            _ => panic!("We do not expect ValkeyModule_MustObeyClient to return anything other than 1 or 0."),
        }
    }

    #[cfg(feature = "valkey_8_0")]
    {
        // Valkey 8.0 has no ValkeyModule_MustObeyClient, so emulate what it does on 8.1+:
        // `c->id == CLIENT_ID_AOF || c->flag.primary`. The REPLICATED context flag is set
        // from `flag.primary`, and Valkey gives its AOF replay client the reserved ID
        // CLIENT_ID_AOF (UINT64_MAX). This applies to both Bloom and Cuckoo commands, so
        // AOF replay skips the size limit checks on 8.0 as it does on 8.1+.
        ctx.get_flags()
            .contains(valkey_module::ContextFlags::REPLICATED)
            || ctx.get_client_id() == u64::MAX
    }
}
