# Dropped Arc Addresses Are Not Generation Identity

# Scope

Fjall `test-faults` probes for database-generation and private-cache ownership.

# Invalidated Approach

The probes converted `Arc::as_ptr` to `usize`, retained that number after dropping every strong
owner, and compared it with the address of a later recovered generation.

# Evidence

The locked all-feature suite failed
`lifecycle_identity::recovery_owns_a_fresh_cold_cache` because the allocator reused the retired
`DatabaseInner` address for the recovered generation. Production ownership remained separate, but
the address-only probe reported equality.

# Why It Failed

An allocation address identifies an `Arc` owner only while that allocation remains alive. Once its
strong and weak counts reach zero, the allocator may legally reuse the same address for an
unrelated owner.

# Correction

The opaque probes retain `Weak` handles and compare them with `Weak::ptr_eq`. The weak handle keeps
the retired allocation control block distinct without retaining live database or cache ownership.

# Remaining Risk

Do not persist, log, or compare bare allocation addresses as lifecycle identities across drop and
recreate boundaries. Production generation authority continues to use live `Arc` ownership.
