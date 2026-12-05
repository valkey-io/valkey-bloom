# Cuckoo filters

Cuckoo filters store one-byte fingerprints. Membership and counts are approximate:
collisions can match an item that was never inserted.

- `CF.ADD` and `CF.INSERT` store duplicates; `CF.ADDNX` and `CF.INSERTNX` skip existing matches.
- `CF.COUNT` returns the number of matching fingerprints.
- `CF.DEL` removes one match and returns 1, or 0 if none exists. Only delete items
  known to have been inserted: deleting a false positive can remove another item's fingerprint.
- Batch inserts stop at the first error; earlier successful insertions remain stored.

See [command definitions](../src/commands) for syntax and options.

## Scaling

Insertion checks free candidate slots in every subfilter, newest first, then
attempts up to `MAXITERATIONS` evictions in the newest subfilter before scaling.
Slots freed by deletion can be reused. A failed item insertion preserves existing
fingerprints and RNG state.

`EXPANSION 0` disables scaling. Growth is also bounded by 1,024 subfilters,
a requested capacity of 2^32 per subfilter and `bf.cuckoo-memory-usage-limit`.
An unsuccessful insertion costs O(L + (F + I) × B), where L is item length,
F is the subfilter count, I is `MAXITERATIONS` and B is bucket size.

Each new subfilter requests the previous subfilter's capacity multiplied by the
expansion rate. The default is `bf.cuckoo-expansion 2`; `CF.RESERVE ... EXPANSION`
overrides it per object. `CF.ADD`, `CF.ADDNX`, `CF.INSERT` and `CF.INSERTNX` create
objects with the configured default. Each object stores its expansion rate, so
replication, RDB, AOF and `CF.LOAD` keep it when the default changes.

### False positive rate grows with each subfilter

Lookups check every subfilter, and every subfilter uses the same 8-bit
fingerprints, so each subfilter adds its own false positive rate. Bloom filters
tighten the error rate of each new subfilter (`bf.bloom-tightening-ratio`); Cuckoo
filters do not. Fewer, larger subfilters keep the rate lower, which is why the
default expansion is 2 and not 1. RedisBloom defaults `CF.RESERVE` to expansion 1.

Measured on a default object (capacity 1000, bucket size 4, max iterations 20)
with 20,000 items that were never inserted:

| Items inserted | Subfilters (exp. 1) | FPR (exp. 1) | Subfilters (exp. 2) | FPR (exp. 2) |
| ---: | ---: | ---: | ---: | ---: |
| 900 | 1 | 2.6% | 1 | 2.6% |
| 5,000 | 6 | 13.8% | 3 | 7.0% |
| 20,000 | 20 | 46.1% | 5 | 12.2% |
| 200,000 | 196 | 99.8% | 8 | 20.4% |
| 1,000,000 | 977 | 100% | 11 | 26.0% |
| 10,000,000 | — | — | 14 | 33.1% |

With expansion 1 the object reaches 1,024 subfilters after 1,048,244 items.
With expansion 2 the next subfilter exceeds the default 128 MiB object limit
after 55,086,221 items (16 subfilters, 38.1%). Reserve a capacity near the
expected item count to keep one subfilter, or recreate an object that has scaled
far past its initial capacity.

## CF.INFO

`CF.INFO key [field]` returns name/value pairs or one integer for the named field.
Field names are case insensitive; quote names containing spaces.

| Field | Meaning |
| --- | --- |
| Size | Allocated object memory in bytes, including metadata |
| Number of buckets | Total buckets across subfilters |
| Number of items inserted | Currently stored fingerprints, including duplicates |
| Number of items deleted | Lifetime successful deletions, capped at 2^63 − 1 |
| Number of filters | Subfilter count |
| Bucket size | Fingerprint slots per bucket |
| Max iterations | Maximum eviction attempts per insertion |
| Expansion rate | Growth factor (default 2); 0 disables scaling |

## Persistence and replication

RDB, AOF, replication and `COPY` preserve filter contents, deletion counts and
RNG state. Use matching module builds on primary and replica. Rebuild incompatible
filters from the original items.

RDB and `CF.LOAD` accept format identifier 1. A `CF.LOAD` snapshot contains a
version byte followed by little-endian u64 fields:

- Object: expansion, bucket size, max iterations, subfilter count, deletion count.
- Each subfilter: requested capacity, fingerprint count, low and high RNG word
  position, bucket-byte length, then bucket bytes.

RDB stores the same metadata and splits bucket data into chunks of at most 1 MiB.
`CF.LOAD` requires an absent key and checks the complete allocation size before
allocating buckets. Local creation, growth and client `CF.LOAD` enforce the object
memory limit; RDB loading, `RESTORE` and mandatory replication/AOF replay bypass it.
This limit is not a cap on total server memory during restoration.

With `aof-use-rdb-preamble no`, AOF rewrite writes each filter as one `CF.LOAD`
command with the complete snapshot as one argument, the same as `BF.LOAD` for
Bloom filters. The Valkey AOF loader does not apply `proto-max-bulk-len`, so the
server loads such an AOF file at any snapshot size. Loading holds the argument
and the decoded filter in memory at the same time, about twice the filter size
for that key. Tools that send AOF commands to a server over a client connection
are subject to `proto-max-bulk-len` (default 512 MB) and get a protocol error for
a larger snapshot. With the default `aof-use-rdb-preamble yes`, the rewrite uses
the chunked RDB format and `CF.LOAD` is not used.

## Defragmentation and CI

`INFO MODULES` exposes `bf_cuckoo_defrag_hits`, `bf_cuckoo_defrag_misses` and
`bf_cuckoo_defrag_bucket_attempts`; the last counts bucket-buffer visits.

[CI](../.github/workflows/ci.yml) runs Rust tests with ASAN and leak detection for
default and `valkey_8_0`, including the defrag relocation test. A separate matrix
tests ASAN-instrumented Valkey 8.0, 8.1 and unstable servers with a normal module
build. Logs and server JUnit reports are retained for 14 days. The workflow contains
the commands for local reproduction.
