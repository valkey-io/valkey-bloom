# Cuckoo filters

Cuckoo filters store one-byte fingerprints. Membership and counts are approximate:
collisions can match an item that was never inserted.

- `CF.ADD` and `CF.INSERT` store duplicates; `CF.ADDNX` and `CF.INSERTNX` skip existing matches.
- `CF.COUNT` returns the number of matching fingerprints.
- `CF.DEL` removes one match and returns 1, or 0 if none exists. Only delete items
  known to have been inserted: deleting a false positive can remove another item's fingerprint.
- Batch inserts stop at the first error; earlier successful insertions remain stored.

See [command definitions](../src/commands) for syntax and options.

`CF.RESERVE`, `CF.INSERT` and `CF.INSERTNX` validate their options before they
check the key, so an invalid option is reported even for an existing or wrong-type
key. A repeated option uses its last value, as in `BF.INSERT`.

## Bucket size and false positives

A fingerprint is one byte and one byte value marks an empty slot, so 255
fingerprint values remain. A lookup compares the item's fingerprint with up to
2 × B stored fingerprints, where B is `BUCKETSIZE`: the slots of its two candidate
buckets. For one subfilter with load α (stored fingerprints divided by slots),
the false positive rate is about

    1 − (254/255)^(2 × B × α)  ≈  2 × B × α / 255 when small

A larger bucket lets the filter fill more slots before it reports full, but the
false positive rate grows with B. `BUCKETSIZE` and `bf.cuckoo-bucket-size` accept
1 to 255, the same range as RedisBloom's `CF.RESERVE`. The default is 2, the
same as RedisBloom. Sizes above 8 trade much more accuracy for little extra fill.

Measured on one non-scaling subfilter (`EXPANSION 0`, capacity 65,536), filled
until insertion failed, with 2,000,000 lookups of items never inserted:

| B | Load, `MAXITERATIONS 20` | False positives | Load, `MAXITERATIONS 500` | False positives |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 32.7% | 0.26% | 35.9% | 0.29% |
| 2 | 64.9% | 1.02% | 87.4% | 1.37% |
| 4 | 78.5% | 2.45% | 96.2% | 2.99% |
| 8 | 91.2% | 5.57% | 99.3% | 6.05% |
| 16 | 92.1% | 10.97% | 99.6% | 11.82% |
| 64 | 97.3% | 38.65% | 100.0% | 39.42% |
| 255 | 99.3% | 86.15% | 100.0% | 86.33% |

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
expansion rate. The default is `bf.cuckoo-expansion 1`, the same as RedisBloom's
`CF.RESERVE`; `CF.RESERVE ... EXPANSION` overrides it per object. `CF.ADD`,
`CF.ADDNX`, `CF.INSERT` and `CF.INSERTNX` create objects with the configured
default. Each object stores its expansion rate, so
replication, RDB, AOF and `CF.LOAD` keep it when the default changes.

### False positive rate grows with each subfilter

Lookups check every subfilter, and every subfilter uses the same 8-bit
fingerprints, so each subfilter adds its own false positive rate. Bloom filters
tighten the error rate of each new subfilter (`bf.bloom-tightening-ratio`); Cuckoo
filters do not. Fewer, larger subfilters keep the rate lower. When the final item
count is not known in advance, reserve the object with `EXPANSION 2` or higher, or
set `bf.cuckoo-expansion` for objects that `CF.ADD` and `CF.INSERT` create.

Measured on a default object (capacity 1000, bucket size 2, max iterations 20)
with 20,000 items that were never inserted:

| Items inserted | Subfilters (exp. 1) | FPR (exp. 1) | Subfilters (exp. 2) | FPR (exp. 2) |
| ---: | ---: | ---: | ---: | ---: |
| 900 | 2 | 1.5% | 2 | 1.3% |
| 5,000 | 6 | 7.4% | 3 | 3.6% |
| 20,000 | 21 | 26.3% | 5 | 6.0% |
| 200,000 | 197 | 95.2% | 8 | 10.7% |
| 1,000,000 | 978 | 100% | 11 | 13.8% |
| 10,000,000 | — | — | 14 | 18.1% |

With expansion 1, insertion fails at the 1,024-subfilter limit after 1,047,614 items.
With expansion 2 the next subfilter exceeds the default 128 MiB object limit
after 47,792,404 items (16 subfilters, 21.1%). With the default bucket size 2
and `MAXITERATIONS 20`, a subfilter scales at about 65% of its slots, so the
900-item row already has two subfilters. To keep one subfilter, reserve about
1.6 times the expected item count, or raise `MAXITERATIONS` or `BUCKETSIZE`.
Recreate an object that has scaled far past its initial capacity.

## CF.INFO

`CF.INFO key [field]` returns name/value pairs or one integer for the named field.
Field names are case insensitive; quote names containing spaces.

| Field | Meaning |
| --- | --- |
| Size | Allocated object memory in bytes, including metadata; the same after COPY, defrag, RDB load, `CF.LOAD` and on replicas |
| Number of buckets | Total buckets across subfilters |
| Number of items inserted | Currently stored fingerprints, including duplicates |
| Number of items deleted | Lifetime successful deletions, capped at 2^63 − 1 |
| Number of filters | Subfilter count |
| Bucket size | Fingerprint slots per bucket |
| Max iterations | Maximum eviction attempts per insertion |
| Expansion rate | Growth factor (default 1); 0 disables scaling |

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
allocating buckets. Local creation, growth, client `CF.LOAD`, RDB loading and
`RESTORE` enforce the object memory limit; mandatory replication/AOF replay bypass it.
RDB loading and `RESTORE` add each subfilter to the object size and check the
limit before they allocate the buckets of that subfilter, the same as Bloom.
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

The RDB load callback cannot tell a client `RESTORE` from a full sync or a
startup load, so the limit applies to all of them, as it does for Bloom. If
`bf.cuckoo-memory-usage-limit` on a server is lower than an object needs:

- A restart from an RDB file, or from an AOF file with an RDB preamble, that
  contains the object fails, and the server exits.
- A replica cannot load the full sync payload, and the replica process exits.
- A replica rejects a replicated `RESTORE` of the object and does not have the key.

Set the limit on replicas and on restarted servers to at least the size of the
largest Cuckoo object, as `CF.INFO key Size` shows it.

## Defragmentation and CI

`INFO MODULES` exposes `bf_cuckoo_defrag_hits`, `bf_cuckoo_defrag_misses` and
`bf_cuckoo_defrag_bucket_attempts`; the last counts bucket-buffer visits.

[CI](../.github/workflows/ci.yml) runs Rust tests with ASAN and leak detection for
default and `valkey_8_0`, including the defrag relocation test. A separate matrix
tests ASAN-instrumented Valkey 8.0, 8.1 and unstable servers with a normal module
build. Logs and server JUnit reports are retained for 14 days. The workflow contains
the commands for local reproduction.
