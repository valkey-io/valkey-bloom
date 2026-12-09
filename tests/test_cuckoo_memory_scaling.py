"""
Memory accounting for the Cuckoo Filter.

Checks that CF.INFO Size matches CuckooObject::memory_usage in
src/cuckoo/utils.rs exactly for varying parameters and filter counts.

Set CUCKOO_MEMORY_REPORT=1 to also print the measured sizes as Markdown tables:
  CUCKOO_MEMORY_REPORT=1 SERVER_VERSION=unstable MODULE_PATH=<path>/libvalkey_bloom.dylib \
    python3 -m pytest tests/test_cuckoo_memory_scaling.py -v -s
"""
import os

from valkey import ResponseError
from cuckoo_test_utils import CuckooTestCase

# size_of::<Box<CuckooFilter>>() on the 64-bit targets the module supports.
POINTER_SIZE = 8


def _cf_info_size(client, key):
    info = client.execute_command("CF.INFO", key)
    # CF.INFO returns [field, value, ...]. "Size" is at index 1.
    for i in range(0, len(info) - 1, 2):
        if info[i] in (b"Size", "Size"):
            return info[i + 1]
    raise ValueError(f"Size not found in CF.INFO output: {info}")


def _slots(capacity, bucket_size):
    # ExternalFilter::allocation_size: one byte per slot, power-of-two buckets.
    requested_buckets = (capacity + bucket_size - 1) // bucket_size
    return (1 << (requested_buckets - 1).bit_length()) * bucket_size


def _vec_capacity(num_filters):
    # The module keeps the subfilter pointer vector exact-length on every path
    # (scaling, RDB load, CF.LOAD, COPY, defrag), so its capacity is the count.
    return num_filters


def _struct_sizes(client):
    """Measure size_of::<CuckooObject>() and size_of::<CuckooFilter>().

    A one-slot filter has Size = object + pointer + filter + 1. Scaling it once
    gives object + 2 pointers + 2 filters + 2. With the pointer size known, the
    two measurements separate the object and filter sizes.
    """
    client.execute_command('CF.RESERVE', 'calibrate', 1, 'BUCKETSIZE', 1, 'EXPANSION', 1)
    one = _cf_info_size(client, 'calibrate')
    assert client.execute_command('CF.ADD', 'calibrate', 'a') == 1
    assert client.execute_command('CF.ADD', 'calibrate', 'a') == 1
    assert client.execute_command('CF.INFO', 'calibrate', 'Number of filters') == 2
    two = _cf_info_size(client, 'calibrate')
    client.delete('calibrate')
    filter_size = two - one - (_vec_capacity(2) - _vec_capacity(1)) * POINTER_SIZE - 1
    object_size = one - 1 - POINTER_SIZE - filter_size
    assert object_size > 0 and filter_size > 0
    return object_size, filter_size


def _expected_size(sizes, capacity, bucket_size, expansion, num_filters):
    """CuckooObject::memory_usage for num_filters filters grown by expansion."""
    object_size, filter_size = sizes
    slots = sum(_slots(capacity * expansion ** i, bucket_size) for i in range(num_filters))
    return (object_size + _vec_capacity(num_filters) * POINTER_SIZE
            + num_filters * filter_size + slots)


class TestCuckooMemoryScaling(CuckooTestCase):

    def test_memory_by_capacity(self):
        """Memory usage vs capacity (bucket_size=4, expansion=1)."""
        client = self.server.get_new_client()
        capacities = [100, 500, 1_000, 5_000, 10_000, 50_000, 100_000, 500_000, 1_000_000]
        bucket_size = 4
        expansion = 1

        sizes = _struct_sizes(client)
        rows = []
        for cap in capacities:
            client.execute_command("DEL", "cf_bench")
            client.execute_command(
                "CF.RESERVE", "cf_bench", cap,
                "BUCKETSIZE", bucket_size,
                "EXPANSION", expansion,
            )
            size = _cf_info_size(client, "cf_bench")
            _assert_single_filter_size(client, cap, bucket_size, sizes, size)
            rows.append((cap, bucket_size, expansion, size))

        _print_table(
            "Memory vs Capacity (bucket_size=4, expansion=1)",
            ["Capacity", "Bucket Size", "Expansion", "Size (bytes)"],
            rows,
        )
        client.execute_command("DEL", "cf_bench")

    def test_memory_by_bucket_size(self):
        """Memory usage vs bucket size (capacity=10000, expansion=1)."""
        client = self.server.get_new_client()
        capacity = 10_000
        bucket_sizes = [1, 2, 4, 8, 16, 32]
        expansion = 1

        sizes = _struct_sizes(client)
        rows = []
        for bs in bucket_sizes:
            client.execute_command("DEL", "cf_bench")
            client.execute_command(
                "CF.RESERVE", "cf_bench", capacity,
                "BUCKETSIZE", bs,
                "EXPANSION", expansion,
            )
            size = _cf_info_size(client, "cf_bench")
            _assert_single_filter_size(client, capacity, bs, sizes, size)
            rows.append((capacity, bs, expansion, size))

        _print_table(
            "Memory vs Bucket Size (capacity=10000, expansion=1)",
            ["Capacity", "Bucket Size", "Expansion", "Size (bytes)"],
            rows,
        )
        client.execute_command("DEL", "cf_bench")

    def test_memory_by_expansion(self):
        """Memory usage after filling to capacity with different expansion rates."""
        client = self.server.get_new_client()
        capacity = 1_000
        bucket_size = 4
        expansions = [0, 1, 2, 4]  # 0 = non-scaling

        sizes = _struct_sizes(client)
        rows = []
        for exp in expansions:
            client.execute_command("DEL", "cf_bench")
            client.execute_command(
                "CF.RESERVE", "cf_bench", capacity,
                "BUCKETSIZE", bucket_size,
                "EXPANSION", exp,
            )
            # A non-scaling cuckoo filter can exhaust its eviction budget before
            # nominal capacity. Count actual successes instead of assuming a full fill.
            inserted = 0
            for i in range(capacity):
                try:
                    inserted += client.execute_command("CF.ADD", "cf_bench", f"item{i}")
                except ResponseError as error:
                    assert exp == 0 and str(error) == 'non scaling cuckoo filter is full'
            if exp == 0:
                assert 0 < inserted <= _slots(capacity, bucket_size)
            else:
                assert inserted == capacity

            info = client.execute_command("CF.INFO", "cf_bench")
            info_dict = dict(zip(info[::2], info[1::2]))
            assert info_dict[b"Number of items inserted"] == inserted
            assert info_dict[b"Expansion rate"] == exp
            size = info_dict[b"Size"]
            num_filters = info_dict[b"Number of filters"]
            if exp == 0:
                assert num_filters == 1
            else:
                # Filling to nominal capacity needs at most one extra filter.
                assert num_filters in (1, 2)
            expected_slots = sum(_slots(capacity * exp ** i, bucket_size)
                                 for i in range(num_filters))
            assert info_dict[b"Number of buckets"] * bucket_size == expected_slots
            assert size == _expected_size(sizes, capacity, bucket_size, exp, num_filters)
            assert client.memory_usage('cf_bench') >= size
            rows.append((capacity, bucket_size, exp, inserted, num_filters, size))

        _print_table(
            "Memory after filling to capacity with different expansion rates (capacity=1000, bucket_size=4)",
            ["Initial Capacity", "Bucket Size", "Expansion", "Inserted", "Num Filters", "Size (bytes)"],
            rows,
        )
        client.execute_command("DEL", "cf_bench")

    def test_memory_after_repeated_scaling(self):
        """Exact Size after every scale-out, up to 6 filters."""
        client = self.server.get_new_client()
        capacity = 16
        bucket_size = 4
        sizes = _struct_sizes(client)
        rows = []
        for exp in [1, 2]:
            client.execute_command("DEL", "cf_bench")
            client.execute_command(
                "CF.RESERVE", "cf_bench", capacity,
                "BUCKETSIZE", bucket_size,
                "EXPANSION", exp,
            )
            seen = set()
            i = 0
            while len(seen) < 6:
                assert client.execute_command("CF.ADD", "cf_bench", f"item{i}") == 1
                i += 1
                info = client.execute_command("CF.INFO", "cf_bench")
                info_dict = dict(zip(info[::2], info[1::2]))
                num_filters = info_dict[b"Number of filters"]
                assert info_dict[b"Number of items inserted"] == i
                assert info_dict[b"Number of buckets"] * bucket_size == sum(
                    _slots(capacity * exp ** f, bucket_size) for f in range(num_filters))
                assert info_dict[b"Size"] == _expected_size(
                    sizes, capacity, bucket_size, exp, num_filters)
                if num_filters not in seen:
                    seen.add(num_filters)
                    rows.append((capacity, bucket_size, exp, i, num_filters, info_dict[b"Size"]))
            # Filters are added one at a time.
            assert seen == set(range(1, 7))

        _print_table(
            "Memory at each scale-out (capacity=16, bucket_size=4)",
            ["Initial Capacity", "Bucket Size", "Expansion", "Inserted", "Num Filters", "Size (bytes)"],
            rows,
        )
        client.execute_command("DEL", "cf_bench")

    def test_memory_grid(self):
        """Full parameter grid: capacity × bucket_size (empty filter, expansion=1)."""
        client = self.server.get_new_client()
        capacities  = [1_000, 10_000, 100_000, 1_000_000]
        bucket_sizes = [1, 2, 4, 8]
        expansion = 1

        sizes = _struct_sizes(client)
        rows = []
        for cap in capacities:
            for bs in bucket_sizes:
                client.execute_command("DEL", "cf_bench")
                client.execute_command(
                    "CF.RESERVE", "cf_bench", cap,
                    "BUCKETSIZE", bs,
                    "EXPANSION", expansion,
                )
                size = _cf_info_size(client, "cf_bench")
                _assert_single_filter_size(client, cap, bs, sizes, size)
                rows.append((cap, bs, size))

        _print_table(
            "Memory Grid: capacity × bucket_size (empty filter, expansion=1)",
            ["Capacity", "Bucket Size", "Size (bytes)"],
            rows,
        )
        client.execute_command("DEL", "cf_bench")


def _print_table(title, headers, rows):
    if not os.environ.get('CUCKOO_MEMORY_REPORT'):
        return
    col_widths = [len(h) for h in headers]
    str_rows = [[str(v) for v in row] for row in rows]
    for row in str_rows:
        for i, cell in enumerate(row):
            col_widths[i] = max(col_widths[i], len(cell))

    sep  = "| " + " | ".join("-" * w for w in col_widths) + " |"
    head = "| " + " | ".join(h.ljust(col_widths[i]) for i, h in enumerate(headers)) + " |"

    print(f"\n### {title}\n")
    print(head)
    print(sep)
    for row in str_rows:
        print("| " + " | ".join(cell.ljust(col_widths[i]) for i, cell in enumerate(row)) + " |")
    print()


def _assert_single_filter_size(client, capacity, bucket_size, sizes, size):
    buckets = _slots(capacity, bucket_size) // bucket_size
    assert client.execute_command('CF.INFO', 'cf_bench', 'Number of buckets') == buckets
    assert client.execute_command('CF.INFO', 'cf_bench', 'Number of filters') == 1
    # A reserved filter has one subfilter regardless of the expansion rate.
    assert size == _expected_size(sizes, capacity, bucket_size, 1, 1)
    assert client.memory_usage('cf_bench') >= size
