import os
import pytest
from valkey import ResponseError
from valkeytestframework.valkey_test_case import ValkeyTestCase
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import wait_for_equal, wait_for_true

ALL_SLOTS = (0, 16383)
NUM_FILTERS = 40
ITEMS_PER_FILTER = 30


def _text(value):
    return value.decode() if isinstance(value, bytes) else value


class TestBloomAtomicSlotMigration(ValkeyTestCase):
    """
    Atomic slot migration (CLUSTER MIGRATESLOTS, Valkey 9.0 and later) is refused by the server
    unless every loaded module has declared VALKEYMODULE_OPTIONS_HANDLE_ATOMIC_SLOT_MIGRATION.
    These tests move every slot of a two node cluster and check that the bloom objects, and the
    module metrics that are kept outside of the keyspace, follow the slots.
    """

    use_random_seed = 'no'

    @pytest.fixture(autouse=True)
    def use_random_seed_fixture(self, bloom_config_parameterization):
        if bloom_config_parameterization == "random-seed":
            self.use_random_seed = "yes"
        elif bloom_config_parameterization == "fixed-seed":
            self.use_random_seed = "no"

    @pytest.fixture(autouse=True)
    def setup_test(self, setup, use_random_seed_fixture):
        if os.environ.get("VALKEY_EXTERNAL_SERVER", "false").lower() == "true":
            pytest.skip("Needs two cluster enabled servers that the test starts itself")
        self.nodes = [self.start_cluster_node(i) for i in range(2)]
        version = self.nodes[0][1].info("server").get("valkey_version", "0.0.0")
        if tuple(int(part) for part in version.split(".")[:2]) < (9, 0):
            pytest.skip(f"Atomic slot migration is not available on Valkey {version}")
        self.form_cluster()

    def start_cluster_node(self, index):
        port = self.port_tracker.get_unused_port()
        args = {
            "enable-debug-command": "yes",
            "loadmodule": os.getenv("MODULE_PATH"),
            "bf.bloom-use-random-seed": self.use_random_seed,
            "cluster-enabled": "yes",
            "cluster-config-file": f"nodes-{port}.conf",
            "cluster-node-timeout": "5000",
            # A primary that gives away its last slot stays an empty primary, instead of becoming a replica of the new owner.
            "cluster-allow-replica-migration": "no",
        }
        server_path = f"{os.path.dirname(os.path.realpath(__file__))}/build/binaries/{os.environ['SERVER_VERSION']}/valkey-server"
        server, client = self.create_server(testdir=self.testdir, port=port, server_path=server_path, args=args)
        return server, client, port

    def form_cluster(self):
        (_, source, source_port), (_, target, _) = self.nodes
        source.execute_command("CLUSTER", "ADDSLOTSRANGE", *ALL_SLOTS)
        target.execute_command("CLUSTER", "MEET", "127.0.0.1", source_port)
        for _, client, _ in self.nodes:
            wait_for_equal(lambda: _text(client.execute_command("CLUSTER", "INFO")).count("cluster_state:ok"), 1, timeout=30)
            wait_for_equal(lambda: len(_text(client.execute_command("CLUSTER", "NODES")).strip().splitlines()), 2, timeout=30)

    def migration_states(self, client):
        states = []
        for job in client.execute_command("CLUSTER", "GETSLOTMIGRATIONS"):
            if isinstance(job, dict):
                fields = {_text(k): _text(v) for k, v in job.items()}
            else:
                fields = {_text(job[i]): _text(job[i + 1]) for i in range(0, len(job), 2)}
            states.append(fields.get("state"))
        return states

    def migrate_all_slots(self, source, target):
        """Moves every slot from source to target and waits until both nodes agree on the new owner."""
        target_id = _text(target.execute_command("CLUSTER", "MYID"))
        jobs_before = len(self.migration_states(source))
        assert source.execute_command("CLUSTER", "MIGRATESLOTS", "SLOTSRANGE", *ALL_SLOTS, "NODE", target_id) == b"OK"
        wait_for_true(lambda: len(self.migration_states(source)) > jobs_before
                      and self.migration_states(source)[0] in ("success", "failed", "canceled", "cancelled"), timeout=60)
        assert self.migration_states(source)[0] == "success"

        def owns_all_slots(client):
            for line in _text(client.execute_command("CLUSTER", "NODES")).strip().splitlines():
                parts = line.split()
                if parts[0] == target_id:
                    return parts[8:] == [f"{ALL_SLOTS[0]}-{ALL_SLOTS[1]}"]
            return False
        wait_for_true(lambda: owns_all_slots(source) and owns_all_slots(target), timeout=30)

    def bloom_objects(self, client):
        """
        Returns {key: (BF.INFO fields, [BF.MEXISTS reply for every item that was added], DEBUG DIGEST-VALUE)}.
        The Size field is left out: it is the memory allocated for the object, which can differ between
        the node that built the object and the node that received it.
        """
        result = {}
        for i in range(NUM_FILTERS):
            key = f"filter:{i}"
            items = [f"item:{i}:{j}" for j in range(ITEMS_PER_FILTER)]
            info = client.execute_command("BF.INFO", key)
            fields = {_text(info[n]): info[n + 1] for n in range(0, len(info), 2)}
            del fields["Size"]
            result[key] = (fields, client.execute_command("BF.MEXISTS", key, *items),
                           client.execute_command("DEBUG", "DIGEST-VALUE", key))
        return result

    def bloom_metrics(self, client):
        """The module metrics that count bloom objects and what they hold. These are kept outside of the keyspace."""
        lines = _text(client.execute_command("INFO bf")).splitlines()
        return {line.split(":")[0]: int(line.split(":")[1]) for line in lines
                if line.startswith(("bf_bloom_num_objects", "bf_bloom_num_filters_across_objects",
                                    "bf_bloom_num_items_across_objects", "bf_bloom_capacity_across_objects"))}

    def bloom_memory(self, client):
        for line in _text(client.execute_command("INFO bf")).splitlines():
            if line.startswith("bf_bloom_total_memory_bytes:"):
                return int(line.split(":")[1])
        raise AssertionError("bf_bloom_total_memory_bytes is missing from INFO bf")

    def absent_item(self, client, key, prefix):
        """Returns an item that the bloom object reports as absent, so that adding it is a real write and returns 1."""
        for n in range(100):
            item = f"{prefix}:{n}"
            if client.execute_command("BF.EXISTS", key, item) == 0:
                return item
        raise AssertionError(f"Every candidate item is reported as present in {key}")

    def load_bloom_objects(self, client):
        for i in range(NUM_FILTERS):
            key = f"filter:{i}"
            items = [f"item:{i}:{j}" for j in range(ITEMS_PER_FILTER)]
            if i % 4 == 1:
                # Scales out into several sub filters.
                client.execute_command("BF.RESERVE", key, "0.001", "5", "EXPANSION", "2")
            elif i % 4 == 2:
                client.execute_command("BF.RESERVE", key, "0.01", "1000", "NONSCALING")
            elif i % 4 == 3:
                client.execute_command("BF.INSERT", key, "ERROR", "0.0001", "CAPACITY", "200", "TIGHTENING", "0.9", "ITEMS", items[0])
            assert len(client.execute_command("BF.MADD", key, *items)) == ITEMS_PER_FILTER
        client.execute_command("SET", "string-key", "value")

    def test_atomic_slot_migration_moves_bloom_objects(self):
        (_, source, _), (_, target, _) = self.nodes
        empty_metrics = self.bloom_metrics(target)
        self.load_bloom_objects(source)
        expected_objects = self.bloom_objects(source)
        expected_metrics = self.bloom_metrics(source)
        assert expected_metrics["bf_bloom_num_objects"] == NUM_FILTERS
        assert self.bloom_memory(target) == 0
        for _, exists, _ in expected_objects.values():
            assert exists == [1] * ITEMS_PER_FILTER

        self.migrate_all_slots(source, target)

        # The target holds every bloom object with the same properties and items, and its metrics account for them.
        assert target.execute_command("DBSIZE") == NUM_FILTERS + 1
        assert self.bloom_objects(target) == expected_objects
        assert self.bloom_metrics(target) == expected_metrics
        assert self.bloom_memory(target) > 0
        assert target.execute_command("GET", "string-key") == b"value"
        # The source no longer holds or accounts for them, and redirects clients.
        wait_for_equal(lambda: source.execute_command("DBSIZE"), 0, timeout=30)
        wait_for_equal(lambda: self.bloom_metrics(source), empty_metrics, timeout=30)
        wait_for_equal(lambda: self.bloom_memory(source), 0, timeout=30)
        with pytest.raises(ResponseError, match="MOVED"):
            source.execute_command("BF.EXISTS", "filter:0", "item:0:0")

        # Bloom objects that arrived through a migration can be written to, and can be migrated again.
        added = self.absent_item(target, "filter:0", "added-after-migration")
        assert target.execute_command("BF.ADD", "filter:0", added) == 1
        expected_objects = self.bloom_objects(target)
        expected_metrics = self.bloom_metrics(target)
        self.migrate_all_slots(target, source)
        assert source.execute_command("DBSIZE") == NUM_FILTERS + 1
        assert self.bloom_objects(source) == expected_objects
        assert self.bloom_metrics(source) == expected_metrics
        assert source.execute_command("BF.EXISTS", "filter:0", added) == 1
        wait_for_equal(lambda: self.bloom_metrics(target), empty_metrics, timeout=30)
        wait_for_equal(lambda: self.bloom_memory(target), 0, timeout=30)

    def test_atomic_slot_migration_with_writes_during_the_migration(self):
        (_, source, _), (_, target, _) = self.nodes
        self.load_bloom_objects(source)
        target_id = _text(target.execute_command("CLUSTER", "MYID"))
        # Hold the migration before ownership moves, so the writes below are sent to the target as
        # replicated commands after the snapshot.
        source.execute_command("DEBUG", "SLOTMIGRATION", "PREVENT-PAUSE", "1")
        assert source.execute_command("CLUSTER", "MIGRATESLOTS", "SLOTSRANGE", *ALL_SLOTS, "NODE", target_id) == b"OK"
        wait_for_true(lambda: self.migration_states(source)[0] == "waiting-to-pause", timeout=60)
        added = self.absent_item(source, "filter:0", "added-during-migration")
        assert source.execute_command("BF.ADD", "filter:0", added) == 1
        assert source.execute_command("BF.RESERVE", "reserved-during-migration", "0.01", "100") == b"OK"
        assert len(source.execute_command("BF.MADD", "reserved-during-migration", "a", "b", "c")) == 3
        expected_card = source.execute_command("BF.CARD", "reserved-during-migration")
        assert source.execute_command("DEL", "filter:1") == 1
        expected_metrics = self.bloom_metrics(source)
        source.execute_command("DEBUG", "SLOTMIGRATION", "PREVENT-PAUSE", "0")
        wait_for_true(lambda: self.migration_states(source)[0] == "success", timeout=60)

        wait_for_equal(lambda: target.execute_command("DBSIZE"), NUM_FILTERS + 1, timeout=30)
        assert target.execute_command("BF.EXISTS", "filter:0", added) == 1
        assert target.execute_command("BF.MEXISTS", "reserved-during-migration", "a", "b", "c") == [1, 1, 1]
        assert target.execute_command("BF.CARD", "reserved-during-migration") == expected_card
        assert target.execute_command("EXISTS", "filter:1") == 0
        assert self.bloom_metrics(target) == expected_metrics

    def test_atomic_slot_migration_to_a_target_with_aof(self):
        """
        The source sends every bloom object to the target as a BF.LOAD command. A target with AOF enabled
        writes what that command propagates to its AOF, and must find the same objects when it loads the AOF.
        """
        (_, source, _), (_, target, _) = self.nodes
        target.config_set("appendonly", "yes")
        wait_for_equal(lambda: target.info("persistence")["aof_rewrite_in_progress"], 0, timeout=30)
        self.load_bloom_objects(source)
        expected_objects = self.bloom_objects(source)
        expected_metrics = self.bloom_metrics(source)

        self.migrate_all_slots(source, target)
        assert self.bloom_objects(target) == expected_objects

        assert target.execute_command("DEBUG", "LOADAOF") == b"OK"
        assert target.execute_command("DBSIZE") == NUM_FILTERS + 1
        assert self.bloom_objects(target) == expected_objects
        assert self.bloom_metrics(target) == expected_metrics

    def test_atomic_slot_migration_cancelled(self):
        """A migration that is cancelled after the target loaded the bloom objects leaves nothing behind on the target."""
        (_, source, _), (_, target, _) = self.nodes
        empty_metrics = self.bloom_metrics(target)
        self.load_bloom_objects(source)
        expected_objects = self.bloom_objects(source)
        expected_metrics = self.bloom_metrics(source)
        target_id = _text(target.execute_command("CLUSTER", "MYID"))

        source.execute_command("DEBUG", "SLOTMIGRATION", "PREVENT-PAUSE", "1")
        assert source.execute_command("CLUSTER", "MIGRATESLOTS", "SLOTSRANGE", *ALL_SLOTS, "NODE", target_id) == b"OK"
        wait_for_true(lambda: self.migration_states(source)[0] == "waiting-to-pause", timeout=60)
        # The target has loaded the objects, and accounts for them, before it owns the slots.
        wait_for_equal(lambda: self.bloom_metrics(target), expected_metrics, timeout=30)
        assert source.execute_command("CLUSTER", "CANCELSLOTMIGRATIONS") == b"OK"
        wait_for_true(lambda: self.migration_states(source)[0] not in ("waiting-to-pause", "success"), timeout=60)
        source.execute_command("DEBUG", "SLOTMIGRATION", "PREVENT-PAUSE", "0")

        wait_for_equal(lambda: target.execute_command("DBSIZE"), 0, timeout=30)
        wait_for_equal(lambda: self.bloom_metrics(target), empty_metrics, timeout=30)
        wait_for_equal(lambda: self.bloom_memory(target), 0, timeout=30)
        assert self.bloom_objects(source) == expected_objects
        assert self.bloom_metrics(source) == expected_metrics

        # The same slots can be migrated afterwards.
        self.migrate_all_slots(source, target)
        assert self.bloom_objects(target) == expected_objects
        assert self.bloom_metrics(target) == expected_metrics
