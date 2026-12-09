import glob
import pytest, os
from valkey import ResponseError
from valkeytestframework.valkey_test_case import ReplicationTestCase
from valkeytestframework.util.waiters import wait_for_true
from valkeytestframework.conftest import resource_port_tracker

class TestBloomReplication(ReplicationTestCase):

    # Global Parameterized Configs
    use_random_seed = 'no'

    @pytest.fixture(autouse=True)
    def setup_test(self, setup):
        use_external = os.environ.get("VALKEY_EXTERNAL_SERVER", "false").lower() == "true"
        
        if use_external:
            master_host = os.environ.get("VALKEY_HOST", "localhost")
            master_port = int(os.environ.get("VALKEY_PORT", "6379"))
            self.server, self.client = self.create_server(
                testdir=self.testdir,
                bind_ip=master_host,
                port=master_port,
                external_server=True
            )
            
            replica_host = os.environ.get("VALKEY_REPLICA_HOST", "localhost")
            replica_port = int(os.environ.get("VALKEY_REPLICA_PORT", "6380"))
            replica_server, replica_client = self.create_server(
                testdir=self.testdir,
                bind_ip=replica_host,
                port=replica_port,
                external_server=True
            )
            
            self.replicas = [replica_server]
            self.num_replicas = 1
        else:
            self.args = {"enable-debug-command":"yes", 'loadmodule': os.getenv('MODULE_PATH'),'bf.bloom-use-random-seed': self.use_random_seed}
            server_path = f"{os.path.dirname(os.path.realpath(__file__))}/build/binaries/{os.environ['SERVER_VERSION']}/valkey-server"
            self.server, self.client = self.create_server(testdir = self.testdir,  server_path=server_path, args=self.args)

    @pytest.fixture(autouse=True)
    def use_random_seed_fixture(self, bloom_config_parameterization):
        if bloom_config_parameterization == "random-seed":
            self.use_random_seed = "yes"
        elif bloom_config_parameterization == "fixed-seed":
            self.use_random_seed = "no"

    def validate_cmd_stats(self, primary_cmd, replica_cmd, expected_primary_calls, expected_replica_calls):
        """
            Helper fn to validate cmd count on primary & replica for non BF.RESERVE cases for object creation & item add.
        """
        primary_cmd_stats = self.client.info("Commandstats")['cmdstat_' + primary_cmd]
        assert primary_cmd_stats["calls"] == expected_primary_calls
        replica_cmd_stats = self.replicas[0].client.info("Commandstats")['cmdstat_' + replica_cmd]
        assert replica_cmd_stats["calls"] == expected_replica_calls

    def validate_reserve_cmd_stats(self, primary_reserve_count, primary_add_count, replica_insert_count, replica_add_count):
        """
            Helper fn to validate cmd count on primary & replica for the BF.RESERVE case for object creation & item add.
        """
        primary_cmd_stats = self.client.info("Commandstats")
        replica_cmd_stats = self.replicas[0].client.info("Commandstats")
        assert primary_cmd_stats['cmdstat_BF.RESERVE']["calls"] == primary_reserve_count and primary_cmd_stats['cmdstat_BF.ADD']["calls"] == primary_add_count
        assert replica_cmd_stats['cmdstat_BF.INSERT']["calls"] == replica_insert_count and replica_cmd_stats['cmdstat_BF.ADD']["calls"] == replica_add_count

    def test_replication_behavior(self):
        use_external = os.environ.get("VALKEY_EXTERNAL_SERVER", "false").lower() == "true"
        if use_external:
            self.wait_for_primary_link_up_all_replicas()
        else:
            self.setup_replication(num_replicas=1)

        # Test replication for write commands.
        bloom_write_cmds = [
            ('BF.ADD', 'BF.ADD key item', 'BF.ADD key item1', 1),
            ('BF.MADD', 'BF.MADD key item', 'BF.MADD key item1', 1),
            ('BF.RESERVE', 'BF.RESERVE key 0.001 100000', 'BF.ADD key item1', 1),
            ('BF.INSERT', 'BF.INSERT key items item', 'BF.INSERT key items item1', 2),
        ]
        for test_case in bloom_write_cmds:
            prefix = test_case[0]
            create_cmd = test_case[1]
            # New bloom object being created is replicated.
            # Validate that the bloom object creation command replicated as BF.INSERT.
            self.client.execute_command(create_cmd)
            assert self.client.execute_command('EXISTS key') == 1
            self.waitForReplicaToSyncUp(self.replicas[0])
            assert self.replicas[0].client.execute_command('EXISTS key') == 1
            self.validate_cmd_stats(prefix, 'BF.INSERT', 1, 1)

            # New item added to an existing bloom is replicated.
            item_add_cmd = test_case[2]
            expected_calls = test_case[3]
            self.client.execute_command(item_add_cmd)
            assert self.client.execute_command('BF.EXISTS key item1') == 1
            self.waitForReplicaToSyncUp(self.replicas[0])
            assert self.replicas[0].client.execute_command('BF.EXISTS key item1') == 1
            # Validate that item addition (not bloom creation) is using the original command
            if prefix != 'BF.RESERVE':
                self.validate_cmd_stats(prefix, prefix, 2, expected_calls)
            else:
                # In case of the BF.RESERVE test case, we use BF.ADD to add items. Validate this is replicated.
                self.validate_reserve_cmd_stats(1, 1, 1, 1)
            # Attempting to add an existing item to an existing bloom will NOT replicated.
            self.client.execute_command(item_add_cmd)
            self.waitForReplicaToSyncUp(self.replicas[0])
            primary_cmd_stats = self.client.info("Commandstats")
            replica_cmd_stats = self.replicas[0].client.info("Commandstats")
            if prefix != 'BF.RESERVE':
                self.validate_cmd_stats(prefix, prefix, 3, expected_calls)
            else:
                # In case of the BF.RESERVE test case, we use BF.ADD to add items. Validate this is not replicated since
                # the item already exists.
                self.validate_reserve_cmd_stats(1, 2, 1, 1)

            # cmd debug digest
            server_digest_primary = self.client.execute_command('DEBUG', 'DIGEST')
            assert server_digest_primary != None or 0000000000000000000000000000000000000000
            server_digest_replica = self.client.execute_command('DEBUG', 'DIGEST')
            assert server_digest_primary == server_digest_replica
            object_digest_primary = self.client.execute_command('DEBUG DIGEST-VALUE key')
            debug_digest_replica = self.replicas[0].client.execute_command('DEBUG DIGEST-VALUE key')
            assert object_digest_primary == debug_digest_replica

            self.client.execute_command('FLUSHALL')
            self.waitForReplicaToSyncUp(self.replicas[0])
            self.client.execute_command('CONFIG RESETSTAT')
            self.replicas[0].client.execute_command('CONFIG RESETSTAT')

        self.client.execute_command('BF.ADD key item1')
        self.waitForReplicaToSyncUp(self.replicas[0])

        # Read commands executed on the primary will not be replicated.
        read_commands = [
            ('BF.EXISTS', 'BF.EXISTS key item1', 1),
            ('BF.MEXISTS', 'BF.MEXISTS key item1 item2', 1),
            ('BF.INFO', 'BF.INFO key', 1),
            ('BF.INFO', 'BF.INFO key Capacity', 2),
            ('BF.INFO', 'BF.INFO key ITEMS', 3),
            ('BF.INFO', 'BF.INFO key filters', 4),
            ('BF.INFO', 'BF.INFO key size', 5),
            ('BF.INFO', 'BF.INFO key expansion', 6),
            ('BF.CARD', 'BF.CARD key', 1)
        ]
        for test_case in read_commands:
            prefix = test_case[0]
            cmd = test_case[1]
            expected_primary_calls = test_case[2]
            self.client.execute_command(cmd)
            primary_cmd_stats = self.client.info("Commandstats")['cmdstat_' + prefix]
            assert primary_cmd_stats["calls"] == expected_primary_calls
            assert ('cmdstat_' + prefix) not in self.replicas[0].client.info("Commandstats")

        # Deletes of bloom objects are replicated
        assert self.client.execute_command("EXISTS key") == 1
        assert self.replicas[0].client.execute_command('EXISTS key') == 1
        assert self.client.execute_command("DEL key") == 1
        self.waitForReplicaToSyncUp(self.replicas[0])
        assert self.client.execute_command("EXISTS key") == 0
        assert self.replicas[0].client.execute_command('EXISTS key') == 0

        self.client.execute_command('CONFIG RESETSTAT')
        self.replicas[0].client.execute_command('CONFIG RESETSTAT')

        # Write commands with errors are not replicated.
        invalid_bloom_write_cmds = [
            ('BF.ADD', 'BF.ADD key item1 item2'),
            ('BF.MADD', 'BF.MADD key'),
            ('BF.RESERVE', 'BF.RESERVE key 1.001 100000'),
            ('BF.INSERT', 'BF.INSERT key CAPACITY 0 items item'),
        ]
        for test_case in invalid_bloom_write_cmds:
            prefix = test_case[0]
            cmd = test_case[1]
            try:
                self.client.execute_command(cmd)
                assert False
            except ResponseError as e:
                pass
            primary_cmd_stats = self.client.info("Commandstats")['cmdstat_' + prefix]
            assert primary_cmd_stats["calls"] == 1
            assert primary_cmd_stats["failed_calls"] == 1
            assert ('cmdstat_' + prefix) not in self.replicas[0].client.info("Commandstats")

    def _find_new_items(self, key, count, start_offset=1000):
        """Find items that don't false-positive on the given bloom filter."""
        items = []
        for i in range(count):
            item = f"newitem_{start_offset + i}"
            while self.client.execute_command(f"BF.EXISTS {key} {item}") == 1:
                item = item + "x"
            items.append(item)
        return items

    def test_madd_nonscaling_filter_full_replication(self):
        """
        Verify that BF.MADD on a nearly-full nonscaling filter rejects the
        entire command when any item would overflow, rather than partially
        succeeding and replicating a command that crashes the replica.

        The command must fail atomically on the primary — no items added,
        no replication, replica stays healthy.
        """
        use_external = os.environ.get("VALKEY_EXTERNAL_SERVER", "false").lower() == "true"
        if use_external:
            self.wait_for_primary_link_up_all_replicas()
        else:
            self.setup_replication(num_replicas=1)

        capacity = 10
        key = "bf_nonscaling"

        self.replicas[0].client.execute_command(
            "CONFIG SET propagation-error-behavior panic"
        )

        # Create nonscaling filter and fill to capacity - 1.
        self.client.execute_command(f"BF.RESERVE {key} 0.01 {capacity} NONSCALING")
        self.waitForReplicaToSyncUp(self.replicas[0])

        idx = 0
        added = 0
        while added < capacity - 1:
            if self.client.execute_command(f"BF.ADD {key} fillitem{idx}") == 1:
                added += 1
            idx += 1
        self.waitForReplicaToSyncUp(self.replicas[0])
        assert self.client.execute_command(f"BF.INFO {key} ITEMS") == capacity - 1

        last_item, overflow_item = self._find_new_items(key, 2, start_offset=idx + 1000)

        # BF.MADD with two new items but only 1 slot left.
        # The entire command must be rejected — no partial success.
        try:
            self.client.execute_command(f"BF.MADD {key} {last_item} {overflow_item}")
            assert False, "BF.MADD should have failed entirely"
        except ResponseError as e:
            assert "non scaling filter is full" in str(e)

        # No items should have been added on the primary.
        assert self.client.execute_command(f"BF.INFO {key} ITEMS") == capacity - 1
        assert self.client.execute_command(f"BF.EXISTS {key} {last_item}") == 0

        # Replica must be alive and consistent.
        self.waitForReplicaToSyncUp(self.replicas[0])
        assert self.replicas[0].client.ping()
        assert self.replicas[0].client.execute_command(f"BF.INFO {key} ITEMS") == capacity - 1

    def test_insert_nonscaling_filter_full_replication(self):
        """
        Same scenario as test_madd_nonscaling_filter_full_replication but
        triggered via BF.INSERT. The entire command must be rejected
        atomically when any item would overflow a nonscaling filter.
        """
        use_external = os.environ.get("VALKEY_EXTERNAL_SERVER", "false").lower() == "true"
        if use_external:
            self.wait_for_primary_link_up_all_replicas()
        else:
            self.setup_replication(num_replicas=1)

        capacity = 10
        key = "bf_insert_nonscaling"

        self.replicas[0].client.execute_command(
            "CONFIG SET propagation-error-behavior panic"
        )

        self.client.execute_command(f"BF.RESERVE {key} 0.01 {capacity} NONSCALING")
        self.waitForReplicaToSyncUp(self.replicas[0])

        idx = 0
        added = 0
        while added < capacity - 1:
            if self.client.execute_command(f"BF.ADD {key} fitem{idx}") == 1:
                added += 1
            idx += 1
        self.waitForReplicaToSyncUp(self.replicas[0])
        assert self.client.execute_command(f"BF.INFO {key} ITEMS") == capacity - 1

        last_item, overflow_item = self._find_new_items(key, 2, start_offset=idx + 1000)

        try:
            self.client.execute_command(
                f"BF.INSERT {key} NOCREATE ITEMS {last_item} {overflow_item}"
            )
            assert False, "BF.INSERT should have failed entirely"
        except ResponseError as e:
            assert "non scaling filter is full" in str(e)

        assert self.client.execute_command(f"BF.INFO {key} ITEMS") == capacity - 1

        self.waitForReplicaToSyncUp(self.replicas[0])
        assert self.replicas[0].client.ping()
        assert self.replicas[0].client.execute_command(f"BF.INFO {key} ITEMS") == capacity - 1

    def test_deterministic_replication(self):
        use_external = os.environ.get("VALKEY_EXTERNAL_SERVER", "false").lower() == "true"
        if use_external:
            self.wait_for_primary_link_up_all_replicas()
        else:
            self.setup_replication(num_replicas=1)

        # Set non default global properties (config) on the primary node. Any bloom creation on the primary should be
        # replicated with the properties below.
        assert self.client.execute_command('CONFIG SET bf.bloom-capacity 1000') == b'OK'
        assert self.client.execute_command('CONFIG SET bf.bloom-expansion 3') == b'OK'
        assert self.client.execute_command('CONFIG SET bf.bloom-fp-rate 0.1') == b'OK'
        assert self.client.execute_command('CONFIG SET bf.bloom-tightening-ratio 0.75') == b'OK'
        # Test bloom object creation with every command type.
        bloom_write_cmds = [
            ('BF.ADD', 'BF.ADD key item'),
            ('BF.MADD', 'BF.MADD key item'),
            ('BF.RESERVE', 'BF.RESERVE key 0.001 100000'),
            ('BF.INSERT', 'BF.INSERT key items item'),
        ]
        for test_case in bloom_write_cmds:
            prefix = test_case[0]
            create_cmd = test_case[1]
            self.client.execute_command(create_cmd)
            server_digest_primary = self.client.execute_command('DEBUG', 'DIGEST')
            assert server_digest_primary != None or 0000000000000000000000000000000000000000
            server_digest_replica = self.client.execute_command('DEBUG', 'DIGEST')
            object_digest_primary = self.client.execute_command('DEBUG DIGEST-VALUE key')
            debug_digest_replica = self.replicas[0].client.execute_command('DEBUG DIGEST-VALUE key')
            assert server_digest_primary == server_digest_replica
            assert object_digest_primary == debug_digest_replica
            self.client.execute_command('FLUSHALL')
            self.waitForReplicaToSyncUp(self.replicas[0])
            assert self.replicas[0].client.execute_command('CONFIG GET bf.bloom-capacity')[1] == b'100'
            assert self.replicas[0].client.execute_command('CONFIG GET bf.bloom-expansion')[1] == b'2'
            assert self.replicas[0].client.execute_command('CONFIG GET bf.bloom-fp-rate')[1] == b'0.01'
            assert self.replicas[0].client.execute_command('CONFIG GET bf.bloom-tightening-ratio')[1] == b'0.5'

    def test_validatescaleto_skipped_on_replica(self):
        # When `BF.INSERT ... VALIDATESCALETO ...` adds items to an existing
        # bloom, the original command is replicated verbatim. If the replica
        # has a smaller bloom-memory-usage-limit than the primary, re-running
        # the VALIDATESCALETO projection on the replica with its own limit can
        # reject a write that succeeded on the primary, silently diverging
        # primary/replica state.
        #
        # Must-obey clients (replication, AOF replay, slot-migration import)
        # must therefore skip the VALIDATESCALETO projection — the source
        # already validated against its own configured limit.
        use_external = os.environ.get("VALKEY_EXTERNAL_SERVER", "false").lower() == "true"
        if use_external:
            self.wait_for_primary_link_up_all_replicas()
        else:
            self.setup_replication(num_replicas=1)

        # Tighten the replica's per-object memory limit so a VALIDATESCALETO
        # projection that passes on the primary (default 128MB) would be
        # rejected here if it ran.
        assert self.replicas[0].client.execute_command(
            'CONFIG SET bf.bloom-memory-usage-limit 1024') == b'OK'

        # Step 1: create the bloom. Reserve replicates as a deterministic
        # BF.INSERT *without* VALIDATESCALETO, so this step always succeeds.
        assert self.client.execute_command(
            'BF.INSERT key CAPACITY 100 ERROR 0.01 EXPANSION 2 '
            'VALIDATESCALETO 1000000 ITEMS a') == [1]
        self.waitForReplicaToSyncUp(self.replicas[0])
        assert self.replicas[0].client.execute_command('BF.EXISTS key a') == 1

        # Step 2: add to the existing bloom. This is the divergence-prone path:
        # `add_operation` triggers replicate_verbatim(), so the replica
        # receives the original command including VALIDATESCALETO and re-runs
        # the projection against its 64KB limit.
        assert self.client.execute_command(
            'BF.INSERT key CAPACITY 100 ERROR 0.01 EXPANSION 2 '
            'VALIDATESCALETO 1000000 ITEMS b') == [1]
        self.waitForReplicaToSyncUp(self.replicas[0])

        # Replica must have applied the add, not silently dropped it.
        assert self.replicas[0].client.execute_command('BF.EXISTS key b') == 1
        assert self.client.execute_command('BF.INFO key ITEMS') == \
            self.replicas[0].client.execute_command('BF.INFO key ITEMS')

        # And digests must agree end-to-end.
        primary_object_digest = self.client.execute_command('DEBUG DIGEST-VALUE key')
        replica_object_digest = self.replicas[0].client.execute_command('DEBUG DIGEST-VALUE key')
        assert primary_object_digest == replica_object_digest

        # User-issued writes on the primary that genuinely exceed *its* limit
        # are still rejected — the must-obey skip is replica-side only.
        assert self.client.execute_command(
            'CONFIG SET bf.bloom-memory-usage-limit 1024') == b'OK'
        try:
            self.client.execute_command(
                'BF.INSERT user_key CAPACITY 100 ERROR 0.01 EXPANSION 2 '
                'VALIDATESCALETO 1000000 ITEMS x')
            assert False, "expected VALIDATESCALETO error on primary"
        except ResponseError as e:
            assert "VALIDATESCALETO" in str(e)

    @pytest.mark.parametrize("command", ["BF.MADD key", "BF.INSERT key ITEMS"])
    def test_multi_item_add_skips_size_limit_on_replica(self, command):
        """
        A multi item add that scales the object out on the primary must be applied by a replica
        whose bloom-memory-usage-limit is lower, the same as a single item add is.
        """
        use_external = os.environ.get("VALKEY_EXTERNAL_SERVER", "false").lower() == "true"
        if use_external:
            self.wait_for_primary_link_up_all_replicas()
        else:
            self.setup_replication(num_replicas=1)
        replica = self.replicas[0].client
        assert replica.execute_command('CONFIG SET bf.bloom-memory-usage-limit 1024') == b'OK'
        assert self.client.execute_command('BF.RESERVE key 0.01 100 EXPANSION 2') == b'OK'
        items = [f'item{i}' for i in range(1000)]
        self.client.execute_command(*command.split(), *items)
        assert self.client.execute_command('BF.INFO key FILTERS') > 1
        self.wait_for_replica_offset(replica)
        assert replica.execute_command('BF.INFO key ITEMS') == self.client.execute_command('BF.INFO key ITEMS')
        assert replica.execute_command('DEBUG DIGEST-VALUE key') == self.client.execute_command('DEBUG DIGEST-VALUE key')

    def bf_load_commands_in_aof(self, path):
        """
        Returns {key: payload} for the BF.LOAD commands in an AOF file that was written without an RDB preamble.
        This is how the server serializes a bloom object as a command: for an AOF rewrite and, on Valkey 9.0
        and later, for the snapshot of an atomic slot migration.
        """
        with open(path, 'rb') as aof:
            data = aof.read()
        commands = {}
        pos = 0
        while pos < len(data):
            line_end = data.index(b'\r\n', pos)
            if data[pos:pos + 1] != b'*':
                # An annotation such as a timestamp.
                pos = line_end + 2
                continue
            num_args = int(data[pos + 1:line_end])
            pos = line_end + 2
            args = []
            for _ in range(num_args):
                line_end = data.index(b'\r\n', pos)
                length = int(data[pos + 1:line_end])
                pos = line_end + 2
                args.append(data[pos:pos + length])
                pos += length + 2
            if args[0].upper() == b'BF.LOAD':
                commands[args[1]] = args[2]
        return commands

    def wait_for_aof_rewrite(self):
        """Waits until no AOF rewrite is running or scheduled, and checks that the last one succeeded."""
        def no_rewrite_pending():
            persistence = self.client.info('persistence')
            return persistence['aof_rewrite_in_progress'] == 0 and persistence['aof_rewrite_scheduled'] == 0
        wait_for_true(no_rewrite_pending, timeout=30)
        assert self.client.info('persistence')['aof_last_bgrewrite_status'] == 'ok'

    def wait_for_replica_offset(self, replica):
        """Waits until the replica has applied everything the primary has propagated so far."""
        primary_offset = self.client.info('replication')['master_repl_offset']
        wait_for_true(lambda: replica.info('replication')['slave_repl_offset'] >= primary_offset, timeout=30)

    def test_bf_load_replication(self):
        """
        BF.LOAD carries a whole bloom object. A replica of the node that executes it must end up with
        the same object: every sub filter and every item, not only an object with the same properties.
        """
        if os.environ.get("VALKEY_EXTERNAL_SERVER", "false").lower() == "true":
            pytest.skip("Reads the AOF file of a server that the test starts itself")
        self.setup_replication(num_replicas=1)
        replica = self.replicas[0].client
        items = [f'item{i}' for i in range(60)]
        # A bloom object that scaled out into several sub filters, a non scaling one and a default one.
        assert self.client.execute_command('BF.RESERVE', 'scaled', '0.001', '5', 'EXPANSION', '2') == b'OK'
        assert len(self.client.execute_command('BF.MADD', 'scaled', *items)) == len(items)
        assert self.client.execute_command('BF.RESERVE', 'nonscaling', '0.01', '1000', 'NONSCALING') == b'OK'
        assert len(self.client.execute_command('BF.MADD', 'nonscaling', *items)) == len(items)
        assert self.client.execute_command('BF.ADD', 'default', 'item0') == 1
        keys = ['scaled', 'nonscaling', 'default']
        assert self.client.execute_command('BF.INFO', 'scaled', 'FILTERS') > 1
        expected_digest = {key: self.client.execute_command('DEBUG', 'DIGEST-VALUE', key) for key in keys}
        expected_shape = {key: [self.client.execute_command('BF.INFO', key, field) for field in ('ITEMS', 'FILTERS', 'CAPACITY')]
                          for key in keys}

        # Have the server write the objects as BF.LOAD commands, and take the payloads from the AOF.
        self.client.config_set('aof-use-rdb-preamble', 'no')
        self.client.config_set('appendonly', 'yes')
        self.wait_for_aof_rewrite()
        self.client.bgrewriteaof()
        self.wait_for_aof_rewrite()
        aof_dir = os.path.join(self.testdir, self.server.args['appenddirname'])
        base_files = glob.glob(os.path.join(aof_dir, '*.base.aof'))
        assert len(base_files) == 1
        payloads = self.bf_load_commands_in_aof(base_files[0])
        assert sorted(payloads) == sorted(key.encode() for key in keys)
        self.client.config_set('appendonly', 'no')

        self.client.execute_command('FLUSHALL')
        self.wait_for_replica_offset(replica)
        assert replica.execute_command('DBSIZE') == 0
        self.client.execute_command('CONFIG', 'RESETSTAT')
        replica.execute_command('CONFIG', 'RESETSTAT')

        for key in keys:
            assert self.client.execute_command('BF.LOAD', key, payloads[key.encode()]) == b'OK'
        self.wait_for_replica_offset(replica)
        for node in (self.client, replica):
            for key in keys:
                assert node.execute_command('DEBUG', 'DIGEST-VALUE', key) == expected_digest[key]
                assert [node.execute_command('BF.INFO', key, field) for field in ('ITEMS', 'FILTERS', 'CAPACITY')] == expected_shape[key]
            assert node.execute_command('BF.MEXISTS', 'scaled', *items) == [1] * len(items)
            assert node.execute_command('BF.MEXISTS', 'nonscaling', *items) == [1] * len(items)
            assert node.execute_command('BF.EXISTS', 'default', 'item0') == 1
        # The command is replicated as it was received.
        self.validate_cmd_stats('BF.LOAD', 'BF.LOAD', len(keys), len(keys))
