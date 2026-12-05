import os
import pytest
from valkey import ResponseError
from cuckoo_test_utils import CuckooTestCase
from valkey_test_case import ValkeyServerHandle
from valkeytestframework.util.waiters import *
from cuckoo_test_utils import rewrite_cuckoo_aof

class TestCuckooAOFRewrite(CuckooTestCase):

    @pytest.fixture(autouse=True)
    def configure_aof(self, setup_test):
        # Persist appendonly in startup args so it survives server restarts
        self.server.args['appendonly'] = 'yes'
        self.server.args['aof-use-rdb-preamble'] = 'no'
        client = self.server.get_new_client()
        client.config_set('aof-use-rdb-preamble', 'no')
        client.execute_command('CONFIG', 'SET', 'appendonly', 'yes')
        wait_for_equal(lambda: client.info('persistence')['aof_rewrite_in_progress'], 0)

    @pytest.mark.parametrize('rdb_preamble', ['yes', 'no'])
    def test_basic_aof_rewrite(self, rdb_preamble):
        """Test basic AOF rewrite for cuckoo filter"""
        client = self.server.get_new_client()
        self.server.args['aof-use-rdb-preamble'] = rdb_preamble
        client.config_set('aof-use-rdb-preamble', rdb_preamble)

        # Create and populate filter
        client.execute_command('CF.RESERVE', 'aofTest', 1000000, 'BUCKETSIZE', 5)
        client.execute_command('CF.ADD', 'aofTest', 'item1')
        client.execute_command('CF.ADD', 'aofTest', 'item1')  # Duplicate
        client.execute_command('CF.ADD', 'aofTest', 'item2')

        # Get state before rewrite
        count_before = client.execute_command('CF.COUNT', 'aofTest', 'item1')
        info_before = client.execute_command('CF.INFO', 'aofTest')

        # Trigger AOF rewrite
        client.execute_command('BGREWRITEAOF')
        wait_for_equal(lambda: client.info('persistence')['aof_rewrite_in_progress'], 0, timeout=10)
        assert client.info('persistence')['aof_last_bgrewrite_status'] == 'ok'

        # Restart server to load from AOF
        if rdb_preamble == 'no':
            # Command replay must obey the AOF client. An RDB preamble is loaded
            # by the RDB callback, which enforces the local limit, as for Bloom.
            self.server.args['bf.cuckoo-memory-usage-limit'] = '1024'
        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.get_new_client().info('persistence')['loading'], 0)

        # Verify data restored from AOF
        count_after = client.execute_command('CF.COUNT', 'aofTest', 'item1')
        info_after = client.execute_command('CF.INFO', 'aofTest')

        assert count_after == count_before
        assert info_after == info_before

        # Verify items exist
        assert client.execute_command('CF.EXISTS', 'aofTest', 'item1') == 1
        assert client.execute_command('CF.EXISTS', 'aofTest', 'item2') == 1

    def test_aof_rewrite_with_deletions(self):
        """Test that AOF rewrite correctly handles deletions"""
        client = self.server.get_new_client()

        # Create filter with items
        client.execute_command('CF.ADD', 'delAOF', 'keep1')
        client.execute_command('CF.ADD', 'delAOF', 'keep2')
        client.execute_command('CF.ADD', 'delAOF', 'remove1')
        client.execute_command('CF.ADD', 'delAOF', 'remove2')

        # Delete some items
        client.execute_command('CF.DEL', 'delAOF', 'remove1')
        client.execute_command('CF.DEL', 'delAOF', 'remove2')

        # Rewrite and restart
        client.execute_command('BGREWRITEAOF')
        wait_for_equal(lambda: client.info('persistence')['aof_rewrite_in_progress'], 0, timeout=10)
        assert client.info('persistence')['aof_last_bgrewrite_status'] == 'ok'

        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.get_new_client().info('persistence')['loading'], 0)

        # Verify deletions persisted
        assert client.execute_command('CF.EXISTS', 'delAOF', 'keep1') == 1
        assert client.execute_command('CF.EXISTS', 'delAOF', 'keep2') == 1
        assert client.execute_command('CF.EXISTS', 'delAOF', 'remove1') == 0
        assert client.execute_command('CF.EXISTS', 'delAOF', 'remove2') == 0

    def test_aof_rewrite_multiple_filters(self):
        """Test AOF rewrite with multiple cuckoo filters"""
        client = self.server.get_new_client()

        # Create multiple filters
        for i in range(10):
            client.execute_command('CF.RESERVE', f'aof{i}', 500)
            client.execute_command('CF.ADD', f'aof{i}', f'value{i}')

        # Trigger rewrite
        client.execute_command('BGREWRITEAOF')
        wait_for_equal(lambda: client.info('persistence')['aof_rewrite_in_progress'], 0, timeout=10)
        assert client.info('persistence')['aof_last_bgrewrite_status'] == 'ok'

        # Restart
        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.get_new_client().info('persistence')['loading'], 0)

        # Verify all filters restored
        for i in range(10):
            exists = client.execute_command('CF.EXISTS', f'aof{i}', f'value{i}')
            assert exists == 1

    def test_aof_rewrite_scaled_filter(self):
        """Test AOF rewrite with filter that has scaled"""
        client = self.server.get_new_client()

        # Create small filter and scale it
        client.execute_command('CF.RESERVE', 'scaleAOF', 10, 'EXPANSION', 2)

        # Add enough items to trigger scaling
        for i in range(30):
            client.execute_command('CF.ADD', 'scaleAOF', f'item{i}')

        # Get info before rewrite
        info_before = client.execute_command('CF.INFO', 'scaleAOF')
        info_dict_before = dict(zip(info_before[::2], info_before[1::2]))
        assert info_dict_before[b'Number of filters'] > 1

        # Rewrite and restart
        client.execute_command('BGREWRITEAOF')
        wait_for_equal(lambda: client.info('persistence')['aof_rewrite_in_progress'], 0, timeout=10)
        assert client.info('persistence')['aof_last_bgrewrite_status'] == 'ok'

        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.get_new_client().info('persistence')['loading'], 0)

        # Verify scaled filter restored correctly
        info_after = client.execute_command('CF.INFO', 'scaleAOF')
        assert info_after == info_before

        # Verify all items exist
        for i in range(30):
            exists = client.execute_command('CF.EXISTS', 'scaleAOF', f'item{i}')
            assert exists == 1

    def test_aof_rewrite_occurrence_counts(self):
        """Test that membership estimates are preserved in AOF rewrite"""
        client = self.server.get_new_client()

        # Add items with different membership estimates
        for i in range(5):
            client.execute_command('CF.ADD', 'countAOF', 'item1')
        for i in range(3):
            client.execute_command('CF.ADD', 'countAOF', 'item2')
        client.execute_command('CF.ADD', 'countAOF', 'item3')

        # Get counts before rewrite
        count1_before = client.execute_command('CF.COUNT', 'countAOF', 'item1')
        count2_before = client.execute_command('CF.COUNT', 'countAOF', 'item2')
        count3_before = client.execute_command('CF.COUNT', 'countAOF', 'item3')

        # Rewrite and restart
        client.execute_command('BGREWRITEAOF')
        wait_for_equal(lambda: client.info('persistence')['aof_rewrite_in_progress'], 0, timeout=10)
        assert client.info('persistence')['aof_last_bgrewrite_status'] == 'ok'

        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.get_new_client().info('persistence')['loading'], 0)

        # Verify counts preserved
        count1_after = client.execute_command('CF.COUNT', 'countAOF', 'item1')
        count2_after = client.execute_command('CF.COUNT', 'countAOF', 'item2')
        count3_after = client.execute_command('CF.COUNT', 'countAOF', 'item3')

        assert count1_after == count1_before == 5
        assert count2_after == count2_before == 3
        assert count3_after == count3_before == 1

    def test_aof_with_reserve_options(self):
        """Test that CF.RESERVE options are preserved in AOF"""
        client = self.server.get_new_client()

        # Create filter with specific options
        client.execute_command('CF.RESERVE', 'optAOF', 2000,
                             'BUCKETSIZE', 8,
                             'MAXITERATIONS', 600,
                             'EXPANSION', 3)
        client.execute_command('CF.ADD', 'optAOF', 'test')

        # Get info before rewrite
        info_before = client.execute_command('CF.INFO', 'optAOF')
        info_dict_before = dict(zip(info_before[::2], info_before[1::2]))

        # Rewrite and restart
        client.execute_command('BGREWRITEAOF')
        wait_for_equal(lambda: client.info('persistence')['aof_rewrite_in_progress'], 0, timeout=10)
        assert client.info('persistence')['aof_last_bgrewrite_status'] == 'ok'

        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.get_new_client().info('persistence')['loading'], 0)

        # Verify options preserved
        info_after = client.execute_command('CF.INFO', 'optAOF')
        info_dict_after = dict(zip(info_after[::2], info_after[1::2]))

        assert info_dict_after[b'Bucket size'] == info_dict_before[b'Bucket size']
        assert info_dict_after[b'Max iterations'] == info_dict_before[b'Max iterations']
        assert info_dict_after[b'Expansion rate'] == info_dict_before[b'Expansion rate']

    def test_incremental_aof_then_rewrite(self):
        """Test incremental AOF followed by rewrite"""
        client = self.server.get_new_client()

        # Add some data
        client.execute_command('CF.ADD', 'incrAOF', 'item1')
        client.execute_command('CF.ADD', 'incrAOF', 'item2')
        wait_for_equal(lambda: client.info('persistence')['aof_current_size'] > 0, True)

        # Verify incremental AOF is working
        aof_size_before = client.info('persistence').get('aof_current_size', 0)
        assert aof_size_before > 0

        # Add more data
        for i in range(10):
            client.execute_command('CF.ADD', 'incrAOF', f'more{i}')
        wait_for_equal(lambda: client.info('persistence')['aof_current_size'] > aof_size_before, True)

        # AOF should have grown
        aof_size_after = client.info('persistence').get('aof_current_size', 0)
        assert aof_size_after > aof_size_before

        # Now rewrite
        client.execute_command('BGREWRITEAOF')
        wait_for_equal(lambda: client.info('persistence')['aof_rewrite_in_progress'], 0, timeout=10)
        assert client.info('persistence')['aof_last_bgrewrite_status'] == 'ok'

        # Restart
        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.get_new_client().info('persistence')['loading'], 0)

        # Verify all data present
        assert client.execute_command('CF.EXISTS', 'incrAOF', 'item1') == 1
        assert client.execute_command('CF.EXISTS', 'incrAOF', 'more5') == 1

    def test_aof_uses_cf_load_command(self):
        """Verify that AOF rewrite uses CF.LOAD command"""
        client = self.server.get_new_client()

        # Create filter
        client.execute_command('CF.RESERVE', 'loadCmdTest', 1000)
        client.execute_command('CF.ADD', 'loadCmdTest', 'item1')

        client.execute_command('CF.ADD', 'loadCmdTest', 'deleted')
        assert client.execute_command('CF.DEL', 'loadCmdTest', 'deleted') == 1
        assert client.execute_command('CF.INFO', 'loadCmdTest', 'Number of items deleted') == 1
        before = client.dump('loadCmdTest')
        snapshots = rewrite_cuckoo_aof(client, self.server)
        assert b'loadCmdTest' in snapshots
        assert client.execute_command('CF.LOAD', 'loadedCopy', snapshots[b'loadCmdTest']) == b'OK'
        assert client.dump('loadedCopy') == before

        # Restart to verify
        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.get_new_client().info('persistence')['loading'], 0)

        exists = client.execute_command('CF.EXISTS', 'loadCmdTest', 'item1')
        assert exists == 1
        assert client.dump('loadCmdTest') == before
        assert client.dump('loadedCopy') == before

        assert client.execute_command('CF.INFO', 'loadCmdTest', 'Number of items deleted') == 1
        assert client.execute_command('CF.INFO', 'loadedCopy', 'Number of items deleted') == 1

    def test_aof_load_ignores_proto_max_bulk_len(self):
        """AOF rewrite emits one CF.LOAD argument per object. The AOF loader does
        not apply proto-max-bulk-len, so a snapshot above that limit still loads."""
        client = self.server.get_new_client()
        proto_max_bulk_len = 1024 * 1024  # smallest value Valkey accepts
        self.server.args['proto-max-bulk-len'] = str(proto_max_bulk_len)
        client.config_set('proto-max-bulk-len', proto_max_bulk_len)

        client.execute_command('CF.RESERVE', 'bigAOF', 4000000)
        client.execute_command('CF.ADD', 'bigAOF', 'item1')
        before = client.dump('bigAOF')
        snapshots = rewrite_cuckoo_aof(client, self.server)
        assert len(snapshots[b'bigAOF']) > proto_max_bulk_len

        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.get_new_client().info('persistence')['loading'], 0)
        client = self.server.get_new_client()
        assert client.config_get('proto-max-bulk-len')['proto-max-bulk-len'] == str(proto_max_bulk_len)
        assert client.dump('bigAOF') == before
        assert client.execute_command('CF.EXISTS', 'bigAOF', 'item1') == 1
