import struct
import time
from valkey import ResponseError
from valkey_bloom_test_case import ValkeyBloomTestCaseBase
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import *

DEFAULT_BLOOM_FILTER_SIZE = 384
DEFAULT_BLOOM_FILTER_CAPACITY = 100
class TestBloomMetrics(ValkeyBloomTestCaseBase):

    def test_basic_command_metrics(self):
        # Check that bloom metrics stats start at 0
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), 0, 0, 0, 0, 0)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), 0, 0, 0, 0, 0)

        # Create a default bloom filter, add an item and check its metrics values are correct
        self.add_items_till_capacity(self.client, "key", 1, 1, "item")
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), DEFAULT_BLOOM_FILTER_SIZE, 1, 1, 1, DEFAULT_BLOOM_FILTER_CAPACITY)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), DEFAULT_BLOOM_FILTER_SIZE, 1, 1, 1, DEFAULT_BLOOM_FILTER_CAPACITY)

        # Check that other commands don't influence metrics
        assert(self.client.execute_command('BF.EXISTS key item1') == 1)
        assert(self.client.execute_command('BF.ADD key item2') == 1)
        assert(len(self.client.execute_command('BF.MADD key item3 item4')) == 2)
        assert(len(self.client.execute_command('BF.MEXISTS key item3 item5')) == 2)
        assert(1 <= self.client.execute_command('BF.CARD key') <= 4)
        self.client.execute_command("BF.INFO key")
        assert(len(self.client.execute_command('BF.INSERT key ITEMS item5 item6'))== 2)
        
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), DEFAULT_BLOOM_FILTER_SIZE, 1, 1, 6, DEFAULT_BLOOM_FILTER_CAPACITY)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), DEFAULT_BLOOM_FILTER_SIZE, 1, 1, 6, DEFAULT_BLOOM_FILTER_CAPACITY)

        # Create a new default bloom filter and check metrics again 
        assert(self.client.execute_command('BF.ADD key2 item') == 1)
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), DEFAULT_BLOOM_FILTER_SIZE*2, 2, 2, 7, DEFAULT_BLOOM_FILTER_CAPACITY * 2)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), DEFAULT_BLOOM_FILTER_SIZE*2, 2, 2, 7, DEFAULT_BLOOM_FILTER_CAPACITY * 2)

        # Create a non default filter with BF.RESERVE and check its metrics are correct
        assert(self.client.execute_command('BF.RESERVE key3 0.001 2917251') == b'OK')
        info_obj = self.client.execute_command('BF.INFO key3')

        # We want to check the size of the newly created bloom filter but metrics contains the size of all bloomfilters so we must minus the 
        # two default bloomfilters we already created
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), info_obj[3] + DEFAULT_BLOOM_FILTER_SIZE * 2, 3, 3, 7, DEFAULT_BLOOM_FILTER_CAPACITY * 2 + 2917251)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), info_obj[3] + DEFAULT_BLOOM_FILTER_SIZE * 2, 3, 3, 7, DEFAULT_BLOOM_FILTER_CAPACITY * 2 + 2917251)

        # Delete a non default key and make sure the metrics stats are still correct
        self.client.execute_command('DEL key3')
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), DEFAULT_BLOOM_FILTER_SIZE * 2, 2, 2, 7, DEFAULT_BLOOM_FILTER_CAPACITY * 2)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), DEFAULT_BLOOM_FILTER_SIZE * 2, 2, 2, 7, DEFAULT_BLOOM_FILTER_CAPACITY * 2)

        # Create a default filter with BF.INSERT and check its metrics are correct
        assert(self.client.execute_command('BF.INSERT key4 ITEMS item1 item2') == [1, 1])
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), DEFAULT_BLOOM_FILTER_SIZE * 3, 3, 3, 9, DEFAULT_BLOOM_FILTER_CAPACITY * 3)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), DEFAULT_BLOOM_FILTER_SIZE * 3, 3, 3, 9, DEFAULT_BLOOM_FILTER_CAPACITY * 3)

        # Delete a default key and make sure the metrics are still correct
        self.client.execute_command('UNLINK key')
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), DEFAULT_BLOOM_FILTER_SIZE * 2, 2, 2, 3, DEFAULT_BLOOM_FILTER_CAPACITY * 2)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), DEFAULT_BLOOM_FILTER_SIZE * 2, 2, 2, 3, DEFAULT_BLOOM_FILTER_CAPACITY * 2)

        # Create a key then cause it to expire and check if metrics are updated correctly
        assert self.client.execute_command('BF.ADD TEST_EXP ITEM') == 1
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), DEFAULT_BLOOM_FILTER_SIZE * 3, 3, 3, 4, DEFAULT_BLOOM_FILTER_CAPACITY * 3)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), DEFAULT_BLOOM_FILTER_SIZE * 3, 3, 3, 4, DEFAULT_BLOOM_FILTER_CAPACITY * 3)
        assert self.client.execute_command('TTL TEST_EXP') == -1
        self.verify_bloom_filter_item_existence(self.client, 'TEST_EXP', 'ITEM')
        curr_time = int(time.time())
        assert self.client.execute_command(f'EXPIREAT TEST_EXP {curr_time + 5}') == 1
        wait_for_equal(lambda: self.client.execute_command('BF.EXISTS TEST_EXP ITEM'), 0)
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), DEFAULT_BLOOM_FILTER_SIZE * 2, 2, 2, 3, DEFAULT_BLOOM_FILTER_CAPACITY * 2)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), DEFAULT_BLOOM_FILTER_SIZE * 2, 2, 2, 3, DEFAULT_BLOOM_FILTER_CAPACITY * 2)

        # Flush database so all keys should now be gone and metrics should all be at 0
        self.client.execute_command('FLUSHDB')
        wait_for_equal(lambda: self.client.execute_command('DBSIZE'), 0)
        wait_for_equal(lambda: self.parse_valkey_info("bf").get('bf_bloom_num_objects'), '0')
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), 0, 0, 0, 0, 0)
        self.verify_bloom_metrics(self.client.execute_command("INFO Modules"), 0, 0, 0, 0, 0)

    def test_scaled_bloomfilter_metrics(self):
        self.client.execute_command('BF.RESERVE key1 0.001 7000')
        # Get original size to compare against size after scaled
        info_obj = self.client.execute_command('BF.INFO key1')
        # Add keys until bloomfilter will scale out
        self.add_items_till_capacity(self.client, "key1", 7500, 1, "item_prefix")

        # Check info for scaled bloomfilter matches metrics data for bloomfilter
        new_info_obj = self.client.execute_command(f'BF.INFO key1')
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"),  new_info_obj[3], 1, 2, 7500, 21000)

        # Check bloomfilter size has increased
        assert new_info_obj[3] > info_obj[3]

        # Delete the scaled bloomfilter to check both filters are deleted and metrics stats are set accordingly
        self.client.execute_command('DEL key1')
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), 0, 0, 0, 0, 0)


    def test_copy_metrics(self):
        # Create a bloomfilter, add one item and copy it
        self.add_items_till_capacity(self.client, "originalKey", 1, 1, "item_prefix")
        assert(self.client.execute_command('COPY originalKey copiedkey') == 1)
    
        # Verify that the metrics were updated correctly after copying
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), DEFAULT_BLOOM_FILTER_SIZE * 2, 2, 2, 2, DEFAULT_BLOOM_FILTER_CAPACITY * 2)

        # Perform a FLUSHALL which should set all metrics data to 0
        self.client.execute_command('FLUSHALL')
        wait_for_equal(lambda: self.client.execute_command('DBSIZE'), 0)
        self.verify_bloom_metrics(self.client.execute_command("INFO bf"), 0, 0, 0, 0, 0)


    def test_save_and_restore_metrics(self):
        # Create default bloom filter and add one item
        self.add_items_till_capacity(self.client, "nonscaledfilter", 1, 1, "item_prefix")

        # Create scaled bloom filter and add 7500 items to trigger a scale out.
        self.client.execute_command('BF.RESERVE key1 0.001 7000')
        self.add_items_till_capacity(self.client, "key1", 7500, 1, "item_prefix")
        
        # Get info and metrics stats of bloomfilter before rdb load
        original_info_obj = self.client.execute_command('BF.INFO key1')

        self.client.execute_command('BGSAVE')
        self.server.wait_for_save_done()

        # Restart, and verify metrics are correct
        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)

        # Compare original and loaded scaled bloomfilter infos
        new_client = self.server.get_new_client()
        restored_info_obj = new_client.execute_command('BF.INFO key1')
        for i in range(1, len(original_info_obj), 2):
            assert original_info_obj[i] == restored_info_obj[i]
        self.verify_bloom_metrics(new_client.execute_command("INFO bf"), original_info_obj[3] + DEFAULT_BLOOM_FILTER_SIZE, 2, 3, 7501, 21000 + DEFAULT_BLOOM_FILTER_CAPACITY)

    def test_bf_load_rejection_metrics(self):
        def bf_filter(capacity=100, num_items=5, len_bytes=16):
            # bincode(BloomFilter { bitmap, num_items, capacity })
            bitmap = struct.pack('<BQI', 1, len_bytes, 3) + bytes(32) + bytes(len_bytes)
            return struct.pack('<Q', len(bitmap)) + bitmap + struct.pack('<qq', num_items, capacity)

        def bf_load_payload(filters=None, fp_rate=0.01, num_filters=None):
            # BLOOM_OBJECT_VERSION + bincode(expansion, fp_rate, tightening_ratio, is_seed_random, filters)
            filters = filters if filters is not None else [bf_filter()]
            num_filters = num_filters if num_filters is not None else len(filters)
            return b'\x01' + struct.pack('<Idd?Q', 2, fp_rate, 0.5, True, num_filters) + b''.join(filters)

        # A well-formed payload loads and updates the metrics.
        assert self.client.execute_command('BF.LOAD', 'valid', bf_load_payload()) == b'OK'
        self.client.execute_command('BF.EXISTS valid item')
        metrics = self.parse_valkey_info("bf")
        assert metrics['bf_bloom_num_objects'] == '1'
        assert metrics['bf_bloom_num_filters_across_objects'] == '1'

        # Rejected payloads must leave the metrics unchanged, whether they fail
        # validation or fail partway through deserializing the filters.
        invalid_payloads = [
            (bf_load_payload([bf_filter(len_bytes=0)]), "bloom object decoding failed"),
            (bf_load_payload([bf_filter(capacity=0, num_items=0)]), "bad capacity"),
            (bf_load_payload([bf_filter(capacity=10, num_items=11)]), "bloom object decoding failed"),
            (bf_load_payload(fp_rate=1.5), "(0 < error rate range < 1)"),
            (bf_load_payload([bf_filter(), bf_filter()[:20]]), "bloom object decoding failed"),
            (bf_load_payload([bf_filter()], num_filters=2), "bloom object decoding failed"),
        ]
        for payload, error in invalid_payloads:
            try:
                self.client.execute_command('BF.LOAD', 'invalid', payload)
                assert False, "Expect BF.LOAD to fail when invalid payload is provided"
            except ResponseError as e:
                assert str(e) == error
            assert self.client.execute_command('EXISTS invalid') == 0
            assert self.parse_valkey_info("bf") == metrics
