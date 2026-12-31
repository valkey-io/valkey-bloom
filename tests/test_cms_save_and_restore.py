#!/usr/bin/env python3

import os
from valkey import ResponseError
from valkey_bloom_test_case import ValkeyBloomTestCaseBase
from valkey_test_case import ValkeyServerHandle
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util.waiters import *

class TestCMSSaveRestore(ValkeyBloomTestCaseBase):

    # Save a CMS, increment an item, query it back and get DIGEST and INFO for the CMS.
    # Check the original with the one we read back with the new server reading the rdb
    def test_basic_save_and_restore(self):
        client = self.server.get_new_client()
        cms_init_result_1 = client.execute_command('CMS.INITBYDIM testSave 5 5')
        assert cms_init_result_1 == b'OK'
        cms_incrby_result_1 = client.execute_command('CMS.INCRBY testSave item 1')
        assert cms_incrby_result_1 == [1]
        cms_query_result_1 = client.execute_command('CMS.QUERY testSave item')
        assert cms_query_result_1 == [1]

        cms_info_result_1 = client.execute_command('CMS.INFO testSave')
        assert(len(cms_info_result_1)) != 0
        curr_item_count_1 = self.server.num_keys(client=client)
        
        # cmd debug digest
        server_digest = client.execute_command('DEBUG', 'DIGEST')
        assert server_digest != None or 0000000000000000000000000000000000000000
        object_digest = client.execute_command('DEBUG DIGEST-VALUE testSave')

        # save rdb, restart server
        client.execute_command('BGSAVE')
        self.server.wait_for_save_done()
        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)

        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.is_rdb_done_loading(), True)
        restored_server_digest = client.execute_command('DEBUG', 'DIGEST')
        restored_object_digest = client.execute_command('DEBUG DIGEST-VALUE testSave')
        assert restored_server_digest == server_digest
        assert restored_object_digest == object_digest
        self.server.verify_string_in_logfile("Loading RDB produced by Valkey")
        self.server.verify_string_in_logfile("Done loading RDB, keys loaded: 1, keys expired: 0")

        # verify restore results
        curr_item_count_2 = self.server.num_keys(client=client)
        assert curr_item_count_2 == curr_item_count_1
        cms_query_result_2 = client.execute_command('CMS.QUERY testSave item')
        assert cms_query_result_2 == [1]
        cms_info_result_2 = client.execute_command('CMS.INFO testSave')
        assert cms_info_result_2 == cms_info_result_1

    # Create many count in sketches and add to them an item.  
    # Restart redis.  Validate all keys are there.
    def test_basic_save_many(self):
        client = self.server.get_new_client()
        count = 500
        for i in range(0, count):
            name = str(i) + "key"
            cms_init_result_1 = client.execute_command('CMS.INITBYDIM ' + name + ' 5 5')
            assert cms_init_result_1 == b'OK'
            cms_incrby_result_1 = client.execute_command('CMS.INCRBY ' + name + ' item 1')
            assert cms_incrby_result_1 == [1]

        curr_item_count_1 = self.server.num_keys(client=client)
        assert curr_item_count_1 == count
        # save rdb, restart sever
        client.execute_command('BGSAVE')
        self.server.wait_for_save_done()

        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=True)
        assert self.server.is_alive()
        wait_for_equal(lambda: self.server.is_rdb_done_loading(), True)
        self.server.verify_string_in_logfile("Loading RDB produced by Valkey")
        self.server.verify_string_in_logfile("Done loading RDB, keys loaded: 500, keys expired: 0")

        # verify restore results
        curr_item_count_1 = self.server.num_keys(client=client)

        assert curr_item_count_1 == count

    def test_restore_failed_large_cms(self):
        # Same as bloom: a sketch above cms-memory-usage-limit (default 128MB) is not loaded from RDB,
        # and the server does not start.
        client = self.server.get_new_client()
        assert client.execute_command('CONFIG SET bf.cms-memory-usage-limit 209715200') == b'OK'
        assert client.execute_command('CMS.INITBYDIM testSave 3000000 6') == b'OK'
        assert client.execute_command('MEMORY USAGE testSave') > 128 * 1024 * 1024
        client.execute_command('BGSAVE')
        self.server.wait_for_save_done()
        self.server.restart(remove_rdb=False, remove_nodes_conf=False, connect_client=False)
        logfile = os.path.join(self.testdir, self.server.args["logfile"])
        self.wait_for_logfile(logfile, "Failed to restore cms object: Object larger than the allowed memory limit")
        self.wait_for_logfile(logfile, "Internal error in RDB")
        assert not self.server.is_alive()

    def test_rdb_restore_non_bloom_compatibility(self):
        # Create a rdb on bloom-module enabled server
        client = self.server.get_new_client()
        client.execute_command("CMS.INITBYDIM key 5 5")
        client.execute_command('CMS.INCRBY key val 1')
        client.execute_command("set string val")

        
        assert self.server.num_keys(client=client) == 2
        assert client.execute_command("del key") == 1
        assert self.server.num_keys(client=client) == 1
        assert client.get("string") == b"val"
        client.execute_command('BGSAVE')
        self.server.wait_for_save_done()
        rdb_file = self.server.args["dbfilename"]

        # Create a server without bloom-module
        new_server, new_client = self.create_server(testdir=self.testdir, server_path=self.server_path, args= {"dbfilename": rdb_file})
        assert new_server.is_alive()
        wait_for_equal(lambda: new_server.is_rdb_done_loading(), True)

        # Verification
        assert new_client.execute_command("info cms") == b''
        try:
            new_client.execute_command("CMS.INITBYDIM key 5 5")
            assert False
        except ResponseError as e:
            assert "unknown command" in str(e)

        assert self.server.num_keys(client=new_client) == 1
        assert new_client.get("string") == b"val"
