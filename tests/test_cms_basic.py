#!/usr/bin/env python3

import pytest
from valkey import ResponseError
from valkey_bloom_test_case import ValkeyBloomTestCaseBase
from valkeytestframework.conftest import resource_port_tracker

class TestCMSBasic(ValkeyBloomTestCaseBase):
    """
    Basic coverage for the ability to create count min sketch data structures, add, and query them.
    """

    def test_basic_dim(self):
        client = self.server.get_new_client()
        module_loaded = False
        module_list_data = client.execute_command('MODULE LIST')      
        for module in module_list_data:
            if (module[b'name'] == b'bf'):
                module_loaded = True
                break
        assert(module_loaded)
        # Validate that all the CMS.* commands are supported on the server.
        command_cmd_result = client.execute_command('COMMAND')
        cms_cmds = ["CMS.INITBYDIM", "CMS.INITBYPROB", "CMS.INCRBY", "CMS.QUERY", "CMS.INFO"]
        assert all(item in command_cmd_result for item in cms_cmds)
        #Create CMS by Dimensions, add item, estimate the item, increment, estimate
        assert client.execute_command('CMS.INITBYDIM sketch1 10 5') == b'OK'
        assert client.execute_command('CMS.QUERY sketch1 item1') == [0]
        assert client.execute_command('CMS.INCRBY sketch1 item1 1 item2 1') == [1, 1]

        #CMS guarantees that we have the frequency at LEAST the size of the increment for the item
        assert client.execute_command('CMS.QUERY sketch1 item1')[0] >= 1

        #Check Info piece setup
        assert client.execute_command('CMS.INFO sketch1') == [b'width', 10, b'depth', 5, b'count', 2]
        assert client.execute_command('CMS.INFO sketch1 WIDTH') == 10
        assert client.execute_command('CMS.INFO sketch1 DEPTH') == 5
        assert client.execute_command('CMS.INFO sketch1 COUNT') == 2

    def test_basic_prob(self):
        client = self.server.get_new_client()
        module_loaded = False
        module_list_data = client.execute_command('MODULE LIST')      
        for module in module_list_data:
            if (module[b'name'] == b'bf'):
                module_loaded = True
                break
        assert(module_loaded)
        # Validate that all the CMS.* commands are supported on the server.
        command_cmd_result = client.execute_command('COMMAND')
        cms_cmds = ["CMS.INITBYDIM", "CMS.INITBYPROB", "CMS.INCRBY", "CMS.QUERY", "CMS.INFO"]
        assert all(item in command_cmd_result for item in cms_cmds)
        #Create CMS by Dimensions, add item, estimate the item, increment, estimate
        assert client.execute_command('CMS.INITBYPROB sketch1 0.001 0.01') == b'OK'
        assert client.execute_command('CMS.QUERY sketch1 item1') == [0]
        assert client.execute_command('CMS.INCRBY sketch1 item1 1 item2 1') == [1, 1]

        #CMS guarantees that we have the frequency at LEAST the size of the increment for the item
        assert client.execute_command('CMS.QUERY sketch1 item1')[0] >= 1

        
    def test_merge(self):
        client = self.server.get_new_client()
        module_loaded = False
        module_list_data = client.execute_command('MODULE LIST')      
        for module in module_list_data:
            if (module[b'name'] == b'bf'):
                module_loaded = True
                break
        assert(module_loaded)
        #Create the destination and sketches to be merged into the destination key
        assert client.execute_command('CMS.INITBYDIM dest 10 5') == b'OK'
        assert client.execute_command('CMS.INITBYDIM s1 10 5') == b'OK'
        assert client.execute_command('CMS.INITBYDIM s2 10 5') == b'OK'
        assert client.execute_command('CMS.INCRBY s1 a 1 b 2') == [1, 2]
        assert client.execute_command('CMS.INCRBY s2 a 1 b 3') == [1, 3]
        assert client.execute_command('CMS.MERGE dest 2 s1 s2') == b'OK'
        assert client.execute_command('CMS.QUERY dest a') == [2]
        assert client.execute_command('CMS.QUERY dest b') == [5]

    def test_incrby_partial_failure(self):
        client = self.server.get_new_client()
        module_loaded = False
        module_list_data = client.execute_command('MODULE LIST')      
        for module in module_list_data:
            if (module[b'name'] == b'bf'):
                module_loaded = True
                break
        assert(module_loaded)
        assert client.execute_command('CMS.INITBYDIM s1 10 5') == b'OK'
        # "a" fills total_count to i64::MAX, so "b" overflows total_count and only its entry fails.
        incr_result = client.execute_command('CMS.INCRBY s1 a 9223372036854775807 b 2')
        assert incr_result[0] == 9223372036854775807
        assert isinstance(incr_result[1], ResponseError)
        assert str(incr_result[1]) == 'CMS: INCRBY overflow'
        # The failed item leaves total_count unchanged.
        assert client.execute_command('CMS.INFO s1 COUNT') == 9223372036854775807
        assert client.execute_command('CMS.QUERY s1 b') == [0]

        assert client.execute_command('CMS.INITBYDIM s2 10 5') == b'OK'
        # "a" fills count and total count above the i64::MAX and fails while "b" succeeds.
        incr_result2 = client.execute_command('CMS.INCRBY s2 a 9223372036854775808 b 2')
        assert isinstance(incr_result2[0], ResponseError)
        assert str(incr_result2[0]) == 'CMS: INCRBY overflow'
        assert incr_result2[1] == 2

        # The failed item leaves total_count unchanged.
        assert client.execute_command('CMS.INFO s2 COUNT') == 2
        assert client.execute_command('CMS.QUERY s2 a') == [0]

    def test_memory_usage(self):
        client = self.server.get_new_client()
        # MEMORY USAGE counts the 8-byte counter table, not only the key.
        for width, depth in ((10, 5), (2000, 5), (100000, 5)):
            key = f'm{width}'
            assert client.execute_command(f'CMS.INITBYDIM {key} {width} {depth}') == b'OK'
            usage = client.execute_command(f'MEMORY USAGE {key}')
            table = width * depth * 8
            assert table < usage < table + 512, (width, depth, usage)
        # The size does not change as items are added.
        before = client.execute_command('MEMORY USAGE m2000')
        client.execute_command('CMS.INCRBY m2000 a 1 b 2 c 3')
        assert client.execute_command('MEMORY USAGE m2000') == before

    def test_memory_limit(self):
        client = self.server.get_new_client()
        limit_err = 'operation exceeds cms object memory limit'
        assert client.execute_command('CONFIG GET bf.cms-memory-usage-limit') == [b'bf.cms-memory-usage-limit', b'134217728']
        # Default 128MB limit: ~144MB by dimension and ~1GB by probability are rejected and create no key.
        for cmd in ('CMS.INITBYDIM big 3000000 6', 'CMS.INITBYPROB big 0.0000001 0.01'):
            with pytest.raises(ResponseError) as e:
                client.execute_command(cmd)
            assert str(e.value) == limit_err, cmd
            assert client.execute_command('EXISTS big') == 0
        # Lowering the limit takes effect at once.
        assert client.execute_command('CONFIG SET bf.cms-memory-usage-limit 1000') == b'OK'
        assert client.execute_command('CMS.INITBYDIM small 10 5') == b'OK'
        with pytest.raises(ResponseError) as e:
            client.execute_command('CMS.INITBYDIM mid 100 5')
        assert str(e.value) == limit_err
        with pytest.raises(ResponseError) as e:
            client.execute_command('CMS.INITBYPROB mid 0.01 0.01')
        assert str(e.value) == limit_err
        assert client.execute_command('EXISTS mid') == 0
        # Existing sketches above the new limit keep working.
        assert client.execute_command('CMS.INCRBY small a 1') == [1]

    def test_copy(self):
        client = self.server.get_new_client()
        big = 1 << 40
        assert client.execute_command('CMS.INITBYDIM src 100 5') == b'OK'
        assert client.execute_command(f'CMS.INCRBY src a 1 b {big}') == [1, big]
        assert client.execute_command('COPY src dst') == 1
        assert client.execute_command('CMS.QUERY dst a b') == client.execute_command('CMS.QUERY src a b')
        assert client.execute_command('CMS.INFO dst') == client.execute_command('CMS.INFO src')
        assert client.execute_command('DEBUG DIGEST-VALUE dst') == client.execute_command('DEBUG DIGEST-VALUE src')
        assert client.execute_command('MEMORY USAGE dst') == client.execute_command('MEMORY USAGE src')
        # The copy is independent of the source, both ways.
        assert client.execute_command('CMS.INCRBY dst a 5') == [6]
        assert client.execute_command('CMS.QUERY src a') == [1]
        assert client.execute_command('CMS.INCRBY src b 1') == [big + 1]
        assert client.execute_command('CMS.QUERY dst b') == [big]
        # Deleting the source leaves the copy intact.
        assert client.execute_command('DEL src') == 1
        assert client.execute_command('CMS.QUERY dst a b') == [6, big]
        # COPY onto an existing key needs REPLACE.
        assert client.execute_command('CMS.INITBYDIM other 10 2') == b'OK'
        assert client.execute_command('COPY dst other') == 0
        assert client.execute_command('COPY dst other REPLACE') == 1
        assert client.execute_command('CMS.INFO other') == client.execute_command('CMS.INFO dst')

    def test_module_data_type(self):
        # Validate the name of the Module data type.
        client = self.server.get_new_client()
        assert client.execute_command('CMS.INITBYDIM sketch 5 3') == b'OK'
        type_result = client.execute_command('TYPE sketch')
        assert type_result == b"cntmnskch"
        # Validate the name of the Module data type.
        encoding_result = client.execute_command('OBJECT ENCODING sketch')
        assert encoding_result == b"raw"
        

    def test_cms_obj_access(self):
        client = self.server.get_new_client()
        # check count min sketch with basic valkey command
        # cmd touch
        assert client.execute_command('CMS.INITBYDIM sketch1 5 3') == b'OK'
        assert client.execute_command('CMS.INITBYDIM sketch2 10 4') == b'OK'
        
        assert client.execute_command('CMS.INCRBY sketch1 val1 1') == [1]
        assert client.execute_command('CMS.INCRBY sketch2 val2 2') == [2]
        
        assert client.execute_command('TOUCH sketch1 sketch2') == 2
        assert client.execute_command('TOUCH sketch3') == 0
        self.verify_server_key_count(client, 2)
        assert client.execute_command('DBSIZE') == 2
        random_key = client.execute_command('RANDOMKEY')
        assert random_key == b"sketch1" or random_key == b"sketch2"

    def test_cms_dump_and_restore(self):
        """
        This is a test that validates the cms data has the same debug digest value before and after using the restore command
        """     
        client = self.server.get_new_client()
        client.execute_command('CMS.INITBYDIM original 10 5')
        client.execute_command('CMS.INCRBY original a 1 b 2')
        dump = client.execute_command('DUMP original')
        dump_digest = client.execute_command('DEBUG DIGEST-VALUE original')
        client.execute_command('RESTORE', 'copy', 0, dump)
        restore_digest = client.execute_command('DEBUG DIGEST-VALUE copy')
        assert restore_digest == dump_digest
        # Validate that invalid dump data is rejected safely.
        invalid_dump = b"\a\x81nZ(\x99\xf9m\xac\x01\x99\x01\x02\x02\x04{\x10\xaeG\xe1z\x85?\x04\x00\x00\x00\x00\x00\x00\xe0?\x02\x01\x02@d\x02\x01\x05\xc3@V@\xa5\x02\x01x\x00\x80\x00\x00\a \x06\x1f\xf8\x99\xd8\x99\ty>#;\x02\x1a\x7f^\x01\xe0Dc\xf6\x8b\x00P\x1d\x90\xbd>\x8e\x8as\x8b\x06\xde\xc5 \"\xe0\x02\x00\x00\x80\xe0\x02\x0c\xe0\a\x00\x00\x10\xe0\a\x10\xe0\x06,\x01@\x01\xe0\a \xe0\x01\x00\x00 @\n\x00\x04@\x04\x80\x00\x01\x00\x00\x00\x0b\x00\x7fUk\xd3\x95\xb07\x14"
        try:
            client.execute_command('RESTORE', 'invalid_restore', 0, invalid_dump)
            assert False, "Expect RESTORE cmd to fail when invalid dump data is provided"
        except Exception as e:
            assert str(e) == "Bad data format"
        assert client.execute_command('EXISTS invalid_restore') == 0

