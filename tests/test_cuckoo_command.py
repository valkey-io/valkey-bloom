import re

import pytest
from valkey import ResponseError
from cuckoo_test_utils import CuckooTestCase

INFO_FIELDS = [b'Size', b'Number of buckets', b'Number of items inserted',
               b'Number of items deleted', b'Number of filters', b'Bucket size',
               b'Max iterations', b'Expansion rate']


def cf_info(client, key):
    reply = client.execute_command('CF.INFO', key)
    assert reply[::2] == INFO_FIELDS
    return dict(zip(reply[::2], reply[1::2]))


def config_int(client, name):
    return int(client.config_get(name)[name])


def bucket_count(capacity, bucket_size):
    # Buckets needed for the capacity, rounded up to a power of two.
    return 1 << (-(-capacity // bucket_size) - 1).bit_length()


class TestCuckooCommand(CuckooTestCase):

    def test_cf_add_command(self):
        """Test CF.ADD command"""
        client = self.server.get_new_client()

        # Test basic add
        assert client.execute_command('CF.ADD myfilter item1') == 1
        assert client.execute_command('CF.EXISTS myfilter item1') == 1

        # Add duplicate (cuckoo filters can handle duplicates)
        result = client.execute_command('CF.ADD myfilter item1')
        assert result == 1

        # Wrong number of arguments
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.ADD' command$"):
            client.execute_command('CF.ADD')
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.ADD' command$"):
            client.execute_command('CF.ADD myfilter')

    def test_cf_addnx_command(self):
        """Test CF.ADDNX command"""
        client = self.server.get_new_client()

        # Add new item
        assert client.execute_command('CF.ADDNX myfilter item1') == 1
        # Try adding existing item
        assert client.execute_command('CF.ADDNX myfilter item1') == 0

        # Wrong number of arguments
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.ADDNX' command$"):
            client.execute_command('CF.ADDNX')
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.ADDNX' command$"):
            client.execute_command('CF.ADDNX myfilter')

    def test_cf_del_command(self):
        """Test CF.DEL command - unique to cuckoo filters!"""
        client = self.server.get_new_client()

        # Add and delete
        assert client.execute_command('CF.ADD myfilter item1') == 1
        assert client.execute_command('CF.DEL myfilter item1') == 1
        assert client.execute_command('CF.EXISTS myfilter item1') == 0

        # Delete non-existent item
        assert client.execute_command('CF.DEL myfilter item2') == 0

        # Delete from non-existent filter
        with pytest.raises(ResponseError, match='^not found$'):
            client.execute_command('CF.DEL nonexistent item1')

        # Wrong number of arguments
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.DEL' command$"):
            client.execute_command('CF.DEL')
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.DEL' command$"):
            client.execute_command('CF.DEL myfilter')

    def test_cf_count_command(self):
        """Test CF.COUNT command - unique to cuckoo filters!"""
        client = self.server.get_new_client()

        # A missing key counts as 0 and is not created.
        assert client.execute_command('CF.COUNT nonexistent item1') == 0
        assert not client.exists('nonexistent')

        # One add stores exactly one fingerprint.
        assert client.execute_command('CF.ADD myfilter item1') == 1
        count = client.execute_command('CF.COUNT myfilter item1')
        assert count == 1

        # Count non-existent item in existing filter
        count = client.execute_command('CF.COUNT myfilter item2')
        assert count == 0

        # Wrong number of arguments
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.COUNT' command$"):
            client.execute_command('CF.COUNT')
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.COUNT' command$"):
            client.execute_command('CF.COUNT myfilter')

    def test_cf_exists_command(self):
        """Test CF.EXISTS command"""
        client = self.server.get_new_client()

        # Check non-existent item
        result = client.execute_command('CF.EXISTS myfilter item1')
        assert result == 0

        # Add and check
        assert client.execute_command('CF.ADD myfilter item1') == 1
        assert client.execute_command('CF.EXISTS myfilter item1') == 1

        # Wrong number of arguments
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.EXISTS' command$"):
            client.execute_command('CF.EXISTS')
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.EXISTS' command$"):
            client.execute_command('CF.EXISTS myfilter')

    def test_cf_mexists_command(self):
        """Test CF.MEXISTS command"""
        client = self.server.get_new_client()

        # Add some items
        assert client.execute_command('CF.ADD myfilter item1') == 1
        assert client.execute_command('CF.ADD myfilter item3') == 1

        # Check multiple items
        result = client.execute_command('CF.MEXISTS myfilter item1 item2 item3 item4')
        assert len(result) == 4
        assert result[0] == 1  # item1 exists
        assert result[1] == 0  # item2 doesn't exist
        assert result[2] == 1  # item3 exists
        assert result[3] == 0  # item4 doesn't exist

        # Wrong number of arguments
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.MEXISTS' command$"):
            client.execute_command('CF.MEXISTS')
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.MEXISTS' command$"):
            client.execute_command('CF.MEXISTS myfilter')

    def test_cf_reserve_command(self):
        """Test CF.RESERVE command"""
        client = self.server.get_new_client()

        # Basic reserve
        assert client.execute_command('CF.RESERVE myfilter 1000') == b'OK'

        # Try to reserve existing key
        before = client.dump('myfilter')
        with pytest.raises(ResponseError, match='^item exists$'):
            client.execute_command('CF.RESERVE myfilter 1000')
        assert client.dump('myfilter') == before

        # Reserve with options
        assert client.execute_command('CF.RESERVE myfilter2 500 BUCKETSIZE 2 MAXITERATIONS 100 EXPANSION 2') == b'OK'
        info = cf_info(client, 'myfilter2')
        assert info[b'Number of buckets'] == bucket_count(500, 2) == 256
        assert info[b'Bucket size'] == 2
        assert info[b'Max iterations'] == 100
        assert info[b'Expansion rate'] == 2
        assert info[b'Number of filters'] == 1

        # Invalid capacity
        with pytest.raises(ResponseError, match='^capacity must be larger than 0$'):
            client.execute_command('CF.RESERVE badfilter 0')

        with pytest.raises(ResponseError, match='^capacity must be between min and max$'):
            client.execute_command('CF.RESERVE badfilter -1')
        assert not client.exists('badfilter')

        # Wrong number of arguments
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.RESERVE' command$"):
            client.execute_command('CF.RESERVE')
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.RESERVE' command$"):
            client.execute_command('CF.RESERVE myfilter')

    def test_cf_insert_command(self):
        """Test CF.INSERT command"""
        client = self.server.get_new_client()

        # Insert with auto-create
        result = client.execute_command('CF.INSERT myfilter ITEMS item1 item2 item3')
        assert len(result) == 3
        assert result == [1, 1, 1]

        # Insert with NOCREATE on non-existent filter
        with pytest.raises(ResponseError, match='^not found$'):
            client.execute_command('CF.INSERT newfilter NOCREATE ITEMS item1')
        assert not client.exists('newfilter')

        # Insert with NOCREATE on existing filter
        result = client.execute_command('CF.INSERT myfilter NOCREATE ITEMS item4 item5')
        assert result == [1, 1]
        assert cf_info(client, 'myfilter')[b'Number of items inserted'] == 5

        # Insert with custom capacity
        result = client.execute_command('CF.INSERT myfilter2 CAPACITY 500 ITEMS item1')
        assert result == [1]
        bucket_size = config_int(client, 'bf.cuckoo-bucket-size')
        assert cf_info(client, 'myfilter2')[b'Number of buckets'] == bucket_count(500, bucket_size)
        # Guard against the default capacity producing the same bucket count.
        assert bucket_count(500, bucket_size) != bucket_count(
            config_int(client, 'bf.cuckoo-capacity'), bucket_size)

        # Wrong format (no ITEMS keyword)
        with pytest.raises(ResponseError, match='^unknown option or missing ITEMS keyword$'):
            client.execute_command('CF.INSERT myfilter3 item1 item2')
        assert not client.exists('myfilter3')

    def test_cf_insertnx_command(self):
        """Test CF.INSERTNX command"""
        client = self.server.get_new_client()

        # Insert new items
        result = client.execute_command('CF.INSERTNX myfilter ITEMS item1 item2 item3')
        assert len(result) == 3
        assert all(x == 1 for x in result)

        # Insert mix of existing and new items
        result = client.execute_command('CF.INSERTNX myfilter ITEMS item1 item4')
        assert len(result) == 2
        assert result[0] == 0  # item1 exists
        assert result[1] == 1  # item4 is new

    def test_cf_info_command(self):
        """Test CF.INFO command"""
        client = self.server.get_new_client()

        # Info on non-existent filter
        with pytest.raises(ResponseError, match='^not found$'):
            client.execute_command('CF.INFO nonexistent')

        # Create filter and get info: every field, in order, with the reserved values.
        assert client.execute_command('CF.RESERVE myfilter 1000') == b'OK'
        bucket_size = config_int(client, 'bf.cuckoo-bucket-size')
        buckets = bucket_count(1000, bucket_size)
        info = cf_info(client, 'myfilter')
        assert info == {
            b'Size': info[b'Size'],
            b'Number of buckets': buckets,
            b'Number of items inserted': 0,
            b'Number of items deleted': 0,
            b'Number of filters': 1,
            b'Bucket size': bucket_size,
            b'Max iterations': config_int(client, 'bf.cuckoo-max-kicks'),
            b'Expansion rate': config_int(client, 'bf.cuckoo-expansion'),
        }
        # Size covers one fingerprint byte per slot plus fixed overhead.
        assert buckets * bucket_size < info[b'Size'] <= client.memory_usage('myfilter')

        # Add some items
        assert client.execute_command('CF.ADD myfilter item1') == 1
        assert client.execute_command('CF.ADD myfilter item2') == 1
        assert client.execute_command('CF.DEL myfilter item1') == 1

        after = cf_info(client, 'myfilter')
        assert after[b'Number of items inserted'] == 1
        assert after[b'Number of items deleted'] == 1
        # Adds into reserved slots and deletes allocate nothing.
        assert after[b'Size'] == info[b'Size']
        for field in INFO_FIELDS:
            # The single-field form matches the full reply, case-insensitively.
            assert client.execute_command('CF.INFO', 'myfilter', field.upper()) == after[field]
        with pytest.raises(ResponseError, match='^unknown option$'):
            client.execute_command('CF.INFO', 'myfilter', 'unknown-field')

        # Wrong number of arguments
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.INFO' command$"):
            client.execute_command('CF.INFO')

    def test_cf_load_command(self):
        """Test CF.LOAD command (used for AOF rewrite and persistence)"""
        client = self.server.get_new_client()

        # CF.LOAD requires serialized data from AOF rewrite; basic arity check
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.LOAD' command$"):
            client.execute_command('CF.LOAD')
        with pytest.raises(ResponseError, match=r"^wrong number of arguments for 'CF\.LOAD' command$"):
            client.execute_command('CF.LOAD key data extra')

    def test_argument_validation(self):
        """Test that commands properly validate arguments"""
        client = self.server.get_new_client()

        # Test invalid bucket size
        with pytest.raises(ResponseError, match='^bucket size must be between min and max$'):
            client.execute_command('CF.RESERVE badfilter 1000 BUCKETSIZE 0')

        with pytest.raises(ResponseError, match='^bucket size must be between min and max$'):
            client.execute_command('CF.RESERVE badfilter 1000 BUCKETSIZE 256')

        # Test invalid max iterations
        with pytest.raises(ResponseError, match='^max kicks must be between min and max$'):
            client.execute_command('CF.RESERVE badfilter 1000 MAXITERATIONS 0')

        # Test unknown option
        with pytest.raises(ResponseError, match='^unknown option$'):
            client.execute_command('CF.RESERVE badfilter 1000 UNKNOWN_OPTION 123')
        assert not client.exists('badfilter')

    def test_error_messages(self):
        """Test that error messages are clear and helpful"""
        client = self.server.get_new_client()

        # Non-existent filter operations
        with pytest.raises(ResponseError, match='^not found$'):
            client.execute_command('CF.DEL nonexistent item1')

        # Key already exists
        assert client.execute_command('CF.RESERVE myfilter 1000') == b'OK'
        with pytest.raises(ResponseError, match='^item exists$'):
            client.execute_command('CF.RESERVE myfilter 1000')

        # Filter full error (non-scaling): one bucket of one slot holds one fingerprint.
        assert client.execute_command('CF.RESERVE full 1 BUCKETSIZE 1 EXPANSION 0') == b'OK'
        assert client.execute_command('CF.ADD full item1') == 1
        with pytest.raises(ResponseError, match='^non scaling cuckoo filter is full$'):
            client.execute_command('CF.ADD full item2')
        assert cf_info(client, 'full')[b'Number of items inserted'] == 1

        # Memory limit error: the starting filter alone exceeds the per-object limit.
        client.execute_command('CONFIG SET bf.cuckoo-memory-usage-limit 500')
        with pytest.raises(ResponseError, match='^operation exceeds cuckoo object memory limit$'):
            client.execute_command('CF.RESERVE bigfilter 10000')
        assert not client.exists('bigfilter')

    def test_info_bucket_count_matches_allocated_buckets(self):
        client = self.server.get_new_client()
        client.execute_command('CF.RESERVE', 'buckets', 1000, 'BUCKETSIZE', 4)
        info = client.execute_command('CF.INFO', 'buckets')
        fields = dict(zip(info[::2], info[1::2]))
        assert fields[b'Number of buckets'] == 256
        assert client.execute_command('CF.INFO', 'buckets', 'NUMBER OF BUCKETS') == fields[b'Number of buckets']

    def test_command_metadata_matches_json_and_key_positions(self):
        import json
        from pathlib import Path

        client = self.server.get_new_client()
        paths = sorted((Path(__file__).resolve().parents[1] / 'src' / 'commands').glob('cf.*.json'))
        assert len(paths) == 11
        for path in paths:
            command, spec = next(iter(json.loads(path.read_text()).items()))
            info = client.execute_command('COMMAND', 'INFO', command)[command]
            assert info['arity'] == spec['arity'], command
            assert set(info['flags']) - {'module'} == set(spec['command_flags']), command
            assert (info['first_key_pos'], info['last_key_pos'], info['step_count']) == (1, 1, 1)
            for category in spec['acl_categories']:
                names = client.execute_command('ACL', 'CAT', category.lower())
                assert command.lower().encode() in [name.lower() for name in names]
            # Exercise server-side arity rejection before any handler can mutate a key.
            with pytest.raises(ResponseError, match=rf"^wrong number of arguments for '{re.escape(command)}' command$"):
                client.execute_command(command, *(['key'] * (abs(spec['arity']) - 2)))
        assert client.dbsize() == 0

    def test_shared_validation_preserves_messages_for_existing_keys(self):
        client = self.server.get_new_client()
        client.execute_command('CF.RESERVE', 'existing', 64)
        client.set('wrongtype', 'value')
        before = client.dump('existing')
        cases = [
            ('CAPACITY', 0, 'capacity must be larger than 0'),
            ('CAPACITY', -1, 'capacity must be between min and max'),
            ('CAPACITY', 2**32 + 1, 'capacity must be between min and max'),
            ('BUCKETSIZE', -1, 'bucket size must be between min and max'),
            ('BUCKETSIZE', 0, 'bucket size must be between min and max'),
            ('BUCKETSIZE', 256, 'bucket size must be between min and max'),
            ('BUCKETSIZE', 2**32 + 1, 'bucket size must be between min and max'),
            ('MAXITERATIONS', -1, 'max kicks must be between min and max'),
            ('MAXITERATIONS', 0, 'max kicks must be between min and max'),
            ('MAXITERATIONS', 65536, 'max kicks must be between min and max'),
            ('MAXITERATIONS', 2**32 + 1, 'max kicks must be between min and max'),
        ]
        for key in ['absent', 'existing', 'wrongtype']:
            for option, value, message in cases:
                commands = [
                    ('CF.INSERT', key, option, value, 'ITEMS', 'item'),
                    ('CF.INSERTNX', key, option, value, 'ITEMS', 'item'),
                    ('CF.RESERVE', key, value) if option == 'CAPACITY'
                    else ('CF.RESERVE', key, 64, option, value),
                ]
                for command in commands:
                    with pytest.raises(ResponseError) as error:
                        client.execute_command(*command)
                    assert str(error.value) == message, command
        assert not client.exists('absent')
        assert client.dump('existing') == before
        assert client.get('wrongtype') == b'value'
        assert client.execute_command('CF.RESERVE', 'boundaries', 1, 'BUCKETSIZE', 255,
                                      'MAXITERATIONS', 65535) == b'OK'

    def test_option_errors_precede_key_checks_like_bloom(self):
        # Options are validated before the key is opened, as in BF.RESERVE and
        # BF.INSERT: an invalid option wins over "item exists" and WRONGTYPE.
        client = self.server.get_new_client()
        client.execute_command('CF.RESERVE', 'existing', 64)
        client.execute_command('BF.RESERVE', 'bloom', 0.01, 100)
        client.set('wrongtype', 'value')
        before = client.dump('existing')
        for key in ['existing', 'wrongtype']:
            cases = [
                (('CF.RESERVE', key, 0), r'^capacity must be larger than 0$'),
                (('CF.RESERVE', key, 64, 'MAXITERATIONS', 0),
                 r'^max kicks must be between min and max$'),
                (('CF.RESERVE', key, 64, 'EXPANSION', -1), r'^bad expansion$'),
                (('CF.RESERVE', key, 64, 'EXPANSION', 32769), r'^bad expansion$'),
                (('CF.RESERVE', key, 64, 'UNKNOWN', 1), r'^unknown option$'),
                (('CF.INSERT', key, 'CAPACITY', 0, 'ITEMS', 'a'),
                 r'^capacity must be larger than 0$'),
                (('CF.INSERTNX', key, 'MAXITERATIONS', 0, 'ITEMS', 'a'),
                 r'^max kicks must be between min and max$'),
                (('CF.INSERT', key, 'UNKNOWN', 'ITEMS', 'a'),
                 r'^unknown option or missing ITEMS keyword$'),
            ]
            for command, message in cases:
                with pytest.raises(ResponseError, match=message):
                    client.execute_command(*command)
        # Bloom reference behaviour for the same situations.
        for key in ['bloom', 'wrongtype']:
            with pytest.raises(ResponseError, match=r'^bad expansion$'):
                client.execute_command('BF.RESERVE', key, 0.01, 100, 'EXPANSION', 0)
            with pytest.raises(ResponseError, match=r'^\(capacity should be larger than 0\)$'):
                client.execute_command('BF.INSERT', key, 'CAPACITY', 0, 'ITEMS', 'a')
        # With valid options the key checks apply.
        with pytest.raises(ResponseError, match=r'^item exists$'):
            client.execute_command('CF.RESERVE', 'existing', 64, 'MAXITERATIONS', 10)
        for command in [('CF.RESERVE', 'wrongtype', 64, 'BUCKETSIZE', 4),
                        ('CF.INSERT', 'wrongtype', 'CAPACITY', 10, 'ITEMS', 'a'),
                        ('CF.INSERTNX', 'wrongtype', 'ITEMS', 'a')]:
            with pytest.raises(ResponseError, match=r'^WRONGTYPE Operation against a key holding the wrong kind of value$'):
                client.execute_command(*command)
        assert client.dump('existing') == before
        assert client.get('wrongtype') == b'value'

    def test_repeated_options_use_last_value_like_bloom(self):
        # A repeated option is not an error; the last value is used, as in BF.INSERT.
        client = self.server.get_new_client()
        client.execute_command('CF.RESERVE', 'reference', 1000, 'BUCKETSIZE', 4)
        reference_buckets = client.execute_command('CF.INFO', 'reference', 'Number of buckets')

        assert client.execute_command(
            'CF.RESERVE', 'reserved', 1000,
            'BUCKETSIZE', 2, 'BUCKETSIZE', 4,
            'MAXITERATIONS', 5, 'MAXITERATIONS', 7,
            'EXPANSION', 2, 'EXPANSION', 4) == b'OK'
        assert client.execute_command('CF.INFO', 'reserved', 'Bucket size') == 4
        assert client.execute_command('CF.INFO', 'reserved', 'Max iterations') == 7
        assert client.execute_command('CF.INFO', 'reserved', 'Expansion rate') == 4
        assert client.execute_command('CF.INFO', 'reserved', 'Number of buckets') == reference_buckets

        for command in ['CF.INSERT', 'CF.INSERTNX']:
            key = command.lower()
            assert client.execute_command(
                command, key,
                'CAPACITY', 10, 'CAPACITY', 1000,
                'BUCKETSIZE', 2, 'BUCKETSIZE', 4,
                'MAXITERATIONS', 5, 'MAXITERATIONS', 7,
                'ITEMS', 'a') == [1]
            assert client.execute_command('CF.INFO', key, 'Bucket size') == 4
            assert client.execute_command('CF.INFO', key, 'Max iterations') == 7
            assert client.execute_command('CF.INFO', key, 'Number of buckets') == reference_buckets

        # Bloom reference: BF.INSERT keeps the last CAPACITY.
        assert client.execute_command('BF.INSERT', 'bloom', 'CAPACITY', 10, 'CAPACITY', 20,
                                      'ITEMS', 'a') == [1]
        assert client.execute_command('BF.INFO', 'bloom', 'CAPACITY') == 20

    def test_repeated_options_validate_every_value(self):
        # Every occurrence is validated, so a later valid value does not hide an
        # earlier invalid one, matching BF.INSERT.
        client = self.server.get_new_client()
        cases = [
            (('CF.RESERVE', 'k', 64, 'MAXITERATIONS', 0, 'MAXITERATIONS', 5),
             r'^max kicks must be between min and max$'),
            (('CF.RESERVE', 'k', 64, 'EXPANSION', -1, 'EXPANSION', 2), r'^bad expansion$'),
            (('CF.INSERT', 'k', 'CAPACITY', 0, 'CAPACITY', 10, 'ITEMS', 'a'),
             r'^capacity must be larger than 0$'),
            (('CF.INSERTNX', 'k', 'MAXITERATIONS', 0, 'MAXITERATIONS', 5, 'ITEMS', 'a'),
             r'^max kicks must be between min and max$'),
            (('BF.INSERT', 'k', 'CAPACITY', 0, 'CAPACITY', 10, 'ITEMS', 'a'),
             r'^\(capacity should be larger than 0\)$'),
        ]
        for command, message in cases:
            with pytest.raises(ResponseError, match=message):
                client.execute_command(*command)
        assert client.dbsize() == 0
