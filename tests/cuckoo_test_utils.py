"""Shared Cuckoo test helpers: AOF CF.LOAD snapshots and keyspace events."""

from pathlib import Path

import pytest
from valkey import ResponseError
from valkey_bloom_test_case import ValkeyBloomTestCaseBase

from valkeytestframework.util.waiters import wait_for_equal


class CuckooTestCase(ValkeyBloomTestCaseBase):
    @pytest.fixture(autouse=True)
    def use_random_seed_fixture(self):
        # Cuckoo has a fixed RNG seed; Bloom's seed setting is irrelevant here.
        self.use_random_seed = 'no'


def rewrite_cuckoo_aof(client, server):
    client.config_set('aof-use-rdb-preamble', 'no')
    client.config_set('appendonly', 'yes')
    wait_for_equal(lambda: client.info('persistence')['aof_rewrite_in_progress'], 0)
    client.execute_command('BGREWRITEAOF')
    wait_for_equal(lambda: client.info('persistence')['aof_rewrite_in_progress'], 0)
    assert client.info('persistence')['aof_last_bgrewrite_status'] == 'ok'

    directory = Path(server.cwd) / server.args['appenddirname']
    manifests = list(directory.glob('*.manifest'))
    assert len(manifests) == 1
    base_files = [line.split()[1] for line in manifests[0].read_text().splitlines()
                  if line.endswith('type b')]
    assert len(base_files) == 1
    snapshots = {}
    with (directory / base_files[0]).open('rb') as aof:
        while header := aof.readline():
            assert header.startswith(b'*'), header
            args = []
            for _ in range(int(header[1:])):
                length = aof.readline()
                assert length.startswith(b'$'), length
                args.append(aof.read(int(length[1:])))
                assert aof.read(2) == b'\r\n'
            if args[0].upper() == b'CF.LOAD':
                assert len(args) == 3
                assert args[1] not in snapshots, f'Duplicate CF.LOAD for {args[1]!r}'
                snapshots[args[1]] = args[2]
    assert snapshots, 'Rewritten AOF contains no CF.LOAD commands'
    return snapshots


# notify-keyspace-events flags -> the pattern that receives Cuckoo events.
# Cuckoo, like Bloom, publishes in the generic class ('g').
CUCKOO_EVENT_PATTERNS = {
    'Eg': '__keyevent@0__:cuckoo.*',
    'Kg': '__keyspace@0__:*',
}
EVENTS_FENCE = b'cuckoo-events-fence'


def subscribe_cuckoo_events(client, flags):
    client.config_set('notify-keyspace-events', flags)
    pubsub = client.pubsub()
    pubsub.psubscribe(CUCKOO_EVENT_PATTERNS[flags])
    assert pubsub.get_message(timeout=5)['type'] == 'psubscribe'
    return pubsub


def read_cuckoo_events(pubsub):
    """Return the (event, key) pairs published so far, in order.

    The server sends the PONG after every notification of the commands that
    completed before the PING, so no sleep is needed.
    """
    pubsub.ping(EVENTS_FENCE)
    events = []
    while True:
        message = pubsub.get_message(timeout=5)
        assert message is not None, 'No PONG for the events fence'
        if message['type'] == 'pong':
            assert message['data'] == EVENTS_FENCE
            return events
        assert message['type'] == 'pmessage', message
        prefix, _, suffix = message['channel'].partition(b':')
        if prefix.startswith(b'__keyevent'):
            events.append((suffix, message['data']))
        else:
            events.append((message['data'], suffix))


def cuckoo_write_scenarios(snapshot):
    """Write commands, their replies and the ordered events each publishes.

    Implicit creation publishes cuckoo.reserve before the insertion event,
    because the primary replicates it as CF.RESERVE followed by the insertion.
    """
    reserve, add, insert, delete, load = (
        b'cuckoo.' + name for name in (b'reserve', b'add', b'insert', b'del', b'load'))
    return [
        (('CF.ADD', 'add', 'x'), 1, [(reserve, b'add'), (add, b'add')]),
        (('CF.ADD', 'add', 'x'), 1, [(add, b'add')]),
        (('CF.ADDNX', 'addnx', 'x'), 1, [(reserve, b'addnx'), (add, b'addnx')]),
        (('CF.ADDNX', 'addnx', 'x'), 0, []),
        (('CF.INSERT', 'insert', 'ITEMS', 'a', 'b'), [1, 1],
         [(reserve, b'insert'), (insert, b'insert')]),
        (('CF.INSERT', 'insert', 'NOCREATE', 'ITEMS', 'c'), [1], [(insert, b'insert')]),
        (('CF.INSERT', 'missing', 'NOCREATE', 'ITEMS', 'c'), ResponseError, []),
        (('CF.INSERTNX', 'insertnx', 'ITEMS', 'a', 'a'), [1, 0],
         [(reserve, b'insertnx'), (insert, b'insertnx')]),
        (('CF.INSERTNX', 'insertnx', 'ITEMS', 'a'), [0], []),
        (('CF.RESERVE', 'reserve', 64), b'OK', [(reserve, b'reserve')]),
        (('CF.RESERVE', 'reserve', 64), ResponseError, []),
        (('CF.DEL', 'reserve', 'x'), 0, []),
        (('CF.DEL', 'add', 'x'), 1, [(delete, b'add')]),
        (('CF.LOAD', 'load', snapshot), b'OK', [(load, b'load')]),
        (('CF.LOAD', 'load', snapshot), ResponseError, []),
    ]


def run_cuckoo_command(client, args, expected_reply):
    if expected_reply is ResponseError:
        with pytest.raises(ResponseError):
            client.execute_command(*args)
    else:
        assert client.execute_command(*args) == expected_reply
