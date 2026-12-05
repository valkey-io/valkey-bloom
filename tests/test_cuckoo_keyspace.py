import pytest
from cuckoo_test_utils import (
    CuckooTestCase,
    cuckoo_write_scenarios,
    read_cuckoo_events,
    rewrite_cuckoo_aof,
    run_cuckoo_command,
    subscribe_cuckoo_events,
)


class TestCuckooKeyspace(CuckooTestCase):

    def snapshot(self, client):
        client.execute_command('CF.RESERVE', 'source', 64)
        client.execute_command('CF.ADD', 'source', 'item')
        return rewrite_cuckoo_aof(client, self.server)[b'source']

    @pytest.mark.parametrize('flags', ['Eg', 'Kg'])
    def test_write_commands_publish_ordered_events(self, flags):
        """Every write path publishes its exact event sequence in the generic class."""
        client = self.server.get_new_client()
        snapshot = self.snapshot(client)
        with subscribe_cuckoo_events(client, flags) as pubsub:
            for args, reply, expected in cuckoo_write_scenarios(snapshot):
                run_cuckoo_command(client, args, reply)
                assert read_cuckoo_events(pubsub) == expected, args

    def test_events_require_generic_class(self):
        """With every class but 'g' enabled, including module events ('d'), none are published."""
        client = self.server.get_new_client()
        snapshot = self.snapshot(client)
        # 'A' without 'g'.
        client.config_set('notify-keyspace-events', 'KE$lshzxetd')
        with client.pubsub() as pubsub:
            pubsub.psubscribe('__key*__:*')
            assert pubsub.get_message(timeout=5)['type'] == 'psubscribe'
            for args, reply, _ in cuckoo_write_scenarios(snapshot):
                run_cuckoo_command(client, args, reply)
            assert read_cuckoo_events(pubsub) == []

    def test_read_commands_publish_no_events(self):
        client = self.server.get_new_client()
        client.execute_command('CF.ADD', 'read', 'item')
        with subscribe_cuckoo_events(client, 'Eg') as pubsub:
            client.execute_command('CF.EXISTS', 'read', 'item')
            client.execute_command('CF.MEXISTS', 'read', 'item', 'other')
            client.execute_command('CF.COUNT', 'read', 'item')
            client.execute_command('CF.INFO', 'read')
            client.execute_command('CF.INFO', 'read', 'Size')
            assert read_cuckoo_events(pubsub) == []
