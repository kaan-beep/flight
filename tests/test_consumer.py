"""Unit tests for consumer.broadcast, using fake WebSocket clients."""

import asyncio
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from websockets.exceptions import ConnectionClosed  # noqa: E402

import consumer  # noqa: E402


class FakeClient:
    def __init__(self, closed=False):
        self.closed = closed
        self.messages = []

    async def send(self, payload):
        if self.closed:
            raise ConnectionClosed(None, None)
        self.messages.append(payload)


FLIGHT = {"icao24": "4bb1c2", "callsign": "THY4KN", "latitude": 41.26, "longitude": 28.81}


def run(coro):
    return asyncio.run(coro)


def setup_function():
    consumer.connected_clients.clear()


def test_broadcast_with_no_clients_sends_nothing():
    assert run(consumer.broadcast(FLIGHT)) == 0


def test_broadcast_sends_json_to_every_client():
    clients = [FakeClient(), FakeClient()]
    consumer.connected_clients.update(clients)

    assert run(consumer.broadcast(FLIGHT)) == 2
    for client in clients:
        assert [json.loads(m) for m in client.messages] == [FLIGHT]


def test_broadcast_removes_closed_clients():
    alive, dead = FakeClient(), FakeClient(closed=True)
    consumer.connected_clients.update([alive, dead])

    assert run(consumer.broadcast(FLIGHT)) == 1
    assert consumer.connected_clients == {alive}
