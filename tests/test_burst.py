"""Проверки измерителя без обращения к сети и к данным стенда."""
from collections import Counter
from contextlib import ExitStack
import socket

from scripts.burst import measure, REQUEST, summarize


OK = (b"HTTP/1.1 200 OK\r\nX-Node-ID: api3\r\nX-Cache: HIT\r\n"
      b'Content-Length: 19\r\n\r\n{"product_id":"p1"}')
EXPECTED = {"product_id": "p1"}


def test_burst_reads_during_dispatch():
    # Смоделируем ответ, готовый к чтению сразу при отправке запроса.
    with ExitStack() as stack:
        clients, servers = [], []
        for _ in range(5):
            client, server = socket.socketpair()
            clients.append(stack.enter_context(client))
            servers.append(stack.enter_context(server))
            client.setblocking(False)
            server.sendall(OK)
            server.shutdown(socket.SHUT_WR)
        row = measure(clients, EXPECTED, Counter())
        assert row["sent"] == row["responses"] == row["success"] == 5
        assert row["max_in_flight"] == 1
        assert all(server.recv(1024) == REQUEST for server in servers)


def test_burst_counts_errors_and_times_successes_only():
    replies = [(i, OK) for i in range(20, 0, -1)]
    replies.extend([(22, b"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n"),
                    (23, OK.replace(b"p1", b"p2")), (24, OK[:-1])])
    row = summarize(replies, EXPECTED, Counter({"timeout": 1}))
    assert row["responses"] == 22
    assert row["success"] == 20
    assert row["p95_ms"] == 19
    assert row["codes"] == {"200": 21, "503": 1}
    assert row["nodes"] == {"api3": 21}
    assert row["errors"] == 4
    assert row["error_types"] == {"timeout": 1, "bad_response": 2, "HTTP 503": 1}
