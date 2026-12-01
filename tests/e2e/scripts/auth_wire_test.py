"""Safe socketpair checks for the public wire helper."""
import socket
import threading
import unittest
from unittest.mock import patch

import auth_wire as auth


class AuthenticationTests(unittest.TestCase):
    def test_short_previous_version_hello_is_rejected_without_waiting(self):
        a, b = socket.socketpair()
        with a, b:
            a.settimeout(0.1)
            b.settimeout(0.1)
            a.sendall(b"KAFDAUTH\x02")
            with self.assertRaises(ValueError):
                auth.receive(b, 1, 1, 2)

    def test_requires_version_four_and_exact_boot_field(self):
        self.assertEqual(auth.VERSION, 4)
        self.assertEqual(auth.HELLO.size, 110)

    def test_boot_presence_is_canonical_and_every_byte_is_authenticated(self):
        boot = bytes(range(32))
        raw = auth.hello(1, 2, 1, 1, boot_nonce=boot)
        self.assertEqual(raw[77], 1)
        self.assertEqual(raw[78:], boot)
        absent = auth.hello(1, 2, 1, 1)
        self.assertEqual(absent[77:], bytes(33))
        for present, stored in ((0, boot), (2, bytes(32))):
            malformed = bytearray(raw)
            malformed[77] = present
            malformed[78:] = stored
            a, b = socket.socketpair()
            with a, b:
                a.settimeout(1)
                b.settimeout(1)
                a.sendall(malformed)
                with self.assertRaises(ValueError):
                    auth.receive(b, 1, 1, 2)
        for invalid in (b"", bytes(31), bytes(33)):
            with self.assertRaises(ValueError):
                auth.hello(1, 2, 1, 1, boot_nonce=invalid)
        tag = auth.proof(b"test-key", 1, raw, absent)
        for offset in range(77, 110):
            changed = bytearray(raw)
            changed[offset] ^= 1
            self.assertNotEqual(tag, auth.proof(b"test-key", 1, changed, absent))

    def test_tagged_status_vector_and_strict_operation(self):
        vector = b'{"status":{"probe_from":2}}'
        self.assertEqual(auth.encode_rpc("status", {"probe_from": 2}), vector)
        self.assertEqual(auth.decode_rpc(vector, "status"), {"probe_from": 2})
        for body in (
                b'{"probe_from":2}', b'{"other":{}}',
                b'{"status":{},"status":{}}', b'{"status":{},"vote":{}}',
                b'{"vote":{}}', b'[]', b'null'):
            with self.subTest(body=body), self.assertRaises(ValueError):
                auth.decode_rpc(body, "status")

    def test_all_operation_envelopes(self):
        for operation in ("status", "pre_vote", "append_entries", "install_snapshot", "vote"):
            vector = ('{"' + operation + '":{"value":1}}').encode()
            self.assertEqual(auth.encode_rpc(operation, {"value": 1}), vector)
            self.assertEqual(auth.decode_rpc(vector, operation), {"value": 1})
        with self.assertRaises(ValueError):
            auth.encode_rpc("unknown", {})
        with self.assertRaises(ValueError):
            auth.decode_rpc(b'{"unknown":{}}', "unknown")

    def test_version_one_rejected_for_both_roles_and_listeners(self):
        for listener in (1, 2):
            for role in (1, 2):
                a, b = socket.socketpair()
                with a, b:
                    a.settimeout(1)
                    b.settimeout(1)
                    legacy = bytearray(auth.hello(1, 2, listener, role))
                    legacy[8] = 1
                    a.sendall(legacy)
                    with self.assertRaises(ValueError):
                        auth.receive(b, listener, role, 2)

    def test_mutual_both_listeners(self):
        for listener in (1, 2):
            a, b = socket.socketpair()
            with a, b:
                a.settimeout(1)
                b.settimeout(1)
                result = []
                def accept():
                    result.append(auth.server(b, 2, b"test-key", listener))
                worker = threading.Thread(target=accept)
                worker.start()
                self.assertEqual(auth.client(a, 1, 2, b"test-key", listener).peer, 2)
                worker.join(2)
                self.assertFalse(worker.is_alive())
                self.assertEqual([connection.peer for connection in result], [1])

    def test_transcript_role_and_nonce_binding(self):
        with patch.object(auth.secrets, "token_bytes", return_value=bytes([1]) * 32):
            client = auth.hello(1, 2, 1, 1, 9)
        with patch.object(auth.secrets, "token_bytes", return_value=bytes([2]) * 32):
            server = auth.hello(2, 1, 1, 2)
        tag = auth.proof(b"test-key", 1, client, server)
        self.assertEqual(tag.hex(), "d683db6cdba3047d7f89a3e27f3e8704c3e6c90da97651f0e76d32300c8dd5b9")
        for role in (2, 3):
            self.assertNotEqual(tag, auth.proof(b"test-key", role, client, server))
        for offset in range(len(client)):
            modified = bytearray(client)
            modified[offset] ^= 1
            self.assertNotEqual(tag, auth.proof(b"test-key", 1, modified, server))
        self.assertEqual(auth.HELLO.size, 110)
        self.assertNotIn(b"test-key", client + server + tag)

    def test_wrong_key_and_legacy_fail(self):
        a, b = socket.socketpair()
        with a, b:
            a.sendall(bytes(8))
            with self.assertRaises(ValueError):
                auth.server(b, 2, b"test-key")
        with self.assertRaises(ValueError):
            auth.proof(b"", 1, b"", b"")


class RecordTests(unittest.TestCase):
    KEY = b"record-test-key-0123456789abcdef0123456789"

    def connection(self, stream, initiator=True, **changes):
        options = dict(peer=2, secret=self.KEY, listener=1,
                       binding=bytes([7]) * 32, initiator=initiator)
        options.update(changes)
        return auth.Connection(stream, **options)

    def vector(self, payload=b"{}"):
        from unittest.mock import Mock
        stream = Mock()
        self.connection(stream).send_frame(payload)
        return stream.sendall.call_args.args[0]

    def test_rust_record_vector(self):
        self.assertEqual(self.vector().hex(),
            "0000000200000000000000007b7d"
            "e597c303a21d4cf541c52ec0097a54fcecce49df85102d9c8c39aaf4c743e775")

    def test_records_both_directions_and_sequences(self):
        a, b = socket.socketpair()
        with a, b:
            a.settimeout(1)
            b.settimeout(1)
            client, server = self.connection(a), self.connection(b, False)
            for payload in (b"", b"{}", b"next"):
                client.send_frame(payload)
                self.assertEqual(server.read_frame(4), payload)
                server.send_frame(payload)
                self.assertEqual(client.read_frame(4), payload)

    def test_tamper_replay_and_context_fail_closed(self):
        vector = self.vector()
        cases = []
        for offset in (3, 4, 12, len(vector) - 1):
            changed = bytearray(vector)
            changed[offset] ^= 1
            cases.append((bytes(changed), {}))
        for options in (dict(secret=b"wrong"), dict(listener=2),
                        dict(binding=bytes(32)), dict(initiator=True)):
            cases.append((vector, options))
        for frame, options in cases:
            a, b = socket.socketpair()
            with a, b:
                a.settimeout(.1)
                b.settimeout(.1)
                a.sendall(frame)
                a.shutdown(socket.SHUT_WR)
                receiver = self.connection(b, **(dict(initiator=False) | options))
                with self.assertRaises((ValueError, EOFError)):
                    receiver.read_frame(16)
                with self.assertRaises(ValueError):
                    receiver.send_frame(b"x")
        a, b = socket.socketpair()
        with a, b:
            a.sendall(vector + vector)
            receiver = self.connection(b, False)
            self.assertEqual(receiver.read_frame(2), b"{}")
            with self.assertRaises(ValueError):
                receiver.read_frame(2)

    def test_cap_and_counter_exhaustion(self):
        from unittest.mock import Mock
        stream = Mock()
        stream.recv.return_value = (4097).to_bytes(4, "big")
        receiver = self.connection(stream, False)
        with self.assertRaises(ValueError):
            receiver.read_frame(4096)
        stream.recv.assert_called_once_with(4)
        sender = self.connection(Mock())
        sender.send_sequence = 2 ** 64 - 1
        with self.assertRaises(ValueError):
            sender.send_frame(b"x")
        sender.stream.sendall.assert_not_called()


if __name__ == "__main__":
    unittest.main()
