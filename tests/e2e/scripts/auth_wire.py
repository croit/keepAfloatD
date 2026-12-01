"""Mutual HMAC-SHA256 handshake matching src/auth.rs. Authenticated records."""
import hashlib
import hmac
import json
import secrets
import struct

MAGIC = b"KAFDAUTH"
VERSION = 4
DOMAIN = b"keepafloatd-mutual-auth\0"
HELLO = struct.Struct("!8sBBBBQQ32sB16sB32s")
OPERATIONS = frozenset(("status", "pre_vote", "append_entries", "install_snapshot", "vote"))


def encode_rpc(operation, payload):
    if operation not in OPERATIONS:
        raise ValueError("unknown RPC operation")
    return json.dumps({operation: payload}, separators=(",", ":")).encode()


def _unique_fields(pairs):
    fields = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError("duplicate RPC field")
        fields[key] = value
    return fields


def decode_rpc(body, operation):
    envelope = json.loads(body, object_pairs_hook=_unique_fields)
    if (operation not in OPERATIONS or not isinstance(envelope, dict)
            or len(envelope) != 1 or operation not in envelope):
        raise ValueError("unexpected RPC operation")
    return envelope[operation]


def read_exact(stream, count):
    result = bytearray()
    while len(result) < count:
        part = stream.recv(count - len(result))
        if not part:
            raise EOFError("authentication connection closed")
        result.extend(part)
    return bytes(result)


def hello(node, target, listener, role, epoch=None, supports_v2=True, boot_nonce=None):
    if boot_nonce is not None and len(boot_nonce) != 32:
        raise ValueError("boot nonce must contain exactly 32 bytes")
    return HELLO.pack(MAGIC, VERSION, listener, role, 6 | int(supports_v2),
                      node, target, secrets.token_bytes(32), int(epoch is not None),
                      (epoch or 0).to_bytes(16, "big"), int(boot_nonce is not None),
                      boot_nonce if boot_nonce is not None else bytes(32))


def receive(stream, listener, role, target):
    prefix = read_exact(stream, 8)
    if prefix != MAGIC:
        raise ValueError("legacy authentication rejected")
    version_byte = read_exact(stream, 1)
    if version_byte != bytes((VERSION,)):
        raise ValueError("unsupported authentication version")
    raw = prefix + version_byte + read_exact(stream, HELLO.size - 9)
    fields = HELLO.unpack(raw)
    (magic, version, channel, sender_role, flags, node, destination, nonce,
     present, epoch, boot_present, boot_nonce) = fields
    if (version != VERSION or channel != listener or sender_role != role
            or flags not in (6, 7) or destination != target or present not in (0, 1)
            or (not present and epoch != bytes(16))
            or boot_present not in (0, 1)
            or (not boot_present and boot_nonce != bytes(32))):
        raise ValueError("invalid authentication metadata")
    return raw, node


def proof(secret, role, client, server):
    if isinstance(secret, str):
        secret = secret.encode()
    if not secret:
        raise ValueError("missing cluster secret")
    return hmac.new(secret, DOMAIN + bytes((VERSION, role)) + client + server,
                    hashlib.sha256).digest()


def verify(stream, secret, role, client, server):
    if not hmac.compare_digest(read_exact(stream, 32), proof(secret, role, client, server)):
        raise ValueError("authentication proof mismatch")


def client(stream, node, target, secret, listener=1, boot_nonce=None):
    request = hello(node, target, listener, 1, boot_nonce=boot_nonce)
    stream.sendall(request)
    response, peer = receive(stream, listener, 2, node)
    if peer != target:
        raise ValueError("authentication responder mismatch")
    verify(stream, secret, 2, request, response)
    stream.sendall(proof(secret, 1, request, response))
    verify(stream, secret, 3, request, response)
    return Connection(stream, peer, secret, listener, channel_binding(request, response), True)


def server(stream, node, secret, listener=1, boot_nonce=None):
    request, peer = receive(stream, listener, 1, node)
    response = hello(node, peer, listener, 2, boot_nonce=boot_nonce)
    stream.sendall(response + proof(secret, 2, request, response))
    verify(stream, secret, 1, request, response)
    stream.sendall(proof(secret, 3, request, response))
    return Connection(stream, peer, secret, listener, channel_binding(request, response), False)

def channel_binding(client, server):
    return hashlib.sha256(b"keepafloatd-admission-channel\0" + bytes((VERSION,))
                          + client + server).digest()


class Connection:
    """Test-client record channel with independent, connection-bound counters."""

    def __init__(self, stream, peer, secret, listener, binding, initiator):
        if isinstance(secret, str):
            secret = secret.encode()
        if not secret or len(binding) != 32:
            raise ValueError("invalid record authentication context")
        self.stream, self.peer = stream, peer
        self.send_sequence = self.receive_sequence = 0
        self.poisoned = False
        direction = 1 if initiator else 2
        base = b"keepafloatd-record\0" + bytes((VERSION, listener))
        self.send_mac = hmac.new(secret, base + bytes((direction,)) + binding, hashlib.sha256)
        self.receive_mac = hmac.new(secret, base + bytes((3 - direction,)) + binding, hashlib.sha256)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.stream.close()

    def _start(self, sequence):
        if self.poisoned:
            raise ValueError("record channel is unusable")
        self.poisoned = True
        if sequence >= 2 ** 64 - 1:
            raise ValueError("record sequence exhausted")

    @staticmethod
    def _tag(prefix, sequence, length, payload):
        mac = prefix.copy()
        mac.update(struct.pack("!QI", sequence, length) + payload)
        return mac.digest()

    def send_frame(self, payload):
        self._start(self.send_sequence)
        length = len(payload)
        if length > 2 ** 32 - 1:
            raise ValueError("record payload too large")
        tag = self._tag(self.send_mac, self.send_sequence, length, payload)
        self.stream.sendall(struct.pack("!IQ", length, self.send_sequence) + payload + tag)
        self.send_sequence += 1
        self.poisoned = False

    def read_frame(self, maximum):
        self._start(self.receive_sequence)
        length, = struct.unpack("!I", read_exact(self.stream, 4))
        if length > maximum:
            raise ValueError("record exceeds frame cap")
        sequence, = struct.unpack("!Q", read_exact(self.stream, 8))
        if sequence != self.receive_sequence:
            raise ValueError("record sequence mismatch")
        payload = read_exact(self.stream, length)
        tag = read_exact(self.stream, 32)
        expected = self._tag(self.receive_mac, sequence, length, payload)
        if not hmac.compare_digest(tag, expected):
            raise ValueError("record authentication mismatch")
        self.receive_sequence += 1
        self.poisoned = False
        return payload
