"""The hand-written ZMTP ROUTER, and the Circle compatibility it exists for.

The important test here is
:func:`test_a_circle_client_fails_without_segmented_writes` together with
:func:`test_a_circle_client_connects_with_segmented_writes`: the same server and
the same client, differing only in ``compat_segmented``, reproducing and then
fixing the handshake failure the real hardware reports.
"""

import asyncio
import json
import sys
from pathlib import Path

import pytest

from zmq_broker import protocol
from zmq_broker.zmtp_server import (
    FLAG_COMMAND,
    FLAG_LONG,
    FLAG_MORE,
    SIGNATURE,
    HostUnreachable,
    ZMTPRouterServer,
    build_ready,
    decode_properties,
    encode_properties,
    frame_pieces,
    parse_endpoint,
)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tools"))

from circle_zmtp import (  # noqa: E402
    CircleZMTPConnection,
    HandshakeFailed,
    connect as circle_connect,
)


# -- wire format --------------------------------------------------------------


def test_signature_matches_the_devices_own():
    # zmtp.cpp: { 0xFF, 0, 0, 0, 0, 0, 0, 0, 1, 0x7F }
    assert SIGNATURE == bytes([0xFF, 0, 0, 0, 0, 0, 0, 0, 1, 0x7F])
    assert len(SIGNATURE) == 10
    assert CircleZMTPConnection.build_greeting()[:10] == SIGNATURE


def test_the_devices_greeting_is_64_bytes_of_zmtp_3():
    greeting = CircleZMTPConnection.build_greeting()

    assert len(greeting) == 64
    assert greeting[10] == 3                    # version-major
    assert greeting[11] == 0                    # version-minor
    assert greeting[12:16] == b"NULL"
    assert greeting[16:32] == bytes(16)         # mechanism zero padded to 20
    assert greeting[32] == 0                    # as-server
    assert greeting[33:] == bytes(31)           # filler


def test_ready_body_round_trips():
    body = build_ready()

    assert body[0] == len(b"READY")
    assert body[1:6] == b"READY"
    assert decode_properties(body[6:]) == {b"Socket-Type": b"ROUTER"}


def test_the_devices_ready_body_is_what_zmtp_cpp_builds():
    body = CircleZMTPConnection.build_ready()

    # zmtp.cpp asserts i == sizeof Body, which is 1+5 + 1+11 + 4+6.
    assert len(body) == 28
    assert decode_properties(body[6:]) == {b"Socket-Type": b"DEALER"}


def test_property_encoding_uses_a_four_byte_value_length():
    encoded = encode_properties({b"Socket-Type": b"ROUTER"})

    assert encoded[0] == 11
    assert encoded[1:12] == b"Socket-Type"
    assert encoded[12:16] == (6).to_bytes(4, "big")
    assert encoded[16:] == b"ROUTER"


def test_decode_properties_tolerates_a_truncated_tail():
    assert decode_properties(b"\x03abc\x00\x00\x00") == {}


@pytest.mark.parametrize(
    "endpoint,expected",
    [
        ("tcp://*:5555", ("0.0.0.0", 5555)),
        ("tcp://127.0.0.1:5555", ("127.0.0.1", 5555)),
        ("tcp://0.0.0.0:0", ("0.0.0.0", 0)),
        ("127.0.0.1:9000", ("127.0.0.1", 9000)),
    ],
)
def test_parse_endpoint(endpoint, expected):
    assert parse_endpoint(endpoint) == expected


@pytest.mark.parametrize("endpoint", ["ipc:///tmp/x", "tcp://host"])
def test_parse_endpoint_rejects_what_it_cannot_serve(endpoint):
    with pytest.raises(ValueError):
        parse_endpoint(endpoint)


def test_frame_pieces_splits_the_way_the_device_reads():
    # ReceiveFrameBlocking() reads flags, then the length, then the body.
    pieces = frame_pieces(b"hello")

    assert pieces == [bytes([0]), bytes([5]), b"hello"]


def test_frame_pieces_sets_the_flags():
    assert frame_pieces(b"x", more=True)[0] == bytes([FLAG_MORE])
    assert frame_pieces(b"x", command=True)[0] == bytes([FLAG_COMMAND])


def test_frame_pieces_uses_a_long_length_past_255_bytes():
    body = b"x" * 300
    flags, length, payload = frame_pieces(body)

    assert flags == bytes([FLAG_LONG])
    assert length == (300).to_bytes(8, "big")
    assert payload == body


def test_an_empty_frame_has_no_body_piece():
    assert frame_pieces(b"") == [bytes([0]), bytes([0])]


# -- the server ---------------------------------------------------------------


@pytest.fixture
async def server(request):
    """A running ROUTER on an ephemeral port."""
    options = getattr(request, "param", {})
    server = ZMTPRouterServer(
        "tcp://127.0.0.1:0",
        compat_segmented=options.get("compat_segmented", True),
        compat_delay=options.get("compat_delay", 0.002),
    )
    await server.start()
    try:
        yield server
    finally:
        await server.stop()


def endpoint_parts(server):
    host, port = server.endpoint.rsplit("://", 1)[-1].rsplit(":", 1)
    return host, int(port)


async def circle_client(server, **kwargs):
    """Connect a firmware-faithful client without blocking the event loop."""
    host, port = endpoint_parts(server)
    return await asyncio.to_thread(circle_connect, host, port, **kwargs)


async def to_thread(func, *args, **kwargs):
    return await asyncio.to_thread(func, *args, **kwargs)


@pytest.mark.parametrize("server", [{"compat_segmented": False}], indirect=True)
async def test_a_circle_client_fails_without_segmented_writes(server):
    """The reported hardware failure, reproduced.

    Circle's CSocket::Receive() drops whatever a segment holds past the caller's
    buffer, and the sample reads its 64-byte greeting in one request. Packing
    the greeting and the READY command back to back - which is what libzmq does
    - therefore loses the READY, and the device times out.
    """
    with pytest.raises(HandshakeFailed) as excinfo:
        await circle_client(server, handshake_timeout=1.0)

    assert "READY" in str(excinfo.value)


async def test_a_circle_client_connects_with_segmented_writes(server):
    """The same client and server, with the compatibility mode on."""
    connection = await circle_client(server, handshake_timeout=2.0)

    try:
        # Nothing was lost to Circle's truncating receive.
        assert connection._socket.discarded == 0
    finally:
        connection._socket.close()


@pytest.mark.parametrize("server", [{"compat_segmented": False}], indirect=True)
async def test_the_firmware_patch_removes_the_need_for_compat_mode(server):
    """docs/circle-zmtp-rx-buffer.patch, exercised without a Pi.

    ``patched=True`` runs the client's reads through the staging buffer the
    patch adds, which is a port of its ``ReadBytes()``/``FillStage()``. Against
    a server that packs its writes the way libzmq does - the case that fails
    above - it must now handshake.
    """
    connection = await circle_client(server, handshake_timeout=2.0, patched=True)

    try:
        await to_thread(connection.send_message, [protocol.FRAME_STATUS, b"{}"])
        frames = await asyncio.wait_for(server.recv_multipart(), timeout=5.0)

        assert frames[1] == protocol.FRAME_STATUS
    finally:
        connection._socket.close()


@pytest.mark.parametrize("server", [{"compat_segmented": False}], indirect=True)
async def test_a_patched_client_receives_a_packed_command(server):
    """The patch has to survive the data phase too, not just the handshake."""
    connection = await circle_client(server, handshake_timeout=2.0, patched=True)

    try:
        await to_thread(connection.send_message, [protocol.FRAME_STATUS, b"{}"])
        identity = (await asyncio.wait_for(server.recv_multipart(), timeout=5.0))[0]

        await server.send_multipart(
            [identity, protocol.FRAME_COMMAND, protocol.build_command("stop")]
        )
        received = await to_thread(connection.receive_message, 5.0)

        assert received == [protocol.FRAME_COMMAND, b'{"cmd":"stop"}']
    finally:
        connection._socket.close()


async def test_a_circle_client_round_trips_a_status_message(server):
    connection = await circle_client(server, handshake_timeout=2.0)

    try:
        payload = json.dumps({"state": "OPERATIONAL", "statusword": 561}).encode()
        await to_thread(connection.send_message, [protocol.FRAME_STATUS, payload])

        frames = await asyncio.wait_for(server.recv_multipart(), timeout=5.0)

        identity, topic, body = frames
        assert identity.startswith(b"\x00")
        assert topic == protocol.FRAME_STATUS
        assert json.loads(body)["statusword"] == 561
    finally:
        connection._socket.close()


async def test_a_command_reaches_a_circle_client_intact(server):
    """The frames the device reads one byte at a time must survive the trip."""
    connection = await circle_client(server, handshake_timeout=2.0)

    try:
        await to_thread(connection.send_message, [protocol.FRAME_STATUS, b"{}"])
        identity = (await asyncio.wait_for(server.recv_multipart(), timeout=5.0))[0]

        await server.send_multipart(
            [identity, protocol.FRAME_COMMAND, protocol.build_command("start")]
        )

        received = await to_thread(connection.receive_message, 5.0)

        assert received == [protocol.FRAME_COMMAND, b'{"cmd":"start"}']
        assert connection._socket.discarded == 0
    finally:
        connection._socket.close()


async def test_a_long_status_frame_is_reassembled(server):
    """A real status payload is over 255 bytes, so it uses the long form."""
    connection = await circle_client(server, handshake_timeout=2.0)

    try:
        payload = json.dumps({"state": "OPERATIONAL", "error": "x" * 400}).encode()
        assert len(payload) > 255

        await to_thread(connection.send_message, [protocol.FRAME_STATUS, payload])
        frames = await asyncio.wait_for(server.recv_multipart(), timeout=5.0)

        assert frames[2] == payload
    finally:
        connection._socket.close()


async def test_identities_are_minted_and_unique(server):
    first = await circle_client(server, handshake_timeout=2.0)
    second = await circle_client(server, handshake_timeout=2.0)

    try:
        await to_thread(first.send_message, [protocol.FRAME_STATUS, b"{}"])
        await to_thread(second.send_message, [protocol.FRAME_STATUS, b"{}"])

        one = (await asyncio.wait_for(server.recv_multipart(), timeout=5.0))[0]
        two = (await asyncio.wait_for(server.recv_multipart(), timeout=5.0))[0]

        assert one != two
        # libzmq's shape for an assigned identity, which a peer can never claim.
        assert one.startswith(b"\x00") and len(one) == 5
        assert server.peer_count == 2
    finally:
        first._socket.close()
        second._socket.close()


async def test_sending_to_an_unknown_identity_is_reported(server):
    """The equivalent of ROUTER_MANDATORY: never a silent drop."""
    with pytest.raises(HostUnreachable):
        await server.send_multipart([b"\x00nope", protocol.FRAME_COMMAND, b"{}"])


async def test_a_libzmq_dealer_still_interoperates(server):
    """The compatibility mode must stay invisible to a stream-based peer."""
    import zmq
    import zmq.asyncio

    ctx = zmq.asyncio.Context()
    sock = ctx.socket(zmq.DEALER)
    sock.setsockopt(zmq.LINGER, 0)
    host, port = endpoint_parts(server)
    sock.connect(f"tcp://{host}:{port}")

    try:
        await sock.send_multipart([protocol.FRAME_STATUS, b'{"state":"SAFE_OP"}'])
        frames = await asyncio.wait_for(server.recv_multipart(), timeout=5.0)

        assert frames[1] == protocol.FRAME_STATUS
        assert json.loads(frames[2])["state"] == "SAFE_OP"

        await server.send_multipart(
            [frames[0], protocol.FRAME_COMMAND, protocol.build_command("stop")]
        )
        echoed = await asyncio.wait_for(sock.recv_multipart(), timeout=5.0)

        assert echoed == [protocol.FRAME_COMMAND, b'{"cmd":"stop"}']
    finally:
        sock.close()
        ctx.term()


async def test_a_peer_chosen_identity_is_honoured(server):
    """A libzmq peer that names itself keeps its name."""
    import zmq
    import zmq.asyncio

    ctx = zmq.asyncio.Context()
    sock = ctx.socket(zmq.DEALER)
    sock.setsockopt(zmq.LINGER, 0)
    sock.setsockopt(zmq.IDENTITY, b"elmo-1")
    host, port = endpoint_parts(server)
    sock.connect(f"tcp://{host}:{port}")

    try:
        await sock.send_multipart([protocol.FRAME_STATUS, b"{}"])
        frames = await asyncio.wait_for(server.recv_multipart(), timeout=5.0)

        assert frames[0] == b"elmo-1"
    finally:
        sock.close()
        ctx.term()


async def test_a_departed_peer_is_forgotten(server):
    connection = await circle_client(server, handshake_timeout=2.0)
    await to_thread(connection.send_message, [protocol.FRAME_STATUS, b"{}"])
    identity = (await asyncio.wait_for(server.recv_multipart(), timeout=5.0))[0]

    connection._socket.close()

    for _ in range(50):
        if server.peer_count == 0:
            break
        await asyncio.sleep(0.05)

    assert server.peer_count == 0
    with pytest.raises(HostUnreachable):
        await server.send_multipart([identity, protocol.FRAME_COMMAND, b"{}"])


async def test_a_non_zmtp_peer_is_rejected(server):
    host, port = endpoint_parts(server)
    reader, writer = await asyncio.open_connection(host, port)

    try:
        writer.write(b"GET / HTTP/1.1\r\n\r\n")
        await writer.drain()

        # The server drops the connection rather than trying to parse it.
        assert await asyncio.wait_for(reader.read(), timeout=5.0) is not None
    finally:
        writer.close()
