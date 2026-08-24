"""A ZMTP 3.0 ROUTER server, spoken directly over asyncio streams.

Why this exists instead of ``zmq.asyncio``
------------------------------------------

The Circle sample this broker talks to cannot receive a ZMTP frame that shares a
TCP segment with anything else. Circle's ``CSocket::Receive()`` dequeues one net
buffer - one TCP segment - copies at most the caller's ``nLength`` bytes out of
it and then destroys it, so every byte past ``nLength`` is lost. The sample's
``CZMTPConnection`` reads the greeting as one 64-byte request and then each frame
header one byte at a time, so a peer that writes the greeting and the READY
command back to back loses the READY entirely, and the device sits there until
its five second handshake timeout expires.

libzmq offers no control over how it packs writes into segments, so the fix
cannot live on top of pyzmq. This module speaks the protocol itself:

* **Reads** are stream based, so a peer may segment its traffic any way it likes.
  The broker never has the device's bug.
* **Writes**, with ``compat_segmented`` on (the default), put each piece the
  device reads separately - the greeting, the READY command, and every frame's
  flags byte, length byte and body - into its own ``write()`` with ``TCP_NODELAY``
  set and a short pause in between, so each lands in its own segment.

None of that is visible to a stream based peer: this is ordinary ZMTP 3.0, and a
stock libzmq/pyzmq DEALER connects to it unchanged.
"""

from __future__ import annotations

import asyncio
import logging
import os
import socket
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse

logger = logging.getLogger(__name__)

# --- the wire format (RFC 23, https://rfc.zeromq.org/spec/23/) ---------------

#: 0xFF, an 8-byte big-endian length of 1, 0x7F - byte for byte what libzmq
#: sends, and what the sample's s_Signature[10] contains.
SIGNATURE = bytes([0xFF, 0, 0, 0, 0, 0, 0, 0, 1, 0x7F])

VERSION_MAJOR = 3
VERSION_MINOR = 0
MECHANISM_NULL = b"NULL"

GREETING_SIZE = 64
SIGNATURE_SIZE = 10
#: version-minor + mechanism(20) + as-server(1) + filler(31)
GREETING_REMAINDER_SIZE = GREETING_SIZE - SIGNATURE_SIZE - 1

FLAG_MORE = 0x01
FLAG_LONG = 0x02
FLAG_COMMAND = 0x04

#: Refuse a peer claiming a frame larger than this, the same bound the sample uses.
MAX_FRAME_SIZE = 64 * 1024

#: Frames per multipart message we are willing to buffer, matching ZMTP_MAX_FRAMES.
MAX_FRAMES = 4

HANDSHAKE_TIMEOUT = 10.0


class HostUnreachable(Exception):
    """No peer with that identity is connected.

    The equivalent of ``EHOSTUNREACH`` from a ``ROUTER_MANDATORY`` socket: it
    means a command could not be delivered, rather than being dropped silently.
    """


class ProtocolError(Exception):
    """The peer did not speak ZMTP 3.0 with the NULL mechanism."""


def parse_endpoint(endpoint: str) -> Tuple[str, int]:
    """Turn ``tcp://*:5555`` into a host and port for :func:`asyncio.start_server`."""
    if "://" not in endpoint:
        endpoint = f"tcp://{endpoint}"

    parsed = urlparse(endpoint)
    if parsed.scheme != "tcp":
        raise ValueError(f"only tcp:// endpoints are supported, got {endpoint!r}")

    host = parsed.hostname or "*"
    if host in ("*", ""):
        host = "0.0.0.0"

    if parsed.port is None:
        raise ValueError(f"no port in the endpoint {endpoint!r}")

    return host, parsed.port


def encode_properties(properties: Dict[bytes, bytes]) -> bytes:
    """Encode ZMTP metadata: a short name, then a 4-byte big-endian value."""
    out = bytearray()
    for name, value in properties.items():
        out.append(len(name))
        out += name
        out += len(value).to_bytes(4, "big")
        out += value

    return bytes(out)


def decode_properties(body: bytes) -> Dict[bytes, bytes]:
    """Decode a READY body's metadata, tolerating a truncated tail."""
    properties: Dict[bytes, bytes] = {}
    offset = 0

    while offset < len(body):
        name_length = body[offset]
        offset += 1
        if offset + name_length + 4 > len(body):
            break

        name = body[offset:offset + name_length]
        offset += name_length

        value_length = int.from_bytes(body[offset:offset + 4], "big")
        offset += 4
        if offset + value_length > len(body):
            break

        properties[name] = body[offset:offset + value_length]
        offset += value_length

    return properties


def build_ready(socket_type: bytes = b"ROUTER") -> bytes:
    """The body of a READY command advertising our socket type."""
    return (bytes([len(b"READY")]) + b"READY"
            + encode_properties({b"Socket-Type": socket_type}))


def frame_pieces(body: bytes, more: bool = False, command: bool = False) -> List[bytes]:
    """Split a frame into the pieces a Circle peer reads with separate calls.

    ``[flags], [length], [body]`` - which is exactly how
    ``CZMTPConnection::ReceiveFrameBlocking()`` and ``ReceiveMessage()`` read it.
    """
    flags = 0
    if more:
        flags |= FLAG_MORE
    if command:
        flags |= FLAG_COMMAND

    if len(body) > 255:
        flags |= FLAG_LONG
        pieces = [bytes([flags]), len(body).to_bytes(8, "big")]
    else:
        pieces = [bytes([flags]), bytes([len(body)])]

    if body:
        pieces.append(body)

    return pieces


class _Peer:
    """One connected device."""

    def __init__(self, identity: bytes, reader: asyncio.StreamReader,
                 writer: asyncio.StreamWriter) -> None:
        self.identity = identity
        self.reader = reader
        self.writer = writer
        self.socket_type: bytes = b""
        self.peer_name: str = ""
        # Serializes the segmented writes; two commands must not interleave
        # their flags/length/body pieces on the wire.
        self.write_lock = asyncio.Lock()


class ZMTPRouterServer:
    """A ROUTER socket: accepts DEALER peers and routes by ZMTP identity."""

    def __init__(self, endpoint: str, compat_segmented: bool = True,
                 compat_delay: float = 0.002) -> None:
        self.bind_endpoint = endpoint
        self.compat_segmented = compat_segmented
        self.compat_delay = compat_delay

        self._server: Optional[asyncio.AbstractServer] = None
        self._peers: Dict[bytes, _Peer] = {}
        self._inbox: Optional[asyncio.Queue] = None
        self._bound: Optional[str] = None
        self._tasks: set = set()

    # -- lifecycle ---------------------------------------------------------

    async def start(self) -> None:
        host, port = parse_endpoint(self.bind_endpoint)
        self._inbox = asyncio.Queue()

        self._server = await asyncio.start_server(self._handle_peer, host, port,
                                                  reuse_address=True)

        bound_host, bound_port = self._server.sockets[0].getsockname()[:2]
        self._bound = f"tcp://{bound_host}:{bound_port}"

        logger.info("ZMTP ROUTER listening on %s%s", self._bound,
                    "" if self.compat_segmented else " (segmented writes disabled)")

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
            self._server = None

        for peer in list(self._peers.values()):
            self._close_peer(peer)
        self._peers.clear()

        for task in list(self._tasks):
            task.cancel()
        for task in list(self._tasks):
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        self._tasks.clear()

    @property
    def endpoint(self) -> str:
        """The endpoint actually bound, with ``*`` and port 0 resolved."""
        return self._bound or self.bind_endpoint

    @property
    def peer_count(self) -> int:
        return len(self._peers)

    # -- writing -----------------------------------------------------------

    async def _write_pieces(self, peer: _Peer, pieces: List[bytes]) -> None:
        """Write pieces so a Circle peer can read each one separately."""
        if not self.compat_segmented:
            peer.writer.write(b"".join(pieces))
            await peer.writer.drain()
            return

        for index, piece in enumerate(pieces):
            peer.writer.write(piece)
            await peer.writer.drain()
            # A pause after every piece but the last, so the segments cannot be
            # coalesced by the sender before they reach the device.
            if self.compat_delay > 0 and index + 1 < len(pieces):
                await asyncio.sleep(self.compat_delay)

    async def _send_frames(self, peer: _Peer, frames: List[bytes]) -> None:
        for index, body in enumerate(frames):
            await self._write_pieces(
                peer, frame_pieces(body, more=index + 1 < len(frames)))
            if self.compat_segmented and self.compat_delay > 0 and index + 1 < len(frames):
                await asyncio.sleep(self.compat_delay)

    async def send_multipart(self, frames: List[bytes]) -> None:
        """Send ``[identity, frame, ...]`` to the peer named by the first frame."""
        if len(frames) < 2:
            raise ValueError("a ROUTER send needs an identity and at least one frame")

        identity, body = frames[0], frames[1:]
        peer = self._peers.get(identity)
        if peer is None:
            raise HostUnreachable("the device is no longer connected")

        async with peer.write_lock:
            try:
                await self._send_frames(peer, body)
            except (ConnectionError, OSError) as exc:
                raise HostUnreachable(f"the connection failed: {exc}") from exc

    # -- reading -----------------------------------------------------------

    async def recv_multipart(self) -> List[bytes]:
        """Wait for one message, as ``[identity, frame, ...]``."""
        assert self._inbox is not None, "the server is not running"
        return await self._inbox.get()

    @staticmethod
    async def _read_frame(reader: asyncio.StreamReader) -> Tuple[bytes, int]:
        """Read one frame; returns its body and flags.

        Stream based on purpose: however the peer chose to segment its traffic,
        this reassembles it correctly.
        """
        flags = (await reader.readexactly(1))[0]

        if flags & FLAG_LONG:
            length = int.from_bytes(await reader.readexactly(8), "big")
        else:
            length = (await reader.readexactly(1))[0]

        if length > MAX_FRAME_SIZE:
            raise ProtocolError(f"the peer announced a {length} byte frame")

        body = await reader.readexactly(length) if length else b""
        return body, flags

    # -- handshake ---------------------------------------------------------

    def _make_identity(self) -> bytes:
        """Mint an identity for a peer that did not name itself.

        The Circle client sends no ``Identity`` property, so libzmq would assign
        one; this does the same, in libzmq's own shape - a zero byte followed by
        random bytes, which cannot collide with a peer-chosen identity (those
        never start with a zero byte).
        """
        while True:
            identity = b"\x00" + os.urandom(4)
            if identity not in self._peers:
                return identity

    async def _handshake(self, peer: _Peer) -> None:
        reader, writer = peer.reader, peer.writer

        # libzmq sends its signature first and waits for the peer's before
        # committing to a version; the sample sends all 64 bytes at once and
        # then reads 64, so either order works for it.
        await self._write_pieces(peer, [SIGNATURE])

        peer_signature = await reader.readexactly(SIGNATURE_SIZE)
        if peer_signature[0] != 0xFF or peer_signature[9] != 0x7F:
            raise ProtocolError("bad ZMTP signature")

        await self._write_pieces(peer, [bytes([VERSION_MAJOR])])

        peer_major = (await reader.readexactly(1))[0]
        if peer_major < 3:
            raise ProtocolError(f"the peer speaks ZMTP {peer_major}, need 3 or later")

        remainder = bytearray(GREETING_REMAINDER_SIZE)
        remainder[0] = VERSION_MINOR
        remainder[1:1 + len(MECHANISM_NULL)] = MECHANISM_NULL
        # remainder[21] is as-server: 0. With the NULL mechanism there is no
        # handshake asymmetry, and the sample does not look at it.
        await self._write_pieces(peer, [bytes(remainder)])

        peer_remainder = await reader.readexactly(GREETING_REMAINDER_SIZE)
        mechanism = peer_remainder[1:21].rstrip(b"\x00")
        if mechanism != MECHANISM_NULL:
            raise ProtocolError(f"the peer offers the {mechanism!r} mechanism, "
                                "only NULL is supported")

        # A pause before READY matters: without it libzmq-style back-to-back
        # writes let the greeting and the READY command share one segment, and
        # the device's 64-byte greeting read swallows the READY. That is the
        # exact failure this server exists to avoid.
        if self.compat_segmented and self.compat_delay > 0:
            await asyncio.sleep(self.compat_delay)

        await self._write_pieces(peer, frame_pieces(build_ready(), command=True))

        body, flags = await self._read_frame(reader)
        if not flags & FLAG_COMMAND:
            raise ProtocolError("expected a READY command, got a data frame")
        if len(body) < 6 or body[0] != 5 or body[1:6] != b"READY":
            raise ProtocolError(f"expected READY, got {body[:16]!r}")

        properties = decode_properties(body[6:])
        peer.socket_type = properties.get(b"Socket-Type", b"")

        # A peer may name itself; the Circle client does not, so it keeps the
        # identity we minted for it.
        chosen = properties.get(b"Identity") or properties.get(b"Routing-Id")
        if chosen:
            peer.identity = chosen

    # -- connection handling -----------------------------------------------

    def _close_peer(self, peer: _Peer) -> None:
        try:
            peer.writer.close()
        except Exception:
            pass

    async def _handle_peer(self, reader: asyncio.StreamReader,
                           writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)

        sock = writer.get_extra_info("socket")
        if sock is not None:
            try:
                # Load bearing for the segmented writes: without it Nagle would
                # merge the pieces we deliberately keep apart.
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass

        peer = _Peer(self._make_identity(), reader, writer)
        peer.peer_name = str(writer.get_extra_info("peername"))
        registered = False

        try:
            await asyncio.wait_for(self._handshake(peer), HANDSHAKE_TIMEOUT)

            self._peers[peer.identity] = peer
            registered = True
            logger.info("peer %s connected from %s (%s)", peer.identity.hex(),
                        peer.peer_name, peer.socket_type.decode(errors="replace") or "?")

            await self._receive_loop(peer)

        except asyncio.CancelledError:
            raise
        except asyncio.IncompleteReadError:
            logger.info("peer %s disconnected", peer.identity.hex())
        except asyncio.TimeoutError:
            logger.warning("handshake with %s timed out", peer.peer_name)
        except ProtocolError as exc:
            logger.warning("handshake with %s failed: %s", peer.peer_name, exc)
        except (ConnectionError, OSError) as exc:
            logger.info("connection with %s failed: %s", peer.peer_name, exc)
        finally:
            if registered and self._peers.get(peer.identity) is peer:
                del self._peers[peer.identity]
            self._close_peer(peer)
            if task is not None:
                self._tasks.discard(task)

    async def _receive_loop(self, peer: _Peer) -> None:
        assert self._inbox is not None
        pending: List[bytes] = []

        while True:
            body, flags = await self._read_frame(peer.reader)

            if flags & FLAG_COMMAND:
                # PING/PONG and any other in-stream command; nothing this
                # broker needs, and the device sends none.
                logger.debug("ignoring a command frame from %s", peer.identity.hex())
                continue

            if len(pending) < MAX_FRAMES:
                pending.append(body)

            if flags & FLAG_MORE:
                continue

            self._inbox.put_nowait([peer.identity] + pending)
            pending = []
