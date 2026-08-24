#!/usr/bin/env python3
"""A faithful re-implementation of the Circle sample's ZMTP client.

This mirrors ``sample/51-elmoplatinumzmq``'s ``zmtp.cpp`` line for line, on a raw
socket, **including the property of Circle's socket layer that breaks it**:

``CSocket::Receive()`` (``lib/net/socket.cpp``) dequeues one whole net buffer,
copies at most the caller's ``nLength`` bytes out of it, and then destroys it::

    int nResult = m_pTransportLayer->Receive (&pNetBuffer, nFlags, m_hConnection);
    if (nResult > 0) {
        if (nLength < (unsigned) nResult)
            nResult = nLength;                 // truncate to the caller's buffer
        memcpy (pBuffer, pNetBuffer->GetPtr (), nResult);
    }
    delete pNetBuffer;                         // the rest of the segment is gone

``CTCPConnection`` enqueues one entry per received TCP segment, so asking for
fewer bytes than the segment carries silently loses the remainder. The sample's
``ReceiveFrameBlocking()`` reads the ZMTP frame header one byte at a time, so a
peer that writes a whole frame in one segment loses everything after the flags
byte, and the next read blocks until the handshake times out.

``pyzmq`` cannot reproduce that — its socket is a proper byte stream. This module
can, which makes it the regression test for the broker's compatibility mode.
"""

from __future__ import annotations

import json
import logging
import queue
import socket
import threading
import time
from typing import List, Optional, Tuple

logger = logging.getLogger("circle-zmtp")

# zmtp.cpp
HANDSHAKE_TIMEOUT = 5.0                 # HANDSHAKE_TIMEOUT_US
MAX_FRAME_SIZE = 64 * 1024              # ZMTP_MAX_FRAME_SIZE
MAX_FRAMES = 4                          # ZMTP_MAX_FRAMES

FLAG_MORE = 0x01
FLAG_LONG = 0x02
FLAG_COMMAND = 0x04

# static const u8 s_Signature[10] = { 0xFF, 0, 0, 0, 0, 0, 0, 0, 1, 0x7F };
SIGNATURE = bytes([0xFF, 0, 0, 0, 0, 0, 0, 0, 1, 0x7F])

#: One "net buffer" is one TCP segment; this is only an upper bound on how much
#: a single recv() may hand us.
NET_BUFFER_SIZE = 65536


class HandshakeFailed(Exception):
    """The ZMTP handshake did not complete — what the Pi logs as a failure."""


class ConnectionLost(Exception):
    pass


class CircleSocket:
    """A socket whose ``receive()`` behaves like Circle's ``CSocket::Receive()``.

    Two properties have to be modelled to reproduce the firmware's behaviour:

    * **Segment boundaries survive.** ``CTCPConnection`` enqueues one entry per
      received TCP segment from its own network task, so a slow application
      still dequeues them one at a time. A plain Python ``recv()`` cannot show
      that - the kernel hands back everything buffered - so a pump thread drains
      the socket as data arrives and queues each chunk, standing in for Circle's
      network task.
    * **The tail of a segment is discarded.** ``receive(n)`` returns at most
      ``n`` bytes of one queued chunk and throws the rest away.

    ``staged=True`` models the fix in ``docs/circle-zmtp-rx-buffer.patch``:
    every socket read goes into a buffer big enough for a whole segment and the
    caller is served from there, so nothing is ever discarded. It is a direct
    port of the patch's ``ReadBytes()`` / ``FillStage()``, which lets the fix be
    tested against a stock broker without reflashing a Pi.
    """

    def __init__(self, sock: socket.socket, staged: bool = False) -> None:
        self._sock = sock
        self._timeout: Optional[float] = None

        #: Apply the firmware patch's staging buffer.
        self.staged = staged
        self._stage = b""
        self._stage_head = 0

        #: One entry per received chunk, i.e. per Circle net buffer.
        self._queue: "queue.Queue[Optional[bytes]]" = queue.Queue()
        self._closing = threading.Event()
        self._failure: Optional[BaseException] = None

        #: Bytes lost to the truncation, for diagnostics.
        self.discarded = 0

        self._pump_thread = threading.Thread(target=self._pump, daemon=True,
                                             name="circle-net-task")
        self._pump_thread.start()

    def _pump(self) -> None:
        """Stand in for Circle's network task, enqueueing packets as they land."""
        self._sock.settimeout(None)

        while not self._closing.is_set():
            try:
                chunk = self._sock.recv(NET_BUFFER_SIZE)
            except OSError as exc:
                self._failure = exc
                break

            if not chunk:
                self._failure = ConnectionLost("peer closed the connection")
                break

            self._queue.put(chunk)

        self._queue.put(None)

    def set_receive_timeout(self, seconds: float) -> None:
        # SetOptionReceiveTimeout(0) means "no timeout" in Circle.
        self._timeout = seconds or None

    def receive(self, length: int, dont_wait: bool = False) -> bytes:
        if self.staged:
            return self._receive_staged(length, dont_wait)

        try:
            if dont_wait:
                chunk = self._queue.get_nowait()
            else:
                chunk = self._queue.get(timeout=self._timeout)
        except queue.Empty:
            # Circle returns 0 for MSG_DONTWAIT with nothing queued, and the
            # blocking path returns <= 0 once the receive timeout expires.
            return b""

        if chunk is None:
            self._queue.put(None)          # stay closed for every later caller
            raise ConnectionLost(str(self._failure or "peer closed the connection"))

        if len(chunk) > length:
            self.discarded += len(chunk) - length
            logger.debug("discarding %d byte(s) of a %d byte chunk (asked for %d)",
                         len(chunk) - length, len(chunk), length)

        return chunk[:length]

    def _fill_stage(self, dont_wait: bool) -> int:
        """``FillStage()`` — read a whole segment into the staging buffer."""
        try:
            if dont_wait:
                chunk = self._queue.get_nowait()
            else:
                chunk = self._queue.get(timeout=self._timeout)
        except queue.Empty:
            return 0

        if chunk is None:
            self._queue.put(None)
            raise ConnectionLost(str(self._failure or "peer closed the connection"))

        self._stage = chunk
        self._stage_head = 0
        return len(chunk)

    def _receive_staged(self, length: int, dont_wait: bool) -> bytes:
        """``ReadBytes()`` — serve from the staging buffer, refilling as needed."""
        if self._stage_head == len(self._stage):
            if self._fill_stage(dont_wait) <= 0:
                return b""

        available = len(self._stage) - self._stage_head
        take = min(length, available)

        out = self._stage[self._stage_head:self._stage_head + take]
        self._stage_head += take
        return out

    def send_all(self, data: bytes) -> None:
        self._sock.sendall(data)

    def close(self) -> None:
        self._closing.set()
        try:
            self._sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self._sock.close()
        except OSError:
            pass
        self._pump_thread.join(timeout=1.0)


class CircleZMTPConnection:
    """``CZMTPConnection`` from zmtp.cpp, including its receive behaviour."""

    def __init__(self, sock: CircleSocket) -> None:
        self._socket = sock
        self._pending: List[bytes] = []

    # -- helpers -----------------------------------------------------------

    def _receive_exact(self, length: int) -> bytes:
        """``ReceiveExact()`` — loops until ``length`` bytes have arrived.

        Note what this does *not* do: it never asks for more than it still
        needs, so a chunk carrying anything beyond that is truncated above.
        """
        out = bytearray()
        while len(out) < length:
            got = self._socket.receive(length - len(out))
            if not got:
                raise ConnectionLost("receive timed out or the peer closed")
            out += got

        return bytes(out)

    def _send_frame(self, body: bytes, more: bool = False, command: bool = False) -> None:
        flags = 0
        if more:
            flags |= FLAG_MORE
        if command:
            flags |= FLAG_COMMAND

        if len(body) > 255:
            flags |= FLAG_LONG
            self._socket.send_all(bytes([flags]))
            self._socket.send_all(len(body).to_bytes(8, "big"))
        else:
            self._socket.send_all(bytes([flags]))
            self._socket.send_all(bytes([len(body)]))

        if body:
            self._socket.send_all(body)

    def _receive_frame_blocking(self) -> Tuple[bytes, bool]:
        """``ReceiveFrameBlocking()`` — one byte, one byte, then the body."""
        flags = self._receive_exact(1)[0]

        if flags & FLAG_LONG:
            length = int.from_bytes(self._receive_exact(8), "big")
        else:
            length = self._receive_exact(1)[0]

        if length > MAX_FRAME_SIZE:
            raise ConnectionLost("frame too large")

        body = self._receive_exact(length) if length else b""
        return body, bool(flags & FLAG_COMMAND)

    # -- handshake ---------------------------------------------------------

    @staticmethod
    def build_greeting() -> bytes:
        """The 64-byte greeting the sample sends, byte for byte."""
        greeting = bytearray(64)
        greeting[0:10] = SIGNATURE
        greeting[10] = 3                       # version-major
        greeting[11] = 0                       # version-minor
        greeting[12:16] = b"NULL"              # mechanism, zero padded to 20
        greeting[32] = 0                       # as-server: we are a client
        return bytes(greeting)

    @staticmethod
    def build_ready() -> bytes:
        """The READY command body: name, then Socket-Type: DEALER."""
        body = bytearray()
        body.append(len(b"READY"))
        body += b"READY"
        body.append(len(b"Socket-Type"))
        body += b"Socket-Type"
        body += len(b"DEALER").to_bytes(4, "big")
        body += b"DEALER"
        return bytes(body)

    def handshake(self, timeout: float = HANDSHAKE_TIMEOUT) -> None:
        self._socket.set_receive_timeout(timeout)

        self._socket.send_all(self.build_greeting())

        try:
            peer = self._receive_exact(64)
        except ConnectionLost as exc:
            raise HandshakeFailed(f"no greeting from the peer: {exc}") from exc

        if peer[0] != 0xFF:
            raise HandshakeFailed("peer is not a ZMTP peer")
        if peer[10] < 3:
            raise HandshakeFailed(f"peer speaks ZMTP {peer[10]}, need 3")
        if peer[12:16] != b"NULL":
            raise HandshakeFailed(
                f"peer offers mechanism {peer[12:32].rstrip(bytes(1))!r}, only NULL is supported")

        self._send_frame(self.build_ready(), command=True)

        try:
            body, is_command = self._receive_frame_blocking()
        except ConnectionLost as exc:
            raise HandshakeFailed(f"no READY from the peer: {exc}") from exc

        if not is_command or len(body) < 6 or body[0] != 5 or body[1:6] != b"READY":
            raise HandshakeFailed(f"expected READY, got {body[:16]!r}")

        self._socket.set_receive_timeout(0)

    # -- messages ----------------------------------------------------------

    def send_message(self, frames: List[bytes]) -> None:
        for index, frame in enumerate(frames):
            self._send_frame(frame, more=index + 1 < len(frames))

    def receive_message(self, timeout: float = 0.0) -> Optional[List[bytes]]:
        """Poll for one multipart message. Returns None if nothing is ready.

        Like ``ReceiveMessage()``, this reads the flags and the short length one
        byte at a time — the pattern that loses data against a peer which writes
        a whole frame in one segment.
        """
        self._socket.set_receive_timeout(timeout)

        head = self._socket.receive(1, dont_wait=timeout == 0.0)
        if not head:
            return None

        flags = head[0]
        if flags & FLAG_LONG:
            length = int.from_bytes(self._receive_exact(8), "big")
        else:
            length = self._receive_exact(1)[0]

        if length > MAX_FRAME_SIZE:
            raise ConnectionLost("frame too large")

        body = self._receive_exact(length) if length else b""

        if flags & FLAG_COMMAND:
            return None                        # PING and friends are discarded

        if len(self._pending) < MAX_FRAMES:
            self._pending.append(body)

        if flags & FLAG_MORE:
            return self.receive_message(timeout=timeout)

        message, self._pending = self._pending, []
        return message


def connect(host: str, port: int, timeout: float = 5.0,
            handshake_timeout: float = HANDSHAKE_TIMEOUT,
            patched: bool = False) -> CircleZMTPConnection:
    """Connect and handshake the way ``CZeroMQClient::TryConnect()`` does.

    ``handshake_timeout`` mirrors the sample's ``HANDSHAKE_TIMEOUT_US``; the
    tests shorten it so a deliberate failure does not cost five seconds.
    ``patched`` runs the client as if docs/circle-zmtp-rx-buffer.patch had been
    applied to the firmware.
    """
    raw = socket.create_connection((host, port), timeout=timeout)
    raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    connection = CircleZMTPConnection(CircleSocket(raw, staged=patched))
    try:
        connection.handshake(handshake_timeout)
    except Exception:
        raw.close()
        raise

    return connection


def main(argv=None) -> int:
    """Handshake against a broker and report what happened.

    This is the reproduction of the reported hardware failure: run it against a
    broker without the segmented-write compatibility mode and it times out the
    same way the Pi does.
    """
    import argparse

    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5555)
    parser.add_argument("--patched", action="store_true",
                        help="behave as if docs/circle-zmtp-rx-buffer.patch had "
                             "been applied to the firmware")
    parser.add_argument("--status", action="store_true",
                        help="after the handshake, publish one status message")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(name)s: %(message)s", datefmt="%H:%M:%S")

    started = time.time()
    try:
        connection = connect(args.host, args.port, patched=args.patched)
    except HandshakeFailed as exc:
        logger.error("ZMTP handshake with %s:%u failed after %.1f s — %s",
                     args.host, args.port, time.time() - started, exc)
        return 1
    except OSError as exc:
        logger.error("Cannot connect to %s:%u — %s", args.host, args.port, exc)
        return 1

    logger.info("Connected to broker %s:%u (handshake took %.3f s)",
                args.host, args.port, time.time() - started)

    if args.status:
        connection.send_message([b"status", json.dumps({"state": "OPERATIONAL"}).encode()])
        logger.info("Published one status message")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
