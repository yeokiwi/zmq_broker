"""The ZeroMQ ROUTER end of the connection to the Elmo/Circle devices.

One asyncio task owns the socket exclusively - ZeroMQ sockets must not be
shared between threads or tasks - and everything else talks to it through an
``asyncio.Queue``.  The HTTP layer therefore never touches the socket itself.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional

import zmq
import zmq.asyncio

from . import protocol
from .config import BrokerConfig
from .registry import DeviceRegistry

logger = logging.getLogger(__name__)

#: How often the registry is swept for stale/expired devices.
SWEEP_INTERVAL = 1.0

Listener = Callable[[Dict[str, Any]], Awaitable[None]]


class CommandRejected(Exception):
    """A command could not be delivered to the device."""


class ElmoRouter:
    """Terminates the device connections and publishes what they report."""

    def __init__(self, config: BrokerConfig) -> None:
        self.config = config
        self.registry = DeviceRegistry(
            stale_after=config.stale_after,
            prune_after=config.prune_after,
            history_length=config.history_length,
        )

        self._ctx: Optional[zmq.asyncio.Context] = None
        self._socket: Optional[zmq.asyncio.Socket] = None
        self._tasks: List[asyncio.Task] = []
        # Created in start(), so that the queue binds to the running loop.
        self._outbox: Optional[asyncio.Queue] = None
        self._listeners: List[Listener] = []
        self._bound_endpoint: Optional[str] = None

        #: Messages whose first frame was neither "status" nor a known topic.
        self.unknown_messages = 0
        self.started_at = time.time()

    # -- lifecycle ---------------------------------------------------------

    async def start(self) -> None:
        self._outbox = asyncio.Queue()
        self._ctx = zmq.asyncio.Context()
        socket = self._ctx.socket(zmq.ROUTER)

        # Without ROUTER_MANDATORY a send to a departed peer is dropped without
        # a word, and the dashboard would report a Stop as delivered when it
        # was not.  With it, send() raises EHOSTUNREACH instead.
        socket.setsockopt(zmq.ROUTER_MANDATORY, 1)
        socket.setsockopt(zmq.LINGER, 0)
        # Detect a Pi that lost power or fell off the network, rather than
        # holding the connection open forever.
        socket.setsockopt(zmq.TCP_KEEPALIVE, 1)
        socket.setsockopt(zmq.TCP_KEEPALIVE_IDLE, 30)
        socket.setsockopt(zmq.TCP_KEEPALIVE_INTVL, 10)

        socket.bind(self.config.zmq_bind)
        self._socket = socket
        self._bound_endpoint = socket.getsockopt_string(zmq.LAST_ENDPOINT)

        logger.info("ROUTER listening on %s", self._bound_endpoint)
        if self.config.read_only:
            logger.info("read-only mode: start/stop commands are refused")

        self._tasks = [
            asyncio.create_task(self._receive_loop(), name="elmo-router-rx"),
            asyncio.create_task(self._send_loop(), name="elmo-router-tx"),
            asyncio.create_task(self._sweep_loop(), name="elmo-router-sweep"),
        ]

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._tasks = []

        if self._socket is not None:
            self._socket.close()
            self._socket = None
        if self._ctx is not None:
            self._ctx.term()
            self._ctx = None

    @property
    def endpoint(self) -> str:
        """The endpoint actually bound, with ``*``/port 0 resolved."""
        return self._bound_endpoint or self.config.zmq_bind

    # -- listeners ---------------------------------------------------------

    def add_listener(self, listener: Listener) -> None:
        self._listeners.append(listener)

    def remove_listener(self, listener: Listener) -> None:
        if listener in self._listeners:
            self._listeners.remove(listener)

    async def _emit(self, event: Dict[str, Any]) -> None:
        for listener in list(self._listeners):
            try:
                await listener(event)
            except Exception:  # a broken websocket must not stop the router
                logger.debug("listener failed", exc_info=True)

    # -- receiving ---------------------------------------------------------

    async def _receive_loop(self) -> None:
        assert self._socket is not None

        while True:
            try:
                frames = await self._socket.recv_multipart()
            except asyncio.CancelledError:
                raise
            except zmq.ZMQError as exc:
                if exc.errno == zmq.ETERM:
                    return
                logger.warning("receive failed: %s", exc)
                continue

            try:
                await self._handle(frames)
            except Exception:
                logger.exception("failed to handle a message")

    async def _handle(self, frames: List[bytes]) -> None:
        # ROUTER prepends the peer's identity; the device itself sends
        # [topic, payload], so a well formed message has three frames here.
        if len(frames) < 3:
            self.unknown_messages += 1
            logger.debug("ignoring a %d frame message", len(frames))
            return

        identity, topic, payload = frames[0], frames[1], frames[2]

        if topic != protocol.FRAME_STATUS:
            self.unknown_messages += 1
            logger.debug("ignoring topic %r from %s", topic[:32], identity.hex())
            return

        status = protocol.parse_status(payload)
        known = identity.hex() in self.registry
        device = self.registry.update(identity, status)

        if not known:
            logger.info("device %s connected (%s)", device.device_id[:12], device.label)

        await self._emit(
            {
                "type": "update",
                "device": device.snapshot(self.config.stale_after),
                "new": not known,
            }
        )

    # -- sending -----------------------------------------------------------

    async def send_command(self, device_id: str, cmd: str) -> None:
        """Queue a Start/Stop command for a device and wait for the send.

        Raises :class:`CommandRejected` if the broker is read-only, the device
        is unknown, or ZeroMQ cannot reach the peer.
        """
        if self.config.read_only:
            raise CommandRejected("the broker is running in read-only mode")

        if cmd not in protocol.COMMANDS:
            raise CommandRejected(f"unknown command {cmd!r}")

        device = self.registry.get(device_id)
        if device is None:
            raise CommandRejected("no such device")

        if self._outbox is None:
            raise CommandRejected("the broker is not running")

        loop = asyncio.get_running_loop()
        done: asyncio.Future = loop.create_future()
        await self._outbox.put((device.identity, cmd, done))

        try:
            await done
        except CommandRejected as exc:
            self.registry.record_command(device_id, cmd, False, str(exc))
            await self._emit(
                {
                    "type": "command",
                    "device_id": device_id,
                    "cmd": cmd,
                    "accepted": False,
                    "detail": str(exc),
                }
            )
            raise

        self.registry.record_command(device_id, cmd, True)
        logger.info("sent %s to device %s", cmd, device_id[:12])
        await self._emit(
            {
                "type": "command",
                "device_id": device_id,
                "cmd": cmd,
                "accepted": True,
                "detail": "",
            }
        )

    async def _send_loop(self) -> None:
        assert self._socket is not None
        assert self._outbox is not None

        while True:
            identity, cmd, done = await self._outbox.get()

            try:
                await self._socket.send_multipart(
                    [identity, protocol.FRAME_COMMAND, protocol.build_command(cmd)]
                )
            except zmq.ZMQError as exc:
                # EHOSTUNREACH means ROUTER_MANDATORY found no peer with that
                # identity: the device reconnected (new identity) or went away.
                reason = (
                    "the device is no longer connected"
                    if exc.errno == zmq.EHOSTUNREACH
                    else f"ZeroMQ error: {exc}"
                )
                if not done.done():
                    done.set_exception(CommandRejected(reason))
            except Exception as exc:
                if not done.done():
                    done.set_exception(CommandRejected(str(exc)))
            else:
                if not done.done():
                    done.set_result(None)

    # -- housekeeping ------------------------------------------------------

    async def _sweep_loop(self) -> None:
        while True:
            await asyncio.sleep(SWEEP_INTERVAL)

            for device_id in self.registry.prune():
                logger.info("device %s dropped (silent for %.0f s)",
                            device_id[:12], self.config.prune_after)
                await self._emit({"type": "device_gone", "device_id": device_id})

            # A tick lets the dashboard age its "last seen" counters and grey
            # out stale devices without the device having to send anything.
            await self._emit(
                {
                    "type": "tick",
                    "now": time.time(),
                    "devices": self.registry.snapshot(),
                }
            )

    # -- introspection -----------------------------------------------------

    def info(self) -> Dict[str, Any]:
        return {
            "endpoint": self.endpoint,
            "read_only": self.config.read_only,
            "status_interval": self.config.status_interval,
            "stale_after": self.config.stale_after,
            "prune_after": self.config.prune_after,
            "history_length": self.config.history_length,
            "device_count": len(self.registry),
            "unknown_messages": self.unknown_messages,
            "started_at": self.started_at,
            "status_fields": list(protocol.STATUS_FIELD_NAMES),
        }
