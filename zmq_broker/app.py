"""HTTP and WebSocket front end of the broker."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from . import protocol
from .config import BrokerConfig
from .router import CommandRejected, ElmoRouter

logger = logging.getLogger(__name__)

STATIC_DIR = Path(__file__).parent / "static"


class WebSocketHub:
    """Fans router events out to every connected browser."""

    def __init__(self) -> None:
        self._clients: Set[WebSocket] = set()
        self._lock = asyncio.Lock()

    async def add(self, websocket: WebSocket) -> None:
        async with self._lock:
            self._clients.add(websocket)

    async def discard(self, websocket: WebSocket) -> None:
        async with self._lock:
            self._clients.discard(websocket)

    async def broadcast(self, event: Dict[str, Any]) -> None:
        async with self._lock:
            clients = list(self._clients)

        dead: List[WebSocket] = []
        for client in clients:
            try:
                await client.send_json(event)
            except Exception:
                dead.append(client)

        if dead:
            async with self._lock:
                for client in dead:
                    self._clients.discard(client)

    def __len__(self) -> int:
        return len(self._clients)


def create_app(config: Optional[BrokerConfig] = None) -> FastAPI:
    """Build the FastAPI application around a broker configuration."""
    config = config or BrokerConfig()
    router = ElmoRouter(config)
    hub = WebSocketHub()

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        router.add_listener(hub.broadcast)
        await router.start()
        try:
            yield
        finally:
            router.remove_listener(hub.broadcast)
            await router.stop()

    app = FastAPI(
        title="Elmo Platinum ZeroMQ broker",
        description=(
            "ROUTER broker and dashboard for Circle's sample/51-elmoplatinumzmq "
            "EtherCAT/CiA 402 drive controller."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )

    # Handy for tests and for anything that wants to drive the broker directly.
    app.state.config = config
    app.state.router = router
    app.state.hub = hub

    @app.get("/api/config")
    async def get_config() -> Dict[str, Any]:
        """Everything the dashboard needs to render itself correctly."""
        info = router.info()
        info["websocket_clients"] = len(hub)
        info["commands"] = list(protocol.COMMANDS)
        return info

    @app.get("/api/devices")
    async def list_devices() -> Dict[str, Any]:
        return {"devices": router.registry.snapshot()}

    @app.get("/api/devices/{device_id}")
    async def get_device(device_id: str) -> Dict[str, Any]:
        device = router.registry.get(device_id)
        if device is None:
            raise HTTPException(status_code=404, detail="no such device")

        snapshot = device.snapshot(config.stale_after)
        snapshot["history"] = router.registry.history(device_id)
        return snapshot

    @app.post("/api/devices/{device_id}/command", status_code=202)
    async def post_command(device_id: str, body: Dict[str, Any]) -> Dict[str, Any]:
        """Arm (``start``) or disarm (``stop``) the drive.

        ``start`` enables the drive's power stage.  The sample never commands a
        non-zero velocity, but an armed drive is live - the dashboard asks for
        confirmation before it calls this.
        """
        cmd = str(body.get("cmd", "")).strip().lower()
        if cmd not in protocol.COMMANDS:
            raise HTTPException(
                status_code=400,
                detail=f"cmd must be one of {list(protocol.COMMANDS)}",
            )

        if router.registry.get(device_id) is None:
            raise HTTPException(status_code=404, detail="no such device")

        try:
            await router.send_command(device_id, cmd)
        except CommandRejected as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

        return {"device_id": device_id, "cmd": cmd, "sent": True}

    @app.websocket("/ws")
    async def websocket_endpoint(websocket: WebSocket) -> None:
        await websocket.accept()
        await hub.add(websocket)

        try:
            await websocket.send_json(
                {
                    "type": "snapshot",
                    "config": router.info(),
                    "devices": router.registry.snapshot(),
                }
            )

            # The dashboard sends commands over HTTP, not here; reading keeps
            # the connection alive and notices when the browser goes away.
            while True:
                await websocket.receive_text()
        except WebSocketDisconnect:
            pass
        except Exception:
            logger.debug("websocket failed", exc_info=True)
        finally:
            await hub.discard(websocket)

    if STATIC_DIR.is_dir():
        @app.get("/", include_in_schema=False)
        async def index() -> FileResponse:
            return FileResponse(STATIC_DIR / "index.html")

        app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
    else:  # pragma: no cover - only if the package was installed incompletely
        @app.get("/", include_in_schema=False)
        async def index_missing() -> JSONResponse:
            return JSONResponse(
                {"detail": "static assets are missing from the installation"},
                status_code=500,
            )

    return app
