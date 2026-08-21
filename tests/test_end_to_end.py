"""Broker and device over a real ZeroMQ socket pair.

These tests run the actual ROUTER, a real DEALER peer, and the HTTP layer, so
they cover the framing the Circle device relies on rather than a mock of it.
"""

import asyncio
import json

import httpx
import pytest
import zmq
import zmq.asyncio
from httpx import ASGITransport

from zmq_broker import protocol
from zmq_broker.app import create_app
from zmq_broker.config import BrokerConfig

STATUS_BODY = json.dumps(
    {
        "state": "OPERATIONAL",
        "interface": "eth0",
        "mac": "dc:a6:32:aa:bb:cc",
        "linkspeed": "1000 Mbps full duplex",
        "linkup": True,
        "slavefound": True,
        "slavename": "EPD",
        "vendor": protocol.ELMO_VENDOR_ID,
        "product": protocol.ELMO_PLATINUM_PRODUCT_CODE,
        "iselmoplatinum": True,
        "drivestate": "Ready to switch on",
        "statusword": 0x0231,
        "controlword": protocol.CW_SHUTDOWN,
        "actualvelocity": 0,
        "targetvelocity": 0,
        "armed": False,
        "wkc": 3,
        "expectedwkc": 3,
        "cycletime": 4000,
        "cycles": 1000,
        "wkcerrors": 0,
        "opseconds": 12,
        "error": "",
    },
    separators=(",", ":"),
).encode()


class Harness:
    """A running broker plus an HTTP client bound to it."""

    def __init__(self, app, client, router):
        self.app = app
        self.client = client
        self.router = router

    @property
    def endpoint(self) -> str:
        # The ROUTER binds to port 0; ask it which port it actually got.
        return self.router.endpoint.replace("0.0.0.0", "127.0.0.1")


async def _wait_for(predicate, timeout=5.0, interval=0.02):
    """Poll until ``predicate()`` is truthy, so tests never sleep blindly."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        result = predicate()
        if result:
            return result
        await asyncio.sleep(interval)
    raise AssertionError("timed out waiting for a condition")


@pytest.fixture
async def harness(request):
    config = BrokerConfig(
        zmq_bind="tcp://127.0.0.1:0",
        read_only=getattr(request, "param", {}).get("read_only", False),
        stale_after=0.3,
        prune_after=1.0,
    )
    app = create_app(config)

    transport = ASGITransport(app=app)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=transport,
                                     base_url="http://broker") as client:
            yield Harness(app, client, app.state.router)


@pytest.fixture
async def device(harness):
    """A DEALER peer speaking what sample/51-elmoplatinumzmq speaks."""
    ctx = zmq.asyncio.Context()
    socket = ctx.socket(zmq.DEALER)
    socket.setsockopt(zmq.LINGER, 0)
    socket.connect(harness.endpoint)
    try:
        yield socket
    finally:
        socket.close()
        ctx.term()


async def test_status_message_reaches_the_api(harness, device):
    await device.send_multipart([protocol.FRAME_STATUS, STATUS_BODY])

    await _wait_for(lambda: len(harness.router.registry) == 1)

    response = await harness.client.get("/api/devices")
    assert response.status_code == 200

    devices = response.json()["devices"]
    assert len(devices) == 1

    entry = devices[0]
    assert entry["label"] == "eth0 dc:a6:32:aa:bb:cc"
    assert entry["status"]["drivestate"] == "Ready to switch on"
    assert entry["status"]["cycletime"] == 4000
    assert entry["decoded"]["statusword_hex"] == "0x0231"
    assert entry["decoded"]["identification"].startswith("Elmo Platinum")
    assert entry["stale"] is False


async def test_command_reaches_the_device_with_the_expected_frames(harness, device):
    await device.send_multipart([protocol.FRAME_STATUS, STATUS_BODY])
    await _wait_for(lambda: len(harness.router.registry) == 1)

    device_id = harness.router.registry.snapshot()[0]["device_id"]

    response = await harness.client.post(
        f"/api/devices/{device_id}/command", json={"cmd": "start"}
    )
    assert response.status_code == 202
    assert response.json() == {"device_id": device_id, "cmd": "start", "sent": True}

    frames = await asyncio.wait_for(device.recv_multipart(), timeout=5.0)

    # The device's ROUTER peer strips the identity, so it sees exactly two
    # frames, and ReceiveCommands() insists on "command" first.
    assert len(frames) == 2
    assert frames[0] == b"command"
    assert json.loads(frames[1]) == {"cmd": "start"}


async def test_stop_command_round_trip(harness, device):
    await device.send_multipart([protocol.FRAME_STATUS, STATUS_BODY])
    await _wait_for(lambda: len(harness.router.registry) == 1)
    device_id = harness.router.registry.snapshot()[0]["device_id"]

    response = await harness.client.post(
        f"/api/devices/{device_id}/command", json={"cmd": "stop"}
    )
    assert response.status_code == 202

    frames = await asyncio.wait_for(device.recv_multipart(), timeout=5.0)
    assert frames[1] == b'{"cmd":"stop"}'

    commands = harness.router.registry.snapshot()[0]["commands"]
    assert commands[-1] == {"t": commands[-1]["t"], "cmd": "stop",
                            "accepted": True, "detail": ""}


async def test_unknown_device_is_a_404(harness):
    response = await harness.client.post(
        "/api/devices/deadbeef/command", json={"cmd": "start"}
    )
    assert response.status_code == 404


async def test_unknown_command_is_a_400(harness, device):
    await device.send_multipart([protocol.FRAME_STATUS, STATUS_BODY])
    await _wait_for(lambda: len(harness.router.registry) == 1)
    device_id = harness.router.registry.snapshot()[0]["device_id"]

    response = await harness.client.post(
        f"/api/devices/{device_id}/command", json={"cmd": "spin"}
    )
    assert response.status_code == 400


@pytest.mark.parametrize("harness", [{"read_only": True}], indirect=True)
async def test_read_only_refuses_commands(harness, device):
    await device.send_multipart([protocol.FRAME_STATUS, STATUS_BODY])
    await _wait_for(lambda: len(harness.router.registry) == 1)
    device_id = harness.router.registry.snapshot()[0]["device_id"]

    response = await harness.client.post(
        f"/api/devices/{device_id}/command", json={"cmd": "start"}
    )
    assert response.status_code == 409
    assert "read-only" in response.json()["detail"]

    config = (await harness.client.get("/api/config")).json()
    assert config["read_only"] is True


async def test_non_status_topics_are_ignored(harness, device):
    await device.send_multipart([b"telemetry", b"{}"])
    await device.send_multipart([protocol.FRAME_STATUS, STATUS_BODY])

    await _wait_for(lambda: len(harness.router.registry) == 1)

    assert harness.router.unknown_messages == 1


async def test_malformed_status_shows_up_as_a_broken_device(harness, device):
    await device.send_multipart([protocol.FRAME_STATUS, b"{ this is not json"])

    await _wait_for(lambda: len(harness.router.registry) == 1)

    entry = (await harness.client.get("/api/devices")).json()["devices"][0]
    assert "parse_error" in entry["status"]
    assert entry["status"]["state"] == "Unknown"


async def test_device_detail_carries_the_history(harness, device):
    for _ in range(3):
        await device.send_multipart([protocol.FRAME_STATUS, STATUS_BODY])

    await _wait_for(
        lambda: harness.router.registry.snapshot()
        and harness.router.registry.snapshot()[0]["message_count"] == 3
    )
    device_id = harness.router.registry.snapshot()[0]["device_id"]

    detail = (await harness.client.get(f"/api/devices/{device_id}")).json()

    assert len(detail["history"]) == 3
    assert detail["history"][0]["actualvelocity"] == 0


async def test_a_departed_device_is_pruned(harness, device):
    await device.send_multipart([protocol.FRAME_STATUS, STATUS_BODY])
    await _wait_for(lambda: len(harness.router.registry) == 1)

    # prune_after is 1.0 s in the harness, the sweep runs once a second.
    await _wait_for(lambda: len(harness.router.registry) == 0, timeout=6.0)

    assert (await harness.client.get("/api/devices")).json()["devices"] == []


async def test_websocket_pushes_snapshot_and_updates(harness, device):
    # A websocket client would need its own event loop, so subscribe to the
    # router the same way the hub does and assert on what gets fanned out.
    received = []

    async def listener(event):
        received.append(event)

    harness.router.add_listener(listener)
    try:
        await device.send_multipart([protocol.FRAME_STATUS, STATUS_BODY])
        await _wait_for(lambda: any(e["type"] == "update" for e in received))
    finally:
        harness.router.remove_listener(listener)

    update = next(e for e in received if e["type"] == "update")
    assert update["new"] is True
    assert update["device"]["status"]["state"] == "OPERATIONAL"


async def test_websocket_endpoint_serves_a_snapshot(harness, device):
    await device.send_multipart([protocol.FRAME_STATUS, STATUS_BODY])
    await _wait_for(lambda: len(harness.router.registry) == 1)

    from starlette.testclient import TestClient

    with TestClient(harness.app) as client:
        # The lifespan is already running from the fixture; TestClient starts
        # a second one, which binds another ROUTER on a fresh ephemeral port.
        with client.websocket_connect("/ws") as ws:
            message = ws.receive_json()
            assert message["type"] == "snapshot"
            assert "config" in message
            assert isinstance(message["devices"], list)


async def test_the_simulator_interoperates_with_the_broker(harness):
    """tools/fake_device.py has to walk the CiA 402 ladder for real."""
    import sys
    import threading
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tools"))
    from fake_device import run_device

    stop = threading.Event()
    thread = threading.Thread(
        target=run_device,
        kwargs=dict(endpoint=harness.endpoint, interval=0.1, stop_event=stop),
        daemon=True,
    )
    thread.start()

    try:
        await _wait_for(lambda: len(harness.router.registry) == 1, timeout=10.0)
        device_id = harness.router.registry.snapshot()[0]["device_id"]

        def drive_state():
            snapshot = harness.router.registry.get(device_id)
            return snapshot.status.get("drivestate") if snapshot else None

        await _wait_for(lambda: drive_state() == "Ready to switch on", timeout=10.0)

        response = await harness.client.post(
            f"/api/devices/{device_id}/command", json={"cmd": "start"}
        )
        assert response.status_code == 202

        await _wait_for(lambda: drive_state() == "Operation enabled", timeout=10.0)
        armed = harness.router.registry.get(device_id).status
        assert armed["armed"] is True
        assert armed["statusword"] == 0x0237
        assert armed["targetvelocity"] == 0

        assert (
            await harness.client.post(
                f"/api/devices/{device_id}/command", json={"cmd": "stop"}
            )
        ).status_code == 202

        await _wait_for(lambda: drive_state() == "Ready to switch on", timeout=10.0)
        assert harness.router.registry.get(device_id).status["armed"] is False
    finally:
        stop.set()
        thread.join(timeout=5.0)
