"""Device bookkeeping: staleness, pruning and the bounded history."""

from zmq_broker.protocol import parse_status
from zmq_broker.registry import DeviceRegistry

IDENTITY = b"\x00\x8b\x45\x12"

STATUS = parse_status(
    b'{"state":"OPERATIONAL","interface":"eth0","mac":"dc:a6:32:aa:bb:cc",'
    b'"drivestate":"Operation enabled","statusword":567,"controlword":15,'
    b'"vendor":154,"product":1048578,"armed":true,"actualvelocity":2}'
)


def test_update_creates_then_reuses_a_device():
    registry = DeviceRegistry()

    first = registry.update(IDENTITY, STATUS, now=100.0)
    second = registry.update(IDENTITY, STATUS, now=100.5)

    assert first is second
    assert len(registry) == 1
    assert second.message_count == 2
    assert second.device_id == IDENTITY.hex()


def test_label_prefers_the_interface_and_mac():
    registry = DeviceRegistry()
    device = registry.update(IDENTITY, STATUS, now=100.0)

    assert device.label == "eth0 dc:a6:32:aa:bb:cc"


def test_label_falls_back_to_the_identity():
    registry = DeviceRegistry()
    device = registry.update(IDENTITY, parse_status(b"{}"), now=100.0)

    assert device.label.startswith("device ")


def test_snapshot_decodes_the_words():
    registry = DeviceRegistry()
    registry.update(IDENTITY, STATUS, now=100.0)

    decoded = registry.snapshot(now=100.0)[0]["decoded"]

    assert decoded["statusword_hex"] == "0x0237"
    assert decoded["controlword_hex"] == "0x000F"
    assert decoded["controlword_name"] == "Enable Operation"
    assert decoded["vendor_hex"] == "0x9A"
    assert decoded["drive_severity"] == "live"
    assert decoded["state_mismatch"] is False


def test_snapshot_flags_a_statusword_that_contradicts_the_state_string():
    registry = DeviceRegistry()
    # The device claims "Operation enabled" but sends a Fault statusword.
    registry.update(
        IDENTITY,
        parse_status(b'{"drivestate":"Operation enabled","statusword":8}'),
        now=100.0,
    )

    decoded = registry.snapshot(now=100.0)[0]["decoded"]

    assert decoded["statusword_state"] == "Fault"
    assert decoded["state_mismatch"] is True


def test_staleness_follows_the_configured_timeout():
    registry = DeviceRegistry(stale_after=1.5)
    registry.update(IDENTITY, STATUS, now=100.0)

    assert registry.snapshot(now=101.0)[0]["stale"] is False
    assert registry.snapshot(now=102.0)[0]["stale"] is True


def test_prune_drops_only_the_silent_devices():
    registry = DeviceRegistry(prune_after=10.0)
    registry.update(IDENTITY, STATUS, now=100.0)
    registry.update(b"\x99\x99", STATUS, now=105.0)

    gone = registry.prune(now=112.0)

    assert gone == [IDENTITY.hex()]
    assert len(registry) == 1
    assert registry.get(IDENTITY.hex()) is None


def test_history_is_bounded_and_carries_the_chart_fields():
    registry = DeviceRegistry(history_length=5)

    for i in range(20):
        registry.update(IDENTITY, STATUS, now=100.0 + i)

    history = registry.history(IDENTITY.hex())

    assert len(history) == 5
    assert history[-1]["t"] == 119.0
    assert history[-1]["actualvelocity"] == 2
    assert history[-1]["armed"] is True


def test_snapshot_keeps_a_stable_connection_order():
    registry = DeviceRegistry()
    registry.update(b"\x01", STATUS, now=100.0)
    registry.update(b"\x02", STATUS, now=101.0)

    assert [d["device_id"] for d in registry.snapshot(now=102.0)] == ["01", "02"]

    # A later status from the second device must not reshuffle the cards.
    registry.update(b"\x02", STATUS, now=103.0)

    assert [d["device_id"] for d in registry.snapshot(now=104.0)] == ["01", "02"]


def test_command_log_records_rejections():
    registry = DeviceRegistry()
    registry.update(IDENTITY, STATUS, now=100.0)

    registry.record_command(IDENTITY.hex(), "start", True, now=101.0)
    registry.record_command(IDENTITY.hex(), "stop", False, "gone", now=102.0)

    commands = registry.snapshot(now=103.0)[0]["commands"]

    assert [c["cmd"] for c in commands] == ["start", "stop"]
    assert commands[1]["accepted"] is False
    assert commands[1]["detail"] == "gone"


def test_record_command_ignores_an_unknown_device():
    registry = DeviceRegistry()

    registry.record_command("deadbeef", "start", True)  # must not raise
