"""The wire format has to match the Circle sample byte for byte."""

import json

import pytest

from zmq_broker import protocol

# The exact status message CZeroMQClient::BuildStatusJSON() produces for the
# boot transcript in the sample's README ("Ready to switch on", disarmed).
SAMPLE_STATUS = (
    b'{"state":"OPERATIONAL","interface":"eth0","mac":"dc:a6:32:aa:bb:cc",'
    b'"linkspeed":"1000 Mbps full duplex","linkup":true,"slavefound":true,'
    b'"slavename":"EPD","vendor":154,"product":1048578,"iselmoplatinum":true,'
    b'"drivestate":"Ready to switch on","statusword":561,"controlword":6,'
    b'"actualvelocity":0,"targetvelocity":0,"armed":false,"wkc":3,'
    b'"expectedwkc":3,"cycletime":4000,"cycles":12345,"wkcerrors":0,'
    b'"opseconds":10,"error":""}'
)


def test_frame_names_match_the_device():
    # ReceiveCommands() compares the first frame with memcmp against a 7 byte
    # "command", and PublishStatus() sends a 6 byte "status".
    assert protocol.FRAME_STATUS == b"status"
    assert len(protocol.FRAME_STATUS) == 6
    assert protocol.FRAME_COMMAND == b"command"
    assert len(protocol.FRAME_COMMAND) == 7


@pytest.mark.parametrize("cmd", ["start", "stop"])
def test_build_command_survives_the_devices_substring_scan(cmd):
    """HandleCommandMessage() scans for "cmd" and then for "start"/"stop"."""
    body = protocol.build_command(cmd).decode()

    index = body.find('"cmd"')
    assert index >= 0
    assert f'"{cmd}"' in body[index:]

    other = "stop" if cmd == "start" else "start"
    assert f'"{other}"' not in body[index:]

    assert json.loads(body) == {"cmd": cmd}


def test_build_command_rejects_anything_else():
    with pytest.raises(ValueError):
        protocol.build_command("spin")


def test_parse_status_reads_the_samples_json():
    status = protocol.parse_status(SAMPLE_STATUS)

    assert status["state"] == "OPERATIONAL"
    assert status["drivestate"] == "Ready to switch on"
    assert status["statusword"] == 0x0231
    assert status["controlword"] == protocol.CW_SHUTDOWN
    assert status["vendor"] == protocol.ELMO_VENDOR_ID
    assert status["product"] == protocol.ELMO_PLATINUM_PRODUCT_CODE
    assert status["armed"] is False
    assert status["linkup"] is True
    assert set(status) == set(protocol.STATUS_FIELD_NAMES)


def test_parse_status_defaults_missing_fields():
    status = protocol.parse_status(b'{"state":"PRE_OP"}')

    assert status["state"] == "PRE_OP"
    assert status["statusword"] == 0
    assert status["armed"] is False
    assert status["error"] == ""
    assert "parse_error" not in status


def test_parse_status_keeps_unknown_fields():
    status = protocol.parse_status(b'{"state":"SAFE_OP","futurefield":42}')

    assert status["extra"] == {"futurefield": 42}


@pytest.mark.parametrize("raw", [b"", b"not json", b'{"state":', b"[1,2,3]", b"\xff\xfe"])
def test_parse_status_never_raises(raw):
    status = protocol.parse_status(raw)

    assert "parse_error" in status
    assert status["state"] == "Unknown"


def test_parse_status_coerces_wrong_types():
    status = protocol.parse_status(
        b'{"statusword":"0x0237","armed":"true","cycles":"99","wkc":3.0}'
    )

    assert status["statusword"] == 0x0237
    assert status["armed"] is True
    assert status["cycles"] == 99
    assert status["wkc"] == 3


@pytest.mark.parametrize(
    "statusword,expected",
    [
        # Every statusword the sample's README transcript shows.
        (0x0250, "Switch on disabled"),
        (0x0231, "Ready to switch on"),
        (0x0233, "Switched on"),
        (0x0237, "Operation enabled"),
        # ... and the remaining CiA 402 states.
        (0x0000, "Not ready to switch on"),
        (0x0007, "Quick stop active"),
        (0x0008, "Fault"),
        (0x000F, "Fault reaction active"),
        (0x0040, "Switch on disabled"),
    ],
)
def test_cia402_state_matches_the_devices_decoder(statusword, expected):
    assert protocol.cia402_state_from_statusword(statusword) == expected


def test_every_decoded_state_has_a_severity():
    for state in protocol.DRIVE_STATES:
        assert state in protocol.DRIVE_STATE_SEVERITY
    for state in protocol.MASTER_STATES:
        assert state in protocol.MASTER_STATE_SEVERITY


def test_operation_enabled_is_the_only_live_drive_state():
    live = [s for s, sev in protocol.DRIVE_STATE_SEVERITY.items() if sev == "live"]
    assert live == ["Operation enabled"]


def test_decode_statusword_of_operation_enabled():
    bits = {entry["label"]: entry["set"] for entry in protocol.decode_statusword(0x0237)}

    assert bits["Ready to switch on"] is True
    assert bits["Switched on"] is True
    assert bits["Operation enabled"] is True
    assert bits["Fault"] is False
    assert bits["Voltage enabled"] is True
    assert bits["Switch on disabled"] is False
    assert bits["Remote"] is True


def test_decode_controlword_of_enable_operation():
    bits = {entry["label"]: entry["set"]
            for entry in protocol.decode_controlword(protocol.CW_ENABLE_OPERATION)}

    assert bits["Switch on"] is True
    assert bits["Enable voltage"] is True
    assert bits["Quick stop"] is True
    assert bits["Enable operation"] is True
    assert bits["Fault reset"] is False


@pytest.mark.parametrize(
    "word,name",
    [
        (protocol.CW_SHUTDOWN, "Shutdown"),
        (protocol.CW_SWITCH_ON, "Switch On"),
        (protocol.CW_ENABLE_OPERATION, "Enable Operation"),
        (protocol.CW_FAULT_RESET, "Fault Reset"),
        (0x1234, None),
    ],
)
def test_controlword_name(word, name):
    assert protocol.controlword_name(word) == name


def test_identify_vendor():
    assert "Platinum" in protocol.identify_vendor(0x9A, 0x100002)
    assert "safety" in protocol.identify_vendor(0x9A, 0x01100002)
    assert "unknown product" in protocol.identify_vendor(0x9A, 0x1)
    assert "Unknown vendor" in protocol.identify_vendor(0x1234, 0x100002)
