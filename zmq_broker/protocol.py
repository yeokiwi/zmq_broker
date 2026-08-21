"""Wire protocol of the Circle ``sample/51-elmoplatinumzmq`` ZeroMQ client.

Everything in here mirrors the device side, so that the broker speaks exactly
what the Raspberry Pi expects and decodes exactly what it sends:

* framing and command bodies -> ``zmqclient.cpp``
* status JSON field names    -> ``CZeroMQClient::BuildStatusJSON()``
* status/controlword decoding-> ``elmo_core1.cpp``
* identity constants         -> ``elmo_core1.h``

The device is a ZMTP 3.0 DEALER which *connects*; this package is the ROUTER
which *binds*.  Two "topics" are multiplexed over that one connection, tagged
by the first frame::

    ["status",  <JSON>]     device -> broker, every 500 ms
    ["command", <JSON>]     broker -> device, {"cmd":"start"} / {"cmd":"stop"}

At a ROUTER socket the device's ZMTP identity is prepended on receive and has
to be prepended on send, so the frames on our side are
``[identity, b"status", payload]`` and ``[identity, b"command", payload]``.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Tuple

#: First frame of a message published by the device.
FRAME_STATUS = b"status"

#: First frame of a message the broker sends to the device.  ``ReceiveCommands()``
#: compares this frame byte for byte, so it must not carry any padding.
FRAME_COMMAND = b"command"

#: ``ZMTP_MAX_FRAMES`` in zmtp.h - the device drops anything longer.
MAX_FRAMES = 4

#: Commands understood by ``CZeroMQClient::HandleCommandMessage()``.  It scans
#: for the literal substring ``"cmd"`` and then for ``"start"`` / ``"stop"``,
#: so the exact spelling below matters more than the JSON structure.
CMD_START = "start"
CMD_STOP = "stop"
COMMANDS = (CMD_START, CMD_STOP)

# Identity of an Elmo Platinum drive (elmo_core1.h).  Used for display only:
# the sample drives an unrecognized slave anyway, this is not a safety check.
ELMO_VENDOR_ID = 0x0000009A
ELMO_PLATINUM_PRODUCT_CODE = 0x00100002          # standard firmware
ELMO_PLATINUM_SAFETY_PRODUCT_CODE = 0x01100002   # safety firmware

# CiA 402 statusword patterns, copied from elmo_core1.cpp.
SW_MASK_6BIT = 0x006F
SW_MASK_4BIT = 0x004F
SW_NOT_READY_TO_SWITCH_ON = 0x0000
SW_SWITCH_ON_DISABLED = 0x0040
SW_READY_TO_SWITCH_ON = 0x0021
SW_SWITCHED_ON = 0x0023
SW_OPERATION_ENABLED = 0x0027
SW_FAULT = 0x0008
SW_FAULT_REACTION_ACTIVE = 0x000F
SW_QUICK_STOP_ACTIVE = 0x0007
SW_FAULT_BIT = 1 << 3

# Controlwords written by the sample.
CW_SHUTDOWN = 0x0006
CW_SWITCH_ON = 0x0007
CW_ENABLE_OPERATION = 0x000F
CW_FAULT_RESET = 0x0080

CONTROLWORD_NAMES = {
    CW_SHUTDOWN: "Shutdown",
    CW_SWITCH_ON: "Switch On",
    CW_ENABLE_OPERATION: "Enable Operation",
    CW_FAULT_RESET: "Fault Reset",
}

# The strings CElmoPlatinumCore1Master::GetMasterStateString() can produce.
MASTER_STATES = (
    "Initializing",
    "No link",
    "No slaves found",
    "PRE_OP",
    "SAFE_OP",
    "OPERATIONAL",
    "Error",
    "Unknown",
)

# ... and GetDriveStateString().
DRIVE_STATES = (
    "Not ready to switch on",
    "Switch on disabled",
    "Ready to switch on",
    "Switched on",
    "Operation enabled",
    "Quick stop active",
    "Fault reaction active",
    "Fault",
    "Unknown",
)

#: Severity of each CiA 402 state, used by the dashboard to colour the state
#: pill without duplicating the state list in JavaScript.
DRIVE_STATE_SEVERITY = {
    "Not ready to switch on": "idle",
    "Switch on disabled": "idle",
    "Ready to switch on": "idle",
    "Switched on": "transitional",
    "Operation enabled": "live",
    "Quick stop active": "warning",
    "Fault reaction active": "fault",
    "Fault": "fault",
    "Unknown": "unknown",
}

MASTER_STATE_SEVERITY = {
    "Initializing": "transitional",
    "No link": "fault",
    "No slaves found": "warning",
    "PRE_OP": "transitional",
    "SAFE_OP": "transitional",
    "OPERATIONAL": "live",
    "Error": "fault",
    "Unknown": "unknown",
}

#: Every field of ``BuildStatusJSON()``, with the type it is coerced to and the
#: value substituted when the device omits it.  Kept in the order the device
#: writes them, so the dashboard's raw table matches the C++ source.
STATUS_FIELDS: Tuple[Tuple[str, type, Any], ...] = (
    ("state", str, "Unknown"),
    ("interface", str, ""),
    ("mac", str, ""),
    ("linkspeed", str, ""),
    ("linkup", bool, False),
    ("slavefound", bool, False),
    ("slavename", str, ""),
    ("vendor", int, 0),
    ("product", int, 0),
    ("iselmoplatinum", bool, False),
    ("drivestate", str, "Unknown"),
    ("statusword", int, 0),
    ("controlword", int, 0),
    ("actualvelocity", int, 0),
    ("targetvelocity", int, 0),
    ("armed", bool, False),
    ("wkc", int, 0),
    ("expectedwkc", int, 0),
    ("cycletime", int, 0),
    ("cycles", int, 0),
    ("wkcerrors", int, 0),
    ("opseconds", int, 0),
    ("error", str, ""),
)

STATUS_FIELD_NAMES = tuple(name for name, _type, _default in STATUS_FIELDS)


def build_command(cmd: str) -> bytes:
    """Serialize a command body the way the device's scanner expects it.

    ``HandleCommandMessage()`` looks for ``"cmd"`` and then for ``"start"`` or
    ``"stop"`` *after* it, so the key has to come first and no whitespace may
    separate the quotes from the words.
    """
    if cmd not in COMMANDS:
        raise ValueError(f"unknown command {cmd!r}, expected one of {COMMANDS}")

    return json.dumps({"cmd": cmd}, separators=(",", ":")).encode("utf-8")


def _coerce(value: Any, want: type, default: Any) -> Any:
    """Force a JSON value into the type the field is declared with."""
    if isinstance(value, want) and not (want is int and isinstance(value, bool)):
        return value

    try:
        if want is bool:
            if isinstance(value, str):
                return value.strip().lower() in ("true", "1", "yes")
            return bool(value)
        if want is int:
            if isinstance(value, bool):
                return int(value)
            if isinstance(value, str):
                return int(value.strip(), 0)
            return int(value)
        return str(value)
    except (TypeError, ValueError):
        return default


def parse_status(raw: bytes) -> Dict[str, Any]:
    """Turn a status payload into a normalized dict.

    Never raises: a device sending a truncated or malformed body should show up
    on the dashboard as a broken device, not take the broker down.  On failure
    the result carries ``parse_error`` and the undecodable text in ``raw``.
    """
    result: Dict[str, Any] = {name: default for name, _type, default in STATUS_FIELDS}

    try:
        decoded = json.loads(raw.decode("utf-8", errors="replace"))
    except (ValueError, UnicodeDecodeError) as exc:
        result["parse_error"] = str(exc)
        result["raw"] = raw.decode("utf-8", errors="replace")[:512]
        return result

    if not isinstance(decoded, dict):
        result["parse_error"] = f"expected a JSON object, got {type(decoded).__name__}"
        result["raw"] = raw.decode("utf-8", errors="replace")[:512]
        return result

    for name, want, default in STATUS_FIELDS:
        if name in decoded:
            result[name] = _coerce(decoded[name], want, default)

    # Keep anything a newer device firmware might add, so the dashboard's raw
    # table stays useful without a broker update.
    extra = {k: v for k, v in decoded.items() if k not in result}
    if extra:
        result["extra"] = extra

    return result


def cia402_state_from_statusword(statusword: int) -> str:
    """Mirror of ``CElmoPlatinumCore1Master::DecodeStatusWord()``.

    Lets the dashboard flag a device whose reported ``drivestate`` string
    disagrees with the statusword it sent in the same message.
    """
    statusword &= 0xFFFF

    if (statusword & SW_MASK_4BIT) == SW_FAULT_REACTION_ACTIVE:
        return "Fault reaction active"

    if statusword & SW_FAULT_BIT:
        if (statusword & SW_MASK_4BIT) == SW_FAULT:
            return "Fault"

    six = statusword & SW_MASK_6BIT
    by_pattern = {
        SW_NOT_READY_TO_SWITCH_ON: "Not ready to switch on",
        SW_SWITCH_ON_DISABLED: "Switch on disabled",
        SW_READY_TO_SWITCH_ON: "Ready to switch on",
        SW_SWITCHED_ON: "Switched on",
        SW_OPERATION_ENABLED: "Operation enabled",
        SW_QUICK_STOP_ACTIVE: "Quick stop active",
    }
    if six in by_pattern:
        return by_pattern[six]

    if (statusword & SW_MASK_4BIT) == SW_SWITCH_ON_DISABLED:
        return "Switch on disabled"

    return "Unknown"


#: CiA 402 statusword (object 0x6041) bits.  ``(bit, label)``; bit 8 and bits
#: 12..15 are manufacturer specific and are shown as raw bits only.
STATUSWORD_BITS: Tuple[Tuple[int, str], ...] = (
    (0, "Ready to switch on"),
    (1, "Switched on"),
    (2, "Operation enabled"),
    (3, "Fault"),
    (4, "Voltage enabled"),
    (5, "Quick stop"),
    (6, "Switch on disabled"),
    (7, "Warning"),
    (9, "Remote"),
    (10, "Target reached"),
    (11, "Internal limit active"),
)

#: CiA 402 controlword (object 0x6040) bits.
CONTROLWORD_BITS: Tuple[Tuple[int, str], ...] = (
    (0, "Switch on"),
    (1, "Enable voltage"),
    (2, "Quick stop"),
    (3, "Enable operation"),
    (7, "Fault reset"),
    (8, "Halt"),
)


def _decode_bits(word: int, table: Tuple[Tuple[int, str], ...]) -> List[Dict[str, Any]]:
    word &= 0xFFFF
    return [
        {"bit": bit, "label": label, "set": bool(word & (1 << bit))}
        for bit, label in table
    ]


def decode_statusword(statusword: int) -> List[Dict[str, Any]]:
    """Decode statusword 0x6041 into named bits for the dashboard.

    Note that bit 5 ("Quick stop") is active low in CiA 402: a set bit means
    quick stop is *not* requested.  The label is kept verbatim from the spec
    and the dashboard renders the raw bit value.
    """
    return _decode_bits(statusword, STATUSWORD_BITS)


def decode_controlword(controlword: int) -> List[Dict[str, Any]]:
    """Decode controlword 0x6040 into named bits for the dashboard."""
    return _decode_bits(controlword, CONTROLWORD_BITS)


def controlword_name(controlword: int) -> Optional[str]:
    """Name of the controlword, if it is one the sample writes."""
    return CONTROLWORD_NAMES.get(controlword & 0xFFFF)


def identify_vendor(vendor: int, product: int) -> str:
    """Human readable identity of the slave, from vendor and product code."""
    if vendor != ELMO_VENDOR_ID:
        return f"Unknown vendor 0x{vendor:X}"

    if product == ELMO_PLATINUM_PRODUCT_CODE:
        return "Elmo Platinum (standard firmware)"
    if product == ELMO_PLATINUM_SAFETY_PRODUCT_CODE:
        return "Elmo Platinum (safety firmware)"

    return f"Elmo Motion Control, unknown product 0x{product:X}"
