"""In-memory registry of the devices connected to the broker.

A device is identified by its ZMTP identity.  The Circle client sends a READY
command without an ``Identity`` property (see ``CZMTPConnection::Handshake()``),
so libzmq assigns a fresh random identity on every reconnect; the registry
therefore also carries a human readable label derived from the status payload
and prunes identities that stopped sending.
"""

from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Optional

from . import protocol


@dataclass
class Device:
    """One connected Raspberry Pi / Elmo drive."""

    device_id: str                  # ZMTP identity, hex encoded
    identity: bytes
    first_seen: float
    last_seen: float
    message_count: int = 0
    status: Dict[str, Any] = field(default_factory=dict)
    history: Deque[Dict[str, Any]] = field(default_factory=deque)

    #: Commands accepted for this device since it connected, newest last.
    command_log: Deque[Dict[str, Any]] = field(default_factory=lambda: deque(maxlen=20))

    @property
    def label(self) -> str:
        """Short name for the device, best effort.

        The MAC address of the EtherCAT interface is the most stable thing the
        device reports (the ZMTP identity changes on every reconnect), so it is
        preferred over the slave name.
        """
        mac = self.status.get("mac") or ""
        interface = self.status.get("interface") or ""
        if mac and interface:
            return f"{interface} {mac}"
        if mac:
            return mac
        if interface:
            return interface

        slave = self.status.get("slavename") or ""
        if slave:
            return slave

        return f"device {self.device_id[:8]}"

    def age(self, now: Optional[float] = None) -> float:
        """Seconds since the last status message."""
        return (time.time() if now is None else now) - self.last_seen

    def is_stale(self, stale_after: float, now: Optional[float] = None) -> bool:
        return self.age(now) > stale_after

    def snapshot(self, stale_after: float, now: Optional[float] = None) -> Dict[str, Any]:
        """JSON-serializable view of the device, without the history."""
        now = time.time() if now is None else now
        status = self.status

        statusword = int(status.get("statusword", 0))
        controlword = int(status.get("controlword", 0))
        drivestate = str(status.get("drivestate", "Unknown"))
        decoded_state = protocol.cia402_state_from_statusword(statusword)

        return {
            "device_id": self.device_id,
            "label": self.label,
            "first_seen": self.first_seen,
            "last_seen": self.last_seen,
            "age": now - self.last_seen,
            "stale": self.is_stale(stale_after, now),
            "message_count": self.message_count,
            "status": status,
            "decoded": {
                "statusword_hex": f"0x{statusword:04X}",
                "controlword_hex": f"0x{controlword:04X}",
                "statusword_bits": protocol.decode_statusword(statusword),
                "controlword_bits": protocol.decode_controlword(controlword),
                "controlword_name": protocol.controlword_name(controlword),
                "vendor_hex": f"0x{int(status.get('vendor', 0)):X}",
                "product_hex": f"0x{int(status.get('product', 0)):X}",
                "identification": protocol.identify_vendor(
                    int(status.get("vendor", 0)), int(status.get("product", 0))
                ),
                "drive_severity": protocol.DRIVE_STATE_SEVERITY.get(drivestate, "unknown"),
                "master_severity": protocol.MASTER_STATE_SEVERITY.get(
                    str(status.get("state", "Unknown")), "unknown"
                ),
                # The device decodes the statusword itself; a mismatch means the
                # two halves of its status message disagree and is worth showing.
                "statusword_state": decoded_state,
                "state_mismatch": bool(status) and decoded_state != drivestate,
            },
            "commands": list(self.command_log),
        }


class DeviceRegistry:
    """Tracks every device that has published a status message."""

    def __init__(self, stale_after: float = 1.5, prune_after: float = 120.0,
                 history_length: int = 600) -> None:
        self._devices: Dict[str, Device] = {}
        self.stale_after = stale_after
        self.prune_after = prune_after
        self.history_length = history_length

    def __len__(self) -> int:
        return len(self._devices)

    def __contains__(self, device_id: object) -> bool:
        return device_id in self._devices

    def get(self, device_id: str) -> Optional[Device]:
        return self._devices.get(device_id)

    def update(self, identity: bytes, status: Dict[str, Any],
               now: Optional[float] = None) -> Device:
        """Record a status message, creating the device if it is new."""
        now = time.time() if now is None else now
        device_id = identity.hex()

        device = self._devices.get(device_id)
        if device is None:
            device = Device(
                device_id=device_id,
                identity=identity,
                first_seen=now,
                last_seen=now,
                history=deque(maxlen=self.history_length),
            )
            self._devices[device_id] = device

        device.last_seen = now
        device.message_count += 1
        device.status = status

        # Only the few numbers the velocity chart and the counters plot need,
        # so a long-running broker does not hold on to hundreds of full status
        # dicts per device.
        device.history.append(
            {
                "t": now,
                "actualvelocity": int(status.get("actualvelocity", 0)),
                "targetvelocity": int(status.get("targetvelocity", 0)),
                "statusword": int(status.get("statusword", 0)),
                "armed": bool(status.get("armed", False)),
                "wkcerrors": int(status.get("wkcerrors", 0)),
            }
        )

        return device

    def record_command(self, device_id: str, cmd: str, accepted: bool,
                       detail: str = "", now: Optional[float] = None) -> None:
        device = self._devices.get(device_id)
        if device is None:
            return

        device.command_log.append(
            {
                "t": time.time() if now is None else now,
                "cmd": cmd,
                "accepted": accepted,
                "detail": detail,
            }
        )

    def prune(self, now: Optional[float] = None) -> List[str]:
        """Drop devices that stopped sending, return their ids."""
        now = time.time() if now is None else now

        gone = [
            device_id
            for device_id, device in self._devices.items()
            if now - device.last_seen > self.prune_after
        ]
        for device_id in gone:
            del self._devices[device_id]

        return gone

    def snapshot(self, now: Optional[float] = None) -> List[Dict[str, Any]]:
        """All devices, in the order they connected.

        Connection order rather than "most recent first": the dashboard renders
        this list twice a second, and re-sorting it by last_seen would make the
        cards swap places under the operator's cursor.
        """
        now = time.time() if now is None else now

        return [
            device.snapshot(self.stale_after, now)
            for device in sorted(self._devices.values(), key=lambda d: d.first_seen)
        ]

    def history(self, device_id: str) -> List[Dict[str, Any]]:
        device = self._devices.get(device_id)
        return list(device.history) if device is not None else []
