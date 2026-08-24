#!/usr/bin/env python3
"""Simulated Elmo Platinum device, standing in for the Circle sample.

Speaks the same side of the protocol as ``sample/51-elmoplatinumzmq``'s
``CZeroMQClient``: a DEALER which connects to the broker's ROUTER, publishes
``["status", <JSON>]`` every 500 ms and reacts to ``["command", <JSON>]`` by
walking the CiA 402 enable ladder.

The statuswords and controlwords below are the ones from the sample's README
transcript, so the dashboard shows exactly what real hardware would produce:

    Switch on disabled  0x0250   controlword Shutdown         0x0006
    Ready to switch on  0x0231   controlword Shutdown         0x0006
    Switched on         0x0233   controlword Switch On        0x0007
    Operation enabled   0x0237   controlword Enable Operation 0x000F

By default the transport is ``pyzmq``, which keeps the broker honest against a
standard libzmq peer. ``--circle-socket`` swaps in ``tools/circle_zmtp.py``
instead: a raw-socket re-implementation of the sample's own ZMTP client,
including the Circle socket behaviour that makes an unpatched device fail the
handshake against a broker which packs its writes the way libzmq does. Use it to
check that the broker's compatibility mode really works.

Usage:
    python tools/fake_device.py                       # one device on :5555
    python tools/fake_device.py --count 3             # three devices
    python tools/fake_device.py --fault               # start out in Fault
    python tools/fake_device.py --drop 20             # disconnect every 20 s
    python tools/fake_device.py --circle-socket       # speak like the firmware
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, Optional

import zmq

# Allow running straight from a checkout, without installing the package.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from zmq_broker import protocol  # noqa: E402

from circle_zmtp import (  # noqa: E402
    ConnectionLost,
    HandshakeFailed,
    connect as circle_connect,
)

logger = logging.getLogger("fake-device")

# CiA 402 ladder, as the sample's CyclicProcess() walks it.
SW_SWITCH_ON_DISABLED = 0x0250
SW_READY_TO_SWITCH_ON = 0x0231
SW_SWITCHED_ON = 0x0233
SW_OPERATION_ENABLED = 0x0237
SW_FAULT = 0x0218

LADDER = [
    (SW_SWITCH_ON_DISABLED, protocol.CW_SHUTDOWN),
    (SW_READY_TO_SWITCH_ON, protocol.CW_SHUTDOWN),
    (SW_SWITCHED_ON, protocol.CW_SWITCH_ON),
    (SW_OPERATION_ENABLED, protocol.CW_ENABLE_OPERATION),
]


class FakeDrive:
    """The CiA 402 half: state, statusword, controlword and arm intent."""

    def __init__(self, faulted: bool = False, slave: bool = True) -> None:
        self.armed = False
        self.faulted = faulted
        self.slave_present = slave
        # The real drive boots disarmed and settles at "Ready to switch on".
        self.rung = 1 if slave else 0
        self.cycles = 0
        self.wkc_errors = 0
        self.operational_since = time.time()

    def step(self) -> None:
        """Advance one cycle of the drive's own state machine."""
        self.cycles += 250  # 250 EtherCAT cycles per 500 ms at 4000 us

        if not self.slave_present:
            self.rung = 0
            return

        if self.faulted:
            # The sample commands Fault Reset every cycle while faulted, so the
            # drive recovers after a moment and lands back at the bottom rung.
            self.faulted = False
            self.rung = 0
            return

        target = 3 if self.armed else 1
        if self.rung < target:
            self.rung += 1
        elif self.rung > target:
            # Disarming is a single Shutdown, not a walk back down the ladder.
            self.rung = target

    @property
    def statusword(self) -> int:
        if self.faulted:
            return SW_FAULT
        return LADDER[self.rung][0]

    @property
    def controlword(self) -> int:
        if self.faulted:
            return protocol.CW_FAULT_RESET
        if self.armed and self.rung >= 2:
            return LADDER[self.rung][1]
        return protocol.CW_SHUTDOWN if self.rung <= 1 else LADDER[self.rung][1]

    @property
    def drive_state(self) -> str:
        return protocol.cia402_state_from_statusword(self.statusword)

    def handle(self, cmd: str) -> None:
        if cmd == protocol.CMD_START:
            logger.info("Received Start command (arm)")
            self.armed = True
        elif cmd == protocol.CMD_STOP:
            logger.info("Received Stop command (disarm)")
            self.armed = False


def build_status(drive: FakeDrive, index: int, cycle_time_us: int) -> Dict[str, Any]:
    """Produce the exact 23 fields of ``CZeroMQClient::BuildStatusJSON()``."""
    if not drive.slave_present:
        master_state = "No slaves found"
    elif drive.faulted:
        master_state = "OPERATIONAL"
    else:
        master_state = "OPERATIONAL"

    return {
        "state": master_state,
        "interface": "eth0",
        "mac": f"dc:a6:32:00:00:{index:02x}",
        "linkspeed": "1000 Mbps full duplex",
        "linkup": True,
        "slavefound": drive.slave_present,
        "slavename": "EPD" if drive.slave_present else "",
        "vendor": protocol.ELMO_VENDOR_ID if drive.slave_present else 0,
        "product": protocol.ELMO_PLATINUM_PRODUCT_CODE if drive.slave_present else 0,
        "iselmoplatinum": drive.slave_present,
        "drivestate": drive.drive_state,
        "statusword": drive.statusword,
        "controlword": drive.controlword,
        # The sample never commands motion, but a real drive's measured
        # velocity dithers around zero, and an armed one dithers a little more.
        "actualvelocity": random.randint(-3, 3) if drive.armed else random.randint(-1, 1),
        "targetvelocity": 0,
        "armed": drive.armed,
        "wkc": 3 if drive.slave_present else 0,
        "expectedwkc": 3,
        "cycletime": cycle_time_us,
        "cycles": drive.cycles,
        "wkcerrors": drive.wkc_errors,
        "opseconds": int(time.time() - drive.operational_since),
        "error": "" if drive.slave_present else "No slaves found on the bus",
    }


def run_device(endpoint: str, index: int = 0, interval: float = 0.5,
               cycle_time_us: int = 4000, faulted: bool = False,
               slave: bool = True, drop_after: Optional[float] = None,
               stop_event: Optional[threading.Event] = None) -> None:
    """Run one simulated device until ``stop_event`` is set."""
    stop_event = stop_event or threading.Event()
    ctx = zmq.Context()

    while not stop_event.is_set():
        drive = FakeDrive(faulted=faulted, slave=slave)
        socket = ctx.socket(zmq.DEALER)
        socket.setsockopt(zmq.LINGER, 0)
        socket.connect(endpoint)
        logger.info("device %d connected to %s", index, endpoint)

        connected_at = time.time()
        next_status = time.time()

        try:
            while not stop_event.is_set():
                # Commands arrive without the identity frame: the broker's
                # ROUTER strips it before it reaches this DEALER.
                if socket.poll(timeout=20) & zmq.POLLIN:
                    frames = socket.recv_multipart()
                    if len(frames) >= 2 and frames[0] == protocol.FRAME_COMMAND:
                        try:
                            body = json.loads(frames[1].decode("utf-8"))
                        except ValueError:
                            logger.warning("Ignoring unrecognized command")
                            continue
                        cmd = str(body.get("cmd", "")).lower()
                        if cmd in protocol.COMMANDS:
                            drive.handle(cmd)
                        else:
                            logger.warning("Ignoring unrecognized command")

                now = time.time()
                if now >= next_status:
                    next_status = now + interval
                    drive.step()
                    payload = json.dumps(
                        build_status(drive, index, cycle_time_us),
                        separators=(",", ":"),
                    ).encode("utf-8")
                    socket.send_multipart([protocol.FRAME_STATUS, payload])

                if drop_after is not None and now - connected_at >= drop_after:
                    logger.info("device %d dropping the connection", index)
                    break
        finally:
            socket.close()

        if drop_after is None:
            break

        stop_event.wait(2.0)

    ctx.term()


def run_circle_device(endpoint: str, index: int = 0, interval: float = 0.5,
                      cycle_time_us: int = 4000, faulted: bool = False,
                      slave: bool = True, drop_after: Optional[float] = None,
                      stop_event: Optional[threading.Event] = None) -> None:
    """Same device, but speaking the firmware's own ZMTP client.

    This is the transport that reproduces the reported hardware failure: against
    a broker without segmented writes the handshake times out exactly as the Pi
    reports it.
    """
    stop_event = stop_event or threading.Event()

    host, port = endpoint.rsplit("://", 1)[-1].rsplit(":", 1)
    port = int(port)

    while not stop_event.is_set():
        drive = FakeDrive(faulted=faulted, slave=slave)

        try:
            connection = circle_connect(host, port)
        except HandshakeFailed as exc:
            logger.warning("device %d: ZMTP handshake with %s:%u failed - %s",
                           index, host, port, exc)
            stop_event.wait(5.0)          # RECONNECT_DELAY_MS
            continue
        except OSError as exc:
            logger.warning("device %d: cannot connect to %s:%u - %s",
                           index, host, port, exc)
            stop_event.wait(5.0)
            continue

        logger.info("device %d connected to %s:%u (Circle transport)", index, host, port)

        connected_at = time.time()
        next_status = time.time()

        try:
            while not stop_event.is_set():
                frames = connection.receive_message(timeout=0.02)
                if frames and len(frames) >= 2 and frames[0] == protocol.FRAME_COMMAND:
                    try:
                        body = json.loads(frames[1].decode("utf-8"))
                    except ValueError:
                        logger.warning("Ignoring unrecognized command")
                        body = {}
                    cmd = str(body.get("cmd", "")).lower()
                    if cmd in protocol.COMMANDS:
                        drive.handle(cmd)
                    elif body:
                        logger.warning("Ignoring unrecognized command")

                now = time.time()
                if now >= next_status:
                    next_status = now + interval
                    drive.step()
                    payload = json.dumps(
                        build_status(drive, index, cycle_time_us),
                        separators=(",", ":"),
                    ).encode("utf-8")
                    connection.send_message([protocol.FRAME_STATUS, payload])

                if drop_after is not None and now - connected_at >= drop_after:
                    logger.info("device %d dropping the connection", index)
                    break
        except (ConnectionLost, OSError) as exc:
            logger.warning("device %d: connection lost - %s", index, exc)
        finally:
            connection._socket.close()

        if drop_after is None and stop_event.is_set():
            break

        stop_event.wait(2.0)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--connect", default="tcp://127.0.0.1:5555",
                        help="broker endpoint (default: tcp://127.0.0.1:5555)")
    parser.add_argument("--count", type=int, default=1,
                        help="number of simulated devices (default: 1)")
    parser.add_argument("--interval", type=float, default=0.5,
                        help="status interval in seconds (default: 0.5)")
    parser.add_argument("--cycle-time", type=int, default=4000, dest="cycle_time_us",
                        help="reported EtherCAT cycle time in us (default: 4000)")
    parser.add_argument("--fault", action="store_true",
                        help="boot the drive into the Fault state")
    parser.add_argument("--no-slave", action="store_true",
                        help="report an empty EtherCAT bus")
    parser.add_argument("--drop", type=float, default=None, metavar="SECONDS",
                        help="disconnect and reconnect every SECONDS, to "
                             "exercise the broker's staleness handling")
    parser.add_argument("--circle-socket", action="store_true",
                        help="speak the firmware's own ZMTP client over a raw "
                             "socket, including Circle's truncating receive, "
                             "instead of pyzmq")
    parser.add_argument("-q", "--quiet", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.WARNING if args.quiet else logging.INFO,
        format="%(asctime)s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )

    stop_event = threading.Event()
    runner = run_circle_device if args.circle_socket else run_device
    threads = [
        threading.Thread(
            target=runner,
            kwargs=dict(
                endpoint=args.connect, index=i, interval=args.interval,
                cycle_time_us=args.cycle_time_us, faulted=args.fault,
                slave=not args.no_slave, drop_after=args.drop,
                stop_event=stop_event,
            ),
            daemon=True,
            name=f"fake-device-{i}",
        )
        for i in range(args.count)
    ]

    for thread in threads:
        thread.start()

    try:
        while any(thread.is_alive() for thread in threads):
            for thread in threads:
                thread.join(timeout=0.2)
    except KeyboardInterrupt:
        stop_event.set()
        for thread in threads:
            thread.join(timeout=2.0)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
