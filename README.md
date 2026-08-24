# Elmo Platinum ZeroMQ broker and web dashboard

A ZeroMQ **ROUTER** broker and a live web dashboard for the Circle sample
[`sample/51-elmoplatinumzmq`](https://github.com/yeokiwi/circle/tree/claude/zeromq-ethercat-comm-y0ezlt/sample/51-elmoplatinumzmq).

That sample runs on a Raspberry Pi: core 1 drives an Elmo Platinum servo over EtherCAT
(raw SOEM, CiA 402), core 0 runs a minimal ZMTP 3.0 DEALER client which publishes a JSON
status every 500 ms and accepts arm/disarm commands. The sample's README only offers a
20-line stdin test broker; this is the other end done properly — the status is decoded,
displayed and charted, and Start/Stop are available behind a confirmation step.

```
  Raspberry Pi (Circle)                          this repository
 ┌──────────────────────┐                  ┌───────────────────────────┐
 │ core 1: EtherCAT     │   eth0 ─ EtherCAT│                           │
 │   SOEM + CiA 402     │──────────────────┼─▶ Elmo Platinum drive     │
 │                      │                  └───────────────────────────┘
 │ core 0: CZeroMQClient│   eth1 ─ TCP/IP   ┌──────────────────────────┐
 │   ZMTP 3.0 DEALER    │◀─────────────────▶│ ROUTER  tcp://*:5555     │
 └──────────────────────┘  status / command │   │                      │
                                            │   ▼ DeviceRegistry       │
                                            │   │                      │
                                            │   ▼ FastAPI + WebSocket  │
                                            │     http://127.0.0.1:8000│
                                            └──────────────────────────┘
```

## Safety

**`start` arms a live power stage.** The sample always writes a target velocity of 0, so no
motion is ever commanded, but an armed drive ("Operation enabled") may hold position or
resist being turned by hand. `stop` writes the plain DS402 Shutdown controlword (0x0006) —
it is **not** the DS402 Quick Stop function, not ramped, and not safety-rated. Do not rely
on it as an emergency stop.

Consequently:

* the HTTP server binds to **`127.0.0.1`** by default — pass `--http-host` deliberately if
  you want the dashboard reachable from the network;
* **Start** opens a confirmation dialog; **Stop** (the safe direction) sends immediately;
* `--read-only` refuses every command server-side, turning the page into a pure display.

## Install

```sh
pip install -e ".[dev]"        # or: pip install fastapi "uvicorn[standard]"
```

Python 3.10 or newer. The broker speaks ZMTP itself (see
[Talking to the unpatched firmware](#talking-to-the-unpatched-firmware)), so
`libzmq`/`pyzmq` is only needed by the simulator and the tests, which the `dev`
extra installs.

## Run

```sh
python -m zmq_broker -v
```

```
ZeroMQ ROUTER  : tcp://*:5555
Dashboard      : http://127.0.0.1:8000/
```

Then point the Raspberry Pi at it, via `cmdline.txt` on its SD card:

```
zmqbroker=192.168.1.10 zmqport=5555
```

(or change `ZMQ_BROKER_HOST_DEFAULT` / `ZMQ_BROKER_PORT_DEFAULT` in the sample's `kernel.h`).

### Without hardware

`tools/fake_device.py` is a DEALER that stands in for the Circle client — same framing, same
23 status fields, same 500 ms cadence, and a real CiA 402 arm ladder with the statuswords
from the sample's README transcript:

```sh
python tools/fake_device.py            # one device
python tools/fake_device.py --count 3  # three
python tools/fake_device.py --fault    # boots into Fault
python tools/fake_device.py --no-slave # empty EtherCAT bus
python tools/fake_device.py --drop 20  # reconnects every 20 s
```

By default it uses `pyzmq`, which keeps the broker honest against a standard
libzmq peer. `--circle-socket` swaps in `tools/circle_zmtp.py` instead: a
raw-socket re-implementation of the firmware's own ZMTP client, **including the
Circle receive behaviour described below**, so it fails exactly where the
hardware fails.

```sh
python tools/fake_device.py --circle-socket
```

### Options

| Option | Default | Meaning |
|---|---|---|
| `--zmq-bind` | `tcp://*:5555` | endpoint the ROUTER binds to; the device connects here |
| `--http-host` | `127.0.0.1` | address the dashboard listens on |
| `--http-port` | `8000` | port of the dashboard |
| `--read-only` | off | refuse every start/stop command |
| `--status-interval` | `0.5` | must match `ZMQ_STATUS_INTERVAL_MS` in the sample's `kernel.h` |
| `--stale-after` | 3 × interval | mark a device stale after this long without a status |
| `--prune-after` | `120` | forget a silent device after this long |
| `--history` | `600` | status samples kept per device for the chart |
| `--compat-segmented` / `--no-compat-segmented` | on | one TCP segment per piece the device reads separately — see below |
| `--compat-delay` | `0.002` | seconds between those writes |
| `-v` / `-vv` | off | INFO / DEBUG logging |

## Talking to the unpatched firmware

**An unpatched Circle device cannot handshake with a stock ZeroMQ broker.** It
logs `ZMTP handshake with <host>:<port> failed` every five seconds and never
connects. This broker works around it by default; the device-side fix is in
[`docs/circle-zmtp-rx-buffer.patch`](docs/circle-zmtp-rx-buffer.patch).

### What goes wrong

Circle's `CSocket::Receive()` (`lib/net/socket.cpp`) is segment-oriented and
lossy. It dequeues one whole net buffer, copies at most the caller's `nLength`
bytes out of it, and then destroys it:

```cpp
int nResult = m_pTransportLayer->Receive (&pNetBuffer, nFlags, m_hConnection);
if (nResult > 0) {
    if (nLength < (unsigned) nResult)
        nResult = nLength;                    // truncate to the caller's buffer
    memcpy (pBuffer, pNetBuffer->GetPtr (), nResult);
}
delete pNetBuffer;                            // the rest of the segment is gone
```

`CTCPConnection` enqueues one entry per received TCP segment, so "one net
buffer" is "one segment": asking for fewer bytes than the segment carries
silently loses the remainder.

The sample's `CZMTPConnection` reads its 64-byte greeting in one request and
then every frame header **one byte at a time**. libzmq writes the tail of its
greeting and the READY command back to back, so they share a segment — the
greeting read takes its 54 bytes and discards the 43-byte READY, and the next
one-byte read blocks until `HANDSHAKE_TIMEOUT_US` expires. Reproduce it in a
terminal:

```sh
python tools/circle_zmtp.py --port 5599            # against a stock pyzmq ROUTER
# discarding 43 byte(s) of a 97 byte chunk (asked for 54)
# ZMTP handshake with 127.0.0.1:5599 failed after 5.0 s — no READY from the peer
```

### The broker's workaround

With `--compat-segmented` (the default) the broker writes each piece the device
reads separately — the greeting, the READY command, and every frame's flags
byte, length byte and body — as its own `write()` with `TCP_NODELAY` set and a
`--compat-delay` pause in between, so each lands in its own TCP segment. That is
why the broker speaks ZMTP directly (`zmq_broker/zmtp_server.py`) instead of
using `pyzmq`: libzmq gives no control over how it packs its writes.

It is still ordinary ZMTP 3.0 — a stock `pyzmq` DEALER connects unchanged — and
it costs a few milliseconds per command. The dashboard shows a `compat` chip in
the header while it is on.

The one case it cannot cover is TCP retransmission: if a segment is lost, the
kernel may merge it with the next one when resending. On a quiet wired link that
should not happen; if you see occasional dropped commands, patch the firmware.

### The firmware fix

`docs/circle-zmtp-rx-buffer.patch` gives `CZMTPConnection` a staging buffer, so
the socket is always read with a buffer big enough for a whole segment and the
bytes are handed out from there. `ReadBytes()` keeps `CSocket::Receive()`'s
return convention, so it is a drop-in replacement at each call site.

```sh
cd /path/to/circle
git apply /path/to/zmq_broker/docs/circle-zmtp-rx-buffer.patch
cd sample/51-elmoplatinumzmq && make
```

With that flashed, the device interoperates with any ZeroMQ broker, and this one
can be run with `--no-compat-segmented`. The patch's logic is exercised here
without hardware — `tools/circle_zmtp.py --patched` applies the same staging
buffer, and the tests check it against a broker that packs its writes:

```sh
python tools/circle_zmtp.py --port 5599 --patched   # connects in 2 ms
```

## The dashboard

One card per connected device, updated over a WebSocket as status arrives:

* CiA 402 drive state and EtherCAT master state as colour-coded pills, with an `ARMED` badge
* statusword / controlword in hex, actual velocity, working counter, cycles, last error
* a card greys out and its controls disable when the device stops reporting

Selecting a card opens the detail panel:

* a live chart of **velocity actual value (0x606C)** over the last 60 s, with a hover
  crosshair and a table view of the underlying samples
* the **statusword 0x6041** and **controlword 0x6040** bit grids, plus the broker's own
  decode of the statusword — which flags a device whose reported `drivestate` string
  disagrees with the statusword it sent in the same message
* every field the device reported, plus the ZMTP identity and the log of commands sent
* Start / Stop

## The protocol

The device is a ZMTP 3.0 DEALER (NULL mechanism) which **connects**; this broker is a ROUTER
which **binds**. Two topics are multiplexed over that one connection, tagged by the first
frame. At a ROUTER socket the peer's identity is prepended on receive and must be prepended
on send:

| Direction | Frames on the wire | Frames at this broker |
|---|---|---|
| device → broker | `["status", <JSON>]` | `[identity, b"status", <JSON>]` |
| broker → device | `["command", <JSON>]` | `[identity, b"command", <JSON>]` |

Command bodies are `{"cmd":"start"}` (arm) and `{"cmd":"stop"}` (disarm). The device's
`HandleCommandMessage()` scans for the literal substring `"cmd"` and then for
`"start"`/`"stop"`, so `zmq_broker.protocol.build_command()` emits them without whitespace.

The status payload carries these 23 fields (`CZeroMQClient::BuildStatusJSON()`);
`vendor`, `product`, `statusword` and `controlword` are decimal numbers on the wire and are
rendered as hex by the dashboard:

```json
{"state":"OPERATIONAL","interface":"eth0","mac":"dc:a6:32:aa:bb:cc",
 "linkspeed":"1000 Mbps full duplex","linkup":true,"slavefound":true,"slavename":"EPD",
 "vendor":154,"product":1048578,"iselmoplatinum":true,
 "drivestate":"Ready to switch on","statusword":561,"controlword":6,
 "actualvelocity":0,"targetvelocity":0,"armed":false,
 "wkc":3,"expectedwkc":3,"cycletime":4000,"cycles":12345,"wkcerrors":0,
 "opseconds":10,"error":""}
```

`zmq_broker/protocol.py` mirrors the device side field for field, including
`cia402_state_from_statusword()`, which is a transcription of the sample's
`CElmoPlatinumCore1Master::DecodeStatusWord()`.

The device speaks a **hand-written** ZMTP implementation. Its greeting and frame
encoding turn out to be correct; what breaks against a stock broker is how it
*reads* — see [Talking to the unpatched firmware](#talking-to-the-unpatched-firmware).
PUB/SUB is not an option either: the device implements the DEALER role only,
with no SUBSCRIBE/CANCEL handling.

## HTTP API

| Route | Purpose |
|---|---|
| `GET /` | the dashboard |
| `GET /api/config` | broker endpoint, read-only and compat flags, timeouts, known status fields |
| `GET /api/devices` | every connected device, decoded |
| `GET /api/devices/{id}` | one device plus its status history |
| `POST /api/devices/{id}/command` | body `{"cmd":"start"\|"stop"}` → 202, or 400 / 404 / 409 |
| `WS /ws` | `snapshot`, then `update` per status, `tick` once a second, `device_gone` on prune |

```sh
curl -s localhost:8000/api/devices | python -m json.tool

curl -sX POST localhost:8000/api/devices/<id>/command \
     -H 'content-type: application/json' -d '{"cmd":"start"}'
```

A command returns **409** when the broker is read-only or when the peer cannot be reached.
A send to a device that has gone away raises `HostUnreachable` rather than being silently
dropped — the same guarantee libzmq's `ROUTER_MANDATORY` gives — so the dashboard never
reports a Stop as delivered when it was not.

Devices are keyed by their ZMTP identity. The Circle client sends no `Identity` property, so
libzmq assigns a fresh random one on every reconnect; the dashboard labels devices by the MAC
address and interface they report, and the registry prunes identities that stop sending.

## Tests

```sh
pytest -q
```

85 tests. `test_protocol.py` pins the wire format against the sample's own source (framing,
command spelling, the statusword decode table, tolerance of malformed payloads);
`test_registry.py` covers staleness, pruning and the bounded history; `test_end_to_end.py`
runs the broker against a real libzmq DEALER and asserts the frames that cross between them,
including one test that drives `tools/fake_device.py` through the full arm/disarm ladder.

`test_zmtp_server.py` covers the ZMTP implementation and, most importantly, the
compatibility question from both ends: the same firmware-faithful client fails the handshake
against a server with segmented writes off and connects with them on, and a client carrying the
firmware patch connects either way.

## Layout

```
zmq_broker/
  protocol.py    wire format: framing, status parsing, CiA 402 decoding
  zmtp_server.py ZMTP 3.0 ROUTER over asyncio streams, with the compat writes
  registry.py    connected devices, staleness, pruning, history
  router.py      the asyncio receive/command loop; owns the server exclusively
  app.py         FastAPI: REST, WebSocket, static files
  config.py      BrokerConfig
  __main__.py    CLI
  static/        the dashboard (no build step, no dependencies)
tools/
  fake_device.py device simulator, over pyzmq or the firmware's own client
  circle_zmtp.py the firmware's ZMTP client, Circle receive behaviour included
docs/
  circle-zmtp-rx-buffer.patch   the device-side fix
tests/
```

The ROUTER socket is owned by exactly one asyncio task — ZeroMQ sockets are not shareable —
and HTTP handlers reach it through an `asyncio.Queue`.

## Licence

GPL-3.0-or-later, matching Circle and the sample this talks to.
