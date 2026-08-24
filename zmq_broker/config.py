"""Runtime configuration of the broker."""

from dataclasses import dataclass

# The device publishes its status every ZMQ_STATUS_INTERVAL_MS (kernel.h),
# which is 500 ms in the unmodified sample.
DEFAULT_STATUS_INTERVAL = 0.5

# The broker's ROUTER socket binds here, the device connects to it (the
# "zmqbroker="/"zmqport=" options in the Pi's cmdline.txt).
DEFAULT_ZMQ_BIND = "tcp://*:5555"


@dataclass
class BrokerConfig:
    """Everything the broker and the web application need to know.

    The HTTP server binds to the loopback interface by default: the dashboard
    can arm a live power stage, so it is not exposed to the network unless the
    operator explicitly asks for it with ``--http-host``.
    """

    zmq_bind: str = DEFAULT_ZMQ_BIND
    http_host: str = "127.0.0.1"
    http_port: int = 8000

    #: Refuse every command, turning the dashboard into a pure status display.
    read_only: bool = False

    #: A device is shown as stale once no status message arrived for this long.
    #: Three missed status messages by default.
    stale_after: float = 3 * DEFAULT_STATUS_INTERVAL

    #: A stale device is dropped from the registry after this long.  The device
    #: gets a fresh random ZMTP identity on every reconnect, so without this
    #: the dashboard would fill up with ghosts of past connections.
    prune_after: float = 120.0

    #: Number of status samples kept per device for the velocity chart.
    #: 600 samples is five minutes at the default 2 Hz.
    history_length: int = 600

    #: Interval of the status messages the device is expected to send.  Only
    #: used to describe the expected cadence to the dashboard.
    status_interval: float = DEFAULT_STATUS_INTERVAL

    #: Put every piece the Circle client reads with a separate ``Receive()``
    #: call - the greeting, the READY command, and each frame's flags byte,
    #: length byte and body - into its own TCP segment.
    #:
    #: Circle's ``CSocket::Receive()`` discards the rest of a segment when the
    #: caller asks for fewer bytes than it carries, so an unpatched device
    #: cannot handshake with a broker that packs its writes the way libzmq
    #: does.  This costs a few milliseconds per command and is invisible to a
    #: normal stream-based peer, so it is on by default.  Turn it off once the
    #: device runs the fix in docs/circle-zmtp-rx-buffer.patch.
    compat_segmented: bool = True

    #: Seconds to wait between those writes, so the sender cannot coalesce them.
    compat_delay: float = 0.002
