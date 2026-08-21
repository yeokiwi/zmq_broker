"""Command line entry point: ``python -m zmq_broker``."""

from __future__ import annotations

import argparse
import logging
import sys
from typing import List, Optional

import uvicorn

from .app import create_app
from .config import DEFAULT_STATUS_INTERVAL, DEFAULT_ZMQ_BIND, BrokerConfig


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m zmq_broker",
        description=(
            "ZeroMQ ROUTER broker and web dashboard for Circle's "
            "sample/51-elmoplatinumzmq Elmo Platinum drive controller."
        ),
        epilog=(
            "The dashboard can arm a live drive, so the HTTP server listens on "
            "localhost only unless --http-host says otherwise."
        ),
    )

    parser.add_argument(
        "--zmq-bind", default=DEFAULT_ZMQ_BIND,
        help="endpoint the ROUTER socket binds to; the device connects here "
             f"(default: {DEFAULT_ZMQ_BIND})",
    )
    parser.add_argument(
        "--http-host", default="127.0.0.1",
        help="address the dashboard listens on (default: 127.0.0.1)",
    )
    parser.add_argument(
        "--http-port", type=int, default=8000,
        help="port of the dashboard (default: 8000)",
    )
    parser.add_argument(
        "--read-only", action="store_true",
        help="refuse every start/stop command; the dashboard becomes a pure "
             "status display",
    )
    parser.add_argument(
        "--status-interval", type=float, default=DEFAULT_STATUS_INTERVAL,
        help="status interval the device is configured with, in seconds; must "
             "match ZMQ_STATUS_INTERVAL_MS in the sample's kernel.h "
             f"(default: {DEFAULT_STATUS_INTERVAL})",
    )
    parser.add_argument(
        "--stale-after", type=float, default=None,
        help="mark a device stale after this many seconds without a status "
             "message (default: three status intervals)",
    )
    parser.add_argument(
        "--prune-after", type=float, default=120.0,
        help="forget a silent device after this many seconds (default: 120)",
    )
    parser.add_argument(
        "--history", type=int, default=600, dest="history_length",
        help="status samples kept per device for the charts (default: 600)",
    )
    parser.add_argument(
        "-v", "--verbose", action="count", default=0,
        help="-v for INFO, -vv for DEBUG logging",
    )

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)

    level = logging.WARNING
    if args.verbose == 1:
        level = logging.INFO
    elif args.verbose >= 2:
        level = logging.DEBUG

    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )

    config = BrokerConfig(
        zmq_bind=args.zmq_bind,
        http_host=args.http_host,
        http_port=args.http_port,
        read_only=args.read_only,
        status_interval=args.status_interval,
        stale_after=(
            args.stale_after if args.stale_after is not None
            else 3 * args.status_interval
        ),
        prune_after=args.prune_after,
        history_length=args.history_length,
    )

    print(f"ZeroMQ ROUTER  : {config.zmq_bind}", file=sys.stderr)
    print(f"Dashboard      : http://{config.http_host}:{config.http_port}/", file=sys.stderr)
    if config.read_only:
        print("Mode           : read-only, start/stop disabled", file=sys.stderr)

    uvicorn.run(
        create_app(config),
        host=config.http_host,
        port=config.http_port,
        log_level=logging.getLevelName(level).lower(),
        access_log=level <= logging.DEBUG,
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
