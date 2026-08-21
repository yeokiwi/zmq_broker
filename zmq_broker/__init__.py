"""ZeroMQ broker and web dashboard for the Circle 51-elmoplatinumzmq sample.

The device side is a Raspberry Pi running Circle's ``sample/51-elmoplatinumzmq``:
core 1 drives an Elmo Platinum servo over EtherCAT (raw SOEM, CiA 402), core 0
runs a minimal ZMTP 3.0 DEALER client which publishes a JSON status every 500 ms
and accepts ``{"cmd":"start"}`` / ``{"cmd":"stop"}``.  This package is the other
end of that connection: a ROUTER broker plus a live web dashboard.
"""

__version__ = "1.0.0"
