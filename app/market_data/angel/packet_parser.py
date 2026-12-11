"""Binary packet parser for Angel One SmartWebSocketV2 (little-endian).

Layout follows the published SmartAPI WebSocket 2.0 spec:
  0 mode(int8) | 1 exchange_type(int8) | 2..26 token(25B, NUL padded)
  27 sequence(int64) | 35 exchange_ts_ms(int64) | 43 ltp(int32, paise)
  Quote adds: 51 last_qty(int64) | 59 avg_price(int64) | 67 day_volume(int64)
              75 buy_qty(double) | 83 sell_qty(double) | 91 open | 99 high
              | 107 low | 115 close (int64 paise)
Minimum sizes: LTP 51, QUOTE 123, SNAP_QUOTE 379.
Anything shorter or with unknown mode/exchange is rejected, never guessed.
"""
import struct
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
MODE_LTP, MODE_QUOTE, MODE_SNAP_QUOTE = 1, 2, 3
MIN_LEN = {MODE_LTP: 51, MODE_QUOTE: 123, MODE_SNAP_QUOTE: 379}
EXCHANGE_TYPES = {1: "NSE_CM", 2: "NSE_FO", 3: "BSE_CM", 4: "BSE_FO", 5: "MCX_FO", 7: "NCX_FO", 13: "CDE_FO"}
_HEAD = struct.Struct("<bb25sqqi")  # 47 bytes
_QUOTE = struct.Struct("<qqqddqqqq")  # from offset 51, 72 bytes


class PacketError(ValueError):
    pass


@dataclass(frozen=True)
class AngelPacket:
    mode: int
    exchange_type: int
    token: str
    sequence: int
    exchange_ts_ms: int
    ltp: float
    last_qty: float | None = None
    avg_price: float | None = None
    day_volume: float | None = None
    buy_qty: float | None = None
    sell_qty: float | None = None
    open: float | None = None
    high: float | None = None
    low: float | None = None
    close: float | None = None

    @property
    def exchange_time(self):
        return datetime.fromtimestamp(self.exchange_ts_ms / 1000.0, tz=IST)


def parse_packet(data):
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise PacketError("not binary")
    data = bytes(data)
    if len(data) < 2:
        raise PacketError("truncated header")
    mode = data[0]
    if mode not in MIN_LEN:
        raise PacketError(f"unknown subscription mode {mode}")
    if len(data) < MIN_LEN[mode]:
        raise PacketError(f"mode {mode} packet too short: {len(data)}")
    _, exch, raw_token, seq, ts, ltp_raw = _HEAD.unpack_from(data, 0)
    if exch not in EXCHANGE_TYPES:
        raise PacketError(f"unknown exchange type {exch}")
    token = raw_token.split(b"\x00", 1)[0].decode("ascii", errors="strict").strip()
    if not token or not token.isdigit():
        raise PacketError("invalid token")
    if ts <= 0:
        raise PacketError("invalid exchange timestamp")
    div = 1e7 if exch == 13 else 100.0
    fields = dict(mode=mode, exchange_type=exch, token=token, sequence=seq,
                  exchange_ts_ms=ts, ltp=ltp_raw / div)
    if mode >= MODE_QUOTE:
        lq, avg, vol, buy, sell, o, h, l, c = _QUOTE.unpack_from(data, 51)
        fields.update(last_qty=float(lq), avg_price=avg / div, day_volume=float(vol),
                      buy_qty=buy, sell_qty=sell, open=o / div, high=h / div,
                      low=l / div, close=c / div)
    return AngelPacket(**fields)
