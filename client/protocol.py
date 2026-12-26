"""Binary frame codec matching YaJarvis core `jarvis/core/src/audio_bridge.rs`."""

from dataclasses import dataclass
import struct
from typing import Optional

HEADER_FMT = "<BBBBHH"
HEADER_LEN = 8
TS_HEADER_FMT = "<BBBBHHq"
TS_HEADER_LEN = 16
MAX_FRAME_PAYLOAD = 32768

KIND_VOICE = 0x01
KIND_MUSIC = 0x02
KIND_CUE = 0x03
KIND_MIC = 0x10

FLAG_STREAM_START = 0x01
FLAG_TIMESTAMPED = 0x02

MIC_FLAG_CONFIG = 0x00
MIC_FLAG_SELF = 0x01
MIC_FLAG_STATION = 0x02
MIC_FLAG_BOTH = 0x03
MIC_FLAG_ALL = 0x04

VALID_RATES = {8000, 16000, 22050, 24000, 32000, 44100, 48000}

ROUTE_NAME_TO_FLAG = {
    "config": MIC_FLAG_CONFIG,
    "self": MIC_FLAG_SELF,
    "station": MIC_FLAG_STATION,
    "both": MIC_FLAG_BOTH,
    "all": MIC_FLAG_ALL,
}

KIND_NAMES = {
    KIND_VOICE: "voice",
    KIND_MUSIC: "music",
    KIND_CUE: "cue",
    KIND_MIC: "mic",
}


@dataclass(frozen=True)
class AudioFrame:
    kind: int
    flags: int
    channels: int
    rate: int
    seq: int
    pcm: bytes
    at_us: int = 0


def pack_frame(
    kind: int,
    flags: int,
    channels: int,
    rate: int,
    seq: int,
    pcm: bytes,
    at_us: int = 0,
) -> bytes:
    """Pack an 8-byte LE header (or 16-byte with `at_us`) + raw PCM s16le payload."""
    if channels not in (1, 2):
        raise ValueError(f"Unsupported channel count: {channels}")
    if rate not in VALID_RATES:
        raise ValueError(f"Unsupported sample rate: {rate}")
    align = channels * 2
    if not pcm or len(pcm) > MAX_FRAME_PAYLOAD or len(pcm) % align != 0:
        raise ValueError(f"Invalid PCM payload length: {len(pcm)} (align {align})")
    if at_us > 0:
        out_flags = (flags | FLAG_TIMESTAMPED) & 0xFF
        header = struct.pack(
            TS_HEADER_FMT,
            kind & 0xFF,
            out_flags,
            channels,
            0,
            rate,
            seq & 0xFFFF,
            int(at_us),
        )
    else:
        out_flags = (flags & ~FLAG_TIMESTAMPED) & 0xFF if kind == KIND_MUSIC else (flags & 0xFF)
        header = struct.pack(
            HEADER_FMT,
            kind & 0xFF,
            out_flags,
            channels,
            0,
            rate,
            seq & 0xFFFF,
        )
    return header + pcm


def unpack_frame(raw: bytes) -> Optional[AudioFrame]:
    """Unpack and validate a binary WebSocket frame; returns None if invalid."""
    if len(raw) <= HEADER_LEN:
        return None
    kind, flags, channels, _reserved, rate, seq = struct.unpack_from(HEADER_FMT, raw, 0)
    if channels not in (1, 2):
        return None
    if rate not in VALID_RATES:
        return None
    if kind != KIND_MIC and (flags & FLAG_TIMESTAMPED):
        if len(raw) <= TS_HEADER_LEN:
            return None
        (at_us,) = struct.unpack_from("<q", raw, HEADER_LEN)
        pcm = raw[TS_HEADER_LEN:]
    else:
        at_us = 0
        pcm = raw[HEADER_LEN:]
    align = channels * 2
    if not pcm or len(pcm) > MAX_FRAME_PAYLOAD or len(pcm) % align != 0:
        return None
    return AudioFrame(kind=kind, flags=flags, channels=channels, rate=rate, seq=seq, pcm=pcm, at_us=at_us)
