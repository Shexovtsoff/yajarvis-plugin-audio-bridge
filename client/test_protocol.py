import struct
import unittest

from protocol import (
    FLAG_STREAM_START,
    FLAG_TIMESTAMPED,
    HEADER_FMT,
    HEADER_LEN,
    TS_HEADER_LEN,
    KIND_CUE,
    KIND_MIC,
    KIND_MUSIC,
    KIND_VOICE,
    MIC_FLAG_ALL,
    MIC_FLAG_BOTH,
    MIC_FLAG_SELF,
    MIC_FLAG_STATION,
    pack_frame,
    unpack_frame,
)


class ProtocolTest(unittest.TestCase):
    def test_roundtrip_voice_music_cue_mic(self):
        pcm_mono = struct.pack("<" + "h" * 160, *range(160))
        raw_mic = pack_frame(KIND_MIC, MIC_FLAG_STATION, 1, 16000, 42, pcm_mono)
        self.assertEqual(raw_mic[:HEADER_LEN], struct.pack(HEADER_FMT, KIND_MIC, MIC_FLAG_STATION, 1, 0, 16000, 42))
        frame = unpack_frame(raw_mic)
        self.assertIsNotNone(frame)
        self.assertEqual(frame.kind, KIND_MIC)
        self.assertEqual(frame.flags, MIC_FLAG_STATION)
        self.assertEqual(frame.channels, 1)
        self.assertEqual(frame.rate, 16000)
        self.assertEqual(frame.seq, 42)
        self.assertEqual(frame.pcm, pcm_mono)

        pcm_stereo = struct.pack("<" + "h" * 16, *range(16))
        raw_music = pack_frame(KIND_MUSIC, 1, 2, 48000, 65535, pcm_stereo)
        mframe = unpack_frame(raw_music)
        self.assertEqual(mframe.kind, KIND_MUSIC)
        self.assertEqual(mframe.channels, 2)
        self.assertEqual(mframe.rate, 48000)
        self.assertEqual(mframe.seq, 65535)

        self.assertEqual(unpack_frame(pack_frame(KIND_VOICE, 0, 1, 24000, 1, pcm_mono)).kind, KIND_VOICE)
        self.assertEqual(unpack_frame(pack_frame(KIND_CUE, 0, 1, 48000, 2, pcm_mono)).kind, KIND_CUE)

        raw_ts = pack_frame(KIND_MUSIC, FLAG_STREAM_START, 2, 48000, 7, pcm_stereo, at_us=123456789)
        self.assertEqual(len(raw_ts), TS_HEADER_LEN + len(pcm_stereo))
        tframe = unpack_frame(raw_ts)
        self.assertIsNotNone(tframe)
        self.assertTrue(tframe.flags & FLAG_TIMESTAMPED)
        self.assertEqual(tframe.at_us, 123456789)
        self.assertEqual(tframe.pcm, pcm_stereo)
        self.assertIsNone(unpack_frame(raw_ts[:TS_HEADER_LEN]))

    def test_rejects_invalid_frames(self):
        pcm_mono = b"\x00\x00" * 10
        self.assertIsNone(unpack_frame(b""))
        self.assertIsNone(unpack_frame(b"\x01\x00\x01\x00\x80\x3e\x00\x00"))
        bad_ch = bytearray(pack_frame(KIND_MIC, MIC_FLAG_SELF, 1, 16000, 1, pcm_mono))
        bad_ch[2] = 3
        self.assertIsNone(unpack_frame(bytes(bad_ch)))
        bad_rate = bytearray(pack_frame(KIND_MIC, MIC_FLAG_BOTH, 1, 16000, 1, pcm_mono))
        bad_rate[4:6] = struct.pack("<H", 1234)
        self.assertIsNone(unpack_frame(bytes(bad_rate)))
        truncated = pack_frame(KIND_MIC, MIC_FLAG_ALL, 1, 16000, 1, pcm_mono)[:-1]
        self.assertIsNone(unpack_frame(truncated))


if __name__ == "__main__":
    unittest.main()
