import asyncio
import shutil
import subprocess
import unittest

import webcam_rotate as wr

FFMPEG = shutil.which("ffmpeg")


def make_jpeg(size: str) -> bytes:
    return subprocess.run(
        [FFMPEG, "-v", "error", "-f", "lavfi", "-i", f"testsrc=size={size}", "-frames:v", "1",
         "-pix_fmt", "yuvj422p", "-f", "mjpeg", "-"],
        check=True, capture_output=True,
    ).stdout


def decode(jpeg: bytes, vf: str = "null") -> bytes:
    return subprocess.run(
        [FFMPEG, "-v", "error", "-f", "mjpeg", "-i", "-", "-vf", vf, "-f", "rawvideo", "-"],
        input=jpeg, check=True, capture_output=True,
    ).stdout


class ClassifyTest(unittest.TestCase):
    def test_targets(self):
        self.assertEqual(wr.classify("/?action=stream"), "stream")
        self.assertEqual(wr.classify("/stream"), "stream")
        self.assertEqual(wr.classify("/?action=snapshot&t=123"), "snapshot")
        self.assertEqual(wr.classify("/snapshot"), "snapshot")
        self.assertEqual(wr.classify("/state"), "pass")
        self.assertEqual(wr.classify("/"), "pass")
        self.assertEqual(wr.classify("/static/x?action=stream"), "pass")


class PartParserTest(unittest.TestCase):
    def test_reads_consecutive_parts(self):
        async def run():
            reader = asyncio.StreamReader()
            reader.feed_data(
                b"--b\r\nContent-Type: image/jpeg\r\nContent-Length: 5\r\nX-Timestamp: 1\r\n\r\n"
                b"\r\n--b\r\n"  # body that looks like a boundary must be taken by length
                b"\r\n--b\r\ncontent-length: 3\r\n\r\nabc\r\n"
            )
            reader.feed_eof()
            first = await wr.read_part(reader)
            second = await wr.read_part(reader)
            with self.assertRaises(asyncio.IncompleteReadError):
                await wr.read_part(reader)
            return first, second

        first, second = asyncio.run(run())
        self.assertEqual(first, b"\r\n--b")
        self.assertEqual(second, b"abc")


@unittest.skipUnless(FFMPEG, "ffmpeg needed to make and decode test frames")
class RotateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rotator = wr.Rotator()

    def test_rotation_is_pixel_exact(self):
        src = make_jpeg("320x240")
        out = self.rotator.rotate180(src)
        self.assertEqual(decode(out), decode(src, "hflip,vflip"))

    def test_twice_restores_original_pixels(self):
        src = make_jpeg("320x240")
        twice = self.rotator.rotate180(self.rotator.rotate180(src))
        self.assertEqual(decode(twice), decode(src))

    def test_unaligned_size_is_refused(self):
        with self.assertRaises(wr.TransformError):
            self.rotator.rotate180(make_jpeg("330x250"))

    def test_garbage_is_refused(self):
        with self.assertRaises(wr.TransformError):
            self.rotator.rotate180(b"not a jpeg")


if __name__ == "__main__":
    unittest.main()
