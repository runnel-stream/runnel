"""Tests of face_landmarks.py: plain unittest, so nothing beyond the rill's
own packages is needed. Run from this directory:

    python3 -m unittest -v test_face_landmarks

The tests that decode video need OpenCV (cv2) and numpy; the real-model
test also needs mediapipe and the model file (FACE_LANDMARKS_MODEL, else
the image's path). Videos are generated: plain-colour frames written with
OpenCV into a temporary directory.
"""

import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest

import face_landmarks as fl

try:
    import cv2
    import numpy as np
except ImportError:  # the pure tests still run
    cv2 = None

HERE = os.path.dirname(os.path.abspath(__file__))


def write_video(path, frames, width=64, height=48, fps=30):
    """Writes frames plain-colour frames (no faces) as an mp4 to path."""
    w = cv2.VideoWriter(path, cv2.VideoWriter_fourcc(*"mp4v"), fps, (width, height))
    if not w.isOpened():
        raise RuntimeError("OpenCV cannot write " + path)
    for i in range(frames):
        w.write(np.full((height, width, 3), (i * 37) % 256, np.uint8))
    w.release()
    with open(path, "rb") as f:
        return f.read()


def config(**kw):
    c = dict(fl.DEFAULTS)
    c.update(kw)
    return c


class StubDetector:
    """Gives one face on frames with an even timestamp index, none else."""

    def __init__(self):
        self.calls = 0
        self.closed = False

    def detect(self, rgb, timestamp_ms):
        self.calls += 1
        if (self.calls - 1) % 2:
            return []
        return [face(0.2, 0.3, 0.4, 0.6)]

    def close(self):
        self.closed = True


def face(x0, y0, x1, y1, blend=None, pose=None):
    return {
        "landmarks": [[x0, y0, -0.01], [x1, y1, 0.02], [(x0 + x1) / 2, (y0 + y1) / 2, 0.0]],
        "blendshapes": blend if blend is not None else [("_neutral", 0.123456), ("browDownLeft", 0.0312345)],
        "pose": pose if pose is not None else [1.0, 0, 0, 0, 0, 1.0, 0, 0, 0, 0, 1.0, 0, 0, 0, -30.1234567, 1.0],
    }


def run_bytes(data, cfg=None, factory=None, tmpdir=None):
    out, err = io.StringIO(), io.StringIO()
    code = fl.run(
        cfg if cfg is not None else {},
        io.BytesIO(data),
        out,
        err,
        factory or (lambda c, fps: StubDetector()),
        tmpdir,
    )
    rows = [json.loads(line) for line in out.getvalue().splitlines()]
    return code, rows, err.getvalue()


class TestPure(unittest.TestCase):
    def test_sampling(self):
        got = [i for i in range(30) if fl.sample(i, i / 30, 30.0, 10.0)]
        self.assertEqual(got, list(range(0, 30, 3)))
        # Decoder times rounded to whole milliseconds sample the same.
        got = [i for i in range(30) if fl.sample(i, round(i * 1000 / 30) / 1000, 30.0, 10.0)]
        self.assertEqual(got, list(range(0, 30, 3)))
        self.assertTrue(all(fl.sample(i, i / 30, 30.0, 60.0) for i in range(30)))
        self.assertTrue(all(fl.sample(i, i / 30, 30.0, 30.0) for i in range(30)))
        self.assertTrue(all(fl.sample(i, i / 30, 30.0, None) for i in range(30)))

    def test_time_sampler(self):
        # No frame rate from the container: sampled by the frames' times.
        ts = [0.0, 0.04, 0.09, 0.1, 0.13, 0.25, 0.31, 0.5]
        sampler = fl.TimeSampler(10.0)
        self.assertEqual([t for t in ts if sampler.take(t)], [0.0, 0.1, 0.25, 0.31, 0.5])
        sampler = fl.TimeSampler(None)
        self.assertTrue(all(sampler.take(t) for t in ts))

    def test_box(self):
        self.assertEqual(fl.box([[0.5, 0.2, 0.0], [0.1, 0.9, 0.3], [0.3, 0.4, -0.1]]), [0.1, 0.2, 0.4, 0.7])
        self.assertEqual(fl.box([[0.123456, 0.2, 0], [0.2, 0.3333333, 0]]), [0.1235, 0.2, 0.0765, 0.1333])

    def test_row_shape(self):
        left = face(0.1, 0.1, 0.3, 0.5)
        right = face(0.6, 0.1, 0.9, 0.5)
        # The detector gives the right face first; the row puts it last.
        r = fl.row(120, 4.0004, [right, left], config())
        self.assertEqual(list(r), ["frame", "t", "faces"])
        self.assertEqual(r["frame"], 120)
        self.assertEqual(r["t"], 4.0)
        self.assertEqual([f["box"] for f in r["faces"]], [[0.1, 0.1, 0.2, 0.4], [0.6, 0.1, 0.3, 0.4]])
        f = r["faces"][0]
        self.assertEqual(list(f), ["box", "blendshapes", "pose"])
        self.assertEqual(f["blendshapes"], {"_neutral": 0.1235, "browDownLeft": 0.0312})
        self.assertEqual(len(f["pose"]), 16)
        self.assertEqual(f["pose"][14], -30.123457)

        r = fl.row(1, 0.0333333, [left], config(blendshapes=False, pose=False, landmarks=True))
        self.assertEqual(r["t"], 0.033)
        f = r["faces"][0]
        self.assertEqual(list(f), ["box", "landmarks"])
        self.assertEqual(f["landmarks"][0], [0.1, 0.1, -0.01])

        r = fl.row(2, 0.1, [], config())
        self.assertEqual(r, {"frame": 2, "t": 0.1, "faces": []})
        # Compact JSON, as written.
        self.assertEqual(fl.dumps(r), '{"frame":2,"t":0.1,"faces":[]}')

    def test_config_errors(self):
        for cfg in (
            {"fps": 0},
            {"fps": -1},
            {"fps": "10"},
            {"fps": None},
            {"faces": 5},
            {"faces": 0},
            {"faces": 1.5},
            {"faces": True},
            {"blendshapes": "yes"},
            {"minConfidence": 1.5},
            {"facez": 1},
            [],
        ):
            with self.subTest(cfg=cfg):
                with tempfile.TemporaryDirectory() as d:
                    code, rows, err = run_bytes(b"x" * 10, cfg=cfg, tmpdir=d)
                    self.assertEqual(code, 1)
                    self.assertEqual(rows, [])
                    self.assertTrue(err.startswith("face-landmarks: config:"), err)
                    self.assertEqual(err.count("\n"), 1, err)
                    self.assertEqual(os.listdir(d), [])

    def test_config_defaults(self):
        self.assertEqual(
            fl.parse_config({}),
            {"fps": None, "faces": 1, "blendshapes": True, "pose": True, "landmarks": False, "minConfidence": 0.5},
        )
        self.assertEqual(fl.parse_config({"fps": 2, "faces": 4, "minConfidence": 0})["fps"], 2)

    def test_config_file(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "config.json")
            self.assertEqual(fl.read_config(p), {})  # missing: defaults
            with open(p, "w") as f:
                f.write("{")
            with self.assertRaises(fl.ConfigError):
                fl.read_config(p)


@unittest.skipIf(cv2 is None, "OpenCV and numpy are not installed")
class TestVideo(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.spool = os.path.join(self.dir.name, "spool")
        os.mkdir(self.spool)

    def video(self, frames, **kw):
        return write_video(os.path.join(self.dir.name, "in.mp4"), frames, **kw)

    def test_summary_row_last(self):
        data = self.video(5)
        stubs = []

        def factory(cfg, fps):
            stubs.append(StubDetector())
            return stubs[0]

        code, rows, err = run_bytes(data, factory=factory, tmpdir=self.spool)
        self.assertEqual(code, 0, err)
        self.assertEqual(len(rows), 6)
        self.assertEqual([r["frame"] for r in rows[:5]], [0, 1, 2, 3, 4])
        self.assertEqual([r["t"] for r in rows[:5]], [0.0, 0.033, 0.067, 0.1, 0.133])
        self.assertEqual([len(r["faces"]) for r in rows[:5]], [1, 0, 1, 0, 1])
        self.assertEqual(
            rows[5],
            {"summary": {"frames": 5, "processed": 5, "withFace": 3, "fps": 30.0, "width": 64, "height": 48}},
        )
        self.assertTrue(stubs[0].closed)
        self.assertEqual(os.listdir(self.spool), [])

    def test_sampled_rows(self):
        code, rows, err = run_bytes(self.video(9), cfg={"fps": 10}, tmpdir=self.spool)
        self.assertEqual(code, 0, err)
        self.assertEqual([r.get("frame") for r in rows[:-1]], [0, 3, 6])
        self.assertEqual([r.get("t") for r in rows[:-1]], [0.0, 0.1, 0.2])
        self.assertEqual(rows[-1]["summary"]["frames"], 9)
        self.assertEqual(rows[-1]["summary"]["processed"], 3)
        self.assertEqual(os.listdir(self.spool), [])

    def test_unreadable_input_fails_and_cleans(self):
        for name, data in (("random", os.urandom(1024)), ("empty", b"")):
            with self.subTest(input=name):
                made = []
                code, rows, err = run_bytes(data, factory=lambda c, f: made.append(1), tmpdir=self.spool)
                self.assertEqual(code, 1, err)
                self.assertEqual(rows, [])
                self.assertTrue(err.startswith("face-landmarks: "), err)
                self.assertEqual(made, [], "the detector was made for input that is not a video")
                self.assertEqual(os.listdir(self.spool), [])

    def test_failed_read_cleans(self):
        class Broken(io.RawIOBase):
            def readable(self):
                return True

            def readinto(self, b):
                raise OSError("read failed")

        out, err = io.StringIO(), io.StringIO()
        code = fl.run({}, Broken(), out, err, lambda c, f: StubDetector(), self.spool)
        self.assertEqual(code, 1)
        self.assertIn("read failed", err.getvalue())
        self.assertEqual(os.listdir(self.spool), [])

    def test_detector_error_fails_and_cleans(self):
        class Broken(StubDetector):
            def detect(self, rgb, ts):
                raise RuntimeError("boom")

        code, rows, err = run_bytes(self.video(3), factory=lambda c, f: Broken(), tmpdir=self.spool)
        self.assertEqual(code, 1)
        self.assertIn("boom", err)
        self.assertNotIn("summary", "".join(json.dumps(r) for r in rows))
        self.assertEqual(os.listdir(self.spool), [])

    def slow(self, frames):
        """Starts the program with the slow stub detector on a video."""
        data = self.video(frames)
        cfg = os.path.join(self.dir.name, "config.json")
        with open(cfg, "w") as f:
            f.write("{}")
        env = dict(os.environ, FACE_LANDMARKS_TEST_SLOW="1", TMPDIR=self.spool)
        p = subprocess.Popen(
            [sys.executable, os.path.join(HERE, "face_landmarks.py"), cfg],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
        )
        return p, data

    def test_broken_stdout(self):
        p, data = self.slow(60)
        try:
            p.stdin.write(data)
            p.stdin.close()
            first = p.stdout.readline()
            self.assertTrue(first.startswith(b'{"frame":0'), first)
            p.stdout.close()  # the reader goes away
            code = p.wait(timeout=30)
            err = p.stderr.read().decode()
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
            p.stderr.close()
        self.assertEqual(code, 1, err)
        self.assertIn("the output was closed", err)
        self.assertNotIn("Exception ignored", err)
        self.assertNotIn("Traceback", err)
        self.assertEqual(os.listdir(self.spool), [])

    def test_cleanup_on_signal(self):
        p, data = self.slow(60)
        try:
            p.stdin.write(data)
            p.stdin.close()
            first = p.stdout.readline()  # processing has started
            self.assertTrue(first.startswith(b'{"frame":0'), first)
            self.assertEqual(len(os.listdir(self.spool)), 1)
            p.send_signal(signal.SIGTERM)
            code = p.wait(timeout=30)
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
            p.stdout.close()
            p.stderr.close()
        self.assertEqual(code, 143)
        self.assertEqual(os.listdir(self.spool), [])


def model_path():
    return os.environ.get("FACE_LANDMARKS_MODEL", fl.MODEL)


def have_mediapipe():
    try:
        import mediapipe  # noqa: F401
    except ImportError:
        return False
    return True


class TestRealModel(unittest.TestCase):
    @unittest.skipIf(cv2 is None or not have_mediapipe(), "OpenCV, numpy or mediapipe is not installed")
    @unittest.skipIf(not os.path.isfile(model_path()), "the model file is not at " + model_path())
    def test_real_model_on_blank_video(self):
        with tempfile.TemporaryDirectory() as d:
            spool = os.path.join(d, "spool")
            os.mkdir(spool)
            data = write_video(os.path.join(d, "in.mp4"), 60, width=320, height=240)
            cfg = {"faces": 2, "landmarks": True}
            code, rows, err = run_bytes(data, cfg=cfg, factory=fl.mediapipe_detector, tmpdir=spool)
            self.assertEqual(code, 0, err)
            self.assertEqual(len(rows), 61)
            for r in rows[:-1]:
                self.assertEqual(r["faces"], [])
            ts = [r["t"] for r in rows[:-1]]
            self.assertEqual(ts, sorted(set(ts)))
            self.assertEqual(
                rows[-1],
                {"summary": {"frames": 60, "processed": 60, "withFace": 0, "fps": 30.0, "width": 320, "height": 240}},
            )
            self.assertEqual(os.listdir(spool), [])


if __name__ == "__main__":
    unittest.main()
