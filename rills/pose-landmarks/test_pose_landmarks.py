"""Tests of pose_landmarks.py: plain unittest, so nothing beyond the rill's
own packages is needed. Run from this directory:

    python3 -m unittest -v test_pose_landmarks

The tests that decode video need OpenCV (cv2) and numpy; the real-model
test also needs mediapipe and the model file (POSE_LANDMARKS_MODEL, else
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

import pose_landmarks as pl

try:
    import cv2
    import numpy as np
except ImportError:  # the pure tests still run
    cv2 = None

HERE = os.path.dirname(os.path.abspath(__file__))


def write_video(path, frames, width=64, height=48, fps=30):
    """Writes frames plain-colour frames (nobody in them) as an mp4 to path."""
    w = cv2.VideoWriter(path, cv2.VideoWriter_fourcc(*"mp4v"), fps, (width, height))
    if not w.isOpened():
        raise RuntimeError("OpenCV cannot write " + path)
    for i in range(frames):
        w.write(np.full((height, width, 3), (i * 37) % 256, np.uint8))
    w.release()
    with open(path, "rb") as f:
        return f.read()


def config(**kw):
    c = dict(pl.DEFAULTS)
    c.update(kw)
    return c


class StubDetector:
    """Gives one pose on frames with an even timestamp index, none else."""

    def __init__(self):
        self.calls = 0
        self.closed = False

    def detect(self, rgb, timestamp_ms):
        self.calls += 1
        if (self.calls - 1) % 2:
            return []
        return [pose(0.2)]

    def close(self):
        self.closed = True


def pose(x0):
    """33 landmarks from x0 to the right, each told from the others by its y."""
    return {
        "landmarks": [[x0 + i / 1000, i / 100, -0.123456, 0.987654] for i in range(33)],
        "world": [[i / 1000, -i / 100, 0.000049] for i in range(33)],
    }


def run_bytes(data, cfg=None, factory=None, tmpdir=None):
    out, err = io.StringIO(), io.StringIO()
    code = pl.run(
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
        got = [i for i in range(30) if pl.sample(i, i / 30, 30.0, 10.0)]
        self.assertEqual(got, list(range(0, 30, 3)))
        # Decoder times rounded to whole milliseconds sample the same.
        got = [i for i in range(30) if pl.sample(i, round(i * 1000 / 30) / 1000, 30.0, 10.0)]
        self.assertEqual(got, list(range(0, 30, 3)))
        self.assertTrue(all(pl.sample(i, i / 30, 30.0, 60.0) for i in range(30)))
        self.assertTrue(all(pl.sample(i, i / 30, 30.0, 30.0) for i in range(30)))
        self.assertTrue(all(pl.sample(i, i / 30, 30.0, None) for i in range(30)))

    def test_time_sampler(self):
        # No frame rate from the container: sampled by the frames' times.
        ts = [0.0, 0.04, 0.09, 0.1, 0.13, 0.25, 0.31, 0.5]
        sampler = pl.TimeSampler(10.0)
        self.assertEqual([t for t in ts if sampler.take(t)], [0.0, 0.1, 0.25, 0.31, 0.5])
        sampler = pl.TimeSampler(None)
        self.assertTrue(all(sampler.take(t) for t in ts))

    def test_row_shape(self):
        left, right = pose(0.1), pose(0.6)
        # The detector gives the right pose first; the row puts it last.
        r = pl.row(120, 4.0004, [right, left], config())
        self.assertEqual(list(r), ["frame", "t", "poses"])
        self.assertEqual(r["frame"], 120)
        self.assertEqual(r["t"], 4.0)
        self.assertEqual([p["landmarks"][0][0] for p in r["poses"]], [0.1, 0.6])
        p = r["poses"][0]
        self.assertEqual(list(p), ["landmarks", "world"])
        self.assertEqual((len(p["landmarks"]), len(p["world"])), (33, 33))
        self.assertEqual(p["landmarks"][32], [0.132, 0.32, -0.1235, 0.9877])
        self.assertEqual(p["world"][32], [0.032, -0.32, 0.0])

        r = pl.row(1, 0.0333333, [left], config(world=False))
        self.assertEqual(r["t"], 0.033)
        self.assertEqual(list(r["poses"][0]), ["landmarks"])

        r = pl.row(2, 0.1, [], config())
        self.assertEqual(r, {"frame": 2, "t": 0.1, "poses": []})
        # Compact JSON, as written.
        self.assertEqual(pl.dumps(r), '{"frame":2,"t":0.1,"poses":[]}')

    def test_points(self):
        # Kept in the order given, in landmarks and world alike.
        r = pl.row(0, 0.0, [pose(0.1)], config(points=[24, 0, 11]))
        p = r["poses"][0]
        self.assertEqual([q[1] for q in p["landmarks"]], [0.24, 0.0, 0.11])
        self.assertEqual([q[1] for q in p["world"]], [-0.24, 0.0, -0.11])
        # The order of the poses does not depend on the points kept.
        a, b = pose(0.1), pose(0.3)
        a["landmarks"][5][0] = 0.5  # a's point 5 is to the right of b's
        b["landmarks"][32][0] = 0.9
        r = pl.row(0, 0.0, [b, a], config(points=[5]))
        self.assertEqual([p["landmarks"][0][0] for p in r["poses"]], [0.5, 0.305])

    def test_missing_visibility(self):
        p = pose(0.1)
        p["landmarks"][0][3] = None
        r = pl.row(0, 0.0, [p], config(points=[0]))
        self.assertEqual(r["poses"][0]["landmarks"], [[0.1, 0.0, -0.1235, None]])

    def test_config_errors(self):
        # The config schema leaves the ranges to parse_config.
        for cfg in (
            {"fps": 0},
            {"fps": -1},
            {"fps": -0.5},
            {"fps": True},
            {"fps": "10"},
            {"fps": None},
            {"poses": 5},
            {"poses": 0},
            {"poses": 1.5},
            {"poses": True},
            {"points": []},
            {"points": None},
            {"points": 11},
            {"points": [33]},
            {"points": [-1]},
            {"points": [0, 33]},
            {"points": [0, 0]},
            {"points": [1.5]},
            {"points": [True]},
            {"points": [11, 12, 11]},
            {"world": "yes"},
            {"poses": -1},
            {"poses": "2"},
            {"minConfidence": 1.5},
            {"minConfidence": 1.0001},
            {"minConfidence": -0.1},
            {"minConfidence": "0.5"},
            {"minConfidence": None},
            {"faces": 1},
            [],
        ):
            with self.subTest(cfg=cfg):
                with tempfile.TemporaryDirectory() as d:
                    code, rows, err = run_bytes(b"x" * 10, cfg=cfg, tmpdir=d)
                    self.assertEqual(code, 1)
                    self.assertEqual(rows, [])
                    self.assertTrue(err.startswith("pose-landmarks: config:"), err)
                    self.assertEqual(err.count("\n"), 1, err)
                    self.assertEqual(os.listdir(d), [])

    def test_config_defaults(self):
        self.assertEqual(
            pl.parse_config({}),
            {"fps": None, "poses": 1, "points": None, "world": True, "minConfidence": 0.5},
        )
        self.assertEqual(pl.parse_config({"fps": 2, "poses": 4, "minConfidence": 0})["fps"], 2)
        self.assertEqual(pl.parse_config({"points": [0, 32]})["points"], [0, 32])
        # The ends of the ranges are inside them.
        self.assertEqual(pl.parse_config({"poses": 1, "minConfidence": 1})["minConfidence"], 1)
        self.assertEqual(pl.parse_config({"fps": 0.01})["fps"], 0.01)
        self.assertEqual(pl.parse_config({"points": list(range(33))})["points"], list(range(33)))

    def test_config_file(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "config.json")
            self.assertEqual(pl.read_config(p), {})  # missing: defaults
            with open(p, "w") as f:
                f.write("{")
            with self.assertRaises(pl.ConfigError):
                pl.read_config(p)


SPARSITY = "WARNING: [model_load.cc:123] Sparsity tensors may not yet be fully supported."
LEFT_OUT = "pose-landmarks: left out %d known MediaPipe start-up messages"


class TestQuiet(unittest.TestCase):
    """The filter on stderr, on lines in the forms MediaPipe and TensorFlow
    Lite log them."""

    NOISE = [
        "WARNING: All log messages before absl::InitializeLog() is called are written to STDERR",
        SPARSITY,
        "INFO: Created TensorFlow Lite XNNPACK delegate for CPU.",
        "W0000 00:00:1798867294.873223 33199027 inference_feedback_manager.cc:121] Feedback manager requires "
        "a model with a single signature inference. Disabling support for feedback tensors.",
        "W0000 00:00:1798867294.873223 33199027 landmark_projection_calculator.cc:186] Using NORM_RECT without "
        "IMAGE_DIMENSIONS is only supported for the square ROI. Provide IMAGE_DIMENSIONS or use PROJECTION_MATRIX.",
    ]
    KEPT = [
        "E0000 00:00:1798867294.873223 33199027 model_load.cc:9] Sparsity tensors may not yet be fully supported.",
        "ERROR: [model_load.cc:123] Sparsity tensors may not yet be fully supported.",
        "WARNING: [flatbuffer_to_litert.cc:9] Sparsity tensors not yet supported.",
        "W0000 00:00:1798867294.873223 33199027 other.cc:1] something else",
        "F0000 00:00:1798867294.873223 33199027 check.cc:1] Check failed: x",
        "Traceback (most recent call last):",
        "pose-landmarks: spooled 10 bytes",
        "",
    ]

    def filtered(self, data):
        with tempfile.TemporaryFile() as src, tempfile.TemporaryFile() as dst:
            src.write(data)
            src.seek(0)
            pl.filter_lines(src.fileno(), dst.fileno())
            dst.seek(0)
            return dst.read().decode()

    def test_filter(self):
        text = "\n".join(self.NOISE + self.KEPT) + "\n"
        want = "\n".join([LEFT_OUT % len(self.NOISE)] + self.KEPT) + "\n"
        self.assertEqual(self.filtered(text.encode()), want)

    def test_filter_ends(self):
        # An error stays the last line, also without a newline at its end.
        self.assertEqual(self.filtered(b"boom\n" + SPARSITY.encode() + b"\n"), "boom\n")
        self.assertEqual(self.filtered(b"boom"), "boom\n")
        self.assertEqual(self.filtered(b""), "")
        self.assertEqual(self.filtered(b"x" * 200000).replace("\n", ""), "x" * 200000)

    def child(self, body):
        """Runs body in a python whose stderr is filtered."""
        code = "import os, signal, sys\nimport pose_landmarks as pl\nend = pl.quiet_stderr()\n" + body
        p = subprocess.run(
            [sys.executable, "-c", code], cwd=HERE, stdin=subprocess.DEVNULL, capture_output=True, timeout=30,
            start_new_session=True,
        )
        return p.returncode, p.stdout.decode(), p.stderr.decode()

    def test_native_writes_are_filtered(self):
        code, out, err = self.child(
            "os.write(2, %r)\nsys.stderr.write('mine\\n')\nprint('row')\nend()\nsys.stderr.write('after\\n')\n"
            % (SPARSITY + "\n").encode()
        )
        self.assertEqual((code, out), (0, "row\n"))
        self.assertEqual(err, LEFT_OUT % 1 + "\nmine\nafter\n")

    def test_crash_keeps_last_lines(self):
        code, _, err = self.child("os.write(2, b'F0000 fatal: gone\\n')\nos.abort()\n")
        self.assertEqual(code, -signal.SIGABRT)
        self.assertEqual(err, "F0000 fatal: gone\n")

    def test_group_stop_keeps_last_lines(self):
        # The stop of a node is sent to its whole process group.
        code, _, err = self.child(
            "signal.signal(signal.SIGTERM, lambda *a: None)\nos.write(2, b'first\\n')\n"
            "import time; time.sleep(0.3)\n"
            "os.killpg(0, signal.SIGTERM)\ntime.sleep(0.3)\nos.write(2, b'last\\n')\nend()\n"
        )
        self.assertEqual(code, 0, err)
        self.assertEqual(err, "first\nlast\n")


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
        self.assertEqual([len(r["poses"]) for r in rows[:5]], [1, 0, 1, 0, 1])
        self.assertEqual(
            rows[5],
            {"summary": {"frames": 5, "processed": 5, "withPose": 3, "fps": 30.0, "width": 64, "height": 48}},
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
                self.assertTrue(err.startswith("pose-landmarks: "), err)
                self.assertEqual(made, [], "the detector was made for input that is not a video")
                self.assertEqual(os.listdir(self.spool), [])

    def test_failed_read_cleans(self):
        class Broken(io.RawIOBase):
            def readable(self):
                return True

            def readinto(self, b):
                raise OSError("read failed")

        out, err = io.StringIO(), io.StringIO()
        code = pl.run({}, Broken(), out, err, lambda c, f: StubDetector(), self.spool)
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
        env = dict(os.environ, POSE_LANDMARKS_TEST_SLOW="1", TMPDIR=self.spool)
        p = subprocess.Popen(
            [sys.executable, os.path.join(HERE, "pose_landmarks.py"), cfg],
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
    return os.environ.get("POSE_LANDMARKS_MODEL", pl.MODEL)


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
            cfg = {"poses": 2}
            code, rows, err = run_bytes(data, cfg=cfg, factory=pl.mediapipe_detector, tmpdir=spool)
            self.assertEqual(code, 0, err)
            self.assertEqual(len(rows), 61)
            for r in rows[:-1]:
                self.assertEqual(r["poses"], [])
            ts = [r["t"] for r in rows[:-1]]
            self.assertEqual(ts, sorted(set(ts)))
            self.assertEqual(
                rows[-1],
                {"summary": {"frames": 60, "processed": 60, "withPose": 0, "fps": 30.0, "width": 320, "height": 240}},
            )
            self.assertEqual(os.listdir(spool), [])


if __name__ == "__main__":
    unittest.main()
