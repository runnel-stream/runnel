"""The face-landmarks rill.

Reads one video file's bytes on stdin, spools them to a file in the
temporary directory, decodes the video with OpenCV and runs MediaPipe Face
Landmarker (video mode, CPU) on its frames. Writes one JSON row per
processed frame on stdout, then a summary row:

    {"frame":120,"t":4.0,"faces":[{"box":[x,y,w,h],"blendshapes":{...},"pose":[16 numbers]}]}
    {"summary":{"frames":N,"processed":M,"withFace":K,"fps":F,"width":W,"height":H}}

The config is /runnel/config.json, or the path given as the first
argument. The model file is /usr/local/lib/runnel/face_landmarker.task, or
the path in FACE_LANDMARKS_MODEL. Nothing is fetched at run time.

The spooled video is removed on every exit path: success, failure, SIGTERM
and SIGINT.
"""

import json
import math
import os
import shutil
import signal
import sys
import tempfile
import time

CONFIG = "/runnel/config.json"
MODEL = "/usr/local/lib/runnel/face_landmarker.task"
PROGRESS_EVERY = 10.0  # seconds between progress lines
_SIGNALS = (signal.SIGTERM, signal.SIGINT)

DEFAULTS = {
    "fps": None,
    "faces": 1,
    "blendshapes": True,
    "pose": True,
    "landmarks": False,
    "minConfidence": 0.5,
}


class ConfigError(Exception):
    pass


class Failure(Exception):
    """Fails the node with its message."""


class Terminated(BaseException):
    """Raised by the SIGTERM and SIGINT handler, so that finally blocks run."""

    def __init__(self, signum):
        super().__init__(signum)
        self.signum = signum


def _number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def parse_config(cfg):
    """Checks cfg and returns it with the defaults filled in."""
    if not isinstance(cfg, dict):
        raise ConfigError("not a JSON object")
    unknown = sorted(set(cfg) - set(DEFAULTS))
    if unknown:
        raise ConfigError('unknown field "%s"' % unknown[0])
    out = dict(DEFAULTS)
    out.update(cfg)
    if "fps" in cfg and not (_number(out["fps"]) and out["fps"] > 0):
        raise ConfigError("fps must be a number above 0")
    f = out["faces"]
    if not (isinstance(f, int) and not isinstance(f, bool) and 1 <= f <= 4):
        raise ConfigError("faces must be a whole number from 1 to 4")
    for k in ("blendshapes", "pose", "landmarks"):
        if not isinstance(out[k], bool):
            raise ConfigError("%s must be true or false" % k)
    if not (_number(out["minConfidence"]) and 0 <= out["minConfidence"] <= 1):
        raise ConfigError("minConfidence must be a number from 0 to 1")
    return out


def read_config(path):
    """Reads the config file; a missing or empty file is the defaults."""
    try:
        with open(path, encoding="utf-8") as f:
            text = f.read()
    except FileNotFoundError:
        return {}
    except OSError as e:
        raise ConfigError(str(e))
    if not text.strip():
        return {}
    try:
        return json.loads(text)
    except ValueError as e:
        raise ConfigError("%s: %s" % (path, e))


def sample(frame_index, timestamp, source_fps, target_fps):
    """Tells whether a frame is processed: every frame without a target rate
    or with one at or above the source's, else the first frame of each
    1/target_fps interval of the timeline."""
    if not target_fps or not source_fps or source_fps <= 0 or target_fps >= source_fps:
        return True
    if frame_index == 0:
        return True
    # Half a source frame of slack, so that times rounded by the decoder
    # (whole milliseconds) fall into the same interval as exact ones.
    slack = 0.5 * target_fps / source_fps
    cur = math.floor(timestamp * target_fps + slack)
    prev = math.floor((timestamp - 1.0 / source_fps) * target_fps + slack)
    return cur > prev


class TimeSampler:
    """Samples by the frames' times alone, for a video whose container gives
    no frame rate: the first frame at or after each 1/target_fps step."""

    def __init__(self, target_fps):
        self.target = target_fps
        self.due = None

    def take(self, timestamp):
        if not self.target:
            return True
        if self.due is not None and timestamp < self.due - 1e-6:
            return False
        self.due = (math.floor(timestamp * self.target + 1e-6) + 1) / self.target
        return True


def box(points):
    """[x, y, width, height] of the points' bounds, 4 decimals."""
    xs = [p[0] for p in points]
    ys = [p[1] for p in points]
    x0, y0 = min(xs), min(ys)
    return [round(x0, 4), round(y0, 4), round(max(xs) - x0, 4), round(max(ys) - y0, 4)]


def row(frame, t, faces, config):
    """One frame's row. A face is a dict with landmarks ([x,y,z] points),
    blendshapes ((name, score) pairs) and pose (16 numbers); the row keeps
    what the config asks for, faces ordered left to right by box centre."""
    out = []
    for f in faces:
        b = box(f["landmarks"])
        o = {"box": b}
        if config["blendshapes"]:
            o["blendshapes"] = {name: round(float(score), 4) for name, score in f.get("blendshapes") or []}
        if config["pose"]:
            o["pose"] = [round(float(v), 6) for v in f.get("pose") or []]
        if config["landmarks"]:
            o["landmarks"] = [[round(float(c), 4) for c in p] for p in f["landmarks"]]
        out.append((b[0] + b[2] / 2, o))
    out.sort(key=lambda e: e[0])
    return {"frame": frame, "t": round(t, 3), "faces": [o for _, o in out]}


def dumps(v):
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False)


class MediaPipeDetector:
    """MediaPipe Face Landmarker in video mode."""

    def __init__(self, config, model):
        from mediapipe.tasks.python.core.base_options import BaseOptions
        from mediapipe.tasks.python.vision import face_landmarker as mpfl
        from mediapipe.tasks.python.vision.core import image as mpimage
        from mediapipe.tasks.python.vision.core.vision_task_running_mode import VisionTaskRunningMode

        self._image = mpimage
        c = config["minConfidence"]
        options = mpfl.FaceLandmarkerOptions(
            base_options=BaseOptions(model_asset_path=model),
            running_mode=VisionTaskRunningMode.VIDEO,
            num_faces=config["faces"],
            min_face_detection_confidence=c,
            min_face_presence_confidence=c,
            min_tracking_confidence=c,
            output_face_blendshapes=config["blendshapes"],
            output_facial_transformation_matrixes=config["pose"],
        )
        self._landmarker = mpfl.FaceLandmarker.create_from_options(options)

    def detect(self, rgb, timestamp_ms):
        img = self._image.Image(image_format=self._image.ImageFormat.SRGB, data=rgb)
        res = self._landmarker.detect_for_video(img, timestamp_ms)
        faces = []
        for i, lms in enumerate(res.face_landmarks):
            f = {"landmarks": [[p.x, p.y, p.z] for p in lms]}
            if res.face_blendshapes and i < len(res.face_blendshapes):
                f["blendshapes"] = [(c.category_name, c.score) for c in res.face_blendshapes[i]]
            if res.facial_transformation_matrixes and i < len(res.facial_transformation_matrixes):
                f["pose"] = [float(v) for v in res.facial_transformation_matrixes[i].reshape(-1)]
            faces.append(f)
        return faces

    def close(self):
        self._landmarker.close()


def mediapipe_detector(config, source_fps):
    model = os.environ.get("FACE_LANDMARKS_MODEL", MODEL)
    if not os.path.isfile(model):
        raise Failure("the model file %s is missing" % model)
    return MediaPipeDetector(config, model)


class SlowStubDetector:
    """FACE_LANDMARKS_TEST_SLOW=1: finds no faces, slowly (the signal test)."""

    def detect(self, rgb, timestamp_ms):
        time.sleep(0.2)
        return []

    def close(self):
        pass


def _spool(stdin, tmpdir, holder):
    """Copies stdin to a new file in tmpdir and returns its size. The
    file's path is put in holder as it is made, with SIGTERM and SIGINT
    held back meanwhile, so that no signal leaves a file nobody removes."""
    old = signal.pthread_sigmask(signal.SIG_BLOCK, _SIGNALS)
    try:
        fd, path = tempfile.mkstemp(prefix="face-landmarks-", suffix=".video", dir=tmpdir)
        holder.append(path)
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, old)
    with os.fdopen(fd, "wb") as f:
        shutil.copyfileobj(stdin, f, 1 << 20)
        return f.tell()


def _process(config, path, stdout, stderr, detector_factory):
    import cv2

    cap = cv2.VideoCapture(path)
    detector = None
    try:
        if not cap.isOpened():
            raise Failure("the input is not a video the decoder can open")
        fps = cap.get(cv2.CAP_PROP_FPS)
        if not (fps and math.isfinite(fps) and fps > 0):
            fps = 0.0
        width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
        height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
        total = int(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0)
        # grab() reads and decodes a frame; retrieve() converts it to an
        # image, done only for the frames processed.
        ok = cap.grab()
        if not ok:
            raise Failure("no frame of the input could be decoded")
        stderr.write(
            "face-landmarks: video %dx%d, %.3f fps, about %d frames\n" % (width, height, fps, total)
        )
        detector = detector_factory(config, fps)
        step = 1.0 / fps if fps else 1.0 / 30
        by_time = None if fps else TimeSampler(config["fps"])
        frames = processed = with_face = 0
        prev_ms = -1
        last_log = time.monotonic()
        while ok:
            ms = cap.get(cv2.CAP_PROP_POS_MSEC)
            t = ms / 1000.0 if ms and math.isfinite(ms) and ms > 0 else frames * step
            # t is the decoder's time in whole milliseconds, strictly
            # increasing; frame / fps where the decoder's does not grow.
            t_ms = int(round(t * 1000))
            if t_ms <= prev_ms:
                t_ms = max(int(round(frames * step * 1000)), prev_ms + 1)
            prev_ms = t_ms
            t = t_ms / 1000.0
            take = by_time.take(t) if by_time else sample(frames, t, fps, config["fps"])
            if take:
                ok, frame = cap.retrieve()
                if not ok:
                    raise Failure("frame %d could not be decoded" % frames)
                rgb = cv2.cvtColor(frame, cv2.COLOR_BGR2RGB)
                faces = detector.detect(rgb, t_ms)
                processed += 1
                if faces:
                    with_face += 1
                stdout.write(dumps(row(frames, t, faces, config)) + "\n")
                stdout.flush()
            frames += 1
            now = time.monotonic()
            if now - last_log >= PROGRESS_EVERY:
                stderr.write("face-landmarks: %d of about %d frames, %d processed\n" % (frames, total, processed))
                last_log = now
            ok = cap.grab()
        summary = {
            "frames": frames,
            "processed": processed,
            "withFace": with_face,
            "fps": round(fps, 3),
            "width": width,
            "height": height,
        }
        stdout.write(dumps({"summary": summary}) + "\n")
        stdout.flush()
        stderr.write("face-landmarks: %d frames, %d processed, %d with a face\n" % (frames, processed, with_face))
    finally:
        cap.release()
        if detector is not None:
            detector.close()


def run(config, stdin, stdout, stderr, detector_factory, tmpdir):
    """Runs the rill: config is the parsed JSON (checked here), stdin a
    binary stream, stdout and stderr text streams. Returns the exit code."""
    try:
        config = parse_config(config)
    except ConfigError as e:
        stderr.write("face-landmarks: config: %s\n" % e)
        return 1
    def on_signal(signum, _frame):
        # A second signal must not cut the clean-up short.
        for s in _SIGNALS:
            signal.signal(s, signal.SIG_IGN)
        raise Terminated(signum)

    previous = {}
    for s in _SIGNALS:
        try:
            previous[s] = signal.signal(s, on_signal)
        except ValueError:  # not the main thread
            pass
    spooled = []
    try:
        size = _spool(stdin, tmpdir, spooled)
        if size == 0:
            raise Failure("the input is empty")
        stderr.write("face-landmarks: spooled %d bytes\n" % size)
        _process(config, spooled[0], stdout, stderr, detector_factory)
        return 0
    except Failure as e:
        stderr.write("face-landmarks: %s\n" % e)
        return 1
    except BrokenPipeError:
        stderr.write("face-landmarks: the output was closed before the end\n")
        return 1
    except Terminated as e:
        stderr.write("face-landmarks: stopped by signal %d\n" % e.signum)
        return 128 + e.signum
    except Exception as e:  # the decoder or the model failed
        stderr.write("face-landmarks: %s: %s\n" % (type(e).__name__, e))
        return 1
    finally:
        # A signal now waits until the file is removed and the handlers
        # are back.
        old = signal.pthread_sigmask(signal.SIG_BLOCK, _SIGNALS)
        try:
            for path in spooled:
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass
            for s, h in previous.items():
                signal.signal(s, h)
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, old)


def main(argv):
    path = argv[1] if len(argv) > 1 else CONFIG
    try:
        cfg = read_config(path)
    except ConfigError as e:
        sys.stderr.write("face-landmarks: config: %s\n" % e)
        return 1
    factory = mediapipe_detector
    if os.environ.get("FACE_LANDMARKS_TEST_SLOW") == "1":
        factory = lambda c, fps: SlowStubDetector()  # noqa: E731
    try:
        code = run(cfg, sys.stdin.buffer, sys.stdout, sys.stderr, factory, tempfile.gettempdir())
    except Terminated as e:  # a signal while run was writing its last message
        code = 128 + e.signum
    try:
        sys.stdout.flush()
    except BrokenPipeError:
        code = 1
    if code != 0:
        # What stdout still buffers would fail again at exit, with an
        # "Exception ignored" message: it goes nowhere instead.
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())
        os.close(devnull)
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv))
