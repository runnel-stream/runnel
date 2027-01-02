package poselandmarks

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// python returns the interpreter that has the rill's packages, named by
// POSE_LANDMARKS_PYTHON (a venv's python). It skips the test when that is
// unset or lacks a package.
func python(t *testing.T) string {
	t.Helper()
	py := os.Getenv("POSE_LANDMARKS_PYTHON")
	if py == "" {
		t.Skip("POSE_LANDMARKS_PYTHON is not set: the pose-landmarks rill's Python tests need a python with its packages " +
			"(python3.12 -m venv; pip install --no-deps --require-hashes --only-binary=:all: -r requirements.txt)")
	}
	cmd := exec.Command(py, "-c", "import cv2, numpy, mediapipe")
	cmd.Env = append(os.Environ(), "PYTHONDONTWRITEBYTECODE=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("%s (POSE_LANDMARKS_PYTHON) lacks the rill's packages: %v: %s", py, err, lastLine(string(out)))
	}
	return py
}

// unittest runs the Python tests named by names and fails with their
// output when one fails; it returns the output.
func unittest(t *testing.T, py string, names ...string) string {
	t.Helper()
	cmd := exec.Command(py, append([]string{"-m", "unittest", "-v"}, names...)...)
	cmd.Env = append(os.Environ(), "TMPDIR="+t.TempDir(), "PYTHONDONTWRITEBYTECODE=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("python tests failed: %v\n%s", err, out)
	}
	return string(out)
}

func TestPythonUnits(t *testing.T) {
	py := python(t)
	out := unittest(t, py, "test_pose_landmarks.TestPure", "test_pose_landmarks.TestQuiet", "test_pose_landmarks.TestVideo")
	if strings.Contains(out, "skipped") {
		t.Fatalf("a python test was skipped:\n%s", out)
	}
}

func TestRealModelOnBlankVideo(t *testing.T) {
	py := python(t)
	model := os.Getenv("POSE_LANDMARKS_MODEL")
	if model == "" {
		model = "/usr/local/lib/runnel/pose_landmarker_full.task"
	}
	if st, err := os.Stat(model); err != nil || st.IsDir() {
		t.Skipf("the model file %s is absent (set POSE_LANDMARKS_MODEL to a pose_landmarker_full.task)", model)
	}
	out := unittest(t, py, "test_pose_landmarks.TestRealModel")
	if strings.Contains(out, "skipped") {
		t.Fatalf("the real-model test was skipped:\n%s", out)
	}
}

func lastLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.LastIndexByte(s, '\n'); i >= 0 {
		return s[i+1:]
	}
	return s
}
