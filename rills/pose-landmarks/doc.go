// Package poselandmarks holds the tests of the pose-landmarks rill, whose
// program is pose_landmarks.py (a Python script, not Go): it spools a video
// from the node's stdin, runs MediaPipe Pose Landmarker on its frames and
// writes one JSON row per processed frame. The Go tests run the Python
// unit tests (test_pose_landmarks.py) with the interpreter named by
// POSE_LANDMARKS_PYTHON, and skip when it or the packages are absent.
package poselandmarks
