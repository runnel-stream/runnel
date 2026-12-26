// Package facelandmarks holds the tests of the face-landmarks rill, whose
// program is face_landmarks.py (a Python script, not Go): it spools a video
// from the node's stdin, runs MediaPipe Face Landmarker on its frames and
// writes one JSON row per processed frame. The Go tests run the Python
// unit tests (test_face_landmarks.py) with the interpreter named by
// FACE_LANDMARKS_PYTHON, and skip when it or the packages are absent.
package facelandmarks
