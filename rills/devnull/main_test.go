package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestDevnullDiscards(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(strings.NewReader(strings.Repeat("row\n", 1000)), &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	if out.Len() != 0 {
		t.Fatalf("devnull wrote %d bytes to stdout", out.Len())
	}
	if !strings.Contains(errb.String(), "4000 bytes") {
		t.Fatalf("stderr %q: want the count logged", errb.String())
	}
}
