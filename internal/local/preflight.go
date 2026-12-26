package local

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// What Docker needs for Runnel to run in it. Docker Desktop set to 4 GB
// reports somewhat less than 4 GiB, so Preflight refuses only below 3.5.
const (
	minCPUs     = 2
	needGiB     = 4
	minMemBytes = 7 << 29 // 3.5 GiB
)

// Machine is what Docker has to give: on a Mac, the share its virtual
// machine was given.
type Machine struct {
	CPUs     int
	MemBytes int64
}

// Preflight checks that Docker answers and has at least 2 CPUs and about
// 4 GiB (3.5 measured), and returns what it has.
func Preflight(ctx context.Context, d Docker) (Machine, error) {
	out, err := d.Run(ctx, "info", "--format", "{{.NCPU}} {{.MemTotal}}")
	if err != nil {
		return Machine{}, fmt.Errorf("Docker is not running (docker info failed: %w)", err)
	}
	m, err := parseMachine(out)
	if err != nil {
		return Machine{}, err
	}
	// Some versions of docker succeed with zeros when no daemon answers.
	if m.CPUs == 0 {
		return Machine{}, fmt.Errorf("Docker is not running (docker info failed: it reported no CPUs)")
	}
	if m.CPUs < minCPUs || m.MemBytes < minMemBytes {
		return Machine{}, fmt.Errorf("Docker has %s and %s GiB; Runnel needs %d CPUs and %d GiB",
			cpus(m.CPUs), gib(m.MemBytes), minCPUs, needGiB)
	}
	return m, nil
}

// parseMachine reads "<CPUs> <bytes of memory>".
func parseMachine(out string) (Machine, error) {
	bad := fmt.Errorf("docker info answered %q, not a number of CPUs and of bytes", strings.TrimSpace(out))
	f := strings.Fields(out)
	if len(f) != 2 {
		return Machine{}, bad
	}
	n, err := strconv.Atoi(f[0])
	if err != nil || n < 0 {
		return Machine{}, bad
	}
	mem, err := strconv.ParseInt(f[1], 10, 64)
	if err != nil || mem < 0 {
		return Machine{}, bad
	}
	return Machine{CPUs: n, MemBytes: mem}, nil
}

func cpus(n int) string {
	if n == 1 {
		return "1 CPU"
	}
	return fmt.Sprintf("%d CPUs", n)
}

// gib is b in GiB with one decimal, rounded down: just under 3.5 GiB
// must not read as 3.5 in a refusal.
func gib(b int64) string {
	tenths := b * 10 >> 30
	return fmt.Sprintf("%d.%d", tenths/10, tenths%10)
}
