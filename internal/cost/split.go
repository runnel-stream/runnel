package cost

import (
	"math"
	"math/bits"
	"sort"
	"time"
)

// Machine is a Kubernetes Node as the split sees it.
type Machine struct {
	Name        string
	Labels      map[string]string
	MilliCPU    int64 // allocatable
	MemoryBytes int64 // allocatable
	Kept        bool  // matches a NodeClass selector
}

// Pod is a Runnel pod bound to a machine; callers pass only bound pods. A
// pod is either System or names a Run: one that is neither lands on the
// project line with empty names, so callers should not pass it.
type Pod struct {
	Machine     string
	MilliCPU    int64 // sum of container requests
	MemoryBytes int64
	// Start is when the pod was bound; a zero Start counts from the start
	// of the minute. A zero End: still running.
	Start, End time.Time
	System     bool // a pod of the installation

	// Project, Environment, Pipeline, Queue and Run (its UID) name a Run's
	// pod.
	Project, Environment, Pipeline, Queue, Run string
}

// Well-known Node labels a point is described by.
const (
	labelInstanceType = "node.kubernetes.io/instance-type"
	labelZone         = "topology.kubernetes.io/zone"
)

// spotLabels are the labels, with the value that says so, by which GKE,
// EKS and Karpenter mark a spot machine, tried in this order.
var spotLabels = [][2]string{
	{"cloud.google.com/gke-spot", "true"},
	{"eks.amazonaws.com/capacityType", "SPOT"},
	{"karpenter.sh/capacity-type", "spot"},
}

// minuteMillis is a minute in milliseconds, the unit machine-seconds are
// rounded to.
const minuteMillis = 60_000

// millisPerHour is an hour in milliseconds.
const millisPerHour = 3_600_000

// noRequestMilliCPU is what a pod without requests weighs as.
const noRequestMilliCPU = 10

// share is one line's part of one machine's minute while it is summed.
type share struct {
	point Point
	raw   float64 // the sum of its pods' weights, each scaled by its seconds over 60
}

// Split returns the points of the minute starting at minute (UTC,
// truncated), a tick point included, sorted by machine then line then run.
func Split(minute time.Time, machines []Machine, pods []Pod, prices Prices, currency string) []Point {
	from := minute.UTC().Truncate(time.Minute)
	to := from.Add(time.Minute)

	// The pods of each machine that were there during the minute, with
	// their seconds in it.
	type present struct {
		pod     *Pod
		seconds float64
	}
	onMachine := map[string][]present{}
	for i := range pods {
		p := &pods[i]
		if s := secondsIn(p, from, to); s > 0 {
			onMachine[p.Machine] = append(onMachine[p.Machine], present{pod: p, seconds: s})
		}
	}

	sorted := make([]*Machine, 0, len(machines))
	seen := map[string]bool{}
	for i := range machines {
		if !seen[machines[i].Name] {
			seen[machines[i].Name] = true
			sorted = append(sorted, &machines[i])
		}
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	var points []Point
	for _, m := range sorted {
		here := onMachine[m.Name]
		group, perHour, shared, priced := prices.For(m.Labels)
		// An unpriced machine is split as Runnel's whole.
		shared = priced && shared
		// A machine with no Runnel pod counts only when it is Runnel's
		// whole: a shared one charges its Runnel pods and nothing else.
		if len(here) == 0 && (shared || (!m.Kept && !priced)) {
			continue
		}

		base := Point{V: SchemaVersion, TS: from, Machine: m.Name, MachineGroup: group,
			InstanceType: m.Labels[labelInstanceType], Zone: m.Labels[labelZone]}
		for _, l := range spotLabels {
			if m.Labels[l[0]] == l[1] {
				base.Spot, base.SpotLabel = true, l[0]+"="+l[1]
				break
			}
		}
		if priced {
			base.Currency = currency
		}

		// Merge the pods into one share per line, by scaled weight.
		var shares []*share
		byKey := map[Point]*share{}
		var total float64
		for _, pr := range here {
			pt := base
			if pr.pod.System {
				pt.Line = LineSystem
			} else {
				pt.Line = LineProject
				pt.Project, pt.Environment, pt.Pipeline = pr.pod.Project, pr.pod.Environment, pr.pod.Pipeline
				pt.Queue, pt.Run = pr.pod.Queue, pr.pod.Run
			}
			w := weight(m, pr.pod) * pr.seconds / 60
			total += w
			if s, ok := byKey[pt]; ok {
				s.raw += w
				continue
			}
			s := &share{point: pt, raw: w}
			byKey[pt] = s
			shares = append(shares, s)
		}
		if len(shares) == 0 {
			idle := base
			idle.Line = LineIdle
			shares = append(shares, &share{point: idle, raw: 1})
			total = 1
		}
		sort.SliceStable(shares, func(i, j int) bool { return less(shares[i].point, shares[j].point) })

		// Each share's weight becomes milliseconds of the machine's minute:
		// in proportion on a machine that is Runnel's whole, as is on a
		// shared one unless they would pay for more than the minute.
		scale := minuteMillis / total
		if shared && total <= 1 {
			scale = minuteMillis
		}
		ms := make([]int64, len(shares))
		var sum int64
		for i, s := range shares {
			ms[i] = int64(math.Round(s.raw * scale))
			sum += ms[i]
		}
		if !shared || sum > minuteMillis {
			settle(ms, minuteMillis-sum)
		}

		amounts := make([]int64, len(shares))
		sum = 0
		for i := range shares {
			amounts[i] = atPrice(ms[i], perHour)
			sum += amounts[i]
		}
		if priced && !shared {
			settle(amounts, atPrice(minuteMillis, perHour)-sum)
		}

		for i, s := range shares {
			s.point.MachineSeconds = float64(ms[i]) / 1000
			if priced {
				a := amounts[i]
				s.point.AmountMicros = &a
			}
			points = append(points, s.point)
		}
	}
	return append(points, Point{V: SchemaVersion, TS: from, Line: LineTick})
}

// secondsIn is how long, within [from, to), the pod was bound and not
// ended.
func secondsIn(p *Pod, from, to time.Time) float64 {
	start, end := p.Start, to
	if start.Before(from) {
		start = from
	}
	if !p.End.IsZero() && p.End.Before(end) {
		end = p.End
	}
	if !end.After(start) {
		return 0
	}
	return end.Sub(start).Seconds()
}

// weight is the larger of the pod's CPU and memory requests over what the
// machine has, at most 1. A resource the machine reports none of weighs
// nothing; a pod whose requests weigh nothing weighs as 10m CPU, or 10m of
// 1000m on a machine that reports no CPU.
func weight(m *Machine, p *Pod) float64 {
	var w float64
	if m.MilliCPU > 0 {
		w = float64(p.MilliCPU) / float64(m.MilliCPU)
	}
	if m.MemoryBytes > 0 {
		w = max(w, float64(p.MemoryBytes)/float64(m.MemoryBytes))
	}
	if w <= 0 {
		if m.MilliCPU > 0 {
			w = noRequestMilliCPU / float64(m.MilliCPU)
		} else {
			w = noRequestMilliCPU / 1000.0
		}
	}
	return min(w, 1)
}

// lineOrder is the order of a machine's lines.
var lineOrder = map[string]int{LineProject: 0, LineSystem: 1, LineIdle: 2}

// less orders the points of one machine by line, then Run, then the rest
// of the Run's line so that the order never depends on the input's.
func less(a, b Point) bool {
	if a.Line != b.Line {
		return lineOrder[a.Line] < lineOrder[b.Line]
	}
	for _, f := range [][2]string{{a.Run, b.Run}, {a.Project, b.Project}, {a.Environment, b.Environment},
		{a.Pipeline, b.Pipeline}, {a.Queue, b.Queue}} {
		if f[0] != f[1] {
			return f[0] < f[1]
		}
	}
	return false
}

// atPrice is ms milliseconds at perHour micros an hour, rounded half away
// from zero. The product is taken in 128 bits so no price overflows it.
func atPrice(ms, perHour int64) int64 {
	if ms <= 0 || perHour <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(uint64(ms), uint64(perHour))
	lo, carry := bits.Add64(lo, millisPerHour/2, 0)
	hi += carry
	q, _ := bits.Div64(hi, lo, millisPerHour)
	return int64(q)
}

// settle adds the rounding remainder to the largest value, the first of
// equals, so the values sum as they must. A negative remainder larger than
// that value is taken from the next largest in turn, so none goes below
// zero.
func settle(values []int64, remainder int64) {
	if remainder == 0 || len(values) == 0 {
		return
	}
	order := make([]int, len(values))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool { return values[order[i]] > values[order[j]] })
	if remainder > 0 {
		values[order[0]] += remainder
		return
	}
	for _, i := range order {
		take := min(-remainder, values[i])
		values[i] -= take
		remainder += take
		if remainder == 0 {
			return
		}
	}
}
