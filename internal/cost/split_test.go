package cost

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "runnel.stream/runnel/api/v1alpha1"
)

// minute is the minute every test splits.
var minute = time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

// gib is a gibibyte in bytes.
const gib = 1 << 30

// machine is a 4-CPU, 16 GiB machine in pool runnel.
func machine(name string) Machine {
	return Machine{Name: name, Labels: map[string]string{"pool": "runnel"}, MilliCPU: 4000, MemoryBytes: 16 * gib}
}

// runPod is a pod of Run run on machine m with the given CPU request,
// there the whole minute.
func runPod(m, run string, milliCPU int64) Pod {
	return Pod{Machine: m, MilliCPU: milliCPU, Start: minute.Add(-time.Hour),
		Project: "p", Environment: "dev", Pipeline: "pl", Run: run}
}

// pricesFor prices pool runnel at perHour, shared or not.
func pricesFor(perHour string, shared bool) Prices {
	return NewPrices(&v1.PriceListSpec{Machines: []v1.MachinePrice{
		{Name: "runnel", NodeSelector: map[string]string{"pool": "runnel"}, PerHour: perHour, Shared: shared},
	}})
}

// withoutTick checks that the last point is the minute's tick and returns
// the others.
func withoutTick(t *testing.T, points []Point) []Point {
	t.Helper()
	require.NotEmpty(t, points)
	last := points[len(points)-1]
	require.Equal(t, Point{V: 1, TS: minute, Line: LineTick}, last)
	return points[:len(points)-1]
}

// micros returns the amount of p, failing when it is nil.
func micros(t *testing.T, p Point) int64 {
	t.Helper()
	require.NotNil(t, p.AmountMicros, "%+v", p)
	return *p.AmountMicros
}

// TestUnsharedMachineSumsToItsPrice: on an unshared machine two Runs of
// weights 0.5 and 0.25 split the whole minute two to one.
func TestUnsharedMachineSumsToItsPrice(t *testing.T) {
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{runPod("m1", "run-a", 2000), runPod("m1", "run-b", 1000)},
		pricesFor("0.036", false), "USD"))
	require.Len(t, points, 2)
	a, b := points[0], points[1]
	require.Equal(t, "run-a", a.Run)
	require.Equal(t, "run-b", b.Run)
	require.Equal(t, 40.0, a.MachineSeconds)
	require.Equal(t, 20.0, b.MachineSeconds)
	require.Equal(t, int64(400), micros(t, a))
	require.Equal(t, int64(200), micros(t, b))
	for _, p := range points {
		require.Equal(t, LineProject, p.Line)
		require.Equal(t, "m1", p.Machine)
		require.Equal(t, "runnel", p.MachineGroup)
		require.Equal(t, "USD", p.Currency)
		require.Equal(t, "p", p.Project)
		require.Equal(t, "dev", p.Environment)
		require.Equal(t, "pl", p.Pipeline)
		require.Equal(t, minute, p.TS)
		require.Equal(t, 1, p.V)
	}
}

// TestIdleMachine: a kept machine with no pod puts its whole minute on
// idle.
func TestIdleMachine(t *testing.T) {
	m := machine("m1")
	m.Kept = true
	points := withoutTick(t, Split(minute, []Machine{m}, nil, pricesFor("0.036", false), "USD"))
	require.Len(t, points, 1)
	require.Equal(t, LineIdle, points[0].Line)
	require.Equal(t, "m1", points[0].Machine)
	require.Equal(t, 60.0, points[0].MachineSeconds)
	require.Equal(t, int64(600), micros(t, points[0]))
	require.Empty(t, points[0].Run)
	require.Empty(t, points[0].Project)
}

// TestSharedMachineChargesOnlyWeights: a pod of weight 0.25 on a shared
// machine pays a quarter of the minute, and the rest is not recorded.
func TestSharedMachineChargesOnlyWeights(t *testing.T) {
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{runPod("m1", "run-a", 1000)}, pricesFor("0.036", true), "USD"))
	require.Len(t, points, 1)
	require.Equal(t, LineProject, points[0].Line)
	require.Equal(t, 15.0, points[0].MachineSeconds)
	require.Equal(t, int64(150), micros(t, points[0]))
}

// TestSharedMachineCapped: weights summing to 1.5 on a shared machine are
// scaled down so the machine's minute is never paid more than once.
func TestSharedMachineCapped(t *testing.T) {
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{runPod("m1", "a", 2000), runPod("m1", "b", 2000), runPod("m1", "c", 2000)},
		pricesFor("0.036", true), "USD"))
	require.Len(t, points, 3)
	var sum float64
	var amount int64
	for _, p := range points {
		require.Equal(t, 20.0, p.MachineSeconds)
		sum += p.MachineSeconds
		amount += micros(t, p)
	}
	require.Equal(t, 60.0, sum)
	require.Equal(t, int64(600), amount)
}

// TestPartOfMinute: a pod there for the second half of the minute weighs
// half as much as an equal pod there for all of it.
func TestPartOfMinute(t *testing.T) {
	late := runPod("m1", "late", 1000)
	late.Start = minute.Add(30 * time.Second)
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{runPod("m1", "full", 1000), late}, pricesFor("0.036", false), "USD"))
	require.Len(t, points, 2)
	require.Equal(t, "full", points[0].Run)
	require.Equal(t, 40.0, points[0].MachineSeconds)
	require.Equal(t, "late", points[1].Run)
	require.Equal(t, 20.0, points[1].MachineSeconds)

	// A pod that ended a quarter into the minute counts for that quarter.
	early := runPod("m1", "early", 1000)
	early.End = minute.Add(15 * time.Second)
	points = withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{early}, pricesFor("0.036", true), "USD"))
	require.Len(t, points, 1)
	require.Equal(t, 3.75, points[0].MachineSeconds)
}

// TestNoRequestsWeighsTenMilli: a pod without requests weighs as 10m CPU.
func TestNoRequestsWeighsTenMilli(t *testing.T) {
	pod := runPod("m1", "a", 0)
	points := withoutTick(t, Split(minute, []Machine{machine("m1")}, []Pod{pod}, pricesFor("0.036", true), "USD"))
	require.Len(t, points, 1)
	// 10m of 4000m is 0.0025 of the minute.
	require.Equal(t, 0.15, points[0].MachineSeconds)
}

// TestRequestsAboveAllocatable: a pod asking for more than the machine has
// weighs 1, and memory counts when it is the larger ratio.
func TestRequestsAboveAllocatable(t *testing.T) {
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{runPod("m1", "a", 8000)}, pricesFor("0.036", true), "USD"))
	require.Len(t, points, 1)
	require.Equal(t, 60.0, points[0].MachineSeconds)

	mem := runPod("m1", "a", 100)
	mem.MemoryBytes = 8 * gib
	points = withoutTick(t, Split(minute, []Machine{machine("m1")}, []Pod{mem}, pricesFor("0.036", true), "USD"))
	require.Len(t, points, 1)
	require.Equal(t, 30.0, points[0].MachineSeconds)
}

// TestUnpricedMachine: a machine no entry prices still gets its seconds,
// with no amount and no group.
func TestUnpricedMachine(t *testing.T) {
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{runPod("m1", "a", 1000)}, Prices{}, "USD"))
	require.Len(t, points, 1)
	require.Equal(t, 60.0, points[0].MachineSeconds)
	require.Nil(t, points[0].AmountMicros)
	require.Equal(t, "", points[0].MachineGroup)
	require.Equal(t, "", points[0].Currency)
}

// TestSystemPodLine: a pod of the installation puts its share on the
// system line, which names no project or Run.
func TestSystemPodLine(t *testing.T) {
	sys := Pod{Machine: "m1", MilliCPU: 1000, Start: minute.Add(-time.Hour), System: true}
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{sys, runPod("m1", "a", 1000)}, pricesFor("0.036", false), "USD"))
	require.Len(t, points, 2)
	require.Equal(t, LineProject, points[0].Line)
	require.Equal(t, LineSystem, points[1].Line)
	require.Equal(t, 30.0, points[1].MachineSeconds)
	require.Equal(t, int64(300), micros(t, points[1]))
	require.Empty(t, points[1].Project)
	require.Empty(t, points[1].Run)
}

// TestUncountedMachineHasNoPoints: a machine with no Runnel pod that is
// neither kept nor priced by an unshared entry is not Runnel's.
func TestUncountedMachineHasNoPoints(t *testing.T) {
	other := machine("shared")
	stranger := Machine{Name: "stranger", Labels: map[string]string{"pool": "other"}, MilliCPU: 4000, MemoryBytes: gib}
	points := Split(minute, []Machine{other, stranger}, nil, pricesFor("0.036", true), "USD")
	require.Equal(t, []Point{{V: 1, TS: minute, Line: LineTick}}, points)

	// Without any entry, an unkept machine with no pod is not counted
	// either.
	points = Split(minute, []Machine{stranger}, nil, Prices{}, "USD")
	require.Equal(t, []Point{{V: 1, TS: minute, Line: LineTick}}, points)
}

// TestTickAlways: with no machine at all the minute still has its tick,
// which holds only v, ts and line.
func TestTickAlways(t *testing.T) {
	points := Split(minute, nil, nil, Prices{}, "")
	require.Equal(t, []Point{{V: 1, TS: minute, Line: LineTick}}, points)
	b, err := json.Marshal(points[0])
	require.NoError(t, err)
	require.JSONEq(t, `{"v":1,"ts":"2026-12-20T10:15:00Z","line":"tick"}`, string(b))
}

// TestSameRunTwoPodsMerged: two pods of one Run on one machine make one
// point.
func TestSameRunTwoPodsMerged(t *testing.T) {
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{runPod("m1", "a", 1000), runPod("m1", "b", 2000), runPod("m1", "a", 1000)},
		pricesFor("0.036", false), "USD"))
	require.Len(t, points, 2)
	require.Equal(t, "a", points[0].Run)
	require.Equal(t, 30.0, points[0].MachineSeconds)
	require.Equal(t, int64(300), micros(t, points[0]))
	require.Equal(t, "b", points[1].Run)
	require.Equal(t, 30.0, points[1].MachineSeconds)
}

// TestSpotLabels: GKE, EKS and Karpenter spot labels set spot and name the
// label; instance type and zone come from the well-known labels.
func TestSpotLabels(t *testing.T) {
	mk := func(name string, labels map[string]string) Machine {
		labels["node.kubernetes.io/instance-type"] = "e2-standard-4"
		labels["topology.kubernetes.io/zone"] = "europe-west1-b"
		return Machine{Name: name, Labels: labels, MilliCPU: 4000, MemoryBytes: 16 * gib, Kept: true}
	}
	machines := []Machine{
		mk("a-gke", map[string]string{"cloud.google.com/gke-spot": "true"}),
		mk("b-eks", map[string]string{"eks.amazonaws.com/capacityType": "SPOT"}),
		mk("c-karpenter", map[string]string{"karpenter.sh/capacity-type": "spot"}),
		mk("d-on-demand", map[string]string{"karpenter.sh/capacity-type": "on-demand"}),
	}
	points := withoutTick(t, Split(minute, machines, nil, Prices{}, "USD"))
	require.Len(t, points, 4)
	want := []string{"cloud.google.com/gke-spot=true", "eks.amazonaws.com/capacityType=SPOT", "karpenter.sh/capacity-type=spot", ""}
	for i, p := range points {
		require.Equal(t, machines[i].Name, p.Machine)
		require.Equal(t, want[i] != "", p.Spot, p.Machine)
		require.Equal(t, want[i], p.SpotLabel, p.Machine)
		require.Equal(t, "e2-standard-4", p.InstanceType)
		require.Equal(t, "europe-west1-b", p.Zone)
	}
}

// TestRemainderExact: three equal shares of a price not divisible by three
// sum exactly to the machine's minute.
func TestRemainderExact(t *testing.T) {
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{runPod("m1", "a", 1000), runPod("m1", "b", 1000), runPod("m1", "c", 1000)},
		pricesFor("0.1", false), "USD"))
	require.Len(t, points, 3)
	var amount int64
	for _, p := range points {
		require.Equal(t, 20.0, p.MachineSeconds)
		amount += micros(t, p)
	}
	// 100000 micros an hour is 1666.67 a minute.
	require.Equal(t, int64(1667), amount)
	// The remainder goes to the first of the equal shares.
	require.Equal(t, int64(555), micros(t, points[0]))
	require.Equal(t, int64(556), micros(t, points[1]))
}

// TestSecondsRemainderExact: seven equal shares of an unshared machine,
// rounded to the millisecond, still sum to exactly 60 seconds.
func TestSecondsRemainderExact(t *testing.T) {
	var pods []Pod
	for _, r := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		pods = append(pods, runPod("m1", r, 500))
	}
	points := withoutTick(t, Split(minute, []Machine{machine("m1")}, pods, Prices{}, ""))
	require.Len(t, points, 7)
	var ms int64
	for _, p := range points {
		ms += int64(p.MachineSeconds*1000 + 0.5)
	}
	require.Equal(t, int64(60000), ms)
	require.Equal(t, 8.574, points[0].MachineSeconds)
	require.Equal(t, 8.571, points[1].MachineSeconds)
}

// TestTinyPriceRemainderNeverNegative: when the shares of a tiny price
// round up past the machine's minute, the remainder is taken from the
// largest shares without making any negative.
func TestTinyPriceRemainderNeverNegative(t *testing.T) {
	var pods []Pod
	for _, r := range []string{"a", "b", "c", "d"} {
		pods = append(pods, runPod("m1", r, 1000))
	}
	// 120 micros an hour: 2 a minute, each quarter rounds 0.5 up to 1.
	points := withoutTick(t, Split(minute, []Machine{machine("m1")}, pods, pricesFor("0.00012", false), "USD"))
	require.Len(t, points, 4)
	var amount int64
	for _, p := range points {
		require.GreaterOrEqual(t, micros(t, p), int64(0))
		amount += micros(t, p)
	}
	require.Equal(t, int64(2), amount)
}

// TestPodOutsideMinuteIgnored: a pod that ended before the minute or
// started after it neither counts its machine nor takes a share.
func TestPodOutsideMinuteIgnored(t *testing.T) {
	gone := runPod("m1", "gone", 1000)
	gone.End = minute
	later := runPod("m1", "later", 1000)
	later.Start = minute.Add(time.Minute)
	points := Split(minute, []Machine{machine("m1")}, []Pod{gone, later}, pricesFor("0.036", true), "USD")
	require.Equal(t, []Point{{V: 1, TS: minute, Line: LineTick}}, points)

	// Beside a pod there all minute on an unshared machine, they take
	// nothing.
	points = withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{gone, runPod("m1", "here", 100), later}, pricesFor("0.036", false), "USD"))
	require.Len(t, points, 1)
	require.Equal(t, "here", points[0].Run)
	require.Equal(t, 60.0, points[0].MachineSeconds)
}

// TestMinuteTruncatedToUTC: the minute is truncated and kept in UTC.
func TestMinuteTruncatedToUTC(t *testing.T) {
	kyiv := time.FixedZone("EET", 2*3600)
	points := Split(minute.In(kyiv).Add(42*time.Second), nil, nil, Prices{}, "")
	require.Equal(t, []Point{{V: 1, TS: minute, Line: LineTick}}, points)
	require.Equal(t, time.UTC, points[0].TS.Location())
}

// TestSortOrder: points are sorted by machine, then project, system and
// idle lines, then Run, whatever the order of the input.
func TestSortOrder(t *testing.T) {
	kept := machine("a")
	kept.Kept = true
	sys := Pod{Machine: "b", MilliCPU: 1000, Start: minute.Add(-time.Hour), System: true}
	points := Split(minute, []Machine{machine("c"), machine("b"), kept},
		[]Pod{runPod("c", "z", 1000), sys, runPod("b", "y", 1000), runPod("b", "x", 1000)},
		Prices{}, "")
	var got []string
	for _, p := range points {
		got = append(got, p.Machine+"/"+p.Line+"/"+p.Run)
	}
	require.Equal(t, []string{"a/idle/", "b/project/x", "b/project/y", "b/system/", "c/project/z", "/tick/"}, got)
}

// TestSplitDoesNotMutateInputs: Split leaves its slices as given and gives
// the same points each time.
func TestSplitDoesNotMutateInputs(t *testing.T) {
	machines := []Machine{machine("b"), machine("a")}
	pods := []Pod{runPod("b", "z", 1000), runPod("a", "y", 3000), runPod("b", "x", 1000)}
	before := []any{append([]Machine(nil), machines...), append([]Pod(nil), pods...)}
	prices := pricesFor("0.036", false)
	first := Split(minute, machines, pods, prices, "USD")
	require.Equal(t, before, []any{machines, pods})
	require.Equal(t, map[string]string{"pool": "runnel"}, machines[0].Labels)
	require.Equal(t, first, Split(minute, machines, pods, prices, "USD"))
}

// TestZeroAllocatable: a resource the machine reports none of weighs
// nothing; with neither, every pod weighs 10m of 1000m.
func TestZeroAllocatable(t *testing.T) {
	noCPU := machine("m1")
	noCPU.MilliCPU = 0
	pod := runPod("m1", "a", 2000)
	pod.MemoryBytes = 4 * gib
	points := withoutTick(t, Split(minute, []Machine{noCPU}, []Pod{pod}, pricesFor("0.036", true), "USD"))
	require.Len(t, points, 1)
	require.Equal(t, 15.0, points[0].MachineSeconds)

	none := machine("m1")
	none.MilliCPU, none.MemoryBytes = 0, 0
	points = withoutTick(t, Split(minute, []Machine{none}, []Pod{pod}, pricesFor("0.036", true), "USD"))
	require.Len(t, points, 1)
	require.Equal(t, 0.6, points[0].MachineSeconds)
}

// TestPodOnUnknownMachineIgnored: a pod whose machine is not among the
// machines given takes no share and makes no point.
func TestPodOnUnknownMachineIgnored(t *testing.T) {
	points := Split(minute, nil, []Pod{runPod("gone", "a", 1000)}, Prices{}, "")
	require.Equal(t, []Point{{V: 1, TS: minute, Line: LineTick}}, points)
}

// TestPointJSON: a point of a Run's pod uses the spec's field names.
func TestPointJSON(t *testing.T) {
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{runPod("m1", "uid-1", 1000)}, pricesFor("0.036", true), "USD"))
	b, err := json.Marshal(points[0])
	require.NoError(t, err)
	require.JSONEq(t, `{"v":1,"ts":"2026-12-20T10:15:00Z","line":"project","project":"p","environment":"dev",
		"pipeline":"pl","run":"uid-1","machine":"m1","machineGroup":"runnel","machineSeconds":15,
		"amountMicros":150,"currency":"USD"}`, string(b))
}

// TestKeptSharedMachineWithoutPodsHasNoPoints: a shared machine charges
// only its Runnel pods, so kept and empty it records nothing, not idle.
func TestKeptSharedMachineWithoutPodsHasNoPoints(t *testing.T) {
	m := machine("m1")
	m.Kept = true
	points := Split(minute, []Machine{m}, nil, pricesFor("0.036", true), "USD")
	require.Equal(t, []Point{{V: 1, TS: minute, Line: LineTick}}, points)
}

// TestSystemPodsMerged: two pods of the installation on one machine make
// one system point.
func TestSystemPodsMerged(t *testing.T) {
	sys := Pod{Machine: "m1", MilliCPU: 1000, Start: minute.Add(-time.Hour), System: true}
	points := withoutTick(t, Split(minute, []Machine{machine("m1")},
		[]Pod{sys, runPod("m1", "a", 2000), sys}, pricesFor("0.036", false), "USD"))
	require.Len(t, points, 2)
	require.Equal(t, LineSystem, points[1].Line)
	require.Equal(t, 30.0, points[1].MachineSeconds)
	require.Equal(t, int64(300), micros(t, points[1]))
}
