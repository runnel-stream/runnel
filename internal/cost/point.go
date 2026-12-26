package cost

import "time"

// SchemaVersion is the V of every cost point.
const SchemaVersion = 1

// Lines of a cost point.
const (
	// LineProject is a share of a Run's pod, on the Run's project.
	LineProject = "project"
	// LineSystem is a share of a pod of the installation.
	LineSystem = "system"
	// LineIdle is the minute of a counted machine with no Runnel pod.
	LineIdle = "idle"
	// LineTick says the meter ran this minute; it has no machine and no
	// amount.
	LineTick = "tick"
)

// Point is one line of the cost history (schema v 1): one minute of one
// line on one machine. A tick point holds only V, TS and Line, so Spot and
// MachineSeconds are left out when zero as well as the strings.
type Point struct {
	V    int       `json:"v"`
	TS   time.Time `json:"ts"`
	Line string    `json:"line"`

	// Project, Environment, Pipeline, Queue and Run (the Run's UID) are set
	// for LineProject.
	Project     string `json:"project,omitempty"`
	Environment string `json:"environment,omitempty"`
	Pipeline    string `json:"pipeline,omitempty"`
	Queue       string `json:"queue,omitempty"`
	Run         string `json:"run,omitempty"`

	// Machine is the Node's name; MachineGroup the PriceList entry that
	// priced it, empty when unpriced.
	Machine      string `json:"machine,omitempty"`
	MachineGroup string `json:"machineGroup,omitempty"`
	InstanceType string `json:"instanceType,omitempty"`
	Spot         bool   `json:"spot,omitempty"`
	// SpotLabel is the key=value label that said the machine is spot.
	SpotLabel string `json:"spotLabel,omitempty"`
	Zone      string `json:"zone,omitempty"`

	// MachineSeconds is this line's share of the machine's minute, to the
	// millisecond.
	MachineSeconds float64 `json:"machineSeconds,omitempty"`
	// AmountMicros is MachineSeconds at the machine's price, nil when the
	// machine is unpriced.
	AmountMicros *int64 `json:"amountMicros,omitempty"`
	Currency     string `json:"currency,omitempty"`
}
