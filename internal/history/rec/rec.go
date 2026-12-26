// Package rec holds the history records that travel on the shim's wire
// frames: log lines and resource samples. It imports nothing of Runnel,
// so that package wire can carry them (package history imports wire, and
// re-exports these types as history.LogLine and history.Sample).
package rec

import "time"

// LogLine is one line a node attempt's program or shim wrote to stderr (not
// a control message), or a control log message. Seq numbers the lines of
// one attempt and slot.
type LogLine struct {
	Seq     int64     `json:"seq"`
	TS      time.Time `json:"ts"`
	Node    string    `json:"node"`
	Attempt int32     `json:"attempt"`
	Slot    string    `json:"slot"`
	Level   string    `json:"level,omitempty"`
	Msg     string    `json:"msg"`
}

// Sample is one resource reading of a node attempt, from its container's
// cgroup v2 files. OOM is set when the container's memory.events oom_kill
// count grew since the previous sample: a process in it was killed for
// memory meanwhile. GPUs, left out when there are none, holds a reading of
// each of the container's NVIDIA GPUs, at most MaxGPUs; a node without a
// GPU, a reading that failed and versions before it have none.
type Sample struct {
	Seq        int64     `json:"seq"`
	TS         time.Time `json:"ts"`
	MemCurrent int64     `json:"memCurrent"`
	MemPeak    int64     `json:"memPeak"`
	MemLimit   int64     `json:"memLimit"`
	CPUSeconds float64   `json:"cpuSeconds"`
	OOM        bool      `json:"oom,omitempty"`
	GPUs       []GPU     `json:"gpus,omitempty"`
}

// MaxGPUs is the most GPUs of one sample.
const MaxGPUs = 16

// GPU is what nvidia-smi says of one whole GPU, whichever process uses it:
// the percent of the time it was busy (0 to 100), and its memory used and
// in all, in bytes. A value nvidia-smi does not know is nil and left out.
type GPU struct {
	Index       int    `json:"index"`
	UtilPercent *int64 `json:"utilPercent,omitempty"`
	MemUsed     *int64 `json:"memUsed,omitempty"`
	MemTotal    *int64 `json:"memTotal,omitempty"`
}
