package workmetrics

import (
	"math"
	"slices"
)

type executionGroup struct {
	ID          uint64     `json:"id"`
	Workload    uint64     `json:"workload"`
	Consumer    string     `json:"consumer"`
	Mode        string     `json:"mode"`
	Transport   string     `json:"transport"`
	Parallelism int        `json:"parallelism"`
	Verified    bool       `json:"verified"`
	Reconnected bool       `json:"reconnected"`
	Revoked     bool       `json:"revoked"`
	Slots       []workSlot `json:"slots"`
}

type workSlot struct {
	Slot       uint64     `json:"slot"`
	Actor      uint64     `json:"actor"`
	Instance   uint64     `json:"instance"`
	Attempt    uint64     `json:"attempt"`
	StartUS    int64      `json:"start_us"`
	FinishUS   int64      `json:"finish_us"`
	Comparable bool       `json:"comparable"`
	State      string     `json:"state"`
	Reserved   *int64     `json:"reserved"`
	Consumed   *int64     `json:"consumed"`
	Refunded   *int64     `json:"refunded"`
	Spans      []workSpan `json:"spans"`
}

type workSpan struct {
	Kind    string `json:"kind"`
	StartUS int64  `json:"start_us"`
	EndUS   int64  `json:"end_us"`
	ErrorUS *int64 `json:"error_us,omitempty"`
}

type ExecutionReport struct {
	verdict
	Source    string          `json:"source"`
	Groups    int             `json:"groups"`
	Slots     int             `json:"slots"`
	Actors    int             `json:"actors"`
	Instances int             `json:"instances"`
	Attempts  int             `json:"attempts"`
	Parallel  int             `json:"parallel"`
	Serial    int             `json:"serial"`
	Unknown   int             `json:"unknown"`
	Active    Timing          `json:"active_attempts"`
	Work      Timing          `json:"actual_work"`
	Reserved  int64           `json:"reserved"`
	Consumed  int64           `json:"consumed"`
	Refunded  int64           `json:"refunded"`
	Results   map[string]int  `json:"results"`
	Paths     []executionPath `json:"paths"`
}

type executionPath struct {
	Mode            string `json:"mode"`
	Consumer        string `json:"consumer"`
	Transport       string `json:"transport"`
	ParallelLowerUS *int64 `json:"parallel_lower_us"`
	ParallelUpperUS *int64 `json:"parallel_upper_us"`
	SerialUpperUS   *int64 `json:"serial_upper_us"`
	workload        uint64
}

const maxBoundUS int64 = 1 << 60

func actualSpans(s workSlot) ([]workSpan, int64) {
	if !s.Comparable || s.StartUS < 0 || s.FinishUS <= s.StartUS || s.FinishUS > maxBoundUS || len(s.Spans) > 256 {
		return nil, 0
	}
	end := s.StartUS
	var work []workSpan
	var duration int64
	for _, p := range s.Spans {
		if p.StartUS < end || p.EndUS <= p.StartUS || p.EndUS > s.FinishUS {
			return nil, 0
		}
		end = p.EndUS
		switch p.Kind {
		case "work":
			if p.ErrorUS == nil || *p.ErrorUS < 0 || *p.ErrorUS > maxBoundUS {
				return nil, 0
			}
			work = append(work, p)
			duration += p.EndUS - p.StartUS
		case "quota", "queue", "barrier", "wait", "upload", "join":
		default:
			return nil, 0
		}
	}
	return work, duration
}

func overlapBounds(left, right []workSpan) (int64, int64) {
	lower, upper := int64(math.MinInt64), int64(math.MinInt64)
	for _, a := range left {
		for _, b := range right {
			u, v := *a.ErrorUS, *b.ErrorUS
			lower = max(lower, min(a.EndUS-u, b.EndUS-v)-max(a.StartUS+u, b.StartUS+v))
			upper = max(upper, min(a.EndUS+u, b.EndUS+v)-max(a.StartUS-u, b.StartUS-v))
		}
	}
	return lower, upper
}

func parallelEvidence(groups []executionGroup) ExecutionReport {
	r := ExecutionReport{Results: map[string]int{}}
	r.assess("pass", "")
	paths := map[string]*executionPath{}
	for _, consumer := range []string{"node", "plugin"} {
		for _, mode := range []string{"workspace", "isolated"} {
			for _, transport := range []string{"ws", "pull"} {
				paths[consumer+"/"+mode+"/"+transport] = &executionPath{Mode: mode, Consumer: consumer, Transport: transport}
			}
		}
	}
	actors, instances, attempts, seen := map[uint64]bool{}, map[uint64]bool{}, map[uint64]bool{}, map[uint64]bool{}
	var active, work []float64
	for _, g := range groups {
		p, exists := paths[g.Consumer+"/"+g.Mode+"/"+g.Transport]
		if !exists || g.ID == 0 || seen[g.ID] || !g.Verified || !g.Reconnected || !g.Revoked ||
			g.Parallelism != 1 && g.Parallelism != 2 || g.Workload == 0 || len(g.Slots) != 2 || g.Slots[0].Slot == g.Slots[1].Slot ||
			g.Slots[0].Instance == g.Slots[1].Instance || p.workload != 0 && p.workload != g.Workload {
			r.assess("unknown", "execution_path")
			r.Unknown++
			continue
		}
		seen[g.ID] = true
		p.workload = g.Workload
		r.Groups++
		var spans [2][]workSpan
		for i, s := range g.Slots {
			if s.Slot == 0 || s.Actor == 0 || s.Instance == 0 || s.Attempt == 0 || attempts[s.Attempt] {
				r.assess("unknown", "execution_identity")
				continue
			}
			r.Slots++
			actors[s.Actor], instances[s.Instance], attempts[s.Attempt] = true, true, true
			switch s.State {
			case "succeeded", "failed", "denied", "canceled":
				r.Results[s.State]++
				r.check(s.State == "succeeded", "fail", "execution_result")
			default:
				r.assess("unknown", "execution_result")
			}
			if s.Reserved == nil || s.Consumed == nil || s.Refunded == nil || *s.Reserved < 0 || *s.Consumed < 0 || *s.Refunded < 0 ||
				*s.Reserved > math.MaxInt64-r.Reserved || *s.Consumed > math.MaxInt64-r.Consumed || *s.Refunded > math.MaxInt64-r.Refunded {
				r.assess("unknown", "execution_budget")
			} else {
				r.Reserved += *s.Reserved
				r.Consumed += *s.Consumed
				r.Refunded += *s.Refunded
				r.check(*s.Reserved-*s.Refunded == *s.Consumed, "fail", "unbalanced_budget")
			}
			if s.StartUS >= 0 && s.FinishUS > s.StartUS && s.FinishUS <= maxBoundUS {
				active = append(active, float64(s.FinishUS-s.StartUS)/1000)
			}
			measured, duration := actualSpans(s)
			if len(measured) > 0 {
				spans[i] = measured
				work = append(work, float64(duration)/1000)
			}
		}
		if len(spans[0]) == 0 || len(spans[1]) == 0 {
			r.Unknown++
			r.assess("unknown", "missing_work")
			continue
		}
		lower, upper := overlapBounds(spans[0], spans[1])
		if lower > 0 {
			r.Parallel++
		} else if upper <= 0 {
			r.Serial++
		} else {
			r.Unknown++
			r.assess("unknown", "clock_uncertainty")
		}
		if g.Parallelism == 1 {
			if p.SerialUpperUS == nil || *p.SerialUpperUS < upper {
				p.SerialUpperUS = &upper
			}
			r.check(lower <= 0, "fail", "serial_overlap")
		} else {
			if p.ParallelLowerUS == nil || *p.ParallelLowerUS > lower {
				p.ParallelLowerUS = &lower
			}
			if p.ParallelUpperUS == nil || *p.ParallelUpperUS > upper {
				p.ParallelUpperUS = &upper
			}
			r.check(upper > 0, "fail", "no_parallel_work")
		}
	}
	var keys []string
	for name := range paths {
		keys = append(keys, name)
	}
	slices.Sort(keys)
	for _, name := range keys {
		p := paths[name]
		r.check(p.ParallelLowerUS != nil && p.SerialUpperUS != nil, "unknown", "incomplete_paths")
		r.Paths = append(r.Paths, *p)
	}
	r.Actors, r.Instances, r.Attempts = len(actors), len(instances), len(attempts)
	r.Active = timing(active, r.Slots-len(active))
	r.Work = timing(work, r.Slots-len(work))
	return r
}
