package tree

import "math"

const (
	StatusPending    = "pending"
	StatusInProgress = "in_progress"
	StatusDone       = "done"
	StatusError      = "error"
	StatusAutoDone   = "auto_done"
)

type Child struct {
	Status   string
	Progress float64
}

type Counters struct {
	Total      int `json:"total"`
	Pending    int `json:"pending"`
	InProgress int `json:"in_progress"`
	Done       int `json:"done"`
	Error      int `json:"error"`
}

type Result struct {
	Status   string
	Progress float64
	EndTs    *int64
	Counters Counters
}

// Rollup folds direct children into a parent. endTs is the parent's current
// value and is kept when a terminal status already has one.
func Rollup(children []Child, endTs *int64, now int64) Result {
	counters := Counters{Total: len(children)}
	progresses := make([]float64, 0, len(children))
	hasPending := false
	hasActive := false
	hasError := false
	hasAuto := false
	allDone := len(children) > 0
	for _, child := range children {
		progresses = append(progresses, child.Progress)
		switch child.Status {
		case StatusPending:
			counters.Pending++
			hasPending = true
			allDone = false
		case StatusInProgress:
			counters.InProgress++
			hasActive = true
			allDone = false
		case StatusDone:
			counters.Done++
		case StatusAutoDone:
			counters.Done++
			hasAuto = true
		case StatusError:
			counters.Error++
			hasError = true
			allDone = false
		default:
			allDone = false
		}
	}

	avg := Average(progresses)
	if allDone && hasAuto {
		if endTs == nil || *endTs == 0 {
			endTs = &now
		}
		return Result{Status: StatusAutoDone, Progress: avg, EndTs: endTs, Counters: counters}
	}
	if allDone {
		if endTs == nil || *endTs == 0 {
			endTs = &now
		}
		return Result{Status: StatusDone, Progress: 100, EndTs: endTs, Counters: counters}
	}
	if hasError && !hasPending && !hasActive {
		if endTs == nil || *endTs == 0 {
			endTs = &now
		}
		return Result{Status: StatusError, Progress: avg, EndTs: endTs, Counters: counters}
	}
	return Result{Status: StatusInProgress, Progress: avg, EndTs: nil, Counters: counters}
}

func Average(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sum := 0.0
	for _, v := range values {
		sum += v
	}
	return math.Round((sum/float64(len(values)))*10000) / 10000
}

func LeafProgress(status string, progress float64) float64 {
	if status == StatusDone {
		return 100
	}
	return progress
}
