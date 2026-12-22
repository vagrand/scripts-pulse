package ingest

import (
	"context"
	"log/slog"
	"sync/atomic"

	"progress_watcher/internal/engine"
	"progress_watcher/internal/hub"
)

type Queue struct {
	jobs      chan engine.Upsert
	engine    *engine.Engine
	hub       *hub.Hub
	submitted atomic.Int64
	done      atomic.Int64
}

func New(eng *engine.Engine, sockets *hub.Hub) *Queue {
	q := &Queue{jobs: make(chan engine.Upsert, 1024), engine: eng, hub: sockets}
	go q.loop()
	return q
}

func (q *Queue) Submit(in engine.Upsert) bool {
	select {
	case q.jobs <- in:
		q.submitted.Add(1)
		return true
	default:
		return false
	}
}

func (q *Queue) Pending() int64 {
	return q.submitted.Load() - q.done.Load()
}

func (q *Queue) loop() {
	for in := range q.jobs {
		result, err := q.engine.Ingest(context.Background(), in)
		if err != nil {
			slog.Error("process ingest", "result", "error", "processId", in.ProcessID, "err", err)
			q.done.Add(1)
			continue
		}
		if result.Duplicate {
			q.done.Add(1)
			continue
		}
		tree, err := q.engine.Get(context.Background(), result.RootProcessID, true)
		if err != nil {
			slog.Error("process tree", "processId", result.RootProcessID, "err", err)
			q.done.Add(1)
			continue
		}
		q.hub.PublishTree(tree, result.Updated, q.engine.NowUnix())
		q.done.Add(1)
	}
}
