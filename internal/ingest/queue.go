package ingest

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"progress_watcher/internal/engine"
	"progress_watcher/internal/hub"
)

// ErrBusy means the in-memory ingest queue is full.
var ErrBusy = errors.New("ingest queue is full")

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

// Accept validates a message and puts it on the queue. Every transport (HTTP,
// RabbitMQ, Kafka) goes through it, so they all apply the same rules.
// It returns an *engine.Error for invalid input and ErrBusy when the queue is full.
func (q *Queue) Accept(ctx context.Context, in *engine.Upsert) error {
	if err := engine.Validate(in); err != nil {
		return err
	}
	if in.ParentProcessID != nil {
		if _, err := q.engine.Get(ctx, *in.ParentProcessID, false); err != nil {
			return &engine.Error{Status: 422, Code: "validation", Message: "parent process was not found"}
		}
	}
	if !q.Submit(*in) {
		return ErrBusy
	}
	return nil
}

// AcceptWait is like Accept but waits while the queue is full, so a message
// consumer applies backpressure instead of dropping data. It stops when ctx ends.
func (q *Queue) AcceptWait(ctx context.Context, in *engine.Upsert) error {
	for {
		err := q.Accept(ctx, in)
		if !errors.Is(err, ErrBusy) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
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
