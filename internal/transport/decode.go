// Package transport holds the message-queue ingest transports. They deliver the
// same JSON body as POST /api/v1/processes into the shared ingest queue.
package transport

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"progress_watcher/internal/engine"
	"progress_watcher/internal/ingest"
)

// Handle decodes one message and submits it. It returns nil when the message
// is finished with (accepted, or invalid and dropped), so the caller can
// acknowledge it. A non-nil error means shutdown happened before the message
// was accepted and it must stay unacknowledged.
func Handle(ctx context.Context, queue *ingest.Queue, source string, body []byte) error {
	var in engine.Upsert
	if err := json.Unmarshal(body, &in); err != nil {
		slog.Warn("process ingest", "source", source, "result", "error", "err", "message body is invalid")
		return nil
	}
	eventID := ""
	if in.EventID != nil {
		eventID = *in.EventID
	}
	err := queue.AcceptWait(ctx, &in)
	var apiErr *engine.Error
	switch {
	case err == nil:
		slog.Info("process ingest", "source", source, "result", "accepted", "processId", in.ProcessID, "eventId", eventID)
		return nil
	case errors.As(err, &apiErr):
		slog.Warn("process ingest", "source", source, "result", "error", "processId", in.ProcessID, "eventId", eventID, "err", apiErr.Message)
		return nil
	default:
		return err
	}
}
