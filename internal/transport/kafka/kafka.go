// Package kafka consumes progress messages from a Kafka topic.
package kafka

import (
	"context"
	"log/slog"
	"time"

	"progress_watcher/internal/ingest"
	"progress_watcher/internal/transport"

	kafkago "github.com/segmentio/kafka-go"
)

type Config struct {
	Brokers []string
	Topic   string
	GroupID string
}

// Run consumes as part of a consumer group until ctx is cancelled.
// Offsets are committed after the message is on the ingest queue.
// Messages with the same key (use the root processId) keep their order.
func Run(ctx context.Context, cfg Config, queue *ingest.Queue) {
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:  cfg.Brokers,
		Topic:    cfg.Topic,
		GroupID:  cfg.GroupID,
		MinBytes: 1,
		MaxBytes: 10 << 20,
		MaxWait:  time.Second,
	})
	defer reader.Close()
	slog.Info("kafka consumer started", "topic", cfg.Topic, "group", cfg.GroupID)
	for ctx.Err() == nil {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("kafka fetch", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
			continue
		}
		if err := transport.Handle(ctx, queue, "kafka", msg.Value); err != nil {
			return
		}
		if err := reader.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
			slog.Error("kafka commit", "err", err)
		}
	}
}
