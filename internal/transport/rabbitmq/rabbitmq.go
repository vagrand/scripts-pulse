// Package rabbitmq consumes progress messages from a RabbitMQ queue.
package rabbitmq

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"progress_watcher/internal/ingest"
	"progress_watcher/internal/transport"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Config struct {
	URL      string
	Queue    string
	Prefetch int
}

// Run consumes until ctx is cancelled and reconnects after failures.
func Run(ctx context.Context, cfg Config, queue *ingest.Queue) {
	for ctx.Err() == nil {
		err := consume(ctx, cfg, queue)
		if ctx.Err() != nil {
			return
		}
		slog.Error("rabbitmq consumer stopped, reconnecting", "err", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func consume(ctx context.Context, cfg Config, queue *ingest.Queue) error {
	conn, err := amqp.Dial(cfg.URL)
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(cfg.Queue, true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.Qos(cfg.Prefetch, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.ConsumeWithContext(ctx, cfg.Queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	slog.Info("rabbitmq consumer started", "queue", cfg.Queue)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case amqpErr := <-closed:
			return fmt.Errorf("connection closed: %v", amqpErr)
		case msg, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("delivery channel closed")
			}
			if err := transport.Handle(ctx, queue, "rabbitmq", msg.Body); err != nil {
				return err
			}
			// Acknowledge after the message is on the ingest queue. Invalid
			// messages are acknowledged too, so they are not redelivered forever.
			if err := msg.Ack(false); err != nil {
				return err
			}
		}
	}
}
