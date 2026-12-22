package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"progress_watcher/internal/transport/kafka"
	"progress_watcher/internal/transport/rabbitmq"

	amqp "github.com/rabbitmq/amqp091-go"
	kafkago "github.com/segmentio/kafka-go"
)

// TestQueueTransports runs both transports at the same time. It is skipped
// unless RABBITMQ_URL and KAFKA_BROKERS point at running brokers.
func TestQueueTransports(t *testing.T) {
	rabbitURL, brokers := os.Getenv("RABBITMQ_URL"), os.Getenv("KAFKA_BROKERS")
	if rabbitURL == "" || brokers == "" {
		t.Skip("RABBITMQ_URL and KAFKA_BROKERS are not set")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	suffix := time.Now().Format("150405")
	rabbitQueue, topic := "pw_test_"+suffix, "pw_test_"+suffix
	go rabbitmq.Run(ctx, rabbitmq.Config{URL: rabbitURL, Queue: rabbitQueue, Prefetch: 10}, queue)
	go kafka.Run(ctx, kafka.Config{Brokers: strings.Split(brokers, ","), Topic: topic, GroupID: "pw-test-" + suffix}, queue)

	const (
		viaRabbit = "a1000000-0000-0000-0000-000000000001"
		viaKafka  = "a1000000-0000-0000-0000-000000000002"
		kafkaKid  = "a1000000-0000-0000-0000-000000000003"
	)
	rabbitBody, _ := json.Marshal(map[string]any{"processId": viaRabbit, "status": "in_progress", "title": "From RabbitMQ"})
	kafkaBody, _ := json.Marshal(map[string]any{"processId": viaKafka, "status": "in_progress", "title": "From Kafka",
		"subprocesses": []map[string]any{{"processId": kafkaKid, "status": "done", "title": "Child"}}})

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare(rabbitQueue, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := ch.PublishWithContext(ctx, "", rabbitQueue, false, false, amqp.Publishing{ContentType: "application/json", Body: rabbitBody}); err != nil {
		t.Fatal(err)
	}
	// An invalid message must be dropped without blocking the ones after it.
	if err := ch.PublishWithContext(ctx, "", rabbitQueue, false, false, amqp.Publishing{Body: []byte("not json")}); err != nil {
		t.Fatal(err)
	}

	writer := &kafkago.Writer{Addr: kafkago.TCP(strings.Split(brokers, ",")...), Topic: topic, AllowAutoTopicCreation: true}
	defer writer.Close()
	for i := 0; i < 20; i++ { // the topic may still be created on the first attempts
		if err = writer.WriteMessages(ctx, kafkago.Message{Key: []byte(viaKafka), Value: kafkaBody}); err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		t.Fatal(err)
	}

	for _, id := range []string{viaRabbit, viaKafka, kafkaKid} {
		deadline := time.Now().Add(30 * time.Second)
		for {
			res, _ := call(t, http.MethodGet, "/api/v1/processes/"+id, master, nil)
			if res == http.StatusOK {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("process %s was not ingested", id)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
}
