package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

// EnsureTopicExists programmatically checks and creates the topic to avoid race conditions
func EnsureTopicExists(brokerURL, topic string) error {
	conn, err := kafka.Dial("tcp", brokerURL)
	if err != nil {
		return fmt.Errorf("failed to dial broker: %w", err)
	}
	defer conn.Close()

	// Check if topic already exists
	partitions, err := conn.ReadPartitions()
	if err != nil {
		return fmt.Errorf("failed to read partitions: %w", err)
	}

	for _, p := range partitions {
		if p.Topic == topic {
			log.Printf("Topic '%s' already exists.", topic)
			return nil
		}
	}

	log.Printf("Topic '%s' does not exist. Provisioning now...", topic)
	
	// To create a topic, we must communicate with the Kafka Controller
	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("failed to get controller: %w", err)
	}

	controllerConn, err := kafka.Dial("tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return fmt.Errorf("failed to dial controller: %w", err)
	}
	defer controllerConn.Close()

	topicConfigs := []kafka.TopicConfig{
		{
			Topic:             topic,
			NumPartitions:     1,
			ReplicationFactor: 1,
		},
	}

	err = controllerConn.CreateTopics(topicConfigs...)
	if err != nil {
		return fmt.Errorf("failed to create topic: %w", err)
	}

	log.Printf("Topic '%s' provisioned successfully.", topic)
	return nil
}

// KafkaProducer wraps the segmentio kafka writer
type KafkaProducer struct {
	Writer *kafka.Writer
}

// NewKafkaProducer initializes a bulk-writing Kafka client
func NewKafkaProducer(brokerURL, topic string) *KafkaProducer {
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokerURL),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},    // Distribute load evenly across partitions
		BatchSize:    5000,                   // Send 5000 messages per batch
		BatchTimeout: 10 * time.Millisecond,  // Flush at least every 10ms
		Async:        true,                   // Do not block waiting for acks (critical for throughput)
		AllowAutoTopicCreation: true, // Explicitly permit the client to trigger auto-creation
		MaxAttempts:            5,    // Give the broker a moment to actually create it
	}

	return &KafkaProducer{Writer: w}
}

// SendTrip serializes the struct to JSON and queues it in the writer's batch
func (kp *KafkaProducer) SendTrip(ctx context.Context, trip TaxiTrip) error {
	payload, err := json.Marshal(trip)
	if err != nil {
		return fmt.Errorf("failed to marshal trip: %w", err)
	}

	msg := kafka.Message{
		Value: payload,
	}

	return kp.Writer.WriteMessages(ctx, msg)
}

// Close gracefully flushes any remaining messages in the buffer and closes the connection
func (kp *KafkaProducer) Close() error {
	return kp.Writer.Close()
}