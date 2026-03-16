package main

import (
	"log"
	"time"
)

func main() {
	// Adjust this path if your data directory is located elsewhere
	parquetFile := "../../data/combined_yellow_taxi_2025.parquet"
	brokerURL := "localhost:9092"
	topic := "taxi-trips"

	log.Printf("Connecting to Kafka broker at %s...", brokerURL)

	// Guarantee the topic exists before we start blasting data
	if err := EnsureTopicExists(brokerURL, topic); err != nil {
		log.Fatalf("Critical error ensuring topic exists: %v", err)
	}
	
	producer := NewKafkaProducer(brokerURL, topic)
	defer func() {
		log.Println("Closing Kafka producer and flushing final batches...")
		if err := producer.Close(); err != nil {
			log.Printf("Error closing producer: %v", err)
		}
	}()

	log.Println("Starting to read Parquet and stream to Kafka...")
	startTime := time.Now()

	err := StreamParquetToKafka(parquetFile, producer)
	if err != nil {
		log.Fatalf("Streaming failed: %v", err)
	}

	duration := time.Since(startTime)
	log.Printf("Finished benchmark run in %v", duration)
}