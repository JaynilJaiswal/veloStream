package main

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/parquet-go/parquet-go" // Using the updated v0.23+ import
)

// TaxiTrip represents the core subset of the NYC TLC schema
type TaxiTrip struct {
	VendorID             int64   `parquet:"VendorID" json:"vendor_id"`
	TpepPickupDatetime   int64   `parquet:"tpep_pickup_datetime" json:"tpep_pickup_datetime"`
	TpepDropoffDatetime  int64   `parquet:"tpep_dropoff_datetime" json:"tpep_dropoff_datetime"`
	TripDistance         float64 `parquet:"trip_distance" json:"trip_distance"`
	FareAmount           float64 `parquet:"fare_amount" json:"fare_amount"`
}

// StreamParquetToKafka reads the parquet file and streams it directly to the producer
func StreamParquetToKafka(filepath string, producer *KafkaProducer) error {
	file, err := os.Open(filepath)
	if err != nil {
		return fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	reader := parquet.NewReader(file)
	ctx := context.Background()
	count := 0

	for {
		var trip TaxiTrip
		err := reader.Read(&trip)
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("error reading row: %w", err)
		}

		// Fire the message into the Kafka batch queue
		err = producer.SendTrip(ctx, trip)
		if err != nil {
			return fmt.Errorf("failed to send message to Kafka: %w", err)
		}
		
		count++
		if count%500000 == 0 {
			fmt.Printf("Queued %d records...\n", count)
		}
	}

	fmt.Printf("Successfully queued all %d records to Kafka.\n", count)
	return nil
}