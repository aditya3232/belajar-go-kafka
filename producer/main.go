package main

import (
	"encoding/json"
	"fmt"
	"log"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
)

type UserCreated struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func main() {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true

	producer, err := sarama.NewSyncProducer(
		[]string{"localhost:19092"},
		config,
	)
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	for i := 1; i <= 5; i++ {
		event := UserCreated{
			ID:   uuid.NewString(),
			Name: fmt.Sprintf("User-%d", i),
		}

		payload, err := json.Marshal(event)
		if err != nil {
			log.Fatal(err)
		}

		msg := &sarama.ProducerMessage{
			Topic: "user-created",
			Key:   sarama.StringEncoder(event.ID),
			Value: sarama.ByteEncoder(payload),
		}

		partition, offset, err := producer.SendMessage(msg)
		if err != nil {
			log.Fatal(err)
		}

		log.Printf(
			"sent id=%s partition=%d offset=%d",
			event.ID,
			partition,
			offset,
		)
	}
}
