package main

import (
	"context"
	"log"

	"github.com/IBM/sarama"
)

type Consumer struct{}

func (c *Consumer) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

func (c *Consumer) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		log.Printf(
			"topic=%s partition=%d offset=%d value=%s",
			msg.Topic,
			msg.Partition,
			msg.Offset,
			string(msg.Value),
		)

		session.MarkMessage(msg, "")
	}
	return nil
}

func main() {
	config := sarama.NewConfig()

	group, err := sarama.NewConsumerGroup(
		[]string{"localhost:19092"},
		"my-consumer-group",
		config,
	)
	if err != nil {
		log.Fatal(err)
	}
	defer group.Close()

	for {
		err := group.Consume(
			context.Background(),
			[]string{"user-created"},
			&Consumer{},
		)
		if err != nil {
			log.Fatal(err)
		}
	}
}
