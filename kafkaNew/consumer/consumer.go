package main

import (
	"context"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

const (
	topic              = "my-learning-topic"
	kafkaBrokerAddress = "localhost:9092"
	groupID            = "my-learning-go-group"
)

func readMsgs(ctx context.Context, r *kafka.Reader) {
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			log.Printf("Ошибка чтения из Kafka %v\n", err)
		}
		fmt.Printf("Сообщение %v, партиция %v, offset %v: \n\t%s %s\n\n", m.Topic, m.Partition, m.Offset, string(m.Key), string(m.Value))
	}
}

func main() {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{kafkaBrokerAddress},
		Topic:   topic,
		GroupID: groupID,
	})

	defer r.Close()

	fmt.Printf("Консюмер подписан на топик %s в группе %s\n\n", topic, groupID)

	ctx, cansel := context.WithCancel(context.Background())
	defer cansel()

	readMsgs(ctx, r)
}
