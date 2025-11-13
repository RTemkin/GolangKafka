package main

import (
	"context"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

func main() {
	topic := "my-topic"
	brokerList := []string{"localhost:9092"}
	messageText := "Hello Kafka!"

	fmt.Printf("Отправляем сообщение '%s' в тему '%s'\\n", messageText, topic)

	w := &kafka.Writer{
		Addr:     kafka.TCP(brokerList...),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}

	err := w.WriteMessages(context.Background(), kafka.Message{
		Value: []byte(messageText),
	})
	if err != nil {
		log.Fatalf("Ошибка при отправке сообщения: %v", err)
	}

	fmt.Println("Сообщение успешно отправлено!")
}

// func main() {
// 	ctx := context.Background()

// 	writer := kafka.NewWriter(kafka.WriterConfig{
// 		Brokers: []string{"localhost:9092", "localhost:9093", "localhost:9094"},
// 		Topic:   "my-topic",
// 	})
// 	defer writer.Close()

// 	err := writer.WriteMessages(ctx, kafka.Message{
// 		Value: []byte("Hello, Kafka!"),
// 	})
// 	if err != nil {
// 		log.Fatal("Ошибка при отправке:", err)
// 	}

// }
