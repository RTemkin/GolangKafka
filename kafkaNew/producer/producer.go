package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

const(
	topic = "my-learning-topic"
	kafkaBrokerAddress = "localhost:9092"
)

func sendMsgToKafka(w *kafka.Writer, msga []string) {
	for i, msgBody := range msga {
		msg := kafka.Message{
			Key:   []byte(fmt.Sprintf("Сообщение №%d", i+1)),
			Value: []byte(msgBody),
			Time:  time.Now(),
		}

		err := w.WriteMessages(context.Background(), msg)
		if err != nil {
			log.Printf("Ошибка отправкии сообщения в Kafka %s: %v\n", msgBody, err)
		} else {
			fmt.Println("Отправлено в Кафку сообщение %s\n", msgBody)
		}

		time.Sleep(time.Millisecond * 200)
	}
}

func main(){
	w := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{kafkaBrokerAddress},
		Topic: topic,

	})

	defer w.Close()

	msgs := []string{
		"Привет го-разработчики!",
		"Это первые сообщения через Кафку",
		"По сути - это сообщение между сервисами",
	}

	sendMsgToKafka(w, msgs)

	fmt.Println("Producer finished")
}
