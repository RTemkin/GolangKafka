package main

import (
	"context"

	"github.com/segmentio/kafka-go"
)

const (
	topic              = "my-learning-topic"
	kafkaBrokerAddress = "localhost:9092"
	groupID            = "my-learning-go-group"
)

func readMsgs(ctx context.Context, r *kafka.Reader){
	
}