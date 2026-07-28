package main

import (
	"context"
	"log"
	"time"
	"trades_firehose/internal/publisher/kafka"

	"github.com/binance/binance-connector-go/clients/spot/src/websocketstreams/models"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pub, err := kafka.InitKafkaPublisher(ctx, "usdcbrl", []string{"localhost:9092"}, "http://localhost:8085")
	if err != nil {
		log.Fatalf("init publisher: %v", err)
	}
	defer pub.Close()

	trade := models.NewTradeResponse()
	trade.SetSmalle("trade")
	trade.SetS("usdcbrl")
	trade.SetP("5.42")
	trade.SetQ("100.0")
	trade.SetE(time.Now().UnixMilli())
	trade.SetSmallt(1)
	trade.SetT(time.Now().UnixMilli())
	trade.SetSmallm(false)

	pub.Publish(ctx, *trade)

	log.Println("trade published ok")
}
