package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"trades_firehose/internal"
	"trades_firehose/internal/publisher/kafka"

	client "github.com/binance/binance-connector-go/clients/spot"
	"github.com/binance/binance-connector-go/clients/spot/src/websocketstreams/models"
	"github.com/binance/binance-connector-go/common/v2/common"
	"github.com/joho/godotenv"
	"golang.org/x/sync/errgroup"
)

func main() {
	errEnv := godotenv.Load(".env")
	if errEnv != nil {
		log.Fatal(errEnv)
	}

	go func() {
		log.Println(http.ListenAndServe("localhost:6060", nil))
	}()

	if len(os.Args) < 2 {
		log.Fatalf("usage: %s <symbol>", os.Args[0])
	}

	ctx := context.Background()
	symbol := os.Args[1]

	kafkaConfig := []string{"localhost:9092"}

	errRun := run(ctx, symbol, kafkaConfig)
	if errRun != nil {
		log.Fatal(errRun)
	}
}

func run(ctx context.Context, symbol string, kafkaConfig []string) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	eg, ctx := errgroup.WithContext(ctx)

	tradeChan := make(chan models.TradeResponse, 2000)

	publisher, err := kafka.InitKafkaPublisher(
		ctx,
		symbol,
		kafkaConfig,
		"http://localhost:8085",
	)
	if err != nil {
		return err
	}
	defer publisher.Close()

	eg.Go(func() error {
		return StartTradeStreamListener(ctx, symbol, tradeChan)
	})

	eg.Go(func() error {
		return startTradeStreamPublisher(ctx, publisher, tradeChan)
	})

	return eg.Wait()
}

func StartTradeStreamListener(ctx context.Context, symbol string,
	tradeChan chan<- models.TradeResponse) error {
	configuration := common.NewConfigurationWebsocketStreams(
		common.WithWsStreamsBasePath(common.SpotWebsocketStreamsProdUrl),
	)

	wsClient := client.NewBinanceSpotClient(
		client.WithWebsocketStreams(configuration),
	)

	err := wsClient.WebsocketStreams.Connect([]string{})
	if err != nil {
		return fmt.Errorf("connecting to WebSocket streams: %w", err)
	}

	handler, err := wsClient.WebsocketStreams.WebSocketStreamsAPI.Trade().
		Symbol(symbol).Execute()
	if err != nil {
		return fmt.Errorf("subscribing to trade stream: %w", err)
	}

	handler.On("message", func(message models.TradeResponse) {
		tradeChan <- message
	})

	<-ctx.Done()

	log.Println("Unsubscribing from stream...")
	handler.Unsubscribe()

	log.Println("Closing WebSocket connection...")
	err = wsClient.WebsocketStreams.CloseWebSocketStreamConnection()
	if err != nil {
		return fmt.Errorf("closing WebSocket connection: %w", err)
	}
	return nil
}

func startTradeStreamPublisher(ctx context.Context, publisher internal.Publishers, tradeChan <-chan models.TradeResponse) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case trade := <-tradeChan:
			publisher.Publish(ctx, trade)
		}
	}
}
