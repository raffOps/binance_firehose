package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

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

	ctx := context.Background()
	symbol := "usdcbrl"

	errRun := run(ctx, symbol)
	if errRun != nil {
		log.Fatal(errRun)
	}
}

func run(ctx context.Context, symbol string) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	eg, ctx := errgroup.WithContext(ctx)

	eg.Go(func() error {
		return Trade(ctx, symbol)
	})

	//eg.Go(func() error {
	//	return ig.publisher(ctx)
	//})

	return eg.Wait()
}

func Trade(ctx context.Context, symbol string) error {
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
		b, _ := json.MarshalIndent(message, "", "  ")
		log.Printf("Received message: %s\n", string(b))
	})

	<-ctx.Done()

	log.Println("Unsubscribing from stream...")
	handler.Unsubscribe()

	log.Println("Closing WebSocket connection...")
	err = wsClient.WebsocketStreams.CloseWebSocketStreamConnection()
	if err != nil {
		fmt.Println("Error closing WebSocket connection:", err)
	}
	return nil
}
