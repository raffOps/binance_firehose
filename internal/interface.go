package internal

import (
	"context"

	"github.com/binance/binance-connector-go/clients/spot/src/websocketstreams/models"
)

type Publishers interface {
	Publish(ctx context.Context, trade models.TradeResponse)
	Close() error
}
