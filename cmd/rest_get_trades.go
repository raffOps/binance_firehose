package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"
	"trades_firehose/schema"

	"github.com/cenkalti/backoff/v4"
	"golang.org/x/time/rate"

	client "github.com/binance/binance-connector-go/clients/spot"
	"github.com/binance/binance-connector-go/clients/spot/src/restapi/models"
	"github.com/binance/binance-connector-go/common/v2/common"
)

var (
	BinanceApiKey          = os.Getenv("BINANCE_API_KEY")
	BinanceApiSecret       = os.Getenv("BINANCE_API_SECRET")
	BinancePaginationLimit = 1000
	BinanceRateLimit       = time.Minute / 6000 // 1/interval
	MaxFetchRetries        = uint64(5)
)

func main() {
	args := os.Args[1:]
	symbol := args[0]
	fromId := args[1]
	fromIdInteger, err := strconv.ParseInt(fromId, 10, 64)
	if err != nil {
		log.Fatal(err)
	}

	toDatetimeStr := args[2]
	toDatetime, err := time.Parse(time.RFC3339, toDatetimeStr)
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	trades, err := HistoricalTrades(ctx, symbol, fromIdInteger, toDatetime)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("%+v\n", trades)
}

func HistoricalTrades(ctx context.Context, symbol string, fromId int64,
	toDatetime time.Time) ([]schema.Trade, error) {
	configuration := common.NewConfigurationRestAPI(
		common.WithBasePath(common.SpotRestApiProdUrl),
		common.WithApiKey(BinanceApiKey),
		common.WithApiSecret(BinanceApiSecret),
	)
	apiClient := client.NewBinanceSpotClient(
		client.WithRestAPI(configuration),
	)

	toDatetimeMillis := toDatetime.UnixMilli()

	limiter := rate.NewLimiter(rate.Every(BinanceRateLimit), 25)

	var rawTrades []models.HistoricalTradesResponseInner

	for {
		items, err := fetchHistoricalTradesWithRetry(ctx, apiClient, limiter, symbol, fromId)
		if err != nil {
			return nil, fmt.Errorf("fetching historical trades: %w", err)
		}

		if len(items) == 0 {
			break
		}
		rawTrades = append(rawTrades, items...)

		lastTrade := items[len(items)-1]
		if lastTrade.GetTime() >= toDatetimeMillis || len(items) < BinancePaginationLimit {
			break
		}

		fromId = lastTrade.GetId() + 1
	}

	return toAvroTrades(symbol, rawTrades)
}

// fetchHistoricalTradesWithRetry retries transient API/network errors with
// exponential backoff, so a blip mid gap-fill doesn't abort the whole run.
// The limiter is consumed on every attempt, including retries, since Binance
// still charges weight for failed requests.
func fetchHistoricalTradesWithRetry(ctx context.Context, apiClient *client.BinanceSpotClient, limiter *rate.Limiter,
	symbol string, fromId int64) ([]models.HistoricalTradesResponseInner, error) {
	b := backoff.WithContext(backoff.WithMaxRetries(backoff.NewExponentialBackOff(), MaxFetchRetries), ctx)

	fetch := func() ([]models.HistoricalTradesResponseInner, error) {
		if err := limiter.WaitN(ctx, 25); err != nil {
			return nil, backoff.Permanent(fmt.Errorf("rate limiting: %w", err))
		}

		resp, err := apiClient.RestApi.MarketAPI.
			HistoricalTrades(ctx).
			Symbol(symbol).
			FromId(fromId).
			Limit(int32(BinancePaginationLimit)).
			Execute()
		if err != nil {
			return nil, err
		}

		return resp.Data.Items, nil
	}

	notify := func(err error, wait time.Duration) {
		log.Printf("fetching historical trades, retrying in %s: %v", wait, err)
	}

	return backoff.RetryNotifyWithData(fetch, b, notify)
}

func toAvroTrades(symbol string, rawTrades []models.HistoricalTradesResponseInner) ([]schema.Trade, error) {
	trades := make([]schema.Trade, len(rawTrades))

	for i, rawTrade := range rawTrades {
		price, err := strconv.ParseFloat(rawTrade.GetPrice(), 64)
		if err != nil {
			return nil, fmt.Errorf("parsing trade price %q: %w", rawTrade.GetPrice(), err)
		}

		trades[i] = schema.Trade{
			EventType:          "trade",
			Symbol:             symbol,
			Price:              price,
			Quantity:           rawTrade.GetQty(),
			EventTime:          rawTrade.GetTime(),
			TradeId:            rawTrade.GetId(),
			TradeTime:          rawTrade.GetTime(),
			IsBuyerMarketMaker: rawTrade.GetIsBuyerMaker(),
		}
	}
	return trades, nil
}
