package schema

import (
	_ "embed"

	"github.com/hamba/avro/v2"
)

//go:embed trade.avsc
var tradeAvroSchemaRaw string

var TradeAvroSchema = avro.MustParse(tradeAvroSchemaRaw)

type Trade struct {
	EventType          string  `avro:"EventType"`
	Symbol             string  `avro:"Symbol"`
	Price              float64 `avro:"Price"`
	Quantity           string  `avro:"Quantity"`
	EventTime          int64   `avro:"EventTime"`
	TradeId            int64   `avro:"TradeId"`
	TradeTime          int64   `avro:"TradeTime"`
	IsBuyerMarketMaker bool    `avro:"IsBuyerMarketMaker"`
}
