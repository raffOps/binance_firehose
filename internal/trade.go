package internal

type Trade struct {
	EventType          string
	Symbol             string
	Price              string
	Quantity           string
	EventTime          int64
	TradeId            int64
	TradeTime          int64
	IsBuyerMarketMaker bool
}
