# trades_firehose

Go WS trade ingestor pra Binance. Conecta stream, faz parse, imprime trades.

## Requisitos

- Go 1.25+
- `.env` na raiz (config do client)

## Uso

```bash
go run ./cmd/download_trades.go
```

## Build

```bash
make build
```

## Estrutura

- `cmd/` — entrypoint
- `internal/` — tipos internos (ex: `Trade`)
