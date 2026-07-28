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

## Serviços (docker-compose)

- Conduktor Console: http://localhost:8081
- Schema Registry: http://localhost:8085
- Kafka: `localhost:9092` (external), `localhost:29092` (docker), `localhost:9999` (JMX)
