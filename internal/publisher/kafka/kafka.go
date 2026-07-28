package kafka

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"
	"trades_firehose/schema"

	"github.com/binance/binance-connector-go/clients/spot/src/websocketstreams/models"
	"github.com/hamba/avro/v2"
	"github.com/hamba/avro/v2/registry"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	acksCheckpoint = 1
	checkpointDir  = "checkpoints"
	schemaName     = "Trade"
)

type ModeCheckpoint int

const (
	OverwriteModeCheckpoint = ModeCheckpoint(os.O_RDWR | os.O_CREATE | os.
				O_TRUNC)
	AppendModeCheckpoint = ModeCheckpoint(os.O_APPEND | os.O_CREATE | os.
				O_WRONLY)
)

type Publisher struct {
	client         *kgo.Client
	registry       *registry.Client
	symbol         string
	schemaID       int
	ackCount       atomic.Int64
	checkpointChan chan []byte // tradeID
	checkpointPath string
	stopChan       chan struct{}
}

func InitKafkaPublisher(ctx context.Context, symbol string, seeds []string, registryURL string) (*Publisher, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(seeds...),
	)
	if err != nil {
		return nil, fmt.Errorf("creating kafka client: %w", err)
	}

	if err := cl.Ping(ctx); err != nil {
		return nil, fmt.Errorf("pinging kafka brokers: %w", err)
	}

	reg, err := registry.NewClient(registryURL)
	if err != nil {
		return nil, fmt.Errorf("creating schema registry client: %w", err)
	}

	schemaId, err := createSchema(ctx, reg, schemaName)
	if err != nil {
		return nil, fmt.Errorf("prencher mensagem de erro: %v", err)
	}

	if err := os.MkdirAll(checkpointDir, 0755); err != nil {
		return nil, fmt.Errorf("creating checkpoint dir: %w", err)
	}

	checkpointChan := make(chan []byte)

	publisher := &Publisher{
		client:         cl,
		symbol:         symbol,
		schemaID:       schemaId,
		checkpointChan: checkpointChan,
		checkpointPath: filepath.Join(checkpointDir, symbol+".checkpoint"),
		stopChan:       make(chan struct{}),
	}

	go publisher.handleCheckpoints()

	return publisher, nil
}

// handleCheckpoints is the single writer for checkpoint files, so entries
// for the same symbol are appended in ack order instead of racing across
// per-event goroutines.
func (k *Publisher) handleCheckpoints() {
	for {
		select {
		case <-k.stopChan:
			return
		case tradeID := <-k.checkpointChan:
			saveCheckpoint(k.checkpointPath, tradeID)
		}
	}
}

func (k *Publisher) Publish(ctx context.Context, trade models.TradeResponse) {
	record, err := k.toKgoRecord(trade)
	if err != nil {
		log.Fatalf("marshaling trade %v: %v", trade, err)
	}

	k.client.Produce(
		ctx,
		record,
		func(r *kgo.Record, err error) {
			if err != nil {
				log.Fatalf("publishing trade %v: %v", trade, err)
			}

			if k.ackCount.Add(1)%acksCheckpoint == 0 {
				k.checkpointChan <- r.Key
			}
		},
	)
}

// saveCheckpoint atomically writes the last confirmed tradeID to path, so a
// restart knows where the WS stream left off.
func saveCheckpoint(path string, tradeID []byte) {
	tmpPath := path + ".tmp"

	f, err := os.OpenFile(tmpPath, int(OverwriteModeCheckpoint), 0644)
	if err != nil {
		log.Printf("opening tmp checkpoint file %s: %v", tmpPath, err)
		return
	}

	if _, err := f.Write(append(tradeID, []byte("\n")...)); err != nil {
		log.Printf("writing tmp checkpoint %s: %v", tmpPath, err)
		f.Close()
		return
	}

	if err := f.Sync(); err != nil {
		log.Printf("syncing tmp checkpoint %s: %v", tmpPath, err)
		f.Close()
		return
	}

	if err := f.Close(); err != nil {
		log.Printf("closing tmp checkpoint %s: %v", tmpPath, err)
		return
	}

	if err := os.Rename(tmpPath, path); err != nil {
		log.Printf("renaming checkpoint to %s: %v", path, err)
	}
}

func (k *Publisher) Close() error {
	k.client.Close()
	close(k.stopChan)
	return nil
}

// schemaID returns the Confluent Schema Registry id for the trade schema
// under this publisher's symbol subject, registering it on first use.
func createSchema(ctx context.Context, registry *registry.Client,
	subject string) (int,
	error) {

	s, err := registry.GetLatestSchemaInfo(ctx, subject)
	if err == nil {
		return s.ID, nil
	}

	id, _, err := registry.CreateSchema(ctx, subject, schema.TradeAvroSchema.String())
	if err != nil {
		return 0, fmt.Errorf("registering schema for subject %q: %w", subject, err)
	}
	return id, nil
}

func (k *Publisher) toKgoRecord(trade models.TradeResponse) (*kgo.Record, error) {
	price, err := strconv.ParseFloat(trade.GetP(), 64)
	if err != nil {
		return nil, fmt.Errorf("parsing trade price %q: %w", trade.GetP(), err)
	}

	tradeAvro, err := avro.Marshal(schema.TradeAvroSchema, schema.Trade{
		EventType:          trade.GetSmalle(),
		Symbol:             trade.GetS(),
		Price:              price,
		Quantity:           trade.GetQ(),
		EventTime:          trade.GetE(),
		TradeId:            trade.GetSmallt(),
		TradeTime:          trade.GetT(),
		IsBuyerMarketMaker: trade.GetSmallm(),
	})
	if err != nil {
		return nil, fmt.Errorf("marshaling trade to avro: %w", err)
	}

	// Confluent wire format: magic byte 0x0, 4-byte big-endian schema id, then the avro payload.
	value := make([]byte, 5, 5+len(tradeAvro))
	binary.BigEndian.PutUint32(value[1:5], uint32(k.schemaID))
	value = append(value, tradeAvro...)

	return &kgo.Record{
		Topic:     k.symbol,
		Key:       []byte(strconv.FormatInt(trade.GetSmallt(), 10)),
		Value:     value,
		Timestamp: time.UnixMilli(trade.GetT()),
	}, nil
}
