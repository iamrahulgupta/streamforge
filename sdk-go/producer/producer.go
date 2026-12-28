package producer

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/iamrahulgupta/streamforge-go/internal"
)

// ProducerConfig contains configuration for the Producer.
type ProducerConfig struct {
	Brokers          []string
	Topic            string
	Partition        int32
	BatchSize        int32
	BatchTimeoutMs   int64
	CompressionType  string
	RequiredAcks     int16
	RequestTimeoutMs int64
	MaxRetries       int
}

// DefaultProducerConfig returns a producer config with sensible defaults.
func DefaultProducerConfig(brokers []string, topic string) ProducerConfig {
	return ProducerConfig{
		Brokers: brokers, Topic: topic, Partition: -1,
		BatchSize: 100, BatchTimeoutMs: 1000, CompressionType: "none",
		RequiredAcks: 1, RequestTimeoutMs: 30000, MaxRetries: 3,
	}
}

// ProduceResult contains the result of a produce operation.
type ProduceResult struct {
	Topic     string
	Partition int32
	Offset    int64
	Error     error
	Timestamp time.Time
}

// Producer sends messages to StreamForge.
type Producer struct {
	config     ProducerConfig
	connection *internal.Connection
	mutex      sync.Mutex
	closed     bool
}

// Message represents a message to be produced.
type Message struct {
	Key       []byte
	Value     []byte
	Timestamp time.Time
	Headers   map[string]string
}

// NewProducer creates a producer connected to the first configured broker.
func NewProducer(config ProducerConfig) (*Producer, error) {
	if len(config.Brokers) == 0 {
		return nil, fmt.Errorf("at least one broker must be specified")
	}
	if config.Topic == "" {
		return nil, fmt.Errorf("topic must be specified")
	}
	if config.Partition > 0 {
		return nil, fmt.Errorf("only partition 0 and automatic partition selection are supported")
	}
	if config.Partition < -1 {
		return nil, fmt.Errorf("partition must be -1 or 0")
	}
	if config.RequiredAcks != 1 {
		return nil, fmt.Errorf("only RequiredAcks=1 is currently supported")
	}
	if config.CompressionType != "" && config.CompressionType != "none" {
		return nil, fmt.Errorf("message compression is not currently supported")
	}
	connection, err := internal.NewConnection(config.Brokers[0])
	if err != nil {
		return nil, fmt.Errorf("failed to connect to broker: %w", err)
	}
	return &Producer{config: config, connection: connection}, nil
}

// Produce sends a message and waits for the broker's durable acknowledgment.
func (p *Producer) Produce(ctx context.Context, message *Message) (*ProduceResult, error) {
	if message == nil {
		return nil, fmt.Errorf("message must not be nil")
	}
	if !message.Timestamp.IsZero() {
		return nil, fmt.Errorf("custom message timestamps are not currently supported")
	}
	if len(message.Headers) != 0 {
		return nil, fmt.Errorf("message headers are not currently supported")
	}
	p.mutex.Lock()
	if p.closed {
		p.mutex.Unlock()
		return nil, fmt.Errorf("producer is closed")
	}
	p.mutex.Unlock()

	requestCtx := ctx
	cancel := func() {}
	if p.config.RequestTimeoutMs > 0 {
		requestCtx, cancel = context.WithTimeout(ctx,
			time.Duration(p.config.RequestTimeoutMs)*time.Millisecond)
	}
	defer cancel()

	body, err := internal.SerializeProduceRequest(
		p.config.Topic, p.config.Partition, message.Key, message.Value,
	)
	if err != nil {
		return nil, err
	}
	frame, err := internal.SerializeMessage(internal.MessageTypeProduced, body)
	if err != nil {
		return nil, err
	}
	responseFrame, err := p.connection.Request(requestCtx, frame)
	if err != nil {
		return nil, err
	}
	messageType, response, err := internal.DeserializeMessage(responseFrame)
	if err != nil {
		return nil, err
	}
	if messageType != internal.MessageTypeProduced {
		return nil, fmt.Errorf("unexpected broker response type %d", messageType)
	}
	partition, offset, status, err := internal.DeserializeProduceResponse(response)
	if err != nil {
		return nil, err
	}
	if status != 0 {
		return nil, fmt.Errorf("broker rejected produce request (status %d)", status)
	}
	timestamp := message.Timestamp
	if timestamp.IsZero() {
		timestamp = time.Now()
	}
	return &ProduceResult{
		Topic: p.config.Topic, Partition: partition, Offset: offset, Timestamp: timestamp,
	}, nil
}

// ProduceSync sends a message and waits for its broker acknowledgment.
func (p *Producer) ProduceSync(ctx context.Context, message *Message) (*ProduceResult, error) {
	return p.Produce(ctx, message)
}

// Flush is retained for API compatibility; Produce waits for each acknowledgment.
func (p *Producer) Flush(timeoutMs int64) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.closed {
		return fmt.Errorf("producer is closed")
	}
	return nil
}

// Close closes the broker connection.
func (p *Producer) Close() error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	return p.connection.Close()
}
