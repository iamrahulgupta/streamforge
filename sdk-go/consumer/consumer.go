package consumer

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/iamrahulgupta/streamforge-go/internal"
)

// ConsumerConfig contains configuration for the Consumer.
type ConsumerConfig struct {
	Brokers             []string
	GroupID             string
	Topics              []string
	InitialOffset       string
	SessionTimeoutMs    int64
	HeartbeatIntervalMs int64
	MaxPollRecords      int32
	FetchMinBytes       int32
	FetchMaxBytes       int32
	FetchTimeoutMs      int64
}

// DefaultConsumerConfig returns a consumer config with sensible defaults.
func DefaultConsumerConfig(brokers []string, groupID string, topics []string) ConsumerConfig {
	return ConsumerConfig{
		Brokers: brokers, GroupID: groupID, Topics: topics, InitialOffset: "latest",
		SessionTimeoutMs: 10000, HeartbeatIntervalMs: 3000, MaxPollRecords: 500,
		FetchMinBytes: 1, FetchMaxBytes: 52428800, FetchTimeoutMs: 30000,
	}
}

// ConsumerMessage represents a message received from the broker.
type ConsumerMessage struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Timestamp time.Time
	Headers   map[string]string
}

// Consumer polls messages from the configured topic partitions.
type Consumer struct {
	config         ConsumerConfig
	connection     *internal.Connection
	currentOffsets map[string]map[int32]int64
	mutex          sync.Mutex
	pollMutex      sync.Mutex
	closed         bool
}

// NewConsumer creates a consumer and loads its persisted offsets.
func NewConsumer(config ConsumerConfig) (*Consumer, error) {
	if len(config.Brokers) == 0 {
		return nil, fmt.Errorf("at least one broker must be specified")
	}
	if config.GroupID == "" {
		return nil, fmt.Errorf("group ID must be specified")
	}
	if len(config.Topics) == 0 {
		return nil, fmt.Errorf("at least one topic must be specified")
	}
	if config.InitialOffset != "" &&
		config.InitialOffset != "earliest" &&
		config.InitialOffset != "latest" {
		return nil, fmt.Errorf("initial offset must be earliest or latest")
	}
	connection, err := internal.NewConnection(config.Brokers[0])
	if err != nil {
		return nil, fmt.Errorf("failed to connect to broker: %w", err)
	}
	consumer := &Consumer{
		config: config, connection: connection,
		currentOffsets: make(map[string]map[int32]int64),
	}
	for _, topic := range config.Topics {
		offset, found, err := consumer.fetchCommittedOffset(topic, 0)
		if err != nil {
			connection.Close()
			return nil, err
		}
		if !found {
			switch config.InitialOffset {
			case "", "latest":
				offset = -1
			case "earliest":
				offset = 0
			default:
				connection.Close()
				return nil, fmt.Errorf("unsupported initial offset %q", config.InitialOffset)
			}
		}
		consumer.currentOffsets[topic] = map[int32]int64{0: offset}
	}
	return consumer, nil
}

func (c *Consumer) fetchCommittedOffset(topic string, partition int32) (int64, bool, error) {
	body, err := internal.SerializeFetchOffsetRequest(c.config.GroupID, topic, partition)
	if err != nil {
		return 0, false, err
	}
	frame, err := internal.SerializeMessage(internal.MessageTypeFetchOffset, body)
	if err != nil {
		return 0, false, err
	}
	ctx, cancel := c.requestContext(context.Background())
	defer cancel()
	responseFrame, err := c.connection.Request(ctx, frame)
	if err != nil {
		return 0, false, err
	}
	messageType, response, err := internal.DeserializeMessage(responseFrame)
	if err != nil {
		return 0, false, err
	}
	if messageType != internal.MessageTypeFetchOffset {
		return 0, false, fmt.Errorf("unexpected broker response type %d", messageType)
	}
	offset, status, err := internal.DeserializeFetchOffsetResponse(response)
	if err != nil {
		return 0, false, err
	}
	return offset, status == 0, nil
}

// Poll retrieves the next available message, waiting until data or context cancellation.
func (c *Consumer) Poll(ctx context.Context) (*ConsumerMessage, error) {
	c.mutex.Lock()
	if c.closed {
		c.mutex.Unlock()
		return nil, fmt.Errorf("consumer is closed")
	}
	c.mutex.Unlock()

	c.pollMutex.Lock()
	defer c.pollMutex.Unlock()
	for {
		c.mutex.Lock()
		topics := append([]string(nil), c.config.Topics...)
		c.mutex.Unlock()
		for _, topic := range topics {
			c.mutex.Lock()
			offset := c.currentOffsets[topic][0]
			c.mutex.Unlock()

			body, err := internal.SerializeFetchRequest(topic, 0, offset)
			if err != nil {
				return nil, err
			}
			frame, err := internal.SerializeMessage(internal.MessageTypeFetch, body)
			if err != nil {
				return nil, err
			}
			responseFrame, err := c.connection.Request(ctx, frame)
			if err != nil {
				return nil, err
			}
			messageType, response, err := internal.DeserializeMessage(responseFrame)
			if err != nil {
				return nil, err
			}
			if messageType != internal.MessageTypeFetch {
				return nil, fmt.Errorf("unexpected broker response type %d", messageType)
			}
			messageOffset, found, key, value, status, err :=
				internal.DeserializeFetchResponse(response)
			if err != nil {
				return nil, err
			}
			if status != 0 {
				return nil, fmt.Errorf("broker rejected fetch request (status %d)", status)
			}
			if found {
				c.mutex.Lock()
				c.currentOffsets[topic][0] = messageOffset + 1
				c.mutex.Unlock()
				return &ConsumerMessage{
					Topic: topic, Partition: 0, Offset: messageOffset,
					Key: key, Value: value, Timestamp: time.Now(),
				}, nil
			}
			if offset == -1 || messageOffset > offset {
				c.mutex.Lock()
				c.currentOffsets[topic][0] = messageOffset
				c.mutex.Unlock()
			}
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// PollMessages retrieves up to maxMessages messages.
func (c *Consumer) PollMessages(ctx context.Context, maxMessages int) ([]*ConsumerMessage, error) {
	if maxMessages <= 0 {
		return nil, fmt.Errorf("maxMessages must be greater than zero")
	}
	messages := make([]*ConsumerMessage, 0, maxMessages)
	for len(messages) < maxMessages {
		message, err := c.Poll(ctx)
		if err != nil {
			if len(messages) > 0 && ctx.Err() != nil {
				return messages, nil
			}
			return nil, err
		}
		messages = append(messages, message)
	}
	return messages, nil
}

// CommitOffset persists the next offset to consume for a topic partition.
func (c *Consumer) CommitOffset(topic string, partition int32, offset int64) error {
	if offset < 0 {
		return fmt.Errorf("offset must not be negative")
	}
	c.mutex.Lock()
	if c.closed {
		c.mutex.Unlock()
		return fmt.Errorf("consumer is closed")
	}
	c.mutex.Unlock()
	body, err := internal.SerializeCommitOffsetRequest(c.config.GroupID, topic, partition, offset)
	if err != nil {
		return err
	}
	frame, err := internal.SerializeMessage(internal.MessageTypeCommitOffset, body)
	if err != nil {
		return err
	}
	ctx, cancel := c.requestContext(context.Background())
	defer cancel()
	responseFrame, err := c.connection.Request(ctx, frame)
	if err != nil {
		return err
	}
	messageType, response, err := internal.DeserializeMessage(responseFrame)
	if err != nil {
		return err
	}
	if messageType != internal.MessageTypeCommitOffset {
		return fmt.Errorf("unexpected broker response type %d", messageType)
	}
	status, err := internal.DeserializeOffsetResponse(response)
	if err != nil {
		return err
	}
	if status != 0 {
		return fmt.Errorf("broker rejected offset commit (status %d)", status)
	}
	c.mutex.Lock()
	if offsets, ok := c.currentOffsets[topic]; ok {
		offsets[partition] = offset
	}
	c.mutex.Unlock()
	return nil
}

// CommitMessage persists the offset immediately after the consumed message.
func (c *Consumer) CommitMessage(message *ConsumerMessage) error {
	if message == nil {
		return fmt.Errorf("message must not be nil")
	}
	return c.CommitOffset(message.Topic, message.Partition, message.Offset+1)
}

// Subscribe adds topics to this consumer.
func (c *Consumer) Subscribe(topics []string) error {
	for _, topic := range topics {
		if topic == "" {
			return fmt.Errorf("topic must not be empty")
		}
		c.mutex.Lock()
		if c.closed {
			c.mutex.Unlock()
			return fmt.Errorf("consumer is closed")
		}
		if _, ok := c.currentOffsets[topic]; ok {
			c.mutex.Unlock()
			continue
		}
		c.mutex.Unlock()

		offset, found, err := c.fetchCommittedOffset(topic, 0)
		if err != nil {
			return err
		}
		if !found {
			if c.config.InitialOffset == "earliest" {
				offset = 0
			} else {
				offset = -1
			}
		}
		c.mutex.Lock()
		if c.closed {
			c.mutex.Unlock()
			return fmt.Errorf("consumer is closed")
		}
		if _, exists := c.currentOffsets[topic]; exists {
			c.mutex.Unlock()
			continue
		}
		c.currentOffsets[topic] = map[int32]int64{0: offset}
		c.config.Topics = append(c.config.Topics, topic)
		c.mutex.Unlock()
	}
	return nil
}

func (c *Consumer) requestContext(parent context.Context) (context.Context, context.CancelFunc) {
	timeout := time.Duration(c.config.FetchTimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return context.WithTimeout(parent, timeout)
}

// Close closes the broker connection.
func (c *Consumer) Close() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.connection.Close()
}
