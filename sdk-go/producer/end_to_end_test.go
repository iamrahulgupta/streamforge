package producer_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/iamrahulgupta/streamforge-go/consumer"
	"github.com/iamrahulgupta/streamforge-go/producer"
)

func TestBrokerSDKDurabilityAndOffsetRecovery(t *testing.T) {
	brokerBinary := os.Getenv("STREAMFORGE_BROKER_BIN")
	if brokerBinary == "" {
		t.Skip("set STREAMFORGE_BROKER_BIN to run the broker end-to-end test")
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	topic := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	groupID := topic + "-group"

	stopBroker := startBroker(t, brokerBinary, host, port, dataDir)
	defer stopBroker()
	produce := func(value string) *producer.ProduceResult {
		client, err := producer.NewProducer(producer.DefaultProducerConfig([]string{addr}, topic))
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		result, err := client.ProduceSync(context.Background(), &producer.Message{
			Key: []byte("key"), Value: []byte(value),
		})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}

	first := produce("before-restart")
	if first.Offset != 0 {
		t.Fatalf("first produce offset = %d, want 0", first.Offset)
	}
	consume := func(group string, initialOffset string) *consumer.Consumer {
		config := consumer.DefaultConsumerConfig([]string{addr}, group, []string{topic})
		config.InitialOffset = initialOffset
		config.FetchTimeoutMs = 2_000
		client, err := consumer.NewConsumer(config)
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	readOne := func(client *consumer.Consumer) *consumer.ConsumerMessage {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		message, err := client.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return message
	}

	committedConsumer := consume(groupID, "earliest")
	firstRead := readOne(committedConsumer)
	if string(firstRead.Value) != "before-restart" || firstRead.Offset != 0 {
		t.Fatalf("unexpected first message: offset=%d value=%q", firstRead.Offset, firstRead.Value)
	}
	if err := committedConsumer.CommitMessage(firstRead); err != nil {
		t.Fatal(err)
	}
	committedConsumer.Close()

	stopBroker()
	stopBroker = startBroker(t, brokerBinary, host, port, dataDir)
	defer stopBroker()

	second := produce("after-restart")
	if second.Offset != 1 {
		t.Fatalf("post-restart produce offset = %d, want 1", second.Offset)
	}
	replayConsumer := consume(topic+"-replay", "earliest")
	defer replayConsumer.Close()
	replayed := readOne(replayConsumer)
	if string(replayed.Value) != "before-restart" || replayed.Offset != 0 {
		t.Fatalf("message was not recovered after restart: offset=%d value=%q", replayed.Offset, replayed.Value)
	}

	resumedConsumer := consume(groupID, "earliest")
	defer resumedConsumer.Close()
	resumed := readOne(resumedConsumer)
	if string(resumed.Value) != "after-restart" || resumed.Offset != 1 {
		t.Fatalf("consumer offset was not recovered: offset=%d value=%q", resumed.Offset, resumed.Value)
	}
}

func startBroker(t *testing.T, binary, host string, port int, dataDir string) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	command := exec.CommandContext(ctx, binary)
	command.Env = append(os.Environ(),
		"BROKER_ID=1",
		"LISTEN_ADDR="+host,
		fmt.Sprintf("PORT=%d", port),
		"DATA_DIR="+dataDir,
	)
	if err := command.Start(); err != nil {
		cancel()
		t.Fatalf("start broker: %v", err)
	}
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			_ = command.Wait()
		})
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		connection, err := net.DialTimeout("tcp", net.JoinHostPort(host, strconv.Itoa(port)), 100*time.Millisecond)
		if err == nil {
			connection.Close()
			return stop
		}
		time.Sleep(50 * time.Millisecond)
	}
	stop()
	t.Fatalf("broker did not listen on %s:%d", host, port)
	return stop
}
