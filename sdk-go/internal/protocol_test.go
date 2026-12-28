package internal

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func TestMessageFrameRoundTrip(t *testing.T) {
	frame, err := SerializeMessage(MessageTypeProduced, []byte("body"))
	if err != nil {
		t.Fatal(err)
	}
	messageType, body, err := DeserializeMessage(frame)
	if err != nil {
		t.Fatal(err)
	}
	if messageType != MessageTypeProduced || !bytes.Equal(body, []byte("body")) {
		t.Fatalf("unexpected decoded message: type=%d body=%q", messageType, body)
	}
}

func TestFetchResponsePreservesEmptyMessageAndNoData(t *testing.T) {
	response := make([]byte, 0, 19)
	response = append(response, make([]byte, 8)...)
	response = append(response, 1)
	response = append(response, make([]byte, 8)...)
	response = append(response, 0, 0)
	offset, found, key, value, status, err := DeserializeFetchResponse(response)
	if err != nil {
		t.Fatal(err)
	}
	if offset != 0 || !found || len(key) != 0 || len(value) != 0 || status != 0 {
		t.Fatalf("unexpected empty message response: %d %v %q %q %d", offset, found, key, value, status)
	}

	response[8] = 0
	offset, found, _, _, status, err = DeserializeFetchResponse(response)
	if err != nil {
		t.Fatal(err)
	}
	if offset != 0 || found || status != 0 {
		t.Fatalf("unexpected empty fetch response: %d %v %d", offset, found, status)
	}
}

func TestConnectionReadsFragmentedFrame(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		var header [6]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			serverErr <- err
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(header[2:]))
		if _, err := io.ReadFull(conn, body); err != nil {
			serverErr <- err
			return
		}
		response, err := SerializeMessage(int16(binary.BigEndian.Uint16(header[:2])), []byte("ok"))
		if err != nil {
			serverErr <- err
			return
		}
		for _, value := range response {
			if _, err := conn.Write([]byte{value}); err != nil {
				serverErr <- err
				return
			}
		}
		serverErr <- nil
	}()

	connection, err := NewConnection(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	request, err := SerializeMessage(MessageTypeFetch, []byte("request"))
	if err != nil {
		t.Fatal(err)
	}
	response, err := connection.Request(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	messageType, body, err := DeserializeMessage(response)
	if err != nil {
		t.Fatal(err)
	}
	if messageType != MessageTypeFetch || string(body) != "ok" {
		t.Fatalf("unexpected response: type=%d body=%q", messageType, body)
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
}

func TestConnectionCloseInterruptsPendingRequest(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	accepted := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		close(accepted)
		<-release
	}()

	connection, err := NewConnection(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	frame, err := SerializeMessage(MessageTypeFetch, nil)
	if err != nil {
		t.Fatal(err)
	}
	requestErr := make(chan error, 1)
	go func() {
		_, err := connection.Request(context.Background(), frame)
		requestErr <- err
	}()
	<-accepted
	if err := connection.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-requestErr:
		if err == nil {
			t.Fatal("request succeeded after connection close")
		}
	case <-time.After(time.Second):
		t.Fatal("closing the connection did not interrupt the request")
	}
}
