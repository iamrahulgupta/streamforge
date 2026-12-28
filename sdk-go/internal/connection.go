package internal

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

const maxFrameSize = 64 * 1024 * 1024

// Connection manages a serialized request/response TCP connection to a broker.
type Connection struct {
	brokerAddr string
	conn       net.Conn
	mutex      sync.Mutex
	requestMu  sync.Mutex
	closed     bool
}

// NewConnection creates a new connection to a broker.
func NewConnection(brokerAddr string) (*Connection, error) {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.Dial("tcp", brokerAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to dial %s: %w", brokerAddr, err)
	}
	return &Connection{brokerAddr: brokerAddr, conn: conn}, nil
}

// Request sends one framed message and reads its complete response frame.
func (c *Connection) Request(ctx context.Context, data []byte) ([]byte, error) {
	c.requestMu.Lock()
	defer c.requestMu.Unlock()
	c.mutex.Lock()
	if c.closed {
		c.mutex.Unlock()
		return nil, fmt.Errorf("connection is closed")
	}
	conn := c.conn
	c.mutex.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	deadline := time.Now().Add(30 * time.Second)
	if ctxDeadline, ok := ctx.Deadline(); ok {
		deadline = ctxDeadline
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, fmt.Errorf("set broker deadline: %w", err)
	}
	defer conn.SetDeadline(time.Time{})
	cancelWatchDone := make(chan struct{})
	defer close(cancelWatchDone)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.SetDeadline(time.Now())
		case <-cancelWatchDone:
		}
	}()

	if err := writeAll(conn, data); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("write broker request: %w", err)
	}

	var header [6]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("read broker response header: %w", err)
	}
	length := binary.BigEndian.Uint32(header[2:])
	if length > maxFrameSize {
		return nil, fmt.Errorf("broker response exceeds %d bytes", maxFrameSize)
	}
	frame := make([]byte, len(header)+int(length))
	copy(frame, header[:])
	if _, err := io.ReadFull(conn, frame[len(header):]); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("read broker response body: %w", err)
	}
	return frame, nil
}

func writeAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

// Close closes the connection.
func (c *Connection) Close() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.conn.Close()
}

// IsConnected reports whether the connection is still open locally.
func (c *Connection) IsConnected() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return !c.closed && c.conn != nil
}
