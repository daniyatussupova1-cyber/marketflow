package exchange

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"marketflow/internal/domain"
	"net"
	"strings"
	"sync"
	"time"
)

type LiveExchange struct {
	Name         string
	Host         string
	Port         int
	conn         net.Conn
	mu           sync.Mutex
	reconnecting bool
	maxRetries   int
	currentRetry int
}

func NewLiveExchange(name, host string, port int) *LiveExchange {
	return &LiveExchange{
		Name:       name,
		Host:       host,
		Port:       port,
		maxRetries: 10,
	}
}

func (e *LiveExchange) parsePriceLine(line string) (*domain.Price, error) {
	var data struct {
		Symbol    string  `json:"symbol"`
		Price     float64 `json:"price"`
		Timestamp int64   `json:"timestamp"`
	}

	if err := json.Unmarshal([]byte(line), &data); err != nil {
		return nil, fmt.Errorf("failed to parse price line: %w", err)
	}

	validSymbols := map[string]bool{
		"BTCUSDT":  true,
		"DOGEUSDT": true,
		"TONUSDT":  true,
		"SOLUSDT":  true,
		"ETHUSDT":  true,
	}

	if !validSymbols[data.Symbol] {
		return nil, fmt.Errorf("unsupported symbol: %s", data.Symbol)
	}

	return &domain.Price{
		Symbol:    data.Symbol,
		Value:     data.Price,
		Exchange:  e.Name,
		Timestamp: time.UnixMilli(data.Timestamp),
	}, nil
}

func (e *LiveExchange) connect(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.conn != nil {
		return nil
	}

	address := fmt.Sprintf("%s:%d", e.Host, e.Port)

	var conn net.Conn
	var err error

	dialer := &net.Dialer{
		Timeout: 5 * time.Second,
	}

	conn, err = dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}

	// Set TCP keepalive to detect broken connections
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		tcpConn.SetKeepAlive(true)
		tcpConn.SetKeepAlivePeriod(30 * time.Second)
	}

	e.conn = conn
	e.currentRetry = 0
	slog.Info("Connected to exchange", "exchange", e.Name, "address", address)
	return nil
}

func (e *LiveExchange) disconnect() {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.conn != nil {
		e.conn.Close()
		e.conn = nil
		slog.Debug("Disconnected from exchange", "exchange", e.Name)
	}
}

func (e *LiveExchange) StartFetching(ctx context.Context, prices chan<- domain.Price) error {
	defer e.disconnect()

	retryDelay := time.Second

	for {
		select {
		case <-ctx.Done():
			slog.Info("Stopping exchange fetching", "exchange", e.Name)
			return ctx.Err()
		default:
		}

		// Check retry limit
		if e.currentRetry >= e.maxRetries {
			return fmt.Errorf("max retries (%d) exceeded for exchange %s", e.maxRetries, e.Name)
		}

		// Try to connect
		if err := e.connect(ctx); err != nil {
			e.currentRetry++
			slog.Warn("Failed to connect to exchange, retrying",
				"exchange", e.Name,
				"attempt", e.currentRetry,
				"max_retries", e.maxRetries,
				"error", err)

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryDelay):
				if retryDelay < 30*time.Second {
					retryDelay *= 2
				}
				continue
			}
		}

		// Reset retry delay on successful connection
		retryDelay = time.Second

		// Read data from connection
		if err := e.readData(ctx, prices); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			slog.Warn("Connection error, reconnecting",
				"exchange", e.Name,
				"error", err)
			e.disconnect()
			continue
		}
	}
}

func (e *LiveExchange) readData(ctx context.Context, prices chan<- domain.Price) error {
	e.mu.Lock()
	conn := e.conn
	e.mu.Unlock()

	if conn == nil {
		return fmt.Errorf("connection is nil")
	}

	reader := bufio.NewReader(conn)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// Set read deadline to detect stale connections
		conn.SetReadDeadline(time.Now().Add(60 * time.Second))

		line, err := reader.ReadString('\n')
		if err != nil {
			return fmt.Errorf("failed to read from exchange: %w", err)
		}

		price, err := e.parsePriceLine(strings.TrimSpace(line))
		if err != nil {
			slog.Debug("Failed to parse price",
				"exchange", e.Name,
				"error", err)
			continue
		}

		// Send with timeout to prevent blocking
		select {
		case prices <- *price:
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
			slog.Warn("Price channel full, dropping price",
				"exchange", e.Name,
				"symbol", price.Symbol)
		}
	}
}

func (e *LiveExchange) GetName() string {
	return e.Name
}

func (e *LiveExchange) HealthCheck(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.conn == nil {
		return fmt.Errorf("not connected to exchange %s", e.Name)
	}
	return nil
}
