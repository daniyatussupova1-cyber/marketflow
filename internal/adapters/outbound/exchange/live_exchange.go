package exchange

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"marketflow/internal/domain"
	"net"
	"strings"
	"time"
)

type LiveExchange struct {
	name string
	host string
	port int
	conn net.Conn
}

func NewLiveExchange(name string, host string, port int) *LiveExchange {
	return &LiveExchange{
		name: name,
		host: host,
		port: port,
	}
}

func (e *LiveExchange) parsePriceLine(line string) (*domain.Price, error) {
	var symbol string
	var value float64

	_, err := fmt.Sscanf(line, "%s %f", &symbol, &value)
	if err != nil {
		return nil, fmt.Errorf("failed to parse price line: %w", err)
	}

	validSymbols := map[string]bool{
		"BTCUSDT":  true,
		"DOGEUSDT": true,
		"TONUSDT":  true,
		"SOLUSDT":  true,
		"ETHUSDT":  true,
	}

	if !validSymbols[symbol] {
		return nil, fmt.Errorf("unsupported symbol: %s", symbol)
	}

	return &domain.Price{
		Symbol:    symbol,
		Value:     value,
		Exchange:  e.name,
		Timestamp: time.Now(),
	}, nil
}

func (e *LiveExchange) StartFetching(ctx context.Context, prices chan<- domain.Price) error {
	addr := fmt.Sprintf("%s:%d", e.host, e.port)
	retryDelay := time.Second

	for {
		select {
		case <-ctx.Done():
			return nil
		default:
			if e.conn == nil {
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					slog.Error("Failed to connect to exchange",
						"exchange", e.name,
						"error", err,
						"retry_delay", retryDelay)
					time.Sleep(retryDelay)
					if retryDelay < time.Minute {
						retryDelay *= 2
					}
					continue
				}
				retryDelay = time.Second
				e.conn = conn
			}

			reader := bufio.NewReader(e.conn)
			line, err := reader.ReadString('\n')
			if err != nil {
				slog.Error("Failed to read from exchange",
					"exchange", e.name,
					"error", err)
				e.conn.Close()
				e.conn = nil
				continue
			}

			price, err := e.parsePriceLine(strings.TrimSpace(line))
			if err != nil {
				slog.Error("Failed to parse price",
					"exchange", e.name,
					"line", line,
					"error", err)
				continue
			}

			prices <- *price
		}
	}
}

func (e *LiveExchange) GetName() string {
	return e.name
}

func (e *LiveExchange) HealthCheck(ctx context.Context) error {
	if e.conn == nil {
		return fmt.Errorf("not connected to exchange %s", e.name)
	}
	return nil
}
