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
	"time"
)

type LiveExchange struct {
	Name string
	Host string
	Port int
	conn net.Conn
}

func NewLiveExchange(name, host string, port int) *LiveExchange {
	return &LiveExchange{
		Name: name,
		Host: host,
		Port: port,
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

func (e *LiveExchange) StartFetching(ctx context.Context, prices chan<- domain.Price) error {
	address := fmt.Sprintf("%s:%d", e.Host, e.Port)
	retryDelay := time.Second

	for {
		select {
		case <-ctx.Done():
			return nil
		default:
			if e.conn == nil {
				conn, err := net.Dial("tcp", address)
				if err != nil {
					slog.Error("Failed to connect to exchange",
						"exchange", e.Name,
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
					"exchange", e.Name,
					"error", err)
				e.conn.Close()
				e.conn = nil
				continue
			}

			price, err := e.parsePriceLine(strings.TrimSpace(line))
			if err != nil {
				slog.Error("Failed to parse price",
					"exchange", e.Name,
					"line", line,
					"error", err)
				continue
			}

			prices <- *price
		}
	}
}

func (e *LiveExchange) GetName() string {
	return e.Name
}

func (e *LiveExchange) HealthCheck(ctx context.Context) error {
	if e.conn == nil {
		return fmt.Errorf("not connected to exchange %s", e.Name)
	}
	return nil
}
