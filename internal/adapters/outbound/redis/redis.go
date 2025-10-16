package redis

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"marketflow/internal/domain"
	"net"
	"strconv"
	"strings"
	"time"
)

type RedisCache struct {
	addr     string
	password string
	conn     net.Conn
	reader   *bufio.Reader
}

func NewRedisCache(host string, port int, password string) (*RedisCache, error) {
	rc := &RedisCache{
		addr:     fmt.Sprintf("%s:%d", host, port),
		password: password,
	}

	if err := rc.connect(); err != nil {
		return nil, err
	}

	return rc, nil
}

func (rc *RedisCache) connect() error {
	conn, err := net.Dial("tcp", rc.addr)
	if err != nil {
		return fmt.Errorf("failed to connect to Redis: %w", err)
	}

	rc.conn = conn
	rc.reader = bufio.NewReader(conn)

	if rc.password != "" {
		if err := rc.auth(); err != nil {
			conn.Close()
			return err
		}
	}

	return nil
}

func (rc *RedisCache) auth() error {
	cmd := fmt.Sprintf("*2\r\n$4\r\nAUTH\r\n$%d\r\n%s\r\n", len(rc.password), rc.password)
	if _, err := rc.conn.Write([]byte(cmd)); err != nil {
		return err
	}

	resp, err := rc.reader.ReadString('\n')
	if err != nil {
		return err
	}
	if !strings.HasPrefix(resp, "+OK") {
		return fmt.Errorf("auth failed: %s", resp)
	}
	return nil
}

func (rc *RedisCache) SetPrice(ctx context.Context, price domain.Price) error {
	data, err := json.Marshal(price)
	if err != nil {
		return fmt.Errorf("failed to marshal price: %w", err)
	}

	latestKey := fmt.Sprintf("latest:%s:%s", price.Symbol, price.Exchange)
	timeseriesKey := fmt.Sprintf("prices:%s:%s", price.Symbol, price.Exchange)

	// SET latest price
	setCmd := fmt.Sprintf("*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
		len(latestKey), latestKey,
		len(data), data)

	if _, err := rc.conn.Write([]byte(setCmd)); err != nil {
		return rc.handleError(err)
	}

	// ZADD price to timeseries
	score := fmt.Sprintf("%d", price.Timestamp.Unix())
	zaddCmd := fmt.Sprintf("*4\r\n$4\r\nZADD\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
		len(timeseriesKey), timeseriesKey,
		len(score), score,
		len(data), data)

	if _, err := rc.conn.Write([]byte(zaddCmd)); err != nil {
		return rc.handleError(err)
	}

	return nil
}

func (rc *RedisCache) GetLatestPrice(ctx context.Context, symbol string) (*domain.Price, error) {
	pattern := fmt.Sprintf("latest:%s:*", symbol)
	scanCmd := fmt.Sprintf("*2\r\n$4\r\nKEYS\r\n$%d\r\n%s\r\n", len(pattern), pattern)

	if _, err := rc.conn.Write([]byte(scanCmd)); err != nil {
		return nil, rc.handleError(err)
	}

	resp, err := rc.readArray()
	if err != nil {
		return nil, err
	}

	if len(resp) == 0 {
		return nil, fmt.Errorf("no prices found for symbol %s", symbol)
	}

	// Get latest price from found keys
	var latestPrice *domain.Price
	var latestTime time.Time

	for _, key := range resp {
		getCmd := fmt.Sprintf("*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n", len(key), key)
		if _, err := rc.conn.Write([]byte(getCmd)); err != nil {
			continue
		}

		data, err := rc.readBulkString()
		if err != nil {
			continue
		}

		var price domain.Price
		if err := json.Unmarshal([]byte(data), &price); err != nil {
			continue
		}

		if latestPrice == nil || price.Timestamp.After(latestTime) {
			latestPrice = &price
			latestTime = price.Timestamp
		}
	}

	if latestPrice == nil {
		return nil, fmt.Errorf("failed to get valid price for symbol %s", symbol)
	}

	return latestPrice, nil
}

func (rc *RedisCache) GetPricesInRange(ctx context.Context, symbol, exchange string, duration time.Duration) ([]domain.Price, error) {
	timeseriesKey := fmt.Sprintf("prices:%s:%s", symbol, exchange)
	min := fmt.Sprintf("%d", time.Now().Add(-duration).Unix())
	max := fmt.Sprintf("%d", time.Now().Unix())

	cmd := fmt.Sprintf("*4\r\n$12\r\nZRANGEBYSCORE\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
		len(timeseriesKey), timeseriesKey,
		len(min), min,
		len(max), max)

	if _, err := rc.conn.Write([]byte(cmd)); err != nil {
		return nil, rc.handleError(err)
	}

	resp, err := rc.readArray()
	if err != nil {
		return nil, err
	}

	prices := make([]domain.Price, 0, len(resp))
	for _, data := range resp {
		var price domain.Price
		if err := json.Unmarshal([]byte(data), &price); err != nil {
			continue
		}
		prices = append(prices, price)
	}

	return prices, nil
}

func (rc *RedisCache) handleError(err error) error {
	if err != nil {
		if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			if err := rc.connect(); err != nil {
				return err
			}
		}
		return err
	}
	return nil
}

func (rc *RedisCache) readArray() ([]string, error) {
	line, err := rc.reader.ReadString('\n')
	if err != nil {
		return nil, err
	}

	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array, got: %s", line)
	}

	count, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return nil, err
	}

	result := make([]string, 0, count)
	for i := 0; i < count; i++ {
		str, err := rc.readBulkString()
		if err != nil {
			return nil, err
		}
		result = append(result, str)
	}

	return result, nil
}

func (rc *RedisCache) readBulkString() (string, error) {
	line, err := rc.reader.ReadString('\n')
	if err != nil {
		return "", err
	}

	if !strings.HasPrefix(line, "$") {
		return "", fmt.Errorf("expected bulk string, got: %s", line)
	}

	length, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return "", err
	}

	if length == -1 {
		return "", nil
	}

	data := make([]byte, length+2) // +2 for \r\n
	if _, err := rc.reader.Read(data); err != nil {
		return "", err
	}

	return string(data[:length]), nil
}

func (rc *RedisCache) Close() error {
	if rc.conn != nil {
		return rc.conn.Close()
	}
	return nil
}
