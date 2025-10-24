package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"sort"
	"time"

	"github.com/go-redis/redis/v8"
)

type Client struct {
	client *redis.Client
}

func NewClient(cfg config.RedisConfig) (*Client, error) {
	slog.Info("Connecting to Redis...", "host", cfg.Host, "port", cfg.Port)
	opts := &redis.Options{
		Addr:         fmt.Sprintf("%s:%d", cfg.Host, cfg.Port),
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		MinIdleConns: cfg.MinIdleConns,
		MaxRetries:   3,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	}

	client := redis.NewClient(opts)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	slog.Info("Redis connection established successfully")
	return &Client{client: client}, nil
}

func (c *Client) SetPrice(ctx context.Context, price domain.Price) error {
	key := fmt.Sprintf("price:%s:%s:%d", price.Symbol, price.Exchange, price.Timestamp.UnixNano())

	data, err := json.Marshal(price)
	if err != nil {
		return fmt.Errorf("failed to marshal price: %w", err)
	}

	if err := c.client.Set(ctx, key, data, 2*time.Minute).Err(); err != nil {
		return fmt.Errorf("failed to set price in Redis: %w", err)
	}

	return nil
}

func (c *Client) GetLatestPrice(ctx context.Context, symbol string) (*domain.Price, error) {
	pattern := fmt.Sprintf("price:%s:*", symbol)

	keys, err := c.scanKeys(ctx, pattern)
	if err != nil {
		return nil, fmt.Errorf("failed to scan keys: %w", err)
	}

	if len(keys) == 0 {
		return nil, fmt.Errorf("no price found for symbol %s", symbol)
	}

	var latestPrice *domain.Price
	var latestTime time.Time

	for _, key := range keys {
		data, err := c.client.Get(ctx, key).Result()
		if err != nil {
			if err == redis.Nil {
				continue
			}
			slog.Debug("Failed to get key", "key", key, "error", err)
			continue
		}

		var price domain.Price
		if err := json.Unmarshal([]byte(data), &price); err != nil {
			slog.Debug("Failed to unmarshal price", "key", key, "error", err)
			continue
		}

		if latestPrice == nil || price.Timestamp.After(latestTime) {
			latestPrice = &price
			latestTime = price.Timestamp
		}
	}

	if latestPrice == nil {
		return nil, fmt.Errorf("no valid price found for symbol %s", symbol)
	}

	return latestPrice, nil
}

func (c *Client) GetLatestPriceByExchange(ctx context.Context, symbol, exchange string) (*domain.Price, error) {
	pattern := fmt.Sprintf("price:%s:%s:*", symbol, exchange)

	keys, err := c.scanKeys(ctx, pattern)
	if err != nil {
		return nil, fmt.Errorf("failed to scan keys: %w", err)
	}

	if len(keys) == 0 {
		return nil, fmt.Errorf("no price found for symbol %s on exchange %s", symbol, exchange)
	}

	var latestPrice *domain.Price
	var latestTime time.Time

	for _, key := range keys {
		data, err := c.client.Get(ctx, key).Result()
		if err != nil {
			if err == redis.Nil {
				continue
			}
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
		return nil, fmt.Errorf("no valid price found for symbol %s on exchange %s", symbol, exchange)
	}

	return latestPrice, nil
}

func (c *Client) GetPricesInRange(ctx context.Context, symbol, exchange string, duration time.Duration) ([]domain.Price, error) {
	var pattern string
	if exchange != "" {
		pattern = fmt.Sprintf("price:%s:%s:*", symbol, exchange)
	} else {
		pattern = fmt.Sprintf("price:%s:*", symbol)
	}

	keys, err := c.scanKeys(ctx, pattern)
	if err != nil {
		return nil, fmt.Errorf("failed to scan keys: %w", err)
	}

	if len(keys) == 0 {
		slog.Debug("No keys found for pattern", "pattern", pattern)
		return []domain.Price{}, nil
	}

	now := time.Now()
	cutoffTime := now.Add(-duration)
	var prices []domain.Price

	for _, key := range keys {
		data, err := c.client.Get(ctx, key).Result()
		if err != nil {
			if err == redis.Nil {
				continue
			}
			continue
		}

		var price domain.Price
		if err := json.Unmarshal([]byte(data), &price); err != nil {
			slog.Debug("Failed to unmarshal price", "key", key, "error", err)
			continue
		}

		if price.Timestamp.After(cutoffTime) && !price.Timestamp.After(now) {
			prices = append(prices, price)
		}
	}

	sort.Slice(prices, func(i, j int) bool {
		return prices[i].Timestamp.After(prices[j].Timestamp)
	})

	slog.Debug("Prices in range",
		"symbol", symbol,
		"exchange", exchange,
		"duration", duration,
		"total_keys", len(keys),
		"filtered_prices", len(prices))

	return prices, nil
}

func (c *Client) scanKeys(ctx context.Context, pattern string) ([]string, error) {
	var keys []string
	iter := c.client.Scan(ctx, 0, pattern, 100).Iterator()

	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}

	if err := iter.Err(); err != nil {
		return nil, err
	}

	return keys, nil
}

func (c *Client) Close() error {
	slog.Info("Closing Redis connection...")
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}
