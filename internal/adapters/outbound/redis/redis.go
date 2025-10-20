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

// SetPrice сохраняет цену в Redis
func (c *Client) SetPrice(ctx context.Context, price domain.Price) error {
	// Используем микросекунды для уникальности ключа
	key := fmt.Sprintf("price:%s:%s:%d", price.Symbol, price.Exchange, price.Timestamp.UnixNano())

	data, err := json.Marshal(price)
	if err != nil {
		return fmt.Errorf("failed to marshal price: %w", err)
	}

	// TTL 2 минуты для хранения истории
	if err := c.client.Set(ctx, key, data, 2*time.Minute).Err(); err != nil {
		return fmt.Errorf("failed to set price in Redis: %w", err)
	}

	return nil
}

// GetLatestPrice возвращает самую свежую цену для символа из любого exchange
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
		return nil, fmt.Errorf("no valid price found for symbol %s", symbol)
	}

	return latestPrice, nil
}

// GetLatestPriceByExchange возвращает последнюю цену для символа с конкретного exchange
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

// GetPricesInRange возвращает все цены за указанный период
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
			continue
		}

		var price domain.Price
		if err := json.Unmarshal([]byte(data), &price); err != nil {
			slog.Warn("Failed to unmarshal price", "key", key, "error", err)
			continue
		}

		// Фильтруем по времени: цена должна быть после cutoffTime и не в будущем
		if price.Timestamp.After(cutoffTime) && !price.Timestamp.After(now) {
			prices = append(prices, price)
		}
	}

	// Сортируем по времени (новые первые)
	sort.Slice(prices, func(i, j int) bool {
		return prices[i].Timestamp.After(prices[j].Timestamp)
	})

	slog.Debug("Prices in range",
		"symbol", symbol,
		"exchange", exchange,
		"duration", duration,
		"total_keys", len(keys),
		"filtered_prices", len(prices),
		"cutoff", cutoffTime.Format(time.RFC3339))

	return prices, nil
}

// scanKeys использует SCAN вместо KEYS для безопасного получения ключей
func (c *Client) scanKeys(ctx context.Context, pattern string) ([]string, error) {
	var keys []string
	iter := c.client.Scan(ctx, 0, pattern, 0).Iterator()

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
