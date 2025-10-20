package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"time"

	"github.com/go-redis/redis/v8"
)

type Client struct {
	client *redis.Client
}

func NewClient(cfg config.RedisConfig) (*Client, error) {
	fmt.Println("Подключение к Redis...")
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

	return &Client{client: client}, nil
}

func (c *Client) SetPrice(ctx context.Context, price domain.Price) error {
	key := fmt.Sprintf("price:%s:%s", price.Symbol, price.Exchange)

	data, err := json.Marshal(price)
	if err != nil {
		return fmt.Errorf("failed to marshal price: %w", err)
	}

	if err := c.client.Set(ctx, key, data, 24*time.Hour).Err(); err != nil {
		return fmt.Errorf("failed to set price in Redis: %w", err)
	}

	return nil
}

func (c *Client) GetLatestPrice(ctx context.Context, symbol string) (*domain.Price, error) {
	key := fmt.Sprintf("price:%s:*", symbol)

	keys, err := c.client.Keys(ctx, key).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get keys: %w", err)
	}

	if len(keys) == 0 {
		return nil, fmt.Errorf("no price found for symbol %s", symbol)
	}

	data, err := c.client.Get(ctx, keys[0]).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get price: %w", err)
	}

	var price domain.Price
	if err := json.Unmarshal([]byte(data), &price); err != nil {
		return nil, fmt.Errorf("failed to unmarshal price: %w", err)
	}

	return &price, nil
}

func (c *Client) GetPricesInRange(ctx context.Context, symbol, exchange string, duration time.Duration) ([]domain.Price, error) {
	key := fmt.Sprintf("price:%s:%s", symbol, exchange)

	data, err := c.client.Get(ctx, key).Result()
	if err != nil {
		if err == redis.Nil {
			return []domain.Price{}, nil
		}
		return nil, fmt.Errorf("failed to get price: %w", err)
	}

	var price domain.Price
	if err := json.Unmarshal([]byte(data), &price); err != nil {
		return nil, fmt.Errorf("failed to unmarshal price: %w", err)
	}

	return []domain.Price{price}, nil
}

func (c *Client) Close() error {
	fmt.Println("Закрытие подключения к Redis...")
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}
