package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// Redis key prefix for latest prices (string key or hash key)
	keyLatestPrice = "latest_price:%s:%s" // latest_price:<exchange>:<symbol>
	// Redis key prefix for raw prices (Sorted Set)
	keyRawPrices = "raw_prices:%s:%s" // raw_prices:<exchange>:<symbol>
)

// RedisCache реализует domain.MarketDataCache.
type RedisCache struct {
	client            *redis.Client
	cfg               config.RedisConfig
	retentionDuration time.Duration // Длительность хранения "сырых" данных
}

// NewRedisCache создает новый экземпляр RedisCache.
func NewRedisCache(cfg config.RedisConfig, appCfg config.AppConfig) (*RedisCache, error) {
	client := redis.NewClient(&redis.Options{
		Addr:         fmt.Sprintf("%s:%d", cfg.Host, cfg.Port),
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		DialTimeout:  cfg.DialTimeout,
		ReadTimeout:  cfg.DialTimeout, // Используем тот же таймаут для чтения
		WriteTimeout: cfg.DialTimeout, // Используем тот же таймаут для записи
	})

	ctx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout)
	defer cancel()

	// Проверяем соединение с Redis
	_, err := client.Ping(ctx).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	slog.Info("Successfully connected to Redis", "host", cfg.Host, "port", cfg.Port, "db", cfg.DB)

	return &RedisCache{
		client:            client,
		cfg:               cfg,
		retentionDuration: appCfg.RedisRetentionDuration,
	}, nil
}

// SaveLatestPrice сохраняет самую последнюю цену для данной пары/биржи.
func (rc *RedisCache) SaveLatestPrice(ctx context.Context, price domain.Price) error {
	key := fmt.Sprintf(keyLatestPrice, price.Exchange, price.Symbol)
	// Преобразуем Price в JSON для хранения
	priceJSON, err := json.Marshal(price)
	if err != nil {
		return fmt.Errorf("failed to marshal price to JSON: %w", err)
	}

	// Устанавливаем цену. Нет необходимости в TTL, так как это всегда "последняя" цена.
	err = rc.client.Set(ctx, key, priceJSON, 0).Err()
	if err != nil {
		return fmt.Errorf("failed to save latest price to Redis for %s %s: %w", price.Exchange, price.Symbol, err)
	}
	slog.Debug("Saved latest price", "key", key, "value", price.Value)
	return nil
}

// GetLatestPrice получает самую последнюю цену для данной пары/биржи.
func (rc *RedisCache) GetLatestPrice(ctx context.Context, symbol, exchange string) (*domain.Price, error) {
	key := fmt.Sprintf(keyLatestPrice, exchange, symbol)
	priceJSON, err := rc.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return nil, nil // Цена не найдена
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get latest price from Redis for %s %s: %w", exchange, symbol, err)
	}

	var price domain.Price
	if err := json.Unmarshal([]byte(priceJSON), &price); err != nil {
		return nil, fmt.Errorf("failed to unmarshal latest price from JSON: %w", err)
	}
	slog.Debug("Retrieved latest price", "key", key, "value", price.Value)
	return &price, nil
}

// AddRawPrice добавляет "сырую" цену в Sorted Set для последующей агрегации.
// Score будет timestamp'ом в миллисекундах.
func (rc *RedisCache) AddRawPrice(ctx context.Context, price domain.Price) error {
	key := fmt.Sprintf(keyRawPrices, price.Exchange, price.Symbol)
	// Используем timestamp в миллисекундах как score
	score := float64(price.Timestamp.UnixMilli())
	// Значение также может быть JSON'ом Price
	priceJSON, err := json.Marshal(price)
	if err != nil {
		return fmt.Errorf("failed to marshal raw price to JSON: %w", err)
	}

	z := redis.Z{
		Score:  score,
		Member: priceJSON,
	}

	err = rc.client.ZAdd(ctx, key, z).Err()
	if err != nil {
		return fmt.Errorf("failed to add raw price to Redis ZSET for %s %s: %w", price.Exchange, price.Symbol, err)
	}
	slog.Debug("Added raw price to Redis ZSET", "key", key, "score", score, "value", price.Value)
	return nil
}

// GetRawPricesRange получает "сырые" цены за определенный временной диапазон для агрегации.
// from и to должны быть в формате UnixMilli.
func (rc *RedisCache) GetRawPricesRange(ctx context.Context, symbol, exchange string, from, to time.Time) ([]domain.Price, error) {
	key := fmt.Sprintf(keyRawPrices, exchange, symbol)
	minScore := strconv.FormatInt(from.UnixMilli(), 10)
	maxScore := strconv.FormatInt(to.UnixMilli(), 10)

	// ZRangeByScore returns members of a sorted set within a given score range.
	// ZRangeByScoreOptions allows to specify offset and count for pagination.
	zRangeArgs := &redis.ZRangeBy{
		Min: minScore,
		Max: maxScore,
	}

	members, err := rc.client.ZRangeByScore(ctx, key, zRangeArgs).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get raw prices range from Redis for %s %s: %w", exchange, symbol, err)
	}

	var prices []domain.Price
	for _, member := range members {
		var price domain.Price
		if err := json.Unmarshal([]byte(member), &price); err != nil {
			slog.Error("Failed to unmarshal raw price from JSON in ZSET", "error", err, "member", member)
			continue // Продолжаем обрабатывать другие элементы
		}
		prices = append(prices, price)
	}
	slog.Debug("Retrieved raw prices range from Redis ZSET", "key", key, "count", len(prices), "from", from, "to", to)
	return prices, nil
}

// CleanOldRawPrices удаляет устаревшие "сырые" цены из кэша.
// Удаляет все элементы с score меньше или равно UnixMilli timestamp'а `olderThan`.
func (rc *RedisCache) CleanOldRawPrices(ctx context.Context, symbol, exchange string, olderThan time.Time) error {
	key := fmt.Sprintf(keyRawPrices, exchange, symbol)
	maxScore := strconv.FormatInt(olderThan.UnixMilli(), 10)

	// ZRemRangeByScore removes all elements in the sorted set stored at key with a score between min and max (inclusive).
	removedCount, err := rc.client.ZRemRangeByScore(ctx, key, "-inf", maxScore).Result()
	if err != nil {
		return fmt.Errorf("failed to clean old raw prices from Redis for %s %s: %w", exchange, symbol, err)
	}
	slog.Debug("Cleaned old raw prices from Redis ZSET", "key", key, "removed_count", removedCount, "older_than", olderThan)
	return nil
}

// HealthCheck проверяет доступность кэша.
func (rc *RedisCache) HealthCheck(ctx context.Context) error {
	_, err := rc.client.Ping(ctx).Result()
	if err != nil {
		return fmt.Errorf("Redis health check failed: %w", err)
	}
	return nil
}

// Close закрывает соединение с Redis.
func (rc *RedisCache) Close() error {
	if rc.client != nil {
		return rc.client.Close()
	}
	return nil
}
