package domain

import (
	"context"
	"time"
)

// MarketDataRepository определяет контракт для хранения и получения агрегированных рыночных данных (PostgreSQL).
// Это порт, а конкретная реализация (адаптер) будет находиться в internal/adapters/postgres.
type MarketDataRepository interface {
	// SaveAggregatedPrices сохраняет список агрегированных цен в хранилище.
	// Ожидается, что это будет батчевая операция.
	SaveAggregatedPrices(ctx context.Context, prices []AggregatedPrice) error

	// GetAggregatedPrices fetches aggregated prices for a symbol and exchange within a time range.
	GetAggregatedPrices(ctx context.Context, symbol, exchange string, from, to time.Time) ([]AggregatedPrice, error)
	// Добавьте другие методы для получения максимальной/минимальной/средней цены из PostgreSQL
	// Например:
	// GetMaxPrice(ctx context.Context, symbol, exchange string, period Period) (float64, error)
	// GetMinPrice(ctx context.Context, symbol, exchange string, period Period) (float64, error)
	// GetAveragePrice(ctx context.Context, symbol, exchange string, period Period) (float64, error)
}

// MarketDataCache определяет контракт для хранения и получения последних и "сырых" рыночных данных (Redis).
// Это порт, а конкретная реализация (адаптер) будет находиться в internal/adapters/redis.
type MarketDataCache interface {
	// SaveLatestPrice сохраняет самую последнюю цену для данной пары/биржи.
	SaveLatestPrice(ctx context.Context, price Price) error
	// GetLatestPrice получает самую последнюю цену для данной пары/биржи.
	GetLatestPrice(ctx context.Context, symbol, exchange string) (*Price, error)

	// AddRawPrice добавляет "сырую" цену в кэш для последующей агрегации.
	// Должна поддерживать истечение срока действия данных (например, хранить только за последнюю минуту).
	AddRawPrice(ctx context.Context, price Price) error
	// GetRawPricesRange получает "сырые" цены за определенный временной диапазон для агрегации.
	GetRawPricesRange(ctx context.Context, symbol, exchange string, from, to time.Time) ([]Price, error)
	// CleanOldRawPrices удаляет устаревшие "сырые" цены из кэша.
	CleanOldRawPrices(ctx context.Context, symbol, exchange string, olderThan time.Time) error

	// HealthCheck проверяет доступность кэша.
	HealthCheck(ctx context.Context) error
	// Добавьте методы для получения мин/макс/средних цен из кэша за последний период
	// GetMaxPriceFromCache(ctx context.Context, symbol, exchange string, period Period) (float64, error)
	// GetMinPriceFromCache(ctx context.Context, symbol, exchange string, period Period) (float64, error)
	// GetAveragePriceFromCache(ctx context.Context, symbol, exchange string, period Period) (float64, error)
}

// ExchangeClient определяет контракт для получения данных от внешних бирж или тестового генератора.
// Это порт, а конкретные реализации (адаптеры) будут находиться в internal/adapters/exchange.
type ExchangeClient interface {
	// StartFetching запускает процесс получения данных с биржи в отдельной горутине.
	// Данные отправляются в канал `priceChan`. Контекст используется для отмены.
	StartFetching(ctx context.Context, priceChan chan<- Price) error
	// GetName возвращает имя биржи/источника данных.
	GetName() string
	// HealthCheck проверяет доступность биржи/источника.
	HealthCheck(ctx context.Context) error
}
