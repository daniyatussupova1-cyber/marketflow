package domain

import (
	"context"
	"time"
)

// ExchangeSource — интерфейс для источников рыночных данных
type ExchangeSource interface {
	StartFetching(ctx context.Context, prices chan<- Price) error
	GetName() string
	HealthCheck(ctx context.Context) error
}

// CacheRepository — интерфейс для работы с Redis
type CacheRepository interface {
	SetPrice(ctx context.Context, price Price) error
	GetLatestPrice(ctx context.Context, symbol string) (*Price, error)
	GetLatestPriceByExchange(ctx context.Context, symbol, exchange string) (*Price, error)
	GetPricesInRange(ctx context.Context, symbol, exchange string, duration time.Duration) ([]Price, error)
}

// StorageRepository — интерфейс для работы с PostgreSQL
type StorageRepository interface {
	SaveAggregatedPrice(ctx context.Context, data AggregatedPrice) error
	SaveAggregatedPrices(ctx context.Context, data []AggregatedPrice) error
	GetAggregatedPrices(ctx context.Context, symbol, exchange string, duration time.Duration) ([]AggregatedPrice, error)
	GetHighestPrice(ctx context.Context, symbol, exchange string, duration time.Duration) (*Price, error)
	GetLowestPrice(ctx context.Context, symbol, exchange string, duration time.Duration) (*Price, error)
	GetAveragePrice(ctx context.Context, symbol, exchange string, duration time.Duration) (float64, error)
}

// ModeManager — интерфейс для управления режимами работы
type ModeManager interface {
	SwitchMode(mode string) error
	GetCurrentMode() string
}

// PriceAggregator — интерфейс для агрегации цен
type PriceAggregator interface {
	AggregatePrices(prices []Price) AggregatedPrice
}
