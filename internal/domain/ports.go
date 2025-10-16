package domain

import (
	"context"
	"time"
)

// ExchangeSource интерфейс для источников рыночных данных
type ExchangeSource interface {
	StartFetching(ctx context.Context, prices chan<- Price) error
	GetName() string
	HealthCheck(ctx context.Context) error
}

// CacheRepository интерфейс для работы с Redis
type CacheRepository interface {
	SetPrice(ctx context.Context, price Price) error
	GetLatestPrice(ctx context.Context, symbol string) (*Price, error)
	GetPricesInRange(ctx context.Context, symbol, exchange string, duration time.Duration) ([]Price, error)
}

// StorageRepository интерфейс для работы с PostgreSQL
type StorageRepository interface {
	SaveAggregatedPrice(ctx context.Context, data AggregatedPrice) error
	GetAggregatedPrices(ctx context.Context, symbol, exchange string, duration time.Duration) ([]AggregatedPrice, error)
}
