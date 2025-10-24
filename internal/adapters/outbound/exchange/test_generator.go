package exchange

import (
	"context"
	"log/slog"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"math/rand"
	"sync"
	"time"
)

type TestGenerator struct {
	name             string
	cfg              config.TestGeneratorConfig
	mu               sync.RWMutex
	currentPrices    map[string]float64
	initialPriceMin  float64
	initialPriceMax  float64
	priceFluctuation float64
	rand             *rand.Rand
}

func NewTestGenerator(name string, cfg config.TestGeneratorConfig) *TestGenerator {
	return &TestGenerator{
		name:             name,
		cfg:              cfg,
		currentPrices:    make(map[string]float64),
		initialPriceMin:  20000.0,
		initialPriceMax:  30000.0,
		priceFluctuation: 50.0,
		rand:             rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (tg *TestGenerator) StartFetching(ctx context.Context, priceChan chan<- domain.Price) error {
	// Initialize starting prices
	symbols := []string{"BTCUSDT", "DOGEUSDT", "TONUSDT", "SOLUSDT", "ETHUSDT"}

	tg.mu.Lock()
	for _, symbol := range symbols {
		tg.currentPrices[symbol] = tg.generateInitialPrice(symbol)
	}
	tg.mu.Unlock()

	ticker := time.NewTicker(tg.cfg.GenerationInterval)
	defer ticker.Stop()

	slog.Info("Test generator started", "name", tg.name, "interval", tg.cfg.GenerationInterval)

	for {
		select {
		case <-ctx.Done():
			slog.Info("Stopping test generator", "name", tg.name)
			return ctx.Err()
		case <-ticker.C:
			for _, symbol := range symbols {
				// Generate price with proper locking
				tg.mu.Lock()
				currentPrice := tg.currentPrices[symbol]
				nextPrice := tg.generateNextPrice(currentPrice)
				tg.currentPrices[symbol] = nextPrice

				// Create price object while holding lock
				price := domain.Price{
					Symbol:    symbol,
					Value:     nextPrice,
					Exchange:  tg.name,
					Timestamp: time.Now(),
				}
				tg.mu.Unlock()

				// Send with timeout to prevent blocking
				select {
				case priceChan <- price:
					// Success
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(50 * time.Millisecond):
					slog.Debug("Price channel full, skipping update",
						"exchange", tg.name,
						"symbol", symbol)
				}
			}
		}
	}
}

func (tg *TestGenerator) generateInitialPrice(symbol string) float64 {
	ranges := map[string]struct{ min, max float64 }{
		"BTCUSDT":  {20000.0, 30000.0},
		"ETHUSDT":  {1500.0, 2500.0},
		"DOGEUSDT": {0.05, 0.15},
		"TONUSDT":  {1.5, 2.5},
		"SOLUSDT":  {20.0, 40.0},
	}

	priceRange, ok := ranges[symbol]
	if !ok {
		return 0.0
	}

	return priceRange.min + tg.rand.Float64()*(priceRange.max-priceRange.min)
}

func (tg *TestGenerator) generateNextPrice(currentPrice float64) float64 {
	change := (tg.rand.Float64()*2 - 1) * tg.priceFluctuation
	newPrice := currentPrice + change

	if newPrice <= 0 {
		return currentPrice
	}

	return newPrice
}

func (tg *TestGenerator) GetName() string {
	return tg.name
}

func (tg *TestGenerator) HealthCheck(ctx context.Context) error {
	return nil
}
