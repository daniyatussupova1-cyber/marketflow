package exchange

import (
	"context" // "fmt" // УДАЛИТЬ ЭТУ СТРОКУ
	"log/slog"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"math/rand"
	"sync"
	"time"
)

// TestGenerator реализует domain.ExchangeClient для генерации синтетических рыночных данных.
type TestGenerator struct {
	name             string
	cfg              config.TestGeneratorConfig
	mu               sync.Mutex         // Для защиты внутренних состояний, если бы они были
	currentPrices    map[string]float64 // Хранит текущие цены для каждой пары
	initialPriceMin  float64
	initialPriceMax  float64
	priceFluctuation float64
	randSource       rand.Source // Добавляем источник случайных чисел
}

// NewTestGenerator создает новый экземпляр TestGenerator.
func NewTestGenerator(name string, cfg config.TestGeneratorConfig) *TestGenerator {
	return &TestGenerator{
		name:             name,
		cfg:              cfg,
		currentPrices:    make(map[string]float64),
		initialPriceMin:  20000.0,                               // Базовая минимальная цена для BTCUSDT
		initialPriceMax:  30000.0,                               // Базовая максимальная цена для BTCUSDT
		priceFluctuation: 50.0,                                  // Насколько сильно может меняться цена за один шаг
		randSource:       rand.NewSource(time.Now().UnixNano()), // Инициализируем с новым сидом
	}
}

func (tg *TestGenerator) StartFetching(ctx context.Context, priceChan chan<- domain.Price) error {
	// Инициализация начальных цен для всех пар
	symbols := []string{"BTCUSDT", "DOGEUSDT", "TONUSDT", "SOLUSDT", "ETHUSDT"}
	r := rand.New(tg.randSource)

	tg.mu.Lock()
	for _, symbol := range symbols {
		tg.currentPrices[symbol] = tg.generateInitialPrice(r, symbol)
	}
	tg.mu.Unlock()

	ticker := time.NewTicker(tg.cfg.GenerationInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			for _, symbol := range symbols {
				tg.mu.Lock()
				currentPrice := tg.currentPrices[symbol]
				nextPrice := tg.generateNextPrice(r, currentPrice)
				tg.currentPrices[symbol] = nextPrice
				tg.mu.Unlock()

				price := domain.Price{
					Symbol:    symbol,
					Value:     nextPrice,
					Exchange:  tg.name,
					Timestamp: time.Now(),
				}

				select {
				case priceChan <- price:
					// Цена успешно отправлена
				default:
					slog.Warn("Price channel is full, skipping update",
						"exchange", tg.name,
						"symbol", symbol)
				}
			}
		}
	}
}

func (tg *TestGenerator) generateInitialPrice(r *rand.Rand, symbol string) float64 {
	// Разные диапазоны цен для разных пар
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

	return priceRange.min + r.Float64()*(priceRange.max-priceRange.min)
}

func (tg *TestGenerator) generateNextPrice(r *rand.Rand, currentPrice float64) float64 {
	// Генерируем случайное изменение цены в пределах priceFluctuation
	change := (r.Float64()*2 - 1) * tg.priceFluctuation
	newPrice := currentPrice + change

	// Предотвращаем отрицательные цены
	if newPrice <= 0 {
		return currentPrice
	}

	return newPrice
}

func (tg *TestGenerator) GetName() string {
	return tg.name
}

func (tg *TestGenerator) HealthCheck(ctx context.Context) error {
	return nil // Тестовый генератор всегда "здоров"
}
