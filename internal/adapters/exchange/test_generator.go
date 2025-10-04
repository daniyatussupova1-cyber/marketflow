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

// StartFetching начинает генерировать тестовые цены и отправлять их в priceChan.
// Работает в отдельной горутине и останавливается при отмене контекста.
func (tg *TestGenerator) StartFetching(ctx context.Context, priceChan chan<- domain.Price) error {
	slog.Info("Starting test data generation", "generator", tg.name, "interval", tg.cfg.GenerationInterval)

	// Инициализируем стартовые цены для всех пар, если еще не инициализированы
	tg.mu.Lock()
	if len(tg.currentPrices) == 0 {
		for pair := range domain.ValidTradingPairs {
			tg.currentPrices[pair] = tg.generateInitialPrice(pair)
		}
	}
	tg.mu.Unlock()

	ticker := time.NewTicker(tg.cfg.GenerationInterval)
	defer ticker.Stop()

	// Создаем локальный генератор случайных чисел для этой горутины
	// Это лучше, чем использовать глобальный rand, чтобы избежать проблем с параллельным доступом
	rng := rand.New(tg.randSource)

	for {
		select {
		case <-ctx.Done():
			slog.Info("Test data generation stopped", "generator", tg.name, "reason", ctx.Err())
			return ctx.Err()
		case <-ticker.C:
			tg.mu.Lock()
			for pair := range domain.ValidTradingPairs {
				// Генерируем следующую цену на основе текущей
				newPrice := tg.generateNextPrice(pair, rng) // Передаем локальный rng
				tg.currentPrices[pair] = newPrice

				price := domain.Price{
					Symbol:    pair,
					Exchange:  tg.name,
					Value:     newPrice,
					Timestamp: time.Now(),
				}
				// Пытаемся отправить цену в канал. Если канал заблокирован,
				// мы не будем ждать бесконечно, чтобы не блокировать генератор.
				// В реальных сценариях можно использовать буферизованные каналы
				// или select с default для неблокирующей отправки.
				select {
				case priceChan <- price:
					// Цена успешно отправлена
				default:
					slog.Warn("Price channel full, dropping price", "generator", tg.name, "symbol", price.Symbol)
				}
			}
			tg.mu.Unlock()
		}
	}
}

// GetName возвращает имя генератора.
func (tg *TestGenerator) GetName() string {
	return tg.name
}

// HealthCheck всегда возвращает nil для тестового генератора, так как он всегда "здоров".
func (tg *TestGenerator) HealthCheck(ctx context.Context) error {
	return nil
}

// generateInitialPrice генерирует случайную стартовую цену для пары.
func (tg *TestGenerator) generateInitialPrice(pair string) float64 {
	// Для generateInitialPrice можно использовать глобальный rand,
	// так как вызывается один раз при инициализации
	switch pair {
	case "BTCUSDT":
		return tg.initialPriceMin + rand.Float64()*(tg.initialPriceMax-tg.initialPriceMin)
	case "ETHUSDT":
		return 1500.0 + rand.Float64()*500.0 // Пример для ETH
	case "DOGEUSDT":
		return 0.05 + rand.Float64()*0.1 // Пример для DOGE
	case "TONUSDT":
		return 2.0 + rand.Float64()*1.0 // Пример для TON
	case "SOLUSDT":
		return 20.0 + rand.Float64()*10.0 // Пример для SOL
	default:
		return 1.0 + rand.Float64()*10.0 // Для любой другой пары
	}
}

// generateNextPrice генерирует следующую цену на основе текущей с небольшим случайным отклонением.
// Принимает *rand.Rand для потокобезопасности.
func (tg *TestGenerator) generateNextPrice(pair string, rng *rand.Rand) float64 {
	currentPrice := tg.currentPrices[pair]
	change := (rng.Float64() - 0.5) * tg.priceFluctuation // Использовать rng.Float64()
	newPrice := currentPrice + change

	// Ограничиваем цену, чтобы она не уходила в минус и не становилась слишком нереалистичной
	if newPrice < 0.01 { // Минимальная цена
		newPrice = 0.01
	}
	// Можно добавить и верхний лимит, если нужно

	return newPrice
}
