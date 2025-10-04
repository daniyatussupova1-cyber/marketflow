package domain

import (
	"time"
)

// Price представляет собой единичное обновление цены от биржи.
// Это "сырые" данные, которые мы получаем и обрабатываем.
type Price struct {
	Symbol    string    // Торговая пара, например "BTCUSDT"
	Exchange  string    // Название биржи, например "exchange1"
	Value     float64   // Значение цены
	Timestamp time.Time // Время получения обновления
}

// AggregatedPrice представляет собой агрегированные данные (средняя, мин, макс цена)
// за определенный период (например, последнюю минуту), которые сохраняются в PostgreSQL.
type AggregatedPrice struct {
	PairName     string    // Торговая пара
	Exchange     string    // Название биржи
	Timestamp    time.Time // Время, когда была произведена агрегация (или конец периода)
	AveragePrice float64   // Средняя цена за период
	MinPrice     float64   // Минимальная цена за период
	MaxPrice     float64   // Максимальная цена за период
}

// Period используется для определения временных интервалов в API-запросах.
type Period string

const (
	Period1s  Period = "1s"
	Period3s  Period = "3s"
	Period5s  Period = "5s"
	Period10s Period = "10s"
	Period30s Period = "30s"
	Period1m  Period = "1m"
	Period3m  Period = "3m"
	Period5m  Period = "5m"
	PeriodAll Period = "all" // Для запроса за весь доступный период
)

// Валидные торговые пары, которые мы ожидаем обрабатывать
var ValidTradingPairs = map[string]struct{}{
	"BTCUSDT":  {},
	"DOGEUSDT": {},
	"TONUSDT":  {},
	"SOLUSDT":  {},
	"ETHUSDT":  {},
}
