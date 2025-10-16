package domain

import "time"

// Price представляет единичное обновление цены
type Price struct {
	Symbol    string    `json:"symbol"`
	Value     float64   `json:"value"`
	Exchange  string    `json:"exchange"`
	Timestamp time.Time `json:"timestamp"`
}

// AggregatedPrice представляет агрегированные данные о ценах за период
type AggregatedPrice struct {
	Symbol       string    `json:"symbol"`
	Exchange     string    `json:"exchange"`
	Timestamp    time.Time `json:"timestamp"`
	AveragePrice float64   `json:"average_price"`
	MinPrice     float64   `json:"min_price"`
	MaxPrice     float64   `json:"max_price"`
}
