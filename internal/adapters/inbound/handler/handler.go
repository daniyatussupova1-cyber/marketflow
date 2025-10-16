package handler

import (
	"encoding/json"
	"fmt"
	"marketflow/internal/domain"
	"net/http"
	"strings"
	"time"
)

type Handler struct {
	cache   domain.CacheRepository
	storage domain.StorageRepository
}

type ErrorResponse struct {
	Error string `json:"error"`
}

type HealthResponse struct {
	Status    string `json:"status"`
	CacheOK   bool   `json:"cache_ok"`
	StorageOK bool   `json:"storage_ok"`
}

func NewHandler(cache domain.CacheRepository, storage domain.StorageRepository) *Handler {
	return &Handler{
		cache:   cache,
		storage: storage,
	}
}

func (h *Handler) GetLatestPrice(w http.ResponseWriter, r *http.Request) {
	symbol := strings.TrimPrefix(r.URL.Path, "/prices/latest/")
	exchange := r.URL.Query().Get("exchange")

	price, err := h.cache.GetLatestPrice(r.Context(), symbol)
	if err != nil {
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Ошибка получения последней цены: %v", err))
		return
	}

	if price == nil {
		h.respondWithError(w, http.StatusNotFound, "Цена не найдена")
		return
	}

	h.respondWithJSON(w, http.StatusOK, price)
}

func (h *Handler) GetHighestPrice(w http.ResponseWriter, r *http.Request) {
	symbol := strings.TrimPrefix(r.URL.Path, "/prices/highest/")
	exchange := r.URL.Query().Get("exchange")
	period := r.URL.Query().Get("period")

	if period == "" {
		period = "1m" // период по умолчанию
	}

	duration, err := time.ParseDuration(period)
	if err != nil {
		h.respondWithError(w, http.StatusBadRequest, "Неверный формат периода")
		return
	}

	prices, err := h.storage.GetAggregatedPrices(r.Context(), symbol, exchange, duration)
	if err != nil {
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Ошибка получения цен: %v", err))
		return
	}

	if len(prices) == 0 {
		h.respondWithError(w, http.StatusNotFound, "Цены не найдены")
		return
	}

	highest := prices[0]
	for _, p := range prices[1:] {
		if p.MaxPrice > highest.MaxPrice {
			highest = p
		}
	}

	h.respondWithJSON(w, http.StatusOK, highest)
}

func (h *Handler) GetLowestPrice(w http.ResponseWriter, r *http.Request) {
	symbol := strings.TrimPrefix(r.URL.Path, "/prices/lowest/")
	exchange := r.URL.Query().Get("exchange")
	period := r.URL.Query().Get("period")

	if period == "" {
		period = "1m"
	}

	duration, err := time.ParseDuration(period)
	if err != nil {
		h.respondWithError(w, http.StatusBadRequest, "Неверный формат периода")
		return
	}

	prices, err := h.storage.GetAggregatedPrices(r.Context(), symbol, exchange, duration)
	if err != nil {
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Ошибка получения цен: %v", err))
		return
	}

	if len(prices) == 0 {
		h.respondWithError(w, http.StatusNotFound, "Цены не найдены")
		return
	}

	lowest := prices[0]
	for _, p := range prices[1:] {
		if p.MinPrice < lowest.MinPrice {
			lowest = p
		}
	}

	h.respondWithJSON(w, http.StatusOK, lowest)
}

func (h *Handler) GetAveragePrice(w http.ResponseWriter, r *http.Request) {
	symbol := strings.TrimPrefix(r.URL.Path, "/prices/average/")
	exchange := r.URL.Query().Get("exchange")
	period := r.URL.Query().Get("period")

	if period == "" {
		period = "1m"
	}

	duration, err := time.ParseDuration(period)
	if err != nil {
		h.respondWithError(w, http.StatusBadRequest, "Неверный формат периода")
		return
	}

	prices, err := h.storage.GetAggregatedPrices(r.Context(), symbol, exchange, duration)
	if err != nil {
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Ошибка получения цен: %v", err))
		return
	}

	if len(prices) == 0 {
		h.respondWithError(w, http.StatusNotFound, "Цены не найдены")
		return
	}

	var sum float64
	for _, p := range prices {
		sum += p.AveragePrice
	}
	average := sum / float64(len(prices))

	response := domain.AggregatedPrice{
		Symbol:       symbol,
		Exchange:     exchange,
		Timestamp:    time.Now(),
		AveragePrice: average,
	}

	h.respondWithJSON(w, http.StatusOK, response)
}

func (h *Handler) SwitchMode(w http.ResponseWriter, r *http.Request) {
	mode := strings.TrimPrefix(r.URL.Path, "/mode/")

	switch mode {
	case "test", "live":
		h.respondWithJSON(w, http.StatusOK, map[string]string{"mode": mode})
	default:
		h.respondWithError(w, http.StatusBadRequest, "Неверный режим")
	}
}

func (h *Handler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	response := HealthResponse{
		Status:    "ok",
		CacheOK:   true,
		StorageOK: true,
	}

	ctx := r.Context()

	// Проверка кэша
	if _, err := h.cache.GetLatestPrice(ctx, "BTCUSDT"); err != nil {
		response.Status = "degraded"
		response.CacheOK = false
	}

	// Проверка хранилища
	if _, err := h.storage.GetAggregatedPrices(ctx, "BTCUSDT", "", time.Minute); err != nil {
		response.Status = "degraded"
		response.StorageOK = false
	}

	h.respondWithJSON(w, http.StatusOK, response)
}

func (h *Handler) respondWithError(w http.ResponseWriter, code int, message string) {
	h.respondWithJSON(w, code, ErrorResponse{Error: message})
}

func (h *Handler) respondWithJSON(w http.ResponseWriter, code int, payload interface{}) {
	response, err := json.Marshal(payload)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	w.Write(response)
}
