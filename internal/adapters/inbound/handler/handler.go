package handler

import (
	"encoding/json"
	"fmt"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"net/http"
	"strings"
	"time"
)

type Handler struct {
	cache       domain.CacheRepository
	storage     domain.StorageRepository
	modeHandler *ModeHandler
}

type ErrorResponse struct {
	Error string `json:"error"`
}

type HealthResponse struct {
	Status    string `json:"status"`
	CacheOK   bool   `json:"cache_ok"`
	StorageOK bool   `json:"storage_ok"`
}

type ModeResponse struct {
	Mode    string `json:"mode"`
	Message string `json:"message"`
}

func NewHandler(cache domain.CacheRepository, storage domain.StorageRepository) *Handler {
	return &Handler{
		cache:   cache,
		storage: storage,
	}
}

func (h *Handler) SetModeHandler(mh *ModeHandler) {
	h.modeHandler = mh
}

func (h *Handler) GetLatestPrice(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/prices/latest/")
	parts := strings.Split(path, "/")

	var symbol, exchange string

	if len(parts) == 1 {
		symbol = parts[0]
	} else if len(parts) == 2 {
		exchange = parts[0]
		symbol = parts[1]
	} else {
		h.respondWithError(w, http.StatusBadRequest, "Invalid path")
		return
	}

	var price *domain.Price
	var err error

	if exchange != "" {
		prices, err := h.cache.GetPricesInRange(r.Context(), symbol, exchange, time.Minute)
		if err != nil || len(prices) == 0 {
			h.respondWithError(w, http.StatusNotFound, "Price not found")
			return
		}
		price = &prices[0]
	} else {
		price, err = h.cache.GetLatestPrice(r.Context(), symbol)
		if err != nil {
			h.respondWithError(w, http.StatusNotFound, "Price not found")
			return
		}
	}

	h.respondWithJSON(w, http.StatusOK, price)
}

func (h *Handler) GetHighestPrice(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/prices/highest/")
	parts := strings.Split(path, "/")
	period := r.URL.Query().Get("period")

	var symbol, exchange string

	if len(parts) == 1 {
		symbol = parts[0]
	} else if len(parts) == 2 {
		exchange = parts[0]
		symbol = parts[1]
	} else {
		h.respondWithError(w, http.StatusBadRequest, "Invalid path")
		return
	}

	if period == "" {
		period = "1m"
	}

	duration, err := time.ParseDuration(period)
	if err != nil {
		h.respondWithError(w, http.StatusBadRequest, "Invalid period format")
		return
	}

	prices, err := h.storage.GetAggregatedPrices(r.Context(), symbol, exchange, duration)
	if err != nil {
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Error: %v", err))
		return
	}

	if len(prices) == 0 {
		h.respondWithError(w, http.StatusNotFound, "No prices found")
		return
	}

	highest := prices[0]
	for _, p := range prices[1:] {
		if p.MaxPrice > highest.MaxPrice {
			highest = p
		}
	}

	h.respondWithJSON(w, http.StatusOK, map[string]interface{}{
		"symbol":    highest.Symbol,
		"exchange":  highest.Exchange,
		"price":     highest.MaxPrice,
		"timestamp": highest.Timestamp,
	})
}

func (h *Handler) GetLowestPrice(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/prices/lowest/")
	parts := strings.Split(path, "/")
	period := r.URL.Query().Get("period")

	var symbol, exchange string

	if len(parts) == 1 {
		symbol = parts[0]
	} else if len(parts) == 2 {
		exchange = parts[0]
		symbol = parts[1]
	} else {
		h.respondWithError(w, http.StatusBadRequest, "Invalid path")
		return
	}

	if period == "" {
		period = "1m"
	}

	duration, err := time.ParseDuration(period)
	if err != nil {
		h.respondWithError(w, http.StatusBadRequest, "Invalid period format")
		return
	}

	prices, err := h.storage.GetAggregatedPrices(r.Context(), symbol, exchange, duration)
	if err != nil {
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Error: %v", err))
		return
	}

	if len(prices) == 0 {
		h.respondWithError(w, http.StatusNotFound, "No prices found")
		return
	}

	lowest := prices[0]
	for _, p := range prices[1:] {
		if p.MinPrice < lowest.MinPrice {
			lowest = p
		}
	}

	h.respondWithJSON(w, http.StatusOK, map[string]interface{}{
		"symbol":    lowest.Symbol,
		"exchange":  lowest.Exchange,
		"price":     lowest.MinPrice,
		"timestamp": lowest.Timestamp,
	})
}

func (h *Handler) GetAveragePrice(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/prices/average/")
	parts := strings.Split(path, "/")
	period := r.URL.Query().Get("period")

	var symbol, exchange string

	if len(parts) == 1 {
		symbol = parts[0]
	} else if len(parts) == 2 {
		exchange = parts[0]
		symbol = parts[1]
	} else {
		h.respondWithError(w, http.StatusBadRequest, "Invalid path")
		return
	}

	if period == "" {
		period = "1m"
	}

	duration, err := time.ParseDuration(period)
	if err != nil {
		h.respondWithError(w, http.StatusBadRequest, "Invalid period format")
		return
	}

	prices, err := h.storage.GetAggregatedPrices(r.Context(), symbol, exchange, duration)
	if err != nil {
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Error: %v", err))
		return
	}

	if len(prices) == 0 {
		h.respondWithError(w, http.StatusNotFound, "No prices found")
		return
	}

	var sum float64
	for _, p := range prices {
		sum += p.AveragePrice
	}
	average := sum / float64(len(prices))

	h.respondWithJSON(w, http.StatusOK, map[string]interface{}{
		"symbol":    symbol,
		"exchange":  exchange,
		"price":     average,
		"timestamp": time.Now(),
	})
}

func (h *Handler) SwitchMode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		h.respondWithError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	mode := strings.TrimPrefix(r.URL.Path, "/mode/")

	if mode != "test" && mode != "live" {
		h.respondWithError(w, http.StatusBadRequest, "Invalid mode")
		return
	}

	if h.modeHandler == nil {
		h.respondWithError(w, http.StatusInternalServerError, "Mode handler not initialized")
		return
	}

	if err := h.modeHandler.SwitchMode(mode); err != nil {
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Failed to switch mode: %v", err))
		return
	}

	h.respondWithJSON(w, http.StatusOK, ModeResponse{
		Mode:    mode,
		Message: fmt.Sprintf("Switched to %s mode", mode),
	})
}

func (h *Handler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	response := HealthResponse{
		Status:    "ok",
		CacheOK:   true,
		StorageOK: true,
	}

	ctx := r.Context()

	if _, err := h.cache.GetLatestPrice(ctx, "BTCUSDT"); err != nil {
		response.Status = "degraded"
		response.CacheOK = false
	}

	if _, err := h.storage.GetAggregatedPrices(ctx, "BTCUSDT", "", time.Minute); err != nil {
		response.Status = "degraded"
		response.StorageOK = false
	}

	statusCode := http.StatusOK
	if response.Status == "degraded" {
		statusCode = http.StatusServiceUnavailable
	}

	h.respondWithJSON(w, statusCode, response)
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

type ModeHandler struct {
	cache   domain.CacheRepository
	storage domain.StorageRepository
	cfg     *config.Config
}

func NewModeHandler(cache domain.CacheRepository, storage domain.StorageRepository, cfg *config.Config) *ModeHandler {
	return &ModeHandler{
		cache:   cache,
		storage: storage,
		cfg:     cfg,
	}
}

func (mh *ModeHandler) SwitchMode(mode string) error {
	mh.cfg.App.Mode = mode
	return nil
}

func (mh *ModeHandler) GetCurrentMode() string {
	return mh.cfg.App.Mode
}
