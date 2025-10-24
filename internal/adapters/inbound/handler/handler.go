package handler

import (
	"encoding/json"
	"fmt"
	"log/slog"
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

var validSymbols = map[string]bool{
	"BTCUSDT":  true,
	"DOGEUSDT": true,
	"TONUSDT":  true,
	"SOLUSDT":  true,
	"ETHUSDT":  true,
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

func validateSymbol(symbol string) error {
	if !validSymbols[symbol] {
		return fmt.Errorf("invalid symbol: %s. Valid symbols: BTCUSDT, DOGEUSDT, TONUSDT, SOLUSDT, ETHUSDT", symbol)
	}
	return nil
}

func (h *Handler) GetLatestPrice(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/prices/latest/")
	path = strings.TrimSuffix(path, "/")
	parts := strings.Split(path, "/")

	var symbol, exchange string

	if len(parts) == 1 {
		symbol = parts[0]
	} else if len(parts) == 2 {
		exchange = parts[0]
		symbol = parts[1]
	} else {
		h.respondWithError(w, http.StatusBadRequest, "Invalid path format. Use /prices/latest/{symbol} or /prices/latest/{exchange}/{symbol}")
		return
	}

	if err := validateSymbol(symbol); err != nil {
		h.respondWithError(w, http.StatusBadRequest, err.Error())
		return
	}

	var price *domain.Price
	var err error

	// Try Redis first
	if exchange != "" {
		price, err = h.cache.GetLatestPriceByExchange(r.Context(), symbol, exchange)
	} else {
		price, err = h.cache.GetLatestPrice(r.Context(), symbol)
	}

	// Fallback to PostgreSQL if Redis fails
	if err != nil {
		slog.Warn("Redis unavailable, falling back to PostgreSQL", 
			"symbol", symbol, 
			"exchange", exchange,
			"error", err)
		
		prices, pgErr := h.storage.GetAggregatedPrices(r.Context(), symbol, exchange, time.Minute)
		if pgErr == nil && len(prices) > 0 {
			latest := prices[0]
			price = &domain.Price{
				Symbol:    latest.Symbol,
				Value:     latest.AveragePrice,
				Exchange:  latest.Exchange,
				Timestamp: latest.Timestamp,
			}
		} else {
			h.respondWithError(w, http.StatusNotFound, fmt.Sprintf("Price not found: %v", err))
			return
		}
	}

	h.respondWithJSON(w, http.StatusOK, price)
}

func (h *Handler) GetHighestPrice(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/prices/highest/")
	path = strings.TrimSuffix(path, "/")
	parts := strings.Split(path, "/")
	period := r.URL.Query().Get("period")

	var symbol, exchange string

	if len(parts) == 1 {
		symbol = parts[0]
	} else if len(parts) == 2 {
		exchange = parts[0]
		symbol = parts[1]
	} else {
		h.respondWithError(w, http.StatusBadRequest, "Invalid path format")
		return
	}

	if err := validateSymbol(symbol); err != nil {
		h.respondWithError(w, http.StatusBadRequest, err.Error())
		return
	}

	if period == "" {
		period = "1m"
	}

	duration, err := time.ParseDuration(period)
	if err != nil {
		h.respondWithError(w, http.StatusBadRequest, "Invalid period format. Use format like: 1s, 5s, 10s, 30s, 1m, 5m")
		return
	}

	// For periods less than 1 minute, use Redis
	if duration < time.Minute {
		prices, err := h.cache.GetPricesInRange(r.Context(), symbol, exchange, duration)
		if err != nil {
			slog.Error("Failed to get prices from cache", "error", err)
			h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Error: %v", err))
			return
		}

		if len(prices) == 0 {
			h.respondWithError(w, http.StatusNotFound, "No prices found for the specified period")
			return
		}

		highest := prices[0]
		for _, p := range prices[1:] {
			if p.Value > highest.Value {
				highest = p
			}
		}

		h.respondWithJSON(w, http.StatusOK, map[string]interface{}{
			"symbol":       highest.Symbol,
			"exchange":     highest.Exchange,
			"price":        highest.Value,
			"timestamp":    highest.Timestamp,
			"prices_count": len(prices),
		})
		return
	}

	// For periods >= 1 minute, use PostgreSQL
	prices, err := h.storage.GetAggregatedPrices(r.Context(), symbol, exchange, duration)
	if err != nil {
		slog.Error("Failed to get aggregated prices", "error", err)
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Error: %v", err))
		return
	}

	if len(prices) == 0 {
		h.respondWithError(w, http.StatusNotFound, "No aggregated prices found for the specified period")
		return
	}

	highest := prices[0]
	for _, p := range prices[1:] {
		if p.MaxPrice > highest.MaxPrice {
			highest = p
		}
	}

	h.respondWithJSON(w, http.StatusOK, map[string]interface{}{
		"symbol":       highest.Symbol,
		"exchange":     highest.Exchange,
		"price":        highest.MaxPrice,
		"timestamp":    highest.Timestamp,
		"prices_count": len(prices),
	})
}

func (h *Handler) GetLowestPrice(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/prices/lowest/")
	path = strings.TrimSuffix(path, "/")
	parts := strings.Split(path, "/")
	period := r.URL.Query().Get("period")

	var symbol, exchange string

	if len(parts) == 1 {
		symbol = parts[0]
	} else if len(parts) == 2 {
		exchange = parts[0]
		symbol = parts[1]
	} else {
		h.respondWithError(w, http.StatusBadRequest, "Invalid path format")
		return
	}

	if err := validateSymbol(symbol); err != nil {
		h.respondWithError(w, http.StatusBadRequest, err.Error())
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

	if duration < time.Minute {
		prices, err := h.cache.GetPricesInRange(r.Context(), symbol, exchange, duration)
		if err != nil {
			h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Error: %v", err))
			return
		}

		if len(prices) == 0 {
			h.respondWithError(w, http.StatusNotFound, "No prices found for the specified period")
			return
		}

		lowest := prices[0]
		for _, p := range prices[1:] {
			if p.Value < lowest.Value {
				lowest = p
			}
		}

		h.respondWithJSON(w, http.StatusOK, map[string]interface{}{
			"symbol":       lowest.Symbol,
			"exchange":     lowest.Exchange,
			"price":        lowest.Value,
			"timestamp":    lowest.Timestamp,
			"prices_count": len(prices),
		})
		return
	}

	prices, err := h.storage.GetAggregatedPrices(r.Context(), symbol, exchange, duration)
	if err != nil {
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Error: %v", err))
		return
	}

	if len(prices) == 0 {
		h.respondWithError(w, http.StatusNotFound, "No aggregated prices found for the specified period")
		return
	}

	lowest := prices[0]
	for _, p := range prices[1:] {
		if p.MinPrice < lowest.MinPrice {
			lowest = p
		}
	}

	h.respondWithJSON(w, http.StatusOK, map[string]interface{}{
		"symbol":       lowest.Symbol,
		"exchange":     lowest.Exchange,
		"price":        lowest.MinPrice,
		"timestamp":    lowest.Timestamp,
		"prices_count": len(prices),
	})
}

func (h *Handler) GetAveragePrice(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/prices/average/")
	path = strings.TrimSuffix(path, "/")
	parts := strings.Split(path, "/")
	period := r.URL.Query().Get("period")

	var symbol, exchange string

	if len(parts) == 1 {
		symbol = parts[0]
	} else if len(parts) == 2 {
		exchange = parts[0]
		symbol = parts[1]
	} else {
		h.respondWithError(w, http.StatusBadRequest, "Invalid path format")
		return
	}

	if err := validateSymbol(symbol); err != nil {
		h.respondWithError(w, http.StatusBadRequest, err.Error())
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

	if duration < time.Minute {
		prices, err := h.cache.GetPricesInRange(r.Context(), symbol, exchange, duration)
		if err != nil {
			h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Error: %v", err))
			return
		}

		if len(prices) == 0 {
			h.respondWithError(w, http.StatusNotFound, "No prices found for the specified period")
			return
		}

		var sum float64
		for _, p := range prices {
			sum += p.Value
		}
		average := sum / float64(len(prices))

		h.respondWithJSON(w, http.StatusOK, map[string]interface{}{
			"symbol":       symbol,
			"exchange":     exchange,
			"price":        average,
			"timestamp":    time.Now(),
			"prices_count": len(prices),
		})
		return
	}

	prices, err := h.storage.GetAggregatedPrices(r.Context(), symbol, exchange, duration)
	if err != nil {
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Error: %v", err))
		return
	}

	if len(prices) == 0 {
		h.respondWithError(w, http.StatusNotFound, "No aggregated prices found for the specified period")
		return
	}

	var sum float64
	for _, p := range prices {
		sum += p.AveragePrice
	}
	average := sum / float64(len(prices))

	h.respondWithJSON(w, http.StatusOK, map[string]interface{}{
		"symbol":       symbol,
		"exchange":     exchange,
		"price":        average,
		"timestamp":    time.Now(),
		"prices_count": len(prices),
	})
}

func (h *Handler) SwitchMode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		h.respondWithError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	mode := strings.TrimPrefix(r.URL.Path, "/mode/")
	mode = strings.TrimSuffix(mode, "/")

	if mode != "test" && mode != "live" {
		h.respondWithError(w, http.StatusBadRequest, "Invalid mode. Use 'test' or 'live'")
		return
	}

	if h.modeHandler == nil {
		h.respondWithError(w, http.StatusInternalServerError, "Mode handler not initialized")
		return
	}

	slog.Info("Switching mode", "new_mode", mode)

	if err := h.modeHandler.SwitchMode(mode); err != nil {
		slog.Error("Failed to switch mode", "mode", mode, "error", err)
		h.respondWithError(w, http.StatusInternalServerError, fmt.Sprintf("Failed to switch mode: %v", err))
		return
	}

	slog.Info("Mode switched successfully", "mode", mode)

	h.respondWithJSON(w, http.StatusOK, ModeResponse{
		Mode:    mode,
		Message: fmt.Sprintf("Successfully switched to %s mode", mode),
	})
}

func (h *Handler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	response := HealthResponse{
		Status:    "ok",
		CacheOK:   true,
		StorageOK: true,
	}

	ctx := r.Context()

	// Check Redis
	if _, err := h.cache.GetLatestPrice(ctx, "BTCUSDT"); err != nil {
		slog.Debug("Cache health check failed", "error", err)
		response.CacheOK = false
	}

	// Check PostgreSQL
	if _, err := h.storage.GetAggregatedPrices(ctx, "BTCUSDT", "", time.Minute); err != nil {
		slog.Debug("Storage health check failed", "error", err)
		response.StorageOK = false
	}

	if !response.CacheOK || !response.StorageOK {
		response.Status = "degraded"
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
	cache       domain.CacheRepository
	storage     domain.StorageRepository
	cfg         *config.Config
	restartFunc func(string) error
}

func NewModeHandler(cache domain.CacheRepository, storage domain.StorageRepository, cfg *config.Config, restartFunc func(string) error) *ModeHandler {
	return &ModeHandler{
		cache:       cache,
		storage:     storage,
		cfg:         cfg,
		restartFunc: restartFunc,
	}
}

func (mh *ModeHandler) SwitchMode(mode string) error {
	if mh.cfg.App.Mode == mode {
		return fmt.Errorf("already in %s mode", mode)
	}

	if mh.restartFunc != nil {
		return mh.restartFunc(mode)
	}

	mh.cfg.App.Mode = mode
	return nil
}

func (mh *ModeHandler) GetCurrentMode() string {
	return mh.cfg.App.Mode
}