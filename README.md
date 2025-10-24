

# 🌀 MarketFlow

**Real-Time Market Data Processing System**

MarketFlow is a backend system for processing **real-time cryptocurrency price updates** from multiple exchanges using **Go’s concurrency primitives**.
It supports both **live data mode** (via exchange simulators) and **test mode** (via local synthetic data generation).

---

## 🚀 Learning Objectives

* Concurrency & Parallelism in Go
* Concurrency Patterns (Fan-in, Fan-out, Worker Pool, Generator)
* Real-time Data Processing
* Redis Caching
* PostgreSQL Aggregation & Storage

---

## 🧩 Overview

MarketFlow simulates the backend of a trading platform that:

* Receives live market data from multiple exchanges
* Processes updates concurrently
* Aggregates and caches prices in Redis
* Stores minute-based statistics in PostgreSQL
* Exposes a REST API for querying market information

The project follows a **Hexagonal Architecture** for clarity and scalability.

---

## 🏗️ Architecture

**Hexagonal Layers:**

1. **Domain Layer**
   Core business logic and models.

2. **Application Layer**
   Use cases and orchestration logic.

3. **Adapters (Ports & Adapters Layer):**

   * **Web Adapter** — HTTP API
   * **Storage Adapter** — PostgreSQL
   * **Cache Adapter** — Redis
   * **Exchange Adapter** — Fetches market data (live/test)

---

## ⚙️ Features

### Modes

* **Live Mode:** Fetches prices from 3 simulated exchanges (via provided Docker containers).
* **Test Mode:** Generates synthetic data using a custom generator.

### Data Flow

* Multiple concurrent data streams aggregated via **Fan-In**
* Processed in parallel using **Fan-Out + Worker Pool**
* Prices cached in Redis and aggregated every minute into PostgreSQL

### Redis

* Caches recent price data (1 minute history per pair/exchange)
* Supports queries for min, max, and average prices

### PostgreSQL

Stores aggregated records:

| Field           | Type      | Description                  |
| --------------- | --------- | ---------------------------- |
| `pair_name`     | string    | Trading pair (e.g., BTCUSDT) |
| `exchange`      | string    | Exchange name                |
| `timestamp`     | timestamp | Aggregation time             |
| `average_price` | float     | Average price in last minute |
| `min_price`     | float     | Minimum price in last minute |
| `max_price`     | float     | Maximum price in last minute |

---

## 🌐 REST API

### Price Data

```
GET /prices/latest/{symbol}
GET /prices/latest/{exchange}/{symbol}

GET /prices/highest/{symbol}
GET /prices/highest/{exchange}/{symbol}
GET /prices/highest/{symbol}?period=1m

GET /prices/lowest/{symbol}
GET /prices/lowest/{exchange}/{symbol}
GET /prices/lowest/{symbol}?period=1m

GET /prices/average/{symbol}
GET /prices/average/{exchange}/{symbol}
GET /prices/average/{symbol}?period=1m
```

### Data Mode

```
POST /mode/test   → Switch to Test Mode  
POST /mode/live   → Switch to Live Mode
```

### System Health

```
GET /health
```

Returns info about connections, Redis/Postgres availability, etc.

---

## ⚡ Concurrency Patterns Used

* **Generator:** Produces synthetic data (Test Mode)
* **Fan-Out:** Distributes incoming updates to workers
* **Worker Pool:** Processes updates in parallel
* **Fan-In:** Merges multiple streams into one channel
* **Failover:** Auto-reconnect on dropped exchange connections

---

## 🧠 Supported Trading Pairs

* `BTCUSDT`
* `DOGEUSDT`
* `TONUSDT`
* `SOLUSDT`
* `ETHUSDT`

---

## 🧪 Test Mode (Local Generator)

Implements a Go-based generator producing random but realistic price updates for the above pairs.
Used when running without live exchange simulators.

---

## 🗃️ Configuration

Configuration is read from a file (e.g. `config.yaml`):

```yaml
postgres:
  host: localhost
  port: 5432
  user: marketflow
  password: secret
  database: marketdb

redis:
  host: localhost
  port: 6379
  password: ""

exchanges:
  - name: exchange1
    host: 127.0.0.1
    port: 40101
  - name: exchange2
    host: 127.0.0.1
    port: 40102
  - name: exchange3
    host: 127.0.0.1
    port: 40103
```

---

## 🪄 Usage

```bash
$ ./marketflow --help

Usage:
  marketflow [--port <N>]
  marketflow --help

Options:
  --port N     Port number
```

Example:

```bash
$ ./marketflow --port 8080
```

---

## 🧰 Development Notes

* Must compile successfully with:

  ```bash
  go build -o marketflow .
  ```
* Code must be formatted using **gofumpt**
* Use only standard library + database/cache clients
* Must handle all errors gracefully (no panics)
* Implement graceful shutdown on `SIGINT` / `SIGTERM`

---

## 🪵 Logging

Uses Go’s standard **log/slog** package.

Examples:

```go
slog.Info("price update received", "pair", "BTCUSDT", "exchange", "exchange1")
slog.Error("redis unavailable", "error", err)
```

---

## 🧱 Recommended Implementation Steps

1. ✅ Fetch data from one source
2. ✅ Add Redis caching
3. ✅ Add PostgreSQL aggregation
4. ✅ Implement REST API (basic endpoints)
5. ✅ Add concurrency patterns (Fan-In/Fan-Out/Worker Pool)
6. ✅ Implement Test Mode
7. ✅ Add all endpoints and failover logic
