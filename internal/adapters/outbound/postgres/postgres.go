package postgres

import (
	"context"
	"fmt"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	createTableSQL = `
    CREATE TABLE IF NOT EXISTS market_data (
        id BIGSERIAL PRIMARY KEY,
        pair_name VARCHAR(20) NOT NULL,
        exchange VARCHAR(50) NOT NULL,
        timestamp TIMESTAMP NOT NULL,
        average_price DECIMAL(20,8) NOT NULL,
        min_price DECIMAL(20,8) NOT NULL,
        max_price DECIMAL(20,8) NOT NULL,
        UNIQUE(pair_name, exchange, timestamp)
    )`

	createIndexesSQL = `
    CREATE INDEX IF NOT EXISTS idx_market_data_pair_name ON market_data(pair_name);
    CREATE INDEX IF NOT EXISTS idx_market_data_exchange ON market_data(exchange);
    CREATE INDEX IF NOT EXISTS idx_market_data_timestamp ON market_data(timestamp DESC);
    CREATE INDEX IF NOT EXISTS idx_market_data_pair_exchange_time ON market_data(pair_name, exchange, timestamp DESC);
    `

	insertSQL = `
    INSERT INTO market_data (pair_name, exchange, timestamp, average_price, min_price, max_price)
    VALUES ($1, $2, $3, $4, $5, $6)
    ON CONFLICT (pair_name, exchange, timestamp) 
    DO UPDATE SET 
        average_price = EXCLUDED.average_price,
        min_price = EXCLUDED.min_price,
        max_price = EXCLUDED.max_price`

	selectSQL = `
    SELECT pair_name, exchange, timestamp, average_price, min_price, max_price
    FROM market_data
    WHERE pair_name = $1
        AND ($2 = '' OR exchange = $2)
        AND timestamp >= $3
    ORDER BY timestamp DESC`
)

type PostgresRepository struct {
	pool *pgxpool.Pool
}

func NewPostgresRepository(cfg config.PostgresConfig) (*PostgresRepository, error) {
	connStr := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s",
		cfg.User, cfg.Password, cfg.Host, cfg.Port, cfg.DBName, cfg.SSLMode)

	dbConfig, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse PostgreSQL config: %w", err)
	}

	dbConfig.MaxConns = int32(cfg.MaxConnections)
	dbConfig.MinConns = int32(cfg.MinConnections)
	dbConfig.ConnConfig.ConnectTimeout = cfg.ConnectionTimeout

	pool, err := pgxpool.NewWithConfig(context.Background(), dbConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create PostgreSQL connection pool: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.ConnectionTimeout)
	defer cancel()

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to ping PostgreSQL: %w", err)
	}

	if _, err := pool.Exec(ctx, createTableSQL); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to create table: %w", err)
	}

	if _, err := pool.Exec(ctx, createIndexesSQL); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to create indexes: %w", err)
	}

	return &PostgresRepository{pool: pool}, nil
}

func (pr *PostgresRepository) SaveAggregatedPrice(ctx context.Context, data domain.AggregatedPrice) error {
	_, err := pr.pool.Exec(ctx, insertSQL,
		data.Symbol,
		data.Exchange,
		data.Timestamp,
		data.AveragePrice,
		data.MinPrice,
		data.MaxPrice,
	)
	if err != nil {
		return fmt.Errorf("failed to save aggregated price: %w", err)
	}
	return nil
}

func (pr *PostgresRepository) SaveAggregatedPrices(ctx context.Context, data []domain.AggregatedPrice) error {
	batch := &pgx.Batch{}
	for _, price := range data {
		batch.Queue(insertSQL,
			price.Symbol,
			price.Exchange,
			price.Timestamp,
			price.AveragePrice,
			price.MinPrice,
			price.MaxPrice,
		)
	}

	br := pr.pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("failed to execute batch insert: %w", err)
		}
	}

	return nil
}

func (pr *PostgresRepository) GetAggregatedPrices(ctx context.Context, symbol, exchange string, duration time.Duration) ([]domain.AggregatedPrice, error) {
	startTime := time.Now().Add(-duration)

	rows, err := pr.pool.Query(ctx, selectSQL, symbol, exchange, startTime)
	if err != nil {
		return nil, fmt.Errorf("failed to query aggregated prices: %w", err)
	}
	defer rows.Close()

	var prices []domain.AggregatedPrice
	for rows.Next() {
		var price domain.AggregatedPrice
		err := rows.Scan(
			&price.Symbol,
			&price.Exchange,
			&price.Timestamp,
			&price.AveragePrice,
			&price.MinPrice,
			&price.MaxPrice,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		prices = append(prices, price)
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}

	return prices, nil
}

func (pr *PostgresRepository) GetHighestPrice(ctx context.Context, symbol, exchange string, duration time.Duration) (*domain.Price, error) {
	prices, err := pr.GetAggregatedPrices(ctx, symbol, exchange, duration)
	if err != nil {
		return nil, err
	}

	if len(prices) == 0 {
		return nil, fmt.Errorf("no prices found")
	}

	highest := prices[0]
	for _, p := range prices[1:] {
		if p.MaxPrice > highest.MaxPrice {
			highest = p
		}
	}

	return &domain.Price{
		Symbol:    highest.Symbol,
		Value:     highest.MaxPrice,
		Exchange:  highest.Exchange,
		Timestamp: highest.Timestamp,
	}, nil
}

func (pr *PostgresRepository) GetLowestPrice(ctx context.Context, symbol, exchange string, duration time.Duration) (*domain.Price, error) {
	prices, err := pr.GetAggregatedPrices(ctx, symbol, exchange, duration)
	if err != nil {
		return nil, err
	}

	if len(prices) == 0 {
		return nil, fmt.Errorf("no prices found")
	}

	lowest := prices[0]
	for _, p := range prices[1:] {
		if p.MinPrice < lowest.MinPrice {
			lowest = p
		}
	}

	return &domain.Price{
		Symbol:    lowest.Symbol,
		Value:     lowest.MinPrice,
		Exchange:  lowest.Exchange,
		Timestamp: lowest.Timestamp,
	}, nil
}

func (pr *PostgresRepository) GetAveragePrice(ctx context.Context, symbol, exchange string, duration time.Duration) (float64, error) {
	prices, err := pr.GetAggregatedPrices(ctx, symbol, exchange, duration)
	if err != nil {
		return 0, err
	}

	if len(prices) == 0 {
		return 0, fmt.Errorf("no prices found")
	}

	var sum float64
	for _, p := range prices {
		sum += p.AveragePrice
	}

	return sum / float64(len(prices)), nil
}

func (pr *PostgresRepository) Close() {
	if pr.pool != nil {
		pr.pool.Close()
	}
}
