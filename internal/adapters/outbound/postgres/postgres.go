package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"time"

	"github.com/jackc/pgx/v5" // <-- Добавлен импорт для pgx.Batch
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresRepository реализует domain.MarketDataRepository.
type PostgresRepository struct {
	pool *pgxpool.Pool
}

// NewPostgresRepository создает новый экземпляр PostgresRepository.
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

	// Проверяем соединение с базой данных
	err = pool.Ping(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to PostgreSQL: %w", err)
	}

	slog.Info("Successfully connected to PostgreSQL", "host", cfg.Host, "dbname", cfg.DBName)

	// Создаем таблицу, если она не существует
	err = createTable(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("failed to create table in PostgreSQL: %w", err)
	}
	slog.Info("PostgreSQL table 'aggregated_prices' ensured to exist.")

	return &PostgresRepository{pool: pool}, nil
}

// createTable создает таблицу aggregated_prices, если она не существует.
func createTable(ctx context.Context, pool *pgxpool.Pool) error {
	query := `
	CREATE TABLE IF NOT EXISTS aggregated_prices (
		id BIGSERIAL PRIMARY KEY,
		pair_name VARCHAR(20) NOT NULL,
		exchange VARCHAR(50) NOT NULL,
		timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
		average_price NUMERIC(20, 10) NOT NULL,
		min_price NUMERIC(20, 10) NOT NULL,
		max_price NUMERIC(20, 10) NOT NULL,
		UNIQUE (pair_name, exchange, timestamp)
	);`
	_, err := pool.Exec(ctx, query)
	return err
}

// SaveAggregatedPrices сохраняет список агрегированных цен в PostgreSQL.
// Использует пакетную вставку (batch insert) для эффективности.
func (pr *PostgresRepository) SaveAggregatedPrices(ctx context.Context, prices []domain.AggregatedPrice) error {
	if len(prices) == 0 {
		return nil // Нет данных для сохранения
	}

	// Начинаем транзакцию для атомарной вставки пакета
	// Здесь мы получаем pgx.Tx, а не *pgxpool.Pool
	tx, err := pr.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx) // Откатываем транзакцию в случае ошибки или если Commit не был вызван

	// Подготавливаем batch
	// !!! Использование pgx.Batch, а не pgxpool.Batch !!!
	batch := &pgx.Batch{}
	insertQuery := `
	INSERT INTO aggregated_prices (pair_name, exchange, timestamp, average_price, min_price, max_price)
	VALUES ($1, $2, $3, $4, $5, $6)
	ON CONFLICT (pair_name, exchange, timestamp) DO UPDATE
	SET average_price = EXCLUDED.average_price,
		min_price = EXCLUDED.min_price,
		max_price = EXCLUDED.max_price;` // ON CONFLICT для идемпотентности

	for _, p := range prices {
		batch.Queue(insertQuery, p.PairName, p.Exchange, p.Timestamp, p.AveragePrice, p.MinPrice, p.MaxPrice)
	}

	// Отправляем batch через объект транзакции (tx)
	br := tx.SendBatch(ctx, batch)

	// Теперь нужно пройти по каждому результату в пакете
	// Если бы вы использовали Query, нужно было бы вызывать br.QueryRow()
	// Для Exec достаточно одного вызова Exec() для каждого элемента в пакете
	for i := 0; i < batch.Len(); i++ {
		_, err := br.Exec()
		if err != nil {
			// В случае ошибки при выполнении одного из запросов в пакете,
			// можно записать лог и продолжить или вернуть ошибку сразу.
			// В зависимости от вашей логики, возможно, вы захотите вернуть ошибку и откатить транзакцию.
			slog.Error("Failed to execute batch item", "error", err, "item_index", i)
			return fmt.Errorf("failed to execute batch item %d: %w", i, err)
		}
	}

	err = br.Close() // Важно закрыть BatchResults после обработки всех элементов
	if err != nil {
		return fmt.Errorf("failed to close batch results: %w", err)
	}

	// Коммитим транзакцию
	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	slog.Info("Successfully saved aggregated prices to PostgreSQL", "count", len(prices))
	return nil
}

// GetAggregatedPrices получает агрегированные цены для символа и биржи в заданном диапазоне.
func (pr *PostgresRepository) GetAggregatedPrices(ctx context.Context, symbol, exchange string, from, to time.Time) ([]domain.AggregatedPrice, error) {
	query := `
	SELECT pair_name, exchange, timestamp, average_price, min_price, max_price
	FROM aggregated_prices
	WHERE pair_name = $1 AND exchange = $2 AND timestamp BETWEEN $3 AND $4
	ORDER BY timestamp ASC;`

	rows, err := pr.pool.Query(ctx, query, symbol, exchange, from, to)
	if err != nil {
		return nil, fmt.Errorf("failed to query aggregated prices: %w", err)
	}
	defer rows.Close()

	var prices []domain.AggregatedPrice
	for rows.Next() {
		var p domain.AggregatedPrice
		err := rows.Scan(&p.PairName, &p.Exchange, &p.Timestamp, &p.AveragePrice, &p.MinPrice, &p.MaxPrice)
		if err != nil {
			return nil, fmt.Errorf("failed to scan aggregated price row: %w", err)
		}
		prices = append(prices, p)
	}

	if rows.Err() != nil {
		return nil, fmt.Errorf("error during rows iteration: %w", rows.Err())
	}

	slog.Debug("Retrieved aggregated prices from PostgreSQL", "count", len(prices), "symbol", symbol, "exchange", exchange, "from", from, "to", to)
	return prices, nil
}

// Close закрывает пул соединений с PostgreSQL.
func (pr *PostgresRepository) Close() {
	if pr.pool != nil {
		pr.pool.Close()
		slog.Info("PostgreSQL connection pool closed.")
	}
}

// HealthCheck для PostgreSQL (просто пингуем базу)
func (pr *PostgresRepository) HealthCheck(ctx context.Context) error {
	if pr.pool == nil {
		return fmt.Errorf("PostgreSQL pool is not initialized")
	}
	return pr.pool.Ping(ctx)
}

// TODO: Добавить методы GetMaxPrice, GetMinPrice, GetAveragePrice для API
// GetMaxPrice получает максимальную цену за период.
// Реализация будет использовать SELECT MAX(max_price) FROM aggregated_prices WHERE ...
// (или SELECT MAX(value) FROM raw_prices, если решите хранить и их)
// Для начала мы можем просто получать агрегированные цены и вычислять это в application layer.
