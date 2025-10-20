-- Create market_data table
CREATE TABLE IF NOT EXISTS market_data (
    id BIGSERIAL PRIMARY KEY,
    pair_name VARCHAR(20) NOT NULL,
    exchange VARCHAR(50) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    average_price DECIMAL(20,8) NOT NULL,
    min_price DECIMAL(20,8) NOT NULL,
    max_price DECIMAL(20,8) NOT NULL,
    UNIQUE(pair_name, exchange, timestamp)
);

-- Create indexes for faster queries
CREATE INDEX IF NOT EXISTS idx_market_data_pair_name ON market_data(pair_name);
CREATE INDEX IF NOT EXISTS idx_market_data_exchange ON market_data(exchange);
CREATE INDEX IF NOT EXISTS idx_market_data_timestamp ON market_data(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_market_data_pair_exchange_time ON market_data(pair_name, exchange, timestamp DESC);