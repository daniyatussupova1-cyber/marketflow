#!/bin/bash

echo "======================================"
echo "MarketFlow Redis Debug Script"
echo "======================================"
echo ""

# Цвета
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

# 1. Проверка Redis
echo -e "${YELLOW}1. Checking Redis connection...${NC}"
docker-compose exec redis redis-cli ping
echo ""

# 2. Количество ключей
echo -e "${YELLOW}2. Total keys in Redis:${NC}"
docker-compose exec redis redis-cli DBSIZE
echo ""

# 3. Примеры ключей
echo -e "${YELLOW}3. Sample keys (first 20):${NC}"
docker-compose exec redis redis-cli --scan --pattern "price:*" | head -20
echo ""

# 4. Ключи для BTCUSDT
echo -e "${YELLOW}4. BTCUSDT keys by exchange:${NC}"
for exchange in test-exchange1 test-exchange2 test-exchange3 live-exchange1 live-exchange2 live-exchange3; do
    count=$(docker-compose exec redis redis-cli --scan --pattern "price:BTCUSDT:$exchange:*" | wc -l)
    echo "  $exchange: $count keys"
done
echo ""

# 5. Последние 5 ключей BTCUSDT
echo -e "${YELLOW}5. Last 5 BTCUSDT keys:${NC}"
docker-compose exec redis redis-cli --scan --pattern "price:BTCUSDT:*" | tail -5 | while read key; do
    echo "Key: $key"
    docker-compose exec redis redis-cli GET "$key" | jq -c '{exchange, value, timestamp}'
    ttl=$(docker-compose exec redis redis-cli TTL "$key")
    echo "TTL: $ttl seconds"
    echo "---"
done
echo ""

# 6. Проверка API
echo -e "${YELLOW}6. Testing API endpoints:${NC}"

echo -e "${GREEN}Latest price (any exchange):${NC}"
curl -s "http://localhost:8080/prices/latest/BTCUSDT" | jq '.'
echo ""

echo -e "${GREEN}Latest price (test-exchange1):${NC}"
curl -s "http://localhost:8080/prices/latest/test-exchange1/BTCUSDT" | jq '.'
echo ""

echo -e "${GREEN}Highest price (1s):${NC}"
curl -s "http://localhost:8080/prices/highest/BTCUSDT?period=1s" | jq '.'
echo ""

echo -e "${GREEN}Highest price (5s):${NC}"
curl -s "http://localhost:8080/prices/highest/BTCUSDT?period=5s" | jq '.'
echo ""

echo -e "${GREEN}Highest price (10s):${NC}"
curl -s "http://localhost:8080/prices/highest/BTCUSDT?period=10s" | jq '.'
echo ""

# 7. Проверка логов
echo -e "${YELLOW}7. Recent application logs (last 20):${NC}"
docker-compose logs --tail=20 marketflow | grep -E "(Price stored|Prices in range|GetHighestPrice|Failed)"
echo ""

# 8. Проверка времени
echo -e "${YELLOW}8. Time check:${NC}"
echo "Server time: $(date)"
echo "Container time: $(docker-compose exec marketflow date)"
echo ""

# 9. Диагностика
echo -e "${YELLOW}9. Diagnostics:${NC}"

total_keys=$(docker-compose exec redis redis-cli DBSIZE | tr -d '\r')
if [ "$total_keys" -eq 0 ]; then
    echo -e "${RED}⚠ WARNING: Redis is empty! No data is being cached.${NC}"
    echo "Possible reasons:"
    echo "  1. Application is not running"
    echo "  2. processPrice function is not being called"
    echo "  3. Redis connection failed"
else
    echo -e "${GREEN}✓ Redis has $total_keys keys${NC}"
fi

btc_keys=$(docker-compose exec redis redis-cli --scan --pattern "price:BTCUSDT:*" | wc -l)
if [ "$btc_keys" -lt 3 ]; then
    echo -e "${RED}⚠ WARNING: Very few BTCUSDT keys ($btc_keys)${NC}"
    echo "Expected: At least 10-20 keys per symbol"
else
    echo -e "${GREEN}✓ BTCUSDT has $btc_keys keys${NC}"
fi

echo ""
echo "======================================"
echo "Debug complete!"
echo "======================================"