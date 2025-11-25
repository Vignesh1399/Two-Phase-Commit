#!/bin/bash

# Get number of nodes per cluster (default to 3 if not provided)
N=${1:-3}
# Get number of shards (default to 3 if not provided)
S=${2:-3}

if ! [[ "$N" =~ ^[0-9]+$ ]] || [ "$N" -lt 1 ]; then
  echo "Error: Number of nodes per cluster must be a positive integer"
  echo "Usage: $0 [n] [s]"
  echo "  n: Number of nodes per cluster (default: 3)"
  echo "  s: Number of shards (default: 3)"
  exit 1
fi

if ! [[ "$S" =~ ^[0-9]+$ ]] || [ "$S" -lt 1 ]; then
  echo "Error: Number of shards must be a positive integer"
  echo "Usage: $0 [n] [s]"
  echo "  n: Number of nodes per cluster (default: 3)"
  echo "  s: Number of shards (default: 3)"
  exit 1
fi

echo "Starting with $S shards, $N nodes per cluster (total: $((N * S)) nodes)"
echo ""

mkdir -p logs
echo "Logs will be stored in the 'logs/' directory."
echo ""

# Generate docker-compose.yml dynamically
echo "Generating docker-compose.yml for $N nodes per cluster..."
cat > docker-compose.yml <<EOF
services:
EOF

# Generate Redis instances for each cluster
for cluster in $(seq 1 $S); do
  echo "  # Cluster $cluster Redis" >> docker-compose.yml
  base_redis=$((6370 + cluster * 10))
  for i in $(seq 1 $N); do
    redis_port=$((base_redis + i))
    cat >> docker-compose.yml <<EOF
  redis-${redis_port}:
    image: redis:latest
    container_name: redis-${redis_port}
    ports:
      - "${redis_port}:6379"
EOF
  done
done

echo "Generated docker-compose.yml with $((N * S)) Redis instances"
echo ""

echo "Starting Redis containers..."
docker-compose up -d

# Launch nodes for each cluster
for cluster in $(seq 1 $S); do
  base_port=$((50000 + cluster * 100))
  base_redis=$((6370 + cluster * 10))
  
  for i in $(seq 1 $N); do
    PORT=$((base_port + i))
    REDIS=$((base_redis + i))
    LOG_FILE="logs/${PORT}.txt"
    COMMAND="go run server/main.go --port=$PORT --redis_port=$REDIS --nodes=$N --shards=$S"
    echo "Launching Cluster $cluster Node $i: $COMMAND"
    $COMMAND > "$LOG_FILE" 2>&1 &
  done
done

TOTAL_NODES=$((N * S))
echo "All $TOTAL_NODES nodes launched."
read -p "Press [Enter] to stop and destroy all resources..."

echo "Stopping Go server instances..."
for cluster in $(seq 1 $S); do
  base_port=$((50000 + cluster * 100))
  for i in $(seq 1 $N); do
    PORT_TO_KILL=$((base_port + i))
    echo "Attempting to stop process on port $PORT_TO_KILL..."
    kill -9 $(lsof -t -i:$PORT_TO_KILL) 2>/dev/null || true
  done
done

echo "Stopping Docker..."
docker-compose down

echo "Cleanup complete."