#!/bin/bash

# Get number of nodes per cluster (default to 3 if not provided)
N=${1:-3}
# Get number of shards (default to 3 if not provided)
S=${2:-3}

echo "Restarting servers with $N nodes per cluster and $S shards..."

echo "Stopping Go server instances..."
for cluster in $(seq 1 $S); do
  base_port=$((50000 + cluster * 100))
  for i in $(seq 1 $N); do
    PORT_TO_KILL=$((base_port + i))
    echo "Attempting to stop process on port $PORT_TO_KILL..."
    kill -9 $(lsof -t -i:$PORT_TO_KILL -sTCP:LISTEN) 2>/dev/null || true
  done
done

echo "Stopping Docker..."
docker-compose down

echo "Cleanup complete."

# Run start.sh
./start.sh $N $S
