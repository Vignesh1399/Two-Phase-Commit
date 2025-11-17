#!/bin/bash

echo "Starting 5 Go server instances..."

mkdir -p logs
echo "Logs will be stored in the 'logs/' directory."
echo ""

echo "Starting containers..."
docker-compose up -d

BASE_PORT=50050
BASE_REDIS_PORT=6380

for i in {1..5}
do
  CURRENT_PORT=$(($BASE_PORT + $i))
  CURRENT_REDIS_PORT=$(($BASE_REDIS_PORT + $i))

  LOG_FILE="logs/${CURRENT_PORT}.txt"

  COMMAND="go run server/main.go --port=$CURRENT_PORT --redis_port=$CURRENT_REDIS_PORT"

  echo "Launching instance #$(($i + 1)): $COMMAND --> logging to $LOG_FILE"
  nohup $COMMAND > "$LOG_FILE" 2>&1 &
done

read -p "Press [Enter] to stop and destroy all resources..."

echo "Stopping Go server instances..."
for i in {1..5}
do
  PORT_TO_KILL=$(($BASE_PORT + $i))
  echo "Attempting to stop process on port $PORT_TO_KILL..."
  kill -9 $(lsof -t -i:$PORT_TO_KILL) 2>/dev/null || true
done

echo "Stopping and removing containers, networks and anonymous volumes..."
docker-compose down

echo "All Docker Compose resources destroyed."
