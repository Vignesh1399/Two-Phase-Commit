package core

import (
	"context"
	"fmt"
	"log"
	"os"
	pb "paxos/proto"
	"strconv"
	"sync"

	"github.com/redis/go-redis/v9"
)

func (s *PaxosServer) PrintDB(ctx context.Context, request *pb.PrintDBRequest) (*pb.PrintDBResponse, error) {
	// Hold lock only briefly to read server configuration
	s.Mu.RLock()
	shardId := s.GetNodeShardID(int(s.Port))
	numShards := s.NumShards
	redisClient := s.RedisClient

	if shardId == 0 || shardId > numShards {
		return &pb.PrintDBResponse{DbState: "Unknown Shard"}, nil
	}

	// Distribute clients across shards using ceiling division
	// Assuming clients are numbered 1-9000
	totalClients := 9000
	// Calculate ceiling: (totalClients + numShards - 1) / numShards
	clientsPerShard := (totalClients + numShards - 1) / numShards
	if clientsPerShard == 0 {
		clientsPerShard = 1
	}

	startId := (shardId-1)*clientsPerShard + 1
	endId := shardId * clientsPerShard

	// Last shard gets any remainder (clients beyond the evenly divided portion)
	if shardId == numShards {
		endId = totalClients
	} else if endId > totalClients {
		endId = totalClients
	}

	// Use a map to store results with client ID as key
	type clientBalance struct {
		id      int
		balance string
	}
	resultChan := make(chan clientBalance, endId-startId+1)
	var wg sync.WaitGroup

	// Spawn goroutines for each client ID
	for i := startId; i <= endId; i++ {
		wg.Add(1)
		go func(clientId int) {
			defer wg.Done()
			clientKey := strconv.Itoa(clientId)
			balanceStr, err := redisClient.Get(ctx, clientKey).Result()

			if err == redis.Nil {
				resultChan <- clientBalance{id: clientId, balance: "10"}
				return
			}
			if err != nil {
				log.Printf("Error getting balance for client '%s': %v", clientKey, err)
				resultChan <- clientBalance{id: clientId, balance: "ERROR"}
				return
			}
			resultChan <- clientBalance{id: clientId, balance: balanceStr}
		}(i)
	}

	// Wait for all goroutines to complete and close the channel
	go func() {
		wg.Wait()
		close(resultChan)
	}()

	// Collect results from channel
	results := make(map[int]string)
	for result := range resultChan {
		results[result.id] = result.balance
	}

	// Build dbState string in order
	s.Mu.RUnlock()
	var dbState string
	for i := startId; i <= endId; i++ {
		if balance, ok := results[i]; ok {
			clientKey := strconv.Itoa(i)
			dbState += fmt.Sprintf("Client '%s': Balance = %s\n", clientKey, balance)
		}
	}

	filename := fmt.Sprintf("logs/db_state_%d.txt", s.Port)
	err := os.WriteFile(filename, []byte(dbState), 0644)
	if err != nil {
		log.Printf("Error writing DB state to file: %v", err)
	}

	return &pb.PrintDBResponse{DbState: filename}, nil
}

func (s *PaxosServer) PrintLog(ctx context.Context, request *pb.PrintLogRequest) (*pb.PrintLogResponse, error) {
	s.Mu.RLock()
	log := s.Log
	s.Mu.RUnlock()
	var logState string
	for i, entry := range log {
		logState += fmt.Sprintf("Log Entry %d: %s\n", i+1, entry)
	}
	return &pb.PrintLogResponse{Log: logState}, nil
}

func (s *PaxosServer) PrintStatus(ctx context.Context, request *pb.PrintStatusRequest) (*pb.PrintStatusResponse, error) {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	seq := request.GetSequenceNumber()

	var status string
	found := false
	phases := []pb.TwoPCPhase{pb.TwoPCPhase_INTRA_SHARD, pb.TwoPCPhase_PREPARE, pb.TwoPCPhase_COMMIT, pb.TwoPCPhase_ABORT}

	for _, phase := range phases {
		key := GetEntryKey(seq, phase)
		if state, ok := s.RequestState[key]; ok {
			status += fmt.Sprintf("%s: %s; ", phase, state)
			found = true
		}
	}

	if !found {
		status = NoStatus.String()
	}
	return &pb.PrintStatusResponse{Status: status}, nil
}

func (s *PaxosServer) PrintView(ctx context.Context, request *pb.PrintLogRequest) (*pb.PrintLogResponse, error) {
	s.Mu.RLock()
	newViewLog := s.NewViewLog
	s.Mu.RUnlock()

	var logState string
	for i, entry := range newViewLog {
		logState += fmt.Sprintf("NewView Log Entry %d: %s\n", i+1, entry)
	}
	return &pb.PrintLogResponse{Log: logState}, nil
}

func (s *PaxosServer) PrintBalance(ctx context.Context, request *pb.PrintBalanceRequest) (*pb.PrintBalanceResponse, error) {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	clientID := request.GetClientId()
	if clientID == "" {
		return &pb.PrintBalanceResponse{Balance: "ERROR: client_id required"}, nil
	}

	// Read balance from local Redis
	balance, err := s.RedisClient.Get(ctx, clientID).Result()
	if err == redis.Nil {
		// Client not found, return default balance
		return &pb.PrintBalanceResponse{Balance: "10"}, nil
	}
	if err != nil {
		log.Printf("Error getting balance for client '%s': %v", clientID, err)
		return &pb.PrintBalanceResponse{Balance: "ERROR"}, nil
	}

	return &pb.PrintBalanceResponse{Balance: balance}, nil
}
