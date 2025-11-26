package core

import (
	"context"
	"fmt"
	"log"
	"os"
	pb "paxos/proto"
	"strconv"

	"github.com/redis/go-redis/v9"
)

func (s *PaxosServer) PrintDB(ctx context.Context, request *pb.PrintDBRequest) (*pb.PrintDBResponse, error) {
	// to do: grab a different lock for this function
	var dbState string

	var startId, endId int
	shardId := s.GetNodeShardID(int(s.Port))

	if shardId == 0 || shardId > s.NumShards {
		return &pb.PrintDBResponse{DbState: "Unknown Shard"}, nil
	}

	// Distribute clients across shards using ceiling division
	// Assuming clients are numbered 1-9000
	totalClients := 9000
	// Calculate ceiling: (totalClients + numShards - 1) / numShards
	clientsPerShard := (totalClients + s.NumShards - 1) / s.NumShards
	if clientsPerShard == 0 {
		clientsPerShard = 1
	}

	startId = (shardId-1)*clientsPerShard + 1
	endId = shardId * clientsPerShard

	// Last shard gets any remainder (clients beyond the evenly divided portion)
	if shardId == s.NumShards {
		endId = totalClients
	} else if endId > totalClients {
		endId = totalClients
	}

	for i := startId; i <= endId; i++ {
		clientKey := strconv.Itoa(i)
		balanceStr, err := s.RedisClient.Get(ctx, clientKey).Result()

		if err == redis.Nil {
			dbState += fmt.Sprintf("Client '%s': Balance = 10\n", clientKey)
			continue
		}
		if err != nil {
			log.Printf("Error getting balance for client '%s': %v", clientKey, err)
			continue
		}
		dbState += fmt.Sprintf("Client '%s': Balance = %s\n", clientKey, balanceStr)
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
	defer s.Mu.RUnlock()
	var logState string
	for i, entry := range s.Log {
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
	defer s.Mu.RUnlock()
	var logState string
	for i, entry := range s.NewViewLog {
		logState += fmt.Sprintf("NewView Log Entry %d: %s\n", i+1, entry)
	}
	return &pb.PrintLogResponse{Log: logState}, nil
}
