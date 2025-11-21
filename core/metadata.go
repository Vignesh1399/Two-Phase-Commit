package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"

	"github.com/redis/go-redis/v9"
)

func (s *PaxosServer) PrintDB(ctx context.Context, request *pb.PrintDBRequest) (*pb.PrintDBResponse, error) {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	var dbState string

	for char := 'A'; char <= 'J'; char++ {
		clientKey := string(char)
		balanceStr, err := s.RedisClient.Get(context.Background(), clientKey).Result()

		if err == redis.Nil {
			dbState += fmt.Sprintf("Client '%s': Balance = 10 (default)\n", clientKey)
			continue
		}
		if err != nil {
			log.Printf("Error getting balance for client '%s': %v", clientKey, err)
			continue
		}
		dbState += fmt.Sprintf("Client '%s': Balance = %s\n", clientKey, balanceStr)
	}
	return &pb.PrintDBResponse{DbState: dbState}, nil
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
	state, exists := s.RequestState[seq]
	var status string
	if !exists {
		status = NoStatus.String()
	} else {
		status = state.String()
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
