package core

import (
	"context"
	"fmt"
	"log"
	"os"
	pb "paxos/proto"
	"sync"

	"github.com/redis/go-redis/v9"
)

func (s *PaxosServer) PrintDB(ctx context.Context, request *pb.PrintDBRequest) (*pb.PrintDBResponse, error) {
	s.Mu.RLock()
	shardId := s.GetNodeShardID(int(s.Port))
	numShards := s.NumShards
	nodeId := s.NodeId
	port := s.Port
	s.Mu.RUnlock()

	if shardId == 0 || shardId > numShards {
		return &pb.PrintDBResponse{DbState: fmt.Sprintf("[%s] Unknown Shard\n", nodeId)}, nil
	}

	clientIds := request.GetClientIds()
	if len(clientIds) == 0 {
		return &pb.PrintDBResponse{DbState: fmt.Sprintf("[%s] No clients specified\n", nodeId)}, nil
	}

	type clientBalance struct {
		id      string
		balance string
	}
	resultChan := make(chan clientBalance, len(clientIds))
	var wg sync.WaitGroup

	var shardClients []string
	for _, clientIdStr := range clientIds {
		if s.GetShardID(clientIdStr) == shardId {
			shardClients = append(shardClients, clientIdStr)
		}
	}

	for _, clientIdStr := range shardClients {
		wg.Add(1)
		go func(cidStr string) {
			defer wg.Done()
			resp, err := s.PrintBalance(ctx, &pb.PrintBalanceRequest{ClientId: cidStr})
			if err != nil {
				resultChan <- clientBalance{id: cidStr, balance: "ERROR"}
				return
			}
			resultChan <- clientBalance{id: cidStr, balance: resp.GetBalance()}
		}(clientIdStr)
	}

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	results := make(map[string]string)
	for result := range resultChan {
		results[result.id] = result.balance
	}

	var dbState string
	for _, clientIdStr := range clientIds {
		if balance, ok := results[clientIdStr]; ok {
			dbState += fmt.Sprintf("Client '%s': Balance = %s\n", clientIdStr, balance)
		}
	}

	if len(results) == 0 {
		dbState = fmt.Sprintf("[%s] (no clients in this shard)\n", nodeId)
	}

	filename := fmt.Sprintf("logs/db_state_%d.txt", port)
	os.WriteFile(filename, []byte(dbState), 0644)

	return &pb.PrintDBResponse{DbState: filename}, nil
}

func (s *PaxosServer) PrintView(ctx context.Context, request *pb.PrintLogRequest) (*pb.PrintLogResponse, error) {
	s.Mu.RLock()
	newViewLog := s.NewViewLog
	port := s.Port
	s.Mu.RUnlock()

	var logState string
	for i, entry := range newViewLog {
		logState += fmt.Sprintf("NewView Log Entry %d: %s\n", i+1, entry)
	}

	filename := fmt.Sprintf("logs/view_%d.txt", port)
	err := os.WriteFile(filename, []byte(logState), 0644)
	if err != nil {
		log.Printf("Error writing view to file: %v", err)
	}

	return &pb.PrintLogResponse{Log: filename}, nil
}

func (s *PaxosServer) PrintBalance(ctx context.Context, request *pb.PrintBalanceRequest) (*pb.PrintBalanceResponse, error) {
	clientID := request.GetClientId()
	if clientID == "" {
		return &pb.PrintBalanceResponse{Balance: "ERROR: client_id required"}, nil
	}

	isLocked := s.IsLocked(clientID)

	s.Mu.RLock()
	defer s.Mu.RUnlock()

	if isLocked {
		var walSeq int64 = -1
		for key, entry := range s.Pending {
			if entry.Phase == pb.TwoPCPhase_PREPARE && entry.AcceptVal != nil {
				tx := entry.AcceptVal.GetTransaction()
				if tx != nil {
					if tx.GetFromClientId() == clientID || tx.GetToClientId() == clientID {
						walSeq = entry.AcceptSeq
						log.Printf("[Node: %s] Found pending PREPARE for locked client %s at seq %d (key: %s)", s.NodeId, clientID, walSeq, key)
						break
					}
				}
			}
		}

		if walSeq != -1 {
			walKey := fmt.Sprintf("wal:%d", walSeq)
			walBalance, err := s.RedisClient.Get(ctx, walKey).Result()
			if err == nil {
				log.Printf("[Node: %s] Client %s is LOCKED, returning balance from WAL: %s", s.NodeId, clientID, walBalance)
				return &pb.PrintBalanceResponse{Balance: walBalance}, nil
			} else if err != redis.Nil {
				log.Printf("[Node: %s] Error reading WAL for locked client %s: %v", s.NodeId, clientID, err)
			}
		} else {
			log.Printf("[Node: %s] Client %s is LOCKED, WAL not found", s.NodeId, clientID)
			return &pb.PrintBalanceResponse{Balance: "ERROR"}, nil
		}
	}

	balance, err := s.RedisClient.Get(ctx, clientID).Result()
	if err == redis.Nil {
		return &pb.PrintBalanceResponse{Balance: "10"}, nil
	}
	if err != nil {
		log.Printf("Error getting balance for client '%s': %v", clientID, err)
		return &pb.PrintBalanceResponse{Balance: "ERROR"}, nil
	}

	return &pb.PrintBalanceResponse{Balance: balance}, nil
}
