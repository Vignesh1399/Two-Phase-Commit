package core

import (
	"context"
	"fmt"
	"log"
	"os"
	pb "paxos/proto"
	"paxos/reshard"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

func (s *PaxosServer) PrintDB(ctx context.Context, request *pb.PrintDBRequest) (*pb.PrintDBResponse, error) {
	// Hold lock only briefly to read server configuration
	s.Mu.RLock()
	shardId := s.GetNodeShardID(int(s.Port))
	numShards := s.NumShards
	redisClient := s.RedisClient
	s.Mu.RUnlock()

	if shardId == 0 || shardId > numShards {
		return &pb.PrintDBResponse{DbState: "Unknown Shard"}, nil
	}

	// Find all clients that belong to this shard using resharded mapping
	totalClients := reshard.GetConfig().TotalClients
	type clientBalance struct {
		id      int
		balance string
	}
	resultChan := make(chan clientBalance, totalClients)
	var wg sync.WaitGroup

	// Check each client's shard assignment
	for clientId := 1; clientId <= totalClients; clientId++ {
		clientIdStr := strconv.Itoa(clientId)
		// Use GetShardID which now uses resharded mapping
		if s.GetShardID(clientIdStr) == shardId {
			wg.Add(1)
			go func(cid int, cidStr string) {
				defer wg.Done()
				balanceStr, err := redisClient.Get(ctx, cidStr).Result()

				if err == redis.Nil {
					resultChan <- clientBalance{id: cid, balance: "10"}
					return
				}
				if err != nil {
					log.Printf("Error getting balance for client '%s': %v", cidStr, err)
					resultChan <- clientBalance{id: cid, balance: "ERROR"}
					return
				}
				resultChan <- clientBalance{id: cid, balance: balanceStr}
			}(clientId, clientIdStr)
		}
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
	var dbState string
	// Iterate through all clients in order to maintain sorted output
	for clientId := 1; clientId <= totalClients; clientId++ {
		if balance, ok := results[clientId]; ok {
			clientKey := strconv.Itoa(clientId)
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
	logEntries := s.Log
	port := s.Port
	s.Mu.RUnlock()

	var logState string
	for i, entry := range logEntries {
		logState += fmt.Sprintf("Log Entry %d: %s\n", i+1, entry)
	}

	filename := fmt.Sprintf("logs/log_%d.txt", port)
	err := os.WriteFile(filename, []byte(logState), 0644)
	if err != nil {
		log.Printf("Error writing log to file: %v", err)
	}

	return &pb.PrintLogResponse{Log: filename}, nil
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

	// Check if client is locked
	isLocked := s.IsLocked(clientID)

	s.Mu.RLock()
	defer s.Mu.RUnlock()

	if isLocked {
		// Client is locked, try to find WAL entry
		// Search through Pending entries to find the sequence number for this client
		var walSeq int64 = -1
		for key, entry := range s.Pending {
			if entry.Phase == pb.TwoPCPhase_PREPARE && entry.AcceptVal != nil {
				tx := entry.AcceptVal.GetTransaction()
				if tx != nil {
					// Check if this client is involved (either sender or receiver)
					if tx.GetFromClientId() == clientID || tx.GetToClientId() == clientID {
						walSeq = entry.AcceptSeq
						log.Printf("[Node: %s] Found pending PREPARE for locked client %s at seq %d (key: %s)", s.NodeId, clientID, walSeq, key)
						break
					}
				}
			}
		}

		// If we found a WAL entry, read from it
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

	// Client is not locked, read balance from Redis normally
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

func (s *PaxosServer) ResetState(ctx context.Context, request *pb.ResetStateRequest) (*pb.ResetStateResponse, error) {
	log.Printf("[Node: %s] Resetting server state to startup configuration", s.NodeId)

	s.Mu.Lock()
	defer s.Mu.Unlock()

	// Stop election timer if it exists
	if s.ElectionTimer != nil {
		s.ElectionTimer.Stop()
		s.ElectionTimer = nil
	}

	// Reset Paxos state variables (keep connection-related objects unchanged)
	s.CurrentBallot = nil
	s.Log = make([]string, 0)
	s.State = Follower
	s.LastPrepareReceived = time.Now()

	// Reset Paxos data structures
	s.AllAcceptedEntries = make(map[string]*pb.AcceptLogEntry)
	s.HighAcceptedSequenceNumber = 0
	s.NewViewLog = make([]string, 0)
	s.RequestState = make(map[string]RequestState)
	s.LastExecSeq = 0
	s.Pending = make(map[string]*pb.AcceptLogEntry)
	s.ExecutionMessage = make(map[string]string)

	// Clear all Redis keys to ensure clean state
	if s.RedisClient != nil {
		err := s.RedisClient.FlushAll(ctx).Err()
		if err != nil {
			log.Printf("[Node: %s] Warning: Failed to flush Redis: %v", s.NodeId, err)
		} else {
			log.Printf("[Node: %s] Successfully flushed all Redis keys", s.NodeId)
		}
	}

	// Reset execution and voting maps
	s.ExecWaiters = make(map[int64]chan ExecutionResult)
	s.PreparePromises = make(map[int64][]*pb.Promise)
	s.AcceptVotes = make(map[string]map[string]bool)
	s.NewViewAcks = make(map[int64][]*pb.Accepted)
	s.LastReplyTimestamp = make(map[string]int64)

	// Reset 2PC state
	s.LockMu.Lock()
	s.LockTable = make(map[string]bool)
	s.LockMu.Unlock()

	s.CoordinatorStateMu.Lock()
	// Close any open channels in coordinator states before clearing
	for _, coordState := range s.CoordinatorState {
		if coordState.PreparedChan != nil {
			close(coordState.PreparedChan)
		}
	}
	s.CoordinatorState = make(map[string]*TwoPCCoordinatorState)
	s.CoordinatorStateMu.Unlock()

	s.ParticipantStateMu.Lock()
	s.ParticipantState = make(map[string]*TwoPCParticipantState)
	s.ParticipantStateMu.Unlock()

	s.IdempotencyMu.Lock()
	s.IdempotencyTable = make(map[string]string)
	s.IdempotencyMu.Unlock()

	// Note: We keep the following unchanged as they are connection-related or configuration:
	// - RedisClient (connection)
	// - NodeId (configuration)
	// - Port (configuration)
	// - Peers (configuration)
	// - Connections (connection map)
	// - ClusterConnections (connection map)
	// - ReplyClients (connection map)
	// - NodesPerCluster (configuration)
	// - NumShards (configuration)

	// If this is the first node in its cluster (port ends with 01), make it leader immediately
	// For cluster 1: 50101, cluster 2: 50201, cluster 3: 50301
	if int(s.Port)%100 == 1 {
		s.CurrentBallot = &pb.BallotNum{
			BallotSequenceNumber: 0,
			ProcessId:            s.Port,
		}
		s.BecomeLeader()
		log.Printf("[Node: %s] Reset complete - Initialized as Leader. Starting heartbeat.", s.NodeId)
	} else {
		log.Printf("[Node: %s] Reset complete - Resetting election timer to start consensus lifecycle.", s.NodeId)
		time.Sleep(time.Second)
		s.ResetElectionTimer()
	}

	log.Printf("[Node: %s] Server state successfully reset", s.NodeId)
	return &pb.ResetStateResponse{Success: true}, nil
}
