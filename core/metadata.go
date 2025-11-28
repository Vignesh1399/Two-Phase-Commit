package core

import (
	"context"
	"fmt"
	"log"
	"os"
	pb "paxos/proto"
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
