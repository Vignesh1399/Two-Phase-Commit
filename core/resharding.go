package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"
	"paxos/reshard"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// GetAllBalances returns all client balances for this shard
// Should be called on the leader node before resharding
func (s *PaxosServer) GetAllBalances(ctx context.Context, request *pb.GetAllBalancesRequest) (*pb.GetAllBalancesResponse, error) {
	s.Mu.RLock()
	shardId := s.GetNodeShardID(int(s.Port))
	numShards := s.NumShards
	redisClient := s.RedisClient
	isLeader := s.State == Leader
	s.Mu.RUnlock()

	// Only leader should export balances for consistency
	if !isLeader {
		log.Printf("[Node: %s] GetAllBalances called on non-leader, returning empty", s.NodeId)
		return &pb.GetAllBalancesResponse{Balances: []*pb.ClientBalanceEntry{}}, nil
	}

	if shardId == 0 || shardId > numShards {
		return &pb.GetAllBalancesResponse{Balances: []*pb.ClientBalanceEntry{}}, fmt.Errorf("invalid shard ID")
	}

	log.Printf("[Node: %s] Getting all balances for shard %d", s.NodeId, shardId)

	var balances []*pb.ClientBalanceEntry
	totalClients := reshard.GetConfig().TotalClients

	// Get balances for all clients that belong to this shard
	for clientId := 1; clientId <= totalClients; clientId++ {
		clientIdStr := strconv.Itoa(clientId)

		// Check if this client belongs to this shard
		if s.GetShardID(clientIdStr) == shardId {
			balanceStr, err := redisClient.Get(ctx, clientIdStr).Result()

			var balance int64 = 10 // default balance
			if err == nil {
				balance, _ = strconv.ParseInt(balanceStr, 10, 64)
			} else if err != redis.Nil {
				log.Printf("[Node: %s] Error getting balance for client %s: %v", s.NodeId, clientIdStr, err)
				continue
			}

			balances = append(balances, &pb.ClientBalanceEntry{
				ClientId: clientIdStr,
				Balance:  balance,
			})
		}
	}

	log.Printf("[Node: %s] Exported %d client balances from shard %d", s.NodeId, len(balances), shardId)
	return &pb.GetAllBalancesResponse{Balances: balances}, nil
}

// SetBalances sets client balances in bulk
// Should be called after resharding to populate new shard assignments
func (s *PaxosServer) SetBalances(ctx context.Context, request *pb.SetBalancesRequest) (*pb.SetBalancesResponse, error) {
	s.Mu.RLock()
	redisClient := s.RedisClient
	nodeId := s.NodeId
	s.Mu.RUnlock()

	if len(request.Balances) == 0 {
		log.Printf("[Node: %s] SetBalances called with empty balance list", nodeId)
		return &pb.SetBalancesResponse{Success: true}, nil
	}

	log.Printf("[Node: %s] Setting %d client balances", nodeId, len(request.Balances))

	// Use pipeline for efficient batch updates
	pipe := redisClient.Pipeline()
	for _, entry := range request.Balances {
		pipe.Set(ctx, entry.ClientId, entry.Balance, 0)
	}

	_, err := pipe.Exec(ctx)
	if err != nil {
		log.Printf("[Node: %s] Error setting balances: %v", nodeId, err)
		return &pb.SetBalancesResponse{Success: false}, err
	}

	log.Printf("[Node: %s] Successfully set %d client balances", nodeId, len(request.Balances))
	return &pb.SetBalancesResponse{Success: true}, nil
}
