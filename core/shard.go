package core

import (
	"fmt"
	"strconv"
)

func (s *PaxosServer) GetShardID(clientId string) int {
	id, err := strconv.Atoi(clientId)
	if err != nil {
		return 0
	}
	// Distribute clients across shards using ceiling division
	// Assuming clients are numbered 1-9000
	totalClients := 9000
	// Calculate ceiling: (totalClients + numShards - 1) / numShards
	clientsPerShard := (totalClients + s.NumShards - 1) / s.NumShards
	if clientsPerShard == 0 {
		clientsPerShard = 1
	}

	// Calculate which shard this client belongs to
	shard := (id-1)/clientsPerShard + 1

	// Ensure shard is within valid range
	if shard > s.NumShards {
		shard = s.NumShards
	}
	if shard < 1 {
		shard = 1
	}
	return shard
}

func (s *PaxosServer) GetNodeShardID(port int) int {
	// Determine shard based on port ranges
	// Each shard uses ports: 50100+shard*100+1 to 50100+shard*100+nodesPerCluster
	for shard := 1; shard <= s.NumShards; shard++ {
		basePort := 50100 + (shard-1)*100
		minPort := basePort + 1
		maxPort := basePort + s.NodesPerCluster
		if port >= minPort && port <= maxPort {
			return shard
		}
	}
	return 0
}

func GetClusterPorts(shardId int, nodesPerCluster int, numShards int) []string {
	// Calculate base port: 50100 for shard 1, 50200 for shard 2, etc.
	base := 50100 + (shardId-1)*100

	var ports []string
	for i := 1; i <= nodesPerCluster; i++ {
		ports = append(ports, fmt.Sprintf("localhost:%d", base+i))
	}
	return ports
}
