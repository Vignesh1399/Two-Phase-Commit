package core

import (
	"fmt"
	"paxos/reshard"
)

func (s *PaxosServer) GetShardID(clientId string) int {
	// Use resharded mapping if available, otherwise falls back to range-based
	return reshard.GetShardForClient(clientId, s.NumShards)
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
