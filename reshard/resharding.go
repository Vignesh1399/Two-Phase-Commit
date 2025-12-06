package reshard

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
)

// WeightedGraph represents a weighted undirected graph
type WeightedGraph struct {
	NumVertices    int
	ClientToVertex map[string]int
	VertexToClient map[int]string
	AdjList        map[int][]Edge
	EdgeCount      int
}

// Edge represents a weighted edge in the graph
type Edge struct {
	VertexID int
	Weight   int
}

// Partition represents a shard assignment
type Partition struct {
	ClientToShard  map[string]int
	ShardSizes     map[int]int
	CrossShardTxns int
	TotalTxns      int
}

// BuildWeightedGraph constructs a weighted graph from transaction history
func BuildWeightedGraph(requests []RequestRecord) *WeightedGraph {
	graph := &WeightedGraph{
		ClientToVertex: make(map[string]int),
		VertexToClient: make(map[int]string),
		AdjList:        make(map[int][]Edge),
	}

	clientSet := make(map[string]bool)
	for _, req := range requests {
		if req.FromClientID != "" {
			clientSet[req.FromClientID] = true
		}
		if req.ToClientID != "" && req.OpType == "TRANSFER" {
			clientSet[req.ToClientID] = true
		}
	}

	idx := 0
	for clientID := range clientSet {
		graph.ClientToVertex[clientID] = idx
		graph.VertexToClient[idx] = clientID
		idx++
	}
	graph.NumVertices = idx

	edgeWeights := make(map[string]int)
	for _, req := range requests {
		if req.OpType == "TRANSFER" && req.FromClientID != "" && req.ToClientID != "" {
			v1 := graph.ClientToVertex[req.FromClientID]
			v2 := graph.ClientToVertex[req.ToClientID]

			var key string
			if v1 < v2 {
				key = fmt.Sprintf("%d-%d", v1, v2)
			} else {
				key = fmt.Sprintf("%d-%d", v2, v1)
			}

			edgeWeights[key]++
		}
	}

	for key, weight := range edgeWeights {
		parts := strings.Split(key, "-")
		v1, _ := strconv.Atoi(parts[0])
		v2, _ := strconv.Atoi(parts[1])

		graph.AdjList[v1] = append(graph.AdjList[v1], Edge{VertexID: v2, Weight: weight})
		graph.AdjList[v2] = append(graph.AdjList[v2], Edge{VertexID: v1, Weight: weight})
		graph.EdgeCount++
	}

	return graph
}

// WriteMetisGraph writes the graph in METIS format
func WriteMetisGraph(graph *WeightedGraph, filepath string) error {
	f, err := os.Create(filepath)
	if err != nil {
		return err
	}
	defer f.Close()

	writer := bufio.NewWriter(f)

	fmt.Fprintf(writer, "%d %d 001\n", graph.NumVertices, graph.EdgeCount)

	for i := 0; i < graph.NumVertices; i++ {
		neighbors := graph.AdjList[i]
		var line []string
		for _, neighbor := range neighbors {
			line = append(line, fmt.Sprintf("%d %d", neighbor.VertexID+1, neighbor.Weight))
		}
		if len(line) > 0 {
			fmt.Fprintf(writer, "%s\n", strings.Join(line, " "))
		} else {
			fmt.Fprintf(writer, "\n")
		}
	}

	return writer.Flush()
}

// CallMetis executes gpmetis and returns partition assignments
func CallMetis(graphFile string, numPartitions int) ([]int, error) {
	partFile := graphFile + ".part." + strconv.Itoa(numPartitions)

	os.Remove(partFile)

	cmd := exec.Command("gpmetis", graphFile, strconv.Itoa(numPartitions))
	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("METIS failed: %v\nOutput: %s\nPlease ensure METIS is installed (sudo apt-get install metis or brew install metis)", err, string(output))
	}

	f, err := os.Open(partFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read partition file: %v", err)
	}
	defer f.Close()

	var partitions []int
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		p, _ := strconv.Atoi(strings.TrimSpace(scanner.Text()))
		partitions = append(partitions, p)
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	os.Remove(partFile)

	return partitions, nil
}

// ComputeShardMapping computes new shard assignment using METIS
// Preserves previous custom mappings for clients not in current transaction history
func ComputeShardMapping(requests []RequestRecord, numShards int) (*Partition, error) {
	if len(requests) == 0 {
		return nil, fmt.Errorf("no transaction history available")
	}

	existingMapping, err := LoadMapping()
	var previousClientToShard map[string]int
	if err == nil && existingMapping.MappingType == "custom" {
		previousClientToShard = existingMapping.ClientToShard
	}

	graph := BuildWeightedGraph(requests)

	if graph.NumVertices == 0 {
		return nil, fmt.Errorf("no clients found in transaction history")
	}

	if graph.NumVertices < numShards {
		return nil, fmt.Errorf("number of clients (%d) is less than number of shards (%d)", graph.NumVertices, numShards)
	}

	graphFile := "data/reshard_graph.metis"
	if err := WriteMetisGraph(graph, graphFile); err != nil {
		return nil, fmt.Errorf("failed to write METIS graph: %v", err)
	}
	defer os.Remove(graphFile)

	partitionAssignments, err := CallMetis(graphFile, numShards)
	if err != nil {
		return nil, err
	}
	partition := &Partition{
		ClientToShard: make(map[string]int),
		ShardSizes:    make(map[int]int),
	}
	for clientID, shard := range previousClientToShard {
		if _, inNewHistory := graph.ClientToVertex[clientID]; !inNewHistory {
			partition.ClientToShard[clientID] = shard
			partition.ShardSizes[shard]++
		}
	}

	for vertexID, shardID := range partitionAssignments {
		clientID := graph.VertexToClient[vertexID]

		if prevShard, existed := partition.ClientToShard[clientID]; existed {
			partition.ShardSizes[prevShard]--
		}

		partition.ClientToShard[clientID] = shardID
		partition.ShardSizes[shardID]++
	}

	partition.TotalTxns = len(requests)
	for _, req := range requests {
		if req.OpType == "TRANSFER" && req.FromClientID != "" && req.ToClientID != "" {
			fromShard := partition.ClientToShard[req.FromClientID]
			toShard := partition.ClientToShard[req.ToClientID]
			if fromShard != toShard {
				partition.CrossShardTxns++
			}
		}
	}

	return partition, nil
}

// GetCurrentPartition analyzes current partitioning based on range partitioning
func GetCurrentPartition(requests []RequestRecord, numShards int) *Partition {
	partition := &Partition{
		ClientToShard: make(map[string]int),
		ShardSizes:    make(map[int]int),
		TotalTxns:     len(requests),
	}

	totalClients := getTotalClients()
	clientsPerShard := (totalClients + numShards - 1) / numShards

	for _, req := range requests {
		if req.FromClientID != "" {
			if _, exists := partition.ClientToShard[req.FromClientID]; !exists {
				clientID, _ := strconv.Atoi(req.FromClientID)
				shard := (clientID-1)/clientsPerShard + 1
				if shard > numShards {
					shard = numShards
				}
				if shard < 1 {
					shard = 1
				}
				partition.ClientToShard[req.FromClientID] = shard - 1
				partition.ShardSizes[shard-1]++
			}
		}

		if req.ToClientID != "" && req.OpType == "TRANSFER" {
			if _, exists := partition.ClientToShard[req.ToClientID]; !exists {
				clientID, _ := strconv.Atoi(req.ToClientID)
				shard := (clientID-1)/clientsPerShard + 1
				if shard > numShards {
					shard = numShards
				}
				if shard < 1 {
					shard = 1
				}
				partition.ClientToShard[req.ToClientID] = shard - 1
				partition.ShardSizes[shard-1]++
			}
		}

		if req.OpType == "TRANSFER" && req.FromClientID != "" && req.ToClientID != "" {
			fromShard := partition.ClientToShard[req.FromClientID]
			toShard := partition.ClientToShard[req.ToClientID]
			if fromShard != toShard {
				partition.CrossShardTxns++
			}
		}
	}

	return partition
}

// PrintPartitionStats prints statistics about a partition
func PrintPartitionStats(partition *Partition, label string) {
	fmt.Printf("\n--- %s ---\n", label)
	fmt.Printf("Total Clients: %d\n", len(partition.ClientToShard))
	fmt.Printf("Shard Sizes:\n")
	for shard := 0; shard < len(partition.ShardSizes); shard++ {
		fmt.Printf("  Shard %d: %d clients\n", shard, partition.ShardSizes[shard])
	}

	if partition.TotalTxns > 0 {
		crossShardPercent := float64(partition.CrossShardTxns) * 100.0 / float64(partition.TotalTxns)
		fmt.Printf("Total Transactions: %d\n", partition.TotalTxns)
		fmt.Printf("Cross-Shard Transactions: %d (%.2f%%)\n", partition.CrossShardTxns, crossShardPercent)
	}
}
