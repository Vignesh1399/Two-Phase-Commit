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
	ClientToVertex map[string]int // Map client ID to vertex index
	VertexToClient map[int]string // Map vertex index to client ID
	AdjList        map[int][]Edge // Adjacency list
	EdgeCount      int            // Total edges (counting each undirected edge once)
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

	// Build set of unique client IDs
	clientSet := make(map[string]bool)
	for _, req := range requests {
		if req.FromClientID != "" {
			clientSet[req.FromClientID] = true
		}
		if req.ToClientID != "" && req.OpType == "TRANSFER" {
			clientSet[req.ToClientID] = true
		}
	}

	// Assign vertex indices to clients
	idx := 0
	for clientID := range clientSet {
		graph.ClientToVertex[clientID] = idx
		graph.VertexToClient[idx] = clientID
		idx++
	}
	graph.NumVertices = idx

	// Build edge weights (co-occurrence counts)
	edgeWeights := make(map[string]int)
	for _, req := range requests {
		if req.OpType == "TRANSFER" && req.FromClientID != "" && req.ToClientID != "" {
			v1 := graph.ClientToVertex[req.FromClientID]
			v2 := graph.ClientToVertex[req.ToClientID]

			// Normalize edge key (smaller vertex first)
			var key string
			if v1 < v2 {
				key = fmt.Sprintf("%d-%d", v1, v2)
			} else {
				key = fmt.Sprintf("%d-%d", v2, v1)
			}

			edgeWeights[key]++
		}
	}

	// Build adjacency list from edge weights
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

	// Header: nvtxs nedges fmt
	// fmt=001 means edge weights only
	fmt.Fprintf(writer, "%d %d 001\n", graph.NumVertices, graph.EdgeCount)

	// For each vertex, write adjacency list with weights
	// METIS uses 1-indexed vertices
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

	// Remove old partition file if exists
	os.Remove(partFile)

	// Call METIS: gpmetis <graphfile> <nparts>
	cmd := exec.Command("gpmetis", graphFile, strconv.Itoa(numPartitions))
	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("METIS failed: %v\nOutput: %s\nPlease ensure METIS is installed (sudo apt-get install metis or brew install metis)", err, string(output))
	}

	// Read partition assignments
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

	// Clean up METIS files
	os.Remove(partFile)

	return partitions, nil
}

// ComputeShardMapping computes new shard assignment using METIS
// Preserves previous custom mappings for clients not in current transaction history
func ComputeShardMapping(requests []RequestRecord, numShards int) (*Partition, error) {
	if len(requests) == 0 {
		return nil, fmt.Errorf("no transaction history available")
	}

	// Load existing mapping to preserve assignments for clients not in new history
	existingMapping, err := LoadMapping()
	var previousClientToShard map[string]int
	if err == nil && existingMapping.MappingType == "custom" {
		previousClientToShard = existingMapping.ClientToShard
	}

	// Build weighted graph
	graph := BuildWeightedGraph(requests)

	if graph.NumVertices == 0 {
		return nil, fmt.Errorf("no clients found in transaction history")
	}

	if graph.NumVertices < numShards {
		return nil, fmt.Errorf("number of clients (%d) is less than number of shards (%d)", graph.NumVertices, numShards)
	}

	// Write graph to temporary file
	graphFile := "data/reshard_graph.metis"
	if err := WriteMetisGraph(graph, graphFile); err != nil {
		return nil, fmt.Errorf("failed to write METIS graph: %v", err)
	}
	defer os.Remove(graphFile)

	// Call METIS to partition the graph
	partitionAssignments, err := CallMetis(graphFile, numShards)
	if err != nil {
		return nil, err
	}

	// Build partition mapping - start with previous mappings
	partition := &Partition{
		ClientToShard: make(map[string]int),
		ShardSizes:    make(map[int]int),
	}

	// First, copy over previous custom mappings for clients NOT in new transaction history
	for clientID, shard := range previousClientToShard {
		// Only preserve if client is NOT in the new transaction history
		if _, inNewHistory := graph.ClientToVertex[clientID]; !inNewHistory {
			partition.ClientToShard[clientID] = shard
			partition.ShardSizes[shard]++
		}
	}

	// Then, apply new METIS assignments for clients in current transaction history
	// These override any previous assignments
	for vertexID, shardID := range partitionAssignments {
		clientID := graph.VertexToClient[vertexID]

		// If client was previously mapped and we're updating, adjust shard sizes
		if prevShard, existed := partition.ClientToShard[clientID]; existed {
			partition.ShardSizes[prevShard]--
		}

		partition.ClientToShard[clientID] = shardID
		partition.ShardSizes[shardID]++
	}

	// Calculate cross-shard metrics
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

	// Calculate current shard assignments using range partitioning
	totalClients := getTotalClients()
	clientsPerShard := (totalClients + numShards - 1) / numShards

	for _, req := range requests {
		// Assign fromClient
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
				partition.ClientToShard[req.FromClientID] = shard - 1 // METIS uses 0-indexed
				partition.ShardSizes[shard-1]++
			}
		}

		// Assign toClient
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

		// Count cross-shard transactions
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
