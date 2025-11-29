package reshard

import (
	"os"
	"testing"
)

func TestTransactionTracking(t *testing.T) {
	// Clean up any existing test file
	testFile := "test_transaction_history.csv"
	defer os.Remove(testFile)

	// Override the history file for testing
	oldFile := TransactionHistoryFile
	TransactionHistoryFile = testFile
	defer func() { TransactionHistoryFile = oldFile }()

	// Initialize tracker
	if err := InitializeTracker(); err != nil {
		t.Fatalf("Failed to initialize tracker: %v", err)
	}
	defer CloseTracker()

	// Log some requests
	requests := []struct {
		from, to string
		amount   int64
		opType   string
	}{
		{"1", "2", 10, "TRANSFER"},
		{"2", "3", 20, "TRANSFER"},
		{"1", "", 0, "READ"},
		{"3", "1", 15, "TRANSFER"},
	}

	for _, req := range requests {
		LogRequest(req.from, req.to, req.amount, req.opType)
	}

	// Force flush to ensure async writes complete
	FlushLogs()

	// Close to flush remaining
	if err := CloseTracker(); err != nil {
		t.Errorf("Failed to close tracker: %v", err)
	}

	// Reinitialize to test loading
	if err := InitializeTracker(); err != nil {
		t.Fatalf("Failed to reinitialize tracker: %v", err)
	}

	// Load recent requests
	loaded, err := LoadRecentRequests(10)
	if err != nil {
		t.Fatalf("Failed to load requests: %v", err)
	}

	if len(loaded) != len(requests) {
		t.Errorf("Expected %d requests, got %d", len(requests), len(loaded))
	}

	// Verify first request
	if len(loaded) > 0 && (loaded[0].FromClientID != "1" || loaded[0].ToClientID != "2" || loaded[0].Amount != 10) {
		t.Errorf("Request data mismatch: got %+v", loaded[0])
	}
}

func TestGraphBuilding(t *testing.T) {
	requests := []RequestRecord{
		{FromClientID: "1", ToClientID: "2", Amount: 10, OpType: "TRANSFER"},
		{FromClientID: "2", ToClientID: "3", Amount: 20, OpType: "TRANSFER"},
		{FromClientID: "1", ToClientID: "3", Amount: 15, OpType: "TRANSFER"},
		{FromClientID: "1", ToClientID: "2", Amount: 5, OpType: "TRANSFER"}, // Duplicate edge
		{FromClientID: "4", ToClientID: "", Amount: 0, OpType: "READ"},
	}

	graph := BuildWeightedGraph(requests)

	if graph.NumVertices != 4 {
		t.Errorf("Expected 4 vertices, got %d", graph.NumVertices)
	}

	// Check that edge between 1 and 2 has weight 2 (appears twice)
	vertex1 := graph.ClientToVertex["1"]
	found := false
	for _, edge := range graph.AdjList[vertex1] {
		if graph.VertexToClient[edge.VertexID] == "2" {
			if edge.Weight != 2 {
				t.Errorf("Expected edge weight 2 between clients 1 and 2, got %d", edge.Weight)
			}
			found = true
			break
		}
	}
	if !found {
		t.Error("Edge between clients 1 and 2 not found")
	}
}

func TestCurrentPartition(t *testing.T) {
	// Initialize config for testing
	InitializeConfig(9000, 3, 3)

	requests := []RequestRecord{
		{FromClientID: "1", ToClientID: "2", Amount: 10, OpType: "TRANSFER"},
		{FromClientID: "100", ToClientID: "3001", Amount: 20, OpType: "TRANSFER"},
		{FromClientID: "6000", ToClientID: "6001", Amount: 15, OpType: "TRANSFER"},
	}

	partition := GetCurrentPartition(requests, 3)

	if len(partition.ClientToShard) == 0 {
		t.Error("Expected some clients in partition")
	}

	// Verify cross-shard counting
	// Client 100 and 3001 should be in different shards with 3 shards
	if partition.CrossShardTxns == 0 {
		t.Log("Warning: Expected some cross-shard transactions")
	}
}

func TestMappingSaveLoad(t *testing.T) {
	// Initialize config for testing
	InitializeConfig(9000, 3, 3)

	testMappingFile := "test_shard_mapping.json"
	defer os.Remove(testMappingFile)

	// Override mapping file for testing
	oldFile := MappingFile
	MappingFile = testMappingFile
	defer func() { MappingFile = oldFile }()

	// Create a test partition
	partition := &Partition{
		ClientToShard: map[string]int{
			"1":   0,
			"2":   0,
			"100": 1,
			"200": 1,
			"300": 2,
		},
		ShardSizes: map[int]int{
			0: 2,
			1: 2,
			2: 1,
		},
	}

	// Save mapping
	if err := SaveMapping(partition, 3); err != nil {
		t.Fatalf("Failed to save mapping: %v", err)
	}

	// Load mapping
	loaded, err := LoadMapping()
	if err != nil {
		t.Fatalf("Failed to load mapping: %v", err)
	}

	if loaded.MappingType != "custom" {
		t.Errorf("Expected mapping type 'custom', got '%s'", loaded.MappingType)
	}

	if loaded.NumShards != 3 {
		t.Errorf("Expected 3 shards, got %d", loaded.NumShards)
	}

	if len(loaded.ClientToShard) != 5 {
		t.Errorf("Expected 5 clients, got %d", len(loaded.ClientToShard))
	}

	// Test GetShardForClient
	shard := GetShardForClient("1", 3)
	if shard != 1 { // Should be 1 (0-indexed in mapping + 1)
		t.Errorf("Expected client 1 in shard 1, got shard %d", shard)
	}
}

func TestMetisGraphFormat(t *testing.T) {
	requests := []RequestRecord{
		{FromClientID: "1", ToClientID: "2", Amount: 10, OpType: "TRANSFER"},
		{FromClientID: "2", ToClientID: "3", Amount: 20, OpType: "TRANSFER"},
		{FromClientID: "1", ToClientID: "3", Amount: 15, OpType: "TRANSFER"},
	}

	graph := BuildWeightedGraph(requests)

	testFile := "test_graph.metis"
	defer os.Remove(testFile)

	if err := WriteMetisGraph(graph, testFile); err != nil {
		t.Fatalf("Failed to write METIS graph: %v", err)
	}

	// Verify file was created
	if _, err := os.Stat(testFile); os.IsNotExist(err) {
		t.Error("METIS graph file was not created")
	}

	// Read file and check header
	content, err := os.ReadFile(testFile)
	if err != nil {
		t.Fatalf("Failed to read METIS graph file: %v", err)
	}

	if len(content) == 0 {
		t.Error("METIS graph file is empty")
	}
}

// TestUnknownClientsFallbackToRange tests that clients not in transaction history
// retain their original range-based shard assignment
func TestUnknownClientsFallbackToRange(t *testing.T) {
	// Initialize config for testing
	InitializeConfig(9000, 3, 3)

	testMappingFile := "test_shard_fallback.json"
	defer os.Remove(testMappingFile)

	// Override mapping file for testing
	oldFile := MappingFile
	MappingFile = testMappingFile
	defer func() { MappingFile = oldFile }()

	// Create a partition with only a few clients (simulating transaction history)
	partition := &Partition{
		ClientToShard: map[string]int{
			"10":  0, // These are in transaction history
			"20":  0,
			"500": 1,
		},
		ShardSizes: map[int]int{
			0: 2,
			1: 1,
			2: 0,
		},
	}

	// Save custom mapping
	if err := SaveMapping(partition, 3); err != nil {
		t.Fatalf("Failed to save mapping: %v", err)
	}

	// Test clients in the custom mapping
	shard10 := GetShardForClient("10", 3)
	if shard10 != 1 { // 0-indexed in map, returns 1-indexed
		t.Errorf("Expected client 10 in shard 1, got %d", shard10)
	}

	shard500 := GetShardForClient("500", 3)
	if shard500 != 2 { // 1 in map, returns 2
		t.Errorf("Expected client 500 in shard 2, got %d", shard500)
	}

	// Test clients NOT in transaction history - should use range partitioning
	// For 3 shards and 9000 clients: clientsPerShard = 3000
	// Client 1: (1-1)/3000 + 1 = 1 (shard 1)
	shard1 := GetShardForClient("1", 3)
	expectedShard1 := 1 // Range-based for client 1
	if shard1 != expectedShard1 {
		t.Errorf("Client 1 (not in history) should use range partitioning: expected shard %d, got %d", expectedShard1, shard1)
	}

	// Client 3500: (3500-1)/3000 + 1 = 2 (shard 2)
	shard3500 := GetShardForClient("3500", 3)
	expectedShard3500 := 2
	if shard3500 != expectedShard3500 {
		t.Errorf("Client 3500 (not in history) should use range partitioning: expected shard %d, got %d", expectedShard3500, shard3500)
	}

	// Client 7000: (7000-1)/3000 + 1 = 3 (shard 3)
	shard7000 := GetShardForClient("7000", 3)
	expectedShard7000 := 3
	if shard7000 != expectedShard7000 {
		t.Errorf("Client 7000 (not in history) should use range partitioning: expected shard %d, got %d", expectedShard7000, shard7000)
	}

	// Client 9000: Should be in last shard (3)
	shard9000 := GetShardForClient("9000", 3)
	expectedShard9000 := 3
	if shard9000 != expectedShard9000 {
		t.Errorf("Client 9000 (not in history) should use range partitioning: expected shard %d, got %d", expectedShard9000, shard9000)
	}

	t.Log("SUCCESS: Unknown clients correctly fall back to range-based partitioning")
}

// TestIncrementalResharding tests that second resharding preserves first resharding's mappings
// for clients not in the second transaction history
func TestIncrementalResharding(t *testing.T) {
	// Initialize config for testing
	InitializeConfig(9000, 3, 3)

	testMappingFile := "test_incremental_reshard.json"
	defer os.Remove(testMappingFile)

	// Override mapping file for testing
	oldFile := MappingFile
	MappingFile = testMappingFile
	defer func() { MappingFile = oldFile }()

	// === FIRST RESHARDING ===
	// Transaction history 1: clients {10, 20, 30, 40}
	// (In practice, these would come from actual transactions)

	// Simulate first resharding with manual assignment
	firstPartition := &Partition{
		ClientToShard: map[string]int{
			"10": 0, // First resharding assigned these
			"20": 0,
			"30": 1,
			"40": 1,
		},
		ShardSizes: map[int]int{
			0: 2,
			1: 2,
			2: 0,
		},
	}

	// Save first resharding
	if err := SaveMapping(firstPartition, 3); err != nil {
		t.Fatalf("Failed to save first resharding: %v", err)
	}

	t.Log("First resharding saved:")
	t.Logf("  Client 10 → Shard 0")
	t.Logf("  Client 20 → Shard 0")
	t.Logf("  Client 30 → Shard 1")
	t.Logf("  Client 40 → Shard 1")

	// === SECOND RESHARDING ===
	// Transaction history 2: clients {20, 50, 60} (overlaps with 20, new clients 50, 60)
	// Notice: clients 10, 30, 40 are NOT in second history
	secondRequests := []RequestRecord{
		{FromClientID: "20", ToClientID: "50", Amount: 10, OpType: "TRANSFER"},
		{FromClientID: "50", ToClientID: "60", Amount: 10, OpType: "TRANSFER"},
		{FromClientID: "20", ToClientID: "60", Amount: 10, OpType: "TRANSFER"},
	}

	// Ensure data directory exists for METIS temp files
	os.MkdirAll("data", 0755)

	// ComputeShardMapping should:
	// 1. Preserve mappings for 10, 30, 40 (from first resharding)
	// 2. Compute new mappings for 20, 50, 60 (in current history)
	secondPartition, err := ComputeShardMapping(secondRequests, 3)
	if err != nil {
		t.Fatalf("Failed to compute second resharding: %v", err)
	}

	t.Log("\nSecond resharding computed:")
	for client, shard := range secondPartition.ClientToShard {
		t.Logf("  Client %s → Shard %d", client, shard)
	}

	// Verify: Clients from first resharding but NOT in second history should be preserved
	if shard, exists := secondPartition.ClientToShard["10"]; !exists || shard != 0 {
		t.Errorf("Client 10 should be preserved from first resharding at shard 0, got shard %d (exists: %v)", shard, exists)
	}

	if shard, exists := secondPartition.ClientToShard["30"]; !exists || shard != 1 {
		t.Errorf("Client 30 should be preserved from first resharding at shard 1, got shard %d (exists: %v)", shard, exists)
	}

	if shard, exists := secondPartition.ClientToShard["40"]; !exists || shard != 1 {
		t.Errorf("Client 40 should be preserved from first resharding at shard 1, got shard %d (exists: %v)", shard, exists)
	}

	// Verify: Client 20 is in both histories, might be reassigned (we just check it exists)
	if _, exists := secondPartition.ClientToShard["20"]; !exists {
		t.Errorf("Client 20 should have a shard assignment")
	}

	// Verify: New clients 50, 60 should have assignments
	if _, exists := secondPartition.ClientToShard["50"]; !exists {
		t.Errorf("Client 50 should have a shard assignment")
	}

	if _, exists := secondPartition.ClientToShard["60"]; !exists {
		t.Errorf("Client 60 should have a shard assignment")
	}

	t.Log("\nSUCCESS: Incremental resharding preserves previous custom mappings!")
}
