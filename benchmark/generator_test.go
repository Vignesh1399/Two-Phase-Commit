package benchmark

import (
	"os"
	"testing"
)

// TestGetShardForClient_WithoutMappingFile tests fallback to range-based partitioning
func TestGetShardForClient_WithoutMappingFile(t *testing.T) {
	// Ensure no mapping file exists
	mappingFile := "data/shard_mapping.json"
	os.Remove(mappingFile) // Ignore error if file doesn't exist

	numShards := 3
	numClients := 9
	clientsPerShard := (numClients + numShards - 1) / numShards // = 3

	tests := []struct {
		clientID      int
		expectedShard int
	}{
		{1, 1}, // (1-1)/3 + 1 = 1
		{2, 1}, // (2-1)/3 + 1 = 1
		{3, 1}, // (3-1)/3 + 1 = 1
		{4, 2}, // (4-1)/3 + 1 = 2
		{5, 2}, // (5-1)/3 + 1 = 2
		{6, 2}, // (6-1)/3 + 1 = 2
		{7, 3}, // (7-1)/3 + 1 = 3
		{8, 3}, // (8-1)/3 + 1 = 3
		{9, 3}, // (9-1)/3 + 1 = 3
	}

	for _, tt := range tests {
		got := getShardForClient(tt.clientID, numShards, clientsPerShard)
		if got != tt.expectedShard {
			t.Errorf("getShardForClient(%d, %d, %d) = %d; want %d",
				tt.clientID, numShards, clientsPerShard, got, tt.expectedShard)
		}
	}
}

// TestGetShardForClient_BoundaryConditions tests edge cases
func TestGetShardForClient_BoundaryConditions(t *testing.T) {
	// Ensure no mapping file exists
	mappingFile := "data/shard_mapping.json"
	os.Remove(mappingFile)

	numShards := 3
	clientsPerShard := 3

	// Test client ID that would exceed numShards
	clientID := 100
	shard := getShardForClient(clientID, numShards, clientsPerShard)
	if shard > numShards {
		t.Errorf("getShardForClient(%d, %d, %d) = %d; should not exceed numShards %d",
			clientID, numShards, clientsPerShard, shard, numShards)
	}
	if shard < 1 {
		t.Errorf("getShardForClient(%d, %d, %d) = %d; should not be less than 1",
			clientID, numShards, clientsPerShard, shard)
	}
}

// TestGetShardForClient_WithCustomMapping tests that custom shard mappings are respected
func TestGetShardForClient_WithCustomMapping(t *testing.T) {
	// Ensure data directory exists
	os.MkdirAll("data", 0755)
	mappingFile := "data/shard_mapping.json"

	// Create a custom mapping for testing
	// In this mapping, clients 1, 2, 3 are in shard 0 (will be 1 when converted)
	// Client 5 is in shard 2 (will be 3 when converted)
	customMapping := `{
  "mapping_type": "custom",
  "client_to_shard": {
    "1": 0,
    "2": 0,
    "3": 0,
    "5": 2
  },
  "num_shards": 3,
  "created_at": "2025-12-03T10:00:00Z"
}`

	err := os.WriteFile(mappingFile, []byte(customMapping), 0644)
	if err != nil {
		t.Fatalf("Failed to create test mapping file: %v", err)
	}
	defer os.Remove(mappingFile)

	numShards := 3
	clientsPerShard := 3

	// Test clients that ARE in the custom mapping
	tests := []struct {
		clientID      int
		expectedShard int
		reason        string
	}{
		{1, 1, "Client 1 is in mapping, shard 0 -> 1"},
		{2, 1, "Client 2 is in mapping, shard 0 -> 1"},
		{3, 1, "Client 3 is in mapping, shard 0 -> 1"},
		{5, 3, "Client 5 is in mapping, shard 2 -> 3"},
		// Client 4 is NOT in mapping, should use range-based
		{4, 2, "Client 4 not in mapping, uses range-based: (4-1)/3 + 1 = 2"},
		{6, 2, "Client 6 not in mapping, uses range-based: (6-1)/3 + 1 = 2"},
	}

	for _, tt := range tests {
		got := getShardForClient(tt.clientID, numShards, clientsPerShard)
		if got != tt.expectedShard {
			t.Errorf("getShardForClient(%d, %d, %d) = %d; want %d. Reason: %s",
				tt.clientID, numShards, clientsPerShard, got, tt.expectedShard, tt.reason)
		}
	}
}
