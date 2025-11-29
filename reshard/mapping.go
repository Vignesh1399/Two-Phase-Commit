package reshard

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"
)

// ShardMapping represents the persistent shard mapping configuration
type ShardMapping struct {
	MappingType   string         `json:"mapping_type"`    // "range" or "custom"
	ClientToShard map[string]int `json:"client_to_shard"` // Custom mapping
	NumShards     int            `json:"num_shards"`
	CreatedAt     string         `json:"created_at"`
	TotalClients  int            `json:"total_clients,omitempty"`
}

var (
	MappingFile = "data/shard_mapping.json"

	// Cache variables
	cachedMapping *ShardMapping
	mappingMu     sync.RWMutex
	lastModTime   time.Time
)

// SaveMapping persists the shard mapping to a JSON file
func SaveMapping(partition *Partition, numShards int) error {
	mapping := ShardMapping{
		MappingType:   "custom",
		ClientToShard: partition.ClientToShard,
		NumShards:     numShards,
		CreatedAt:     time.Now().Format(time.RFC3339),
		TotalClients:  len(partition.ClientToShard),
	}

	data, err := json.MarshalIndent(mapping, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal mapping: %v", err)
	}

	if err := os.WriteFile(MappingFile, data, 0644); err != nil {
		return fmt.Errorf("failed to write mapping file: %v", err)
	}

	return nil
}

// LoadMapping loads the shard mapping from the JSON file
func LoadMapping() (*ShardMapping, error) {
	// Check file info first
	info, err := os.Stat(MappingFile)
	if err != nil {
		if os.IsNotExist(err) {
			// Return default range-based mapping
			return &ShardMapping{
				MappingType: "range",
				NumShards:   GetConfig().NumShards,
			}, nil
		}
		return nil, fmt.Errorf("failed to stat mapping file: %v", err)
	}

	mappingMu.RLock()
	// If cache is valid and file hasn't changed, return cache
	if cachedMapping != nil && !info.ModTime().After(lastModTime) {
		defer mappingMu.RUnlock()
		return cachedMapping, nil
	}
	mappingMu.RUnlock()

	mappingMu.Lock()
	defer mappingMu.Unlock()

	// Double check after acquiring write lock
	info, err = os.Stat(MappingFile)
	if err != nil {
		if os.IsNotExist(err) {
			cachedMapping = nil
			return &ShardMapping{
				MappingType: "range",
				NumShards:   GetConfig().NumShards,
			}, nil
		}
		return nil, fmt.Errorf("failed to stat mapping file: %v", err)
	}

	if cachedMapping != nil && !info.ModTime().After(lastModTime) {
		return cachedMapping, nil
	}

	data, err := os.ReadFile(MappingFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read mapping file: %v", err)
	}

	var mapping ShardMapping
	if err := json.Unmarshal(data, &mapping); err != nil {
		return nil, fmt.Errorf("failed to unmarshal mapping: %v", err)
	}

	cachedMapping = &mapping
	lastModTime = info.ModTime()

	return cachedMapping, nil
}

// GetShardForClient returns the shard ID for a given client
// Returns shard ID (1-indexed) for compatibility with existing code
//
// Behavior:
//  1. If custom mapping exists and client is in the mapping:
//     Returns the METIS-assigned shard for that client
//  2. If client is NOT in the custom mapping (not in transaction history):
//     Falls back to range-based partitioning to maintain consistency
//  3. If no custom mapping exists:
//     Uses range-based partitioning for all clients
//
// This ensures that clients from 1-9000 that haven't appeared in transactions
// retain their original range-based shard assignment, providing stable behavior
// for the entire client space.
func GetShardForClient(clientID string, numShards int) int {
	mapping, err := LoadMapping()
	if err != nil {
		fmt.Printf("Error loading mapping (falling back to range): %v\n", err)
	}
	if err != nil || mapping.MappingType == "range" {
		// Fallback to range partitioning
		return getRangeBasedShard(clientID, numShards)
	}

	// Use custom mapping if client exists in the mapping
	if shard, exists := mapping.ClientToShard[clientID]; exists {
		return shard + 1 // Convert from 0-indexed to 1-indexed
	}

	// Fallback to range partitioning for clients not in transaction history
	// This ensures all 9000 clients have a consistent shard assignment
	return getRangeBasedShard(clientID, numShards)
}

// getRangeBasedShard computes shard using range partitioning
func getRangeBasedShard(clientID string, numShards int) int {
	id, err := strconv.Atoi(clientID)
	if err != nil {
		return 1
	}

	totalClients := getTotalClients()
	clientsPerShard := (totalClients + numShards - 1) / numShards
	if clientsPerShard == 0 {
		clientsPerShard = 1
	}

	shard := (id-1)/clientsPerShard + 1

	if shard > numShards {
		shard = numShards
	}
	if shard < 1 {
		shard = 1
	}

	return shard
}

// ResetToRangePartitioning removes custom mapping and reverts to range-based partitioning
func ResetToRangePartitioning() error {
	if err := os.Remove(MappingFile); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to remove mapping file: %v", err)
	}
	return nil
}
