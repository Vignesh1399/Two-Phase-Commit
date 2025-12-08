package benchmark

import (
	"encoding/csv"
	"fmt"
	"math/rand"
	"os"
	"paxos/reshard"
	"strconv"
	"sync"
	"time"
)

// WorkloadConfig defines parameters for workload generation
type WorkloadConfig struct {
	TotalTransactions int     // Total number of transactions to generate
	ReadOnlyPercent   int     // Percentage of read-only transactions (0-100)
	CrossShardPercent int     // Percentage of cross-shard transactions (0-100)
	HotspotSize       int     // Number of "hot" client IDs (frequently accessed)
	HotspotPercent    float64 // Probability (0-1) of accessing hot clients (skewness)
	NumClients        int     // Total number of client IDs to use
	NumShards         int     // Number of shards in the system
	OutputFile        string  // Output CSV file path
}

// GenerateWorkload creates a benchmark workload CSV file based on the configuration
func GenerateWorkload(config WorkloadConfig) error {
	// Validate configuration
	if config.ReadOnlyPercent < 0 || config.ReadOnlyPercent > 100 {
		return fmt.Errorf("ReadOnlyPercent must be between 0 and 100")
	}
	if config.CrossShardPercent < 0 || config.CrossShardPercent > 100 {
		return fmt.Errorf("CrossShardPercent must be between 0 and 100")
	}
	if config.HotspotPercent < 0 || config.HotspotPercent > 1 {
		return fmt.Errorf("HotspotPercent must be between 0 and 1")
	}
	if config.HotspotSize < 1 || config.HotspotSize > config.NumClients {
		return fmt.Errorf("HotspotSize must be between 1 and NumClients")
	}
	if config.NumClients < 1 {
		return fmt.Errorf("NumClients must be at least 1")
	}
	if config.NumShards < 1 {
		return fmt.Errorf("NumShards must be at least 1")
	}

	// Create output file
	file, err := os.Create(config.OutputFile)
	if err != nil {
		return fmt.Errorf("failed to create file: %v", err)
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	// Write header
	headerRow := []string{"SetID", "Command", "LiveNodes"}
	if err := writer.Write(headerRow); err != nil {
		return fmt.Errorf("failed to write header: %v", err)
	}

	// Determine hot and cold client sets based on HotspotSize
	hotClients := make([]int, config.HotspotSize)
	for i := 0; i < config.HotspotSize; i++ {
		hotClients[i] = i + 1
	}

	coldClients := make([]int, 0)
	for i := config.HotspotSize + 1; i <= config.NumClients; i++ {
		coldClients = append(coldClients, i)
	}

	// Calculate clients per shard for cross-shard determination
	clientsPerShard := (config.NumClients + config.NumShards - 1) / config.NumShards

	// Mutex for protecting CSV writes
	var writeMu sync.Mutex
	var wg sync.WaitGroup

	// Generate transactions in parallel using goroutines
	for i := 0; i < config.TotalTransactions; i++ {
		wg.Add(1)
		go func(txIndex int) {
			defer wg.Done()

			// Each goroutine has its own random source to avoid contention
			r := rand.New(rand.NewSource(time.Now().UnixNano() + int64(txIndex)))

			var record []string

			// First decide: cross-shard or intra-shard
			isCrossShard := r.Intn(100) < config.CrossShardPercent

			if isCrossShard {
				// Cross-shard transactions are always writes (need two clients in different shards)
				fromClientID := selectClient(r, hotClients, coldClients, config.HotspotPercent)
				toClientID := selectCrossShardClient(r, fromClientID, config.NumClients, config.NumShards, clientsPerShard)
				amount := r.Intn(10) + 1
				record = []string{"1", fmt.Sprintf("(%d,%d,%d)", fromClientID, toClientID, amount), ""}
			} else {
				// Intra-shard: can be read-only or write
				isReadOnly := r.Intn(100) < config.ReadOnlyPercent

				if isReadOnly {
					// Generate read transaction: (clientID)
					clientID := selectClient(r, hotClients, coldClients, config.HotspotPercent)
					record = []string{"1", fmt.Sprintf("(%d)", clientID), ""}
				} else {
					// Generate intra-shard write transaction: (fromClientID, toClientID, amount)
					fromClientID := selectClient(r, hotClients, coldClients, config.HotspotPercent)
					toClientID := selectSameShardClient(r, fromClientID, config.NumClients, config.NumShards, clientsPerShard, hotClients, coldClients, config.HotspotPercent)
					amount := r.Intn(10) + 1
					record = []string{"1", fmt.Sprintf("(%d,%d,%d)", fromClientID, toClientID, amount), ""}
				}
			}

			// Lock and write to file
			writeMu.Lock()
			writer.Write(record)
			writeMu.Unlock()
		}(i)
	}

	// Wait for all goroutines to complete
	wg.Wait()

	return nil
}

// selectClient chooses a client ID based on hotspot percentage
// hotspotPercent: probability (0-1) of selecting from hot clients
func selectClient(r *rand.Rand, hotClients, coldClients []int, hotspotPercent float64) int {
	if len(coldClients) == 0 {
		// Only hot clients available
		return hotClients[r.Intn(len(hotClients))]
	}

	// Use hotspotPercent directly as probability of selecting hot client
	if r.Float64() < hotspotPercent {
		return hotClients[r.Intn(len(hotClients))]
	}
	return coldClients[r.Intn(len(coldClients))]
}

// getShardForClient returns the shard ID for a given client
// First tries to use shard mappings from data/shard_mapping.json if the client exists in it
// Falls back to range-based partitioning using the generator's own parameters
func getShardForClient(clientID, numShards, clientsPerShard int) int {
	// Try using the shard mapping file first (if it exists from resharding)
	clientIDStr := strconv.Itoa(clientID)

	// Check if mapping file exists and if this client has a custom mapping
	mapping, err := reshard.LoadMapping()
	if err == nil && mapping.MappingType == "custom" {
		// Check if this specific client is in the custom mapping
		if shardIdx, exists := mapping.ClientToShard[clientIDStr]; exists {
			// Client is in the mapping, use it (convert from 0-indexed to 1-indexed)
			mappedShard := shardIdx + 1
			if mappedShard >= 1 && mappedShard <= numShards {
				return mappedShard
			}
		}
	}

	// Fallback: use the generator's own range-based partitioning logic
	// This uses the generator's clientsPerShard parameter, NOT the global config
	shard := (clientID-1)/clientsPerShard + 1
	if shard > numShards {
		shard = numShards
	}
	if shard < 1 {
		shard = 1
	}
	return shard
}

// selectCrossShardClient selects a client from a different shard
func selectCrossShardClient(r *rand.Rand, fromClientID, numClients, numShards, clientsPerShard int) int {
	fromShard := getShardForClient(fromClientID, numShards, clientsPerShard)

	// Try to find a client in a different shard
	maxAttempts := 10
	for attempt := 0; attempt < maxAttempts; attempt++ {
		candidateID := r.Intn(numClients) + 1
		candidateShard := getShardForClient(candidateID, numShards, clientsPerShard)

		if candidateShard != fromShard && candidateID != fromClientID {
			return candidateID
		}
	}

	// Fallback: deterministically find any client in a different shard
	// Iterate through all clients to find one in a different shard
	for clientID := 1; clientID <= numClients; clientID++ {
		if clientID == fromClientID {
			continue
		}
		clientShard := getShardForClient(clientID, numShards, clientsPerShard)
		if clientShard != fromShard {
			return clientID
		}
	}

	// Last resort: return a different client (shouldn't happen unless all clients in same shard)
	if fromClientID == 1 {
		return 2
	}
	return 1
}

// selectSameShardClient selects a client from the same shard
func selectSameShardClient(r *rand.Rand, fromClientID, numClients, numShards, clientsPerShard int, hotClients, coldClients []int, hotspotPercent float64) int {
	fromShard := getShardForClient(fromClientID, numShards, clientsPerShard)

	// Build list of clients in the same shard by checking each client's actual shard assignment
	// This respects resharding mappings instead of assuming range-based boundaries
	sameShardClients := make([]int, 0)
	for clientID := 1; clientID <= numClients; clientID++ {
		if clientID == fromClientID {
			continue
		}
		clientShard := getShardForClient(clientID, numShards, clientsPerShard)
		if clientShard == fromShard {
			sameShardClients = append(sameShardClients, clientID)
		}
	}

	if len(sameShardClients) == 0 {
		// Only one client in shard, return a different client
		if fromClientID == 1 {
			return 2
		}
		return 1
	}

	// Apply hotspot percentage within the shard
	// Filter hot and cold clients that are in the same shard
	sameShardHot := make([]int, 0)
	sameShardCold := make([]int, 0)

	for _, client := range sameShardClients {
		isHot := false
		for _, hot := range hotClients {
			if client == hot {
				isHot = true
				break
			}
		}
		if isHot {
			sameShardHot = append(sameShardHot, client)
		} else {
			sameShardCold = append(sameShardCold, client)
		}
	}

	// Select based on hotspot percentage
	if len(sameShardHot) > 0 && len(sameShardCold) > 0 {
		if r.Float64() < hotspotPercent {
			return sameShardHot[r.Intn(len(sameShardHot))]
		}
		return sameShardCold[r.Intn(len(sameShardCold))]
	} else if len(sameShardHot) > 0 {
		return sameShardHot[r.Intn(len(sameShardHot))]
	} else if len(sameShardCold) > 0 {
		return sameShardCold[r.Intn(len(sameShardCold))]
	}

	// Fallback: return any client from same shard
	return sameShardClients[r.Intn(len(sameShardClients))]
}
