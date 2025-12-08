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
	TotalTransactions int
	ReadOnlyPercent   int
	CrossShardPercent int
	HotspotSize       int
	HotspotPercent    float64
	NumClients        int
	NumShards         int
	OutputFile        string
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

	file, err := os.Create(config.OutputFile)
	if err != nil {
		return fmt.Errorf("failed to create file: %v", err)
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	headerRow := []string{"SetID", "Command", "LiveNodes"}
	if err := writer.Write(headerRow); err != nil {
		return fmt.Errorf("failed to write header: %v", err)
	}

	allClients := make([]int, config.NumClients)
	for i := 0; i < config.NumClients; i++ {
		allClients[i] = i + 1
	}

	initRand := rand.New(rand.NewSource(time.Now().UnixNano()))
	for i := len(allClients) - 1; i > 0; i-- {
		j := initRand.Intn(i + 1)
		allClients[i], allClients[j] = allClients[j], allClients[i]
	}

	hotClients := make([]int, config.HotspotSize)
	copy(hotClients, allClients[:config.HotspotSize])

	coldClients := make([]int, len(allClients)-config.HotspotSize)
	copy(coldClients, allClients[config.HotspotSize:])

	clientsPerShard := (config.NumClients + config.NumShards - 1) / config.NumShards

	var writeMu sync.Mutex
	var wg sync.WaitGroup

	for i := 0; i < config.TotalTransactions; i++ {
		wg.Add(1)
		go func(txIndex int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(time.Now().UnixNano() + int64(txIndex)))

			var record []string

			isCrossShard := r.Intn(100) < config.CrossShardPercent

			if isCrossShard {
				fromClientID := selectClient(r, hotClients, coldClients, config.HotspotPercent)
				toClientID := selectCrossShardClient(r, fromClientID, config.NumClients, config.NumShards, clientsPerShard, hotClients, coldClients, config.HotspotPercent)
				amount := r.Intn(10) + 1
				record = []string{"1", fmt.Sprintf("(%d,%d,%d)", fromClientID, toClientID, amount), ""}
			} else {
				isReadOnly := r.Intn(100) < config.ReadOnlyPercent
				if isReadOnly {
					clientID := selectClient(r, hotClients, coldClients, config.HotspotPercent)
					record = []string{"1", fmt.Sprintf("(%d)", clientID), ""}
				} else {
					fromClientID := selectClient(r, hotClients, coldClients, config.HotspotPercent)
					toClientID := selectSameShardClient(r, fromClientID, config.NumClients, config.NumShards, clientsPerShard, hotClients, coldClients, config.HotspotPercent)
					amount := r.Intn(10) + 1
					record = []string{"1", fmt.Sprintf("(%d,%d,%d)", fromClientID, toClientID, amount), ""}
				}
			}

			writeMu.Lock()
			writer.Write(record)
			writeMu.Unlock()
		}(i)
	}

	wg.Wait()

	return nil
}

// selectClient chooses a client ID based on hotspot percentage
// hotspotPercent: probability (0-1) of selecting from hot clients
func selectClient(r *rand.Rand, hotClients, coldClients []int, hotspotPercent float64) int {
	if len(coldClients) == 0 {
		return hotClients[r.Intn(len(hotClients))]
	}

	if r.Float64() < hotspotPercent {
		return hotClients[r.Intn(len(hotClients))]
	}
	return coldClients[r.Intn(len(coldClients))]
}

func getShardForClient(clientID, numShards, clientsPerShard int) int {
	clientIDStr := strconv.Itoa(clientID)

	mapping, err := reshard.LoadMapping()
	if err == nil && mapping.MappingType == "custom" {
		if shardIdx, exists := mapping.ClientToShard[clientIDStr]; exists {
			mappedShard := shardIdx + 1
			if mappedShard >= 1 && mappedShard <= numShards {
				return mappedShard
			}
		}
	}

	shard := (clientID-1)/clientsPerShard + 1
	if shard > numShards {
		shard = numShards
	}
	if shard < 1 {
		shard = 1
	}
	return shard
}

func selectCrossShardClient(r *rand.Rand, fromClientID, numClients, numShards, clientsPerShard int, hotClients, coldClients []int, hotspotPercent float64) int {
	fromShard := getShardForClient(fromClientID, numShards, clientsPerShard)

	if numShards <= 1 {
		if fromClientID == 1 {
			return 2
		}
		return 1
	}

	hotSet := make(map[int]bool, len(hotClients))
	for _, hot := range hotClients {
		hotSet[hot] = true
	}

	mapping, err := reshard.LoadMapping()
	if err == nil && mapping.MappingType == "custom" && len(mapping.ClientToShard) > 0 {
		shardToHotClients := make(map[int][]int)
		shardToColdClients := make(map[int][]int)

		for clientIDStr, shardIdx := range mapping.ClientToShard {
			clientID, err := strconv.Atoi(clientIDStr)
			if err != nil {
				continue
			}
			shard := shardIdx + 1
			if shard == fromShard {
				continue
			}
			if hotSet[clientID] {
				shardToHotClients[shard] = append(shardToHotClients[shard], clientID)
			} else {
				shardToColdClients[shard] = append(shardToColdClients[shard], clientID)
			}
		}

		var differentShards []int
		for shard := range shardToHotClients {
			differentShards = append(differentShards, shard)
		}
		for shard := range shardToColdClients {
			found := false
			for _, s := range differentShards {
				if s == shard {
					found = true
					break
				}
			}
			if !found {
				differentShards = append(differentShards, shard)
			}
		}

		if len(differentShards) > 0 {
			toShard := differentShards[r.Intn(len(differentShards))]

			hotInShard := shardToHotClients[toShard]
			coldInShard := shardToColdClients[toShard]

			if len(hotInShard) > 0 && len(coldInShard) > 0 {
				if r.Float64() < hotspotPercent {
					return hotInShard[r.Intn(len(hotInShard))]
				}
				return coldInShard[r.Intn(len(coldInShard))]
			} else if len(hotInShard) > 0 {
				return hotInShard[r.Intn(len(hotInShard))]
			} else if len(coldInShard) > 0 {
				return coldInShard[r.Intn(len(coldInShard))]
			}
		}
	}

	toShard := fromShard
	for toShard == fromShard {
		toShard = r.Intn(numShards) + 1
	}

	shardStart := (toShard-1)*clientsPerShard + 1
	shardEnd := toShard * clientsPerShard
	if shardEnd > numClients {
		shardEnd = numClients
	}
	if shardStart > numClients {
		shardStart = numClients
	}

	var hotInShard, coldInShard []int
	for clientID := shardStart; clientID <= shardEnd; clientID++ {
		if clientID == fromClientID {
			continue
		}
		if hotSet[clientID] {
			hotInShard = append(hotInShard, clientID)
		} else {
			coldInShard = append(coldInShard, clientID)
		}
	}

	if len(hotInShard) > 0 && len(coldInShard) > 0 {
		if r.Float64() < hotspotPercent {
			return hotInShard[r.Intn(len(hotInShard))]
		}
		return coldInShard[r.Intn(len(coldInShard))]
	} else if len(hotInShard) > 0 {
		return hotInShard[r.Intn(len(hotInShard))]
	} else if len(coldInShard) > 0 {
		return coldInShard[r.Intn(len(coldInShard))]
	}

	if fromClientID == 1 {
		return 2
	}
	return 1
}

func selectSameShardClient(r *rand.Rand, fromClientID, numClients, numShards, clientsPerShard int, hotClients, coldClients []int, hotspotPercent float64) int {
	fromShard := getShardForClient(fromClientID, numShards, clientsPerShard)
	hotSet := make(map[int]bool, len(hotClients))
	for _, hot := range hotClients {
		hotSet[hot] = true
	}

	mapping, err := reshard.LoadMapping()
	if err == nil && mapping.MappingType == "custom" && len(mapping.ClientToShard) > 0 {
		var sameShardHot, sameShardCold []int

		for clientIDStr, shardIdx := range mapping.ClientToShard {
			clientID, err := strconv.Atoi(clientIDStr)
			if err != nil {
				continue
			}
			shard := shardIdx + 1
			if shard != fromShard || clientID == fromClientID {
				continue
			}
			if hotSet[clientID] {
				sameShardHot = append(sameShardHot, clientID)
			} else {
				sameShardCold = append(sameShardCold, clientID)
			}
		}

		if len(sameShardHot) > 0 || len(sameShardCold) > 0 {
			if len(sameShardHot) > 0 && len(sameShardCold) > 0 {
				if r.Float64() < hotspotPercent {
					return sameShardHot[r.Intn(len(sameShardHot))]
				}
				return sameShardCold[r.Intn(len(sameShardCold))]
			} else if len(sameShardHot) > 0 {
				return sameShardHot[r.Intn(len(sameShardHot))]
			} else {
				return sameShardCold[r.Intn(len(sameShardCold))]
			}
		}
	}

	shardStart := (fromShard-1)*clientsPerShard + 1
	shardEnd := fromShard * clientsPerShard
	if shardEnd > numClients {
		shardEnd = numClients
	}
	if shardStart > numClients {
		shardStart = numClients
	}

	var sameShardHot, sameShardCold []int
	for clientID := shardStart; clientID <= shardEnd; clientID++ {
		if clientID == fromClientID {
			continue
		}
		if hotSet[clientID] {
			sameShardHot = append(sameShardHot, clientID)
		} else {
			sameShardCold = append(sameShardCold, clientID)
		}
	}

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

	if fromClientID == 1 {
		return 2
	}
	return 1
}
