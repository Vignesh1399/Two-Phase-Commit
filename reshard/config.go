package reshard

import "sync"

// Config holds configuration for the resharding system
type Config struct {
	TotalClients    int // Total number of clients in the system (default: 9000)
	NumShards       int // Number of shards (can be overridden at runtime)
	NodesPerCluster int // Number of nodes per cluster/shard
}

var (
	configMu     sync.RWMutex
	globalConfig *Config
)

// InitializeConfig sets up the resharding configuration
// This should be called once at startup from client main
func InitializeConfig(totalClients, numShards, nodesPerCluster int) {
	configMu.Lock()
	defer configMu.Unlock()

	globalConfig = &Config{
		TotalClients:    totalClients,
		NumShards:       numShards,
		NodesPerCluster: nodesPerCluster,
	}
}

// GetConfig returns the current configuration (thread-safe)
func GetConfig() *Config {
	configMu.RLock()
	defer configMu.RUnlock()

	if globalConfig == nil {
		// Return default config if not initialized
		return &Config{
			TotalClients:    9000,
			NumShards:       3,
			NodesPerCluster: 3,
		}
	}

	// Return a copy to prevent external modifications
	return &Config{
		TotalClients:    globalConfig.TotalClients,
		NumShards:       globalConfig.NumShards,
		NodesPerCluster: globalConfig.NodesPerCluster,
	}
}

// getTotalClients returns the configured total number of clients
func getTotalClients() int {
	return GetConfig().TotalClients
}
