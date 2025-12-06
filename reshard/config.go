package reshard

import "sync"

// Config holds configuration for the resharding system
type Config struct {
	TotalClients    int
	NumShards       int
	NodesPerCluster int
}

var (
	configMu     sync.RWMutex
	globalConfig *Config
)

// InitializeConfig sets up the resharding configuration
// This is called once at startup from client main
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
		return &Config{
			TotalClients:    9000,
			NumShards:       3,
			NodesPerCluster: 3,
		}
	}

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
