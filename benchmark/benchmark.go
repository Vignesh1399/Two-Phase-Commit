package benchmark

import (
	"context"
	"encoding/csv"
	"fmt"
	"log"
	"os"
	pb "paxos/proto"
	"paxos/reshard"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// BenchmarkTransaction represents a transaction for benchmarking
type BenchmarkTransaction struct {
	FromID string
	ToID   string
	Amount int64
	OpType pb.OpType
}

// BenchmarkResults holds the results of a benchmark run
type BenchmarkResults struct {
	TestDuration           time.Duration
	CompletedRequests      int64
	TotalSubmitted         int64
	SuccessfulTransactions int64
	FailedTransactions     int64
	AverageLatency         time.Duration
	Throughput             float64
	Latencies              []time.Duration
}

var timestampCounter int64

var (
	shardLeaders   map[int]string
	shardLeadersMu sync.RWMutex

	benchmarkClients   map[string]bool
	benchmarkClientsMu sync.RWMutex
)

func getUniqueTimestamp() int64 {
	return atomic.AddInt64(&timestampCounter, 1)
}

// updateShardLeaderFromReply updates the shard leader information based on the reply
func updateShardLeaderFromReply(reply *pb.ClientReply, numShards int, nodesPerCluster int) {
	if reply == nil || reply.BallotNumber == nil {
		return
	}

	processID := reply.BallotNumber.ProcessId
	if processID == 0 {
		return
	}

	leaderAddr := fmt.Sprintf("localhost:%d", processID)

	// Determine shard based on port ranges
	// Each shard uses ports: 50100+shard*100+1 to 50100+shard*100+nodesPerCluster
	var shardID int
	shardID = 0
	for shard := 1; shard <= numShards; shard++ {
		basePort := int64(50100 + (shard-1)*100)
		minPort := basePort + 1
		maxPort := basePort + int64(nodesPerCluster)
		if processID >= minPort && processID <= maxPort {
			shardID = shard
			break
		}
	}
	if shardID == 0 {
		return
	}

	shardLeadersMu.Lock()
	defer shardLeadersMu.Unlock()

	if shardLeaders[shardID] != leaderAddr {
		log.Printf("Benchmark: Updating Leader for Shard %d: %s -> %s", shardID, shardLeaders[shardID], leaderAddr)
		shardLeaders[shardID] = leaderAddr
	}
}

// ParseCSV reads transactions from a CSV file
func ParseCSV(csvPath string) ([]BenchmarkTransaction, error) {
	file, err := os.Open(csvPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open CSV file: %v", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("failed to read CSV file: %v", err)
	}

	var transactions []BenchmarkTransaction
	for i, record := range records {
		if i == 0 {
			continue // Skip header
		}
		if len(record) < 2 {
			continue
		}

		cmdString := strings.TrimSpace(record[1])
		if cmdString == "" {
			continue
		}

		tx, err := parseTransaction(cmdString)
		if err != nil {
			log.Printf("Failed to parse transaction at row %d: %v", i+1, err)
			continue
		}
		transactions = append(transactions, tx)
	}

	return transactions, nil
}

func parseTransaction(cmdString string) (BenchmarkTransaction, error) {
	cmdString = strings.TrimSpace(cmdString)
	inner := strings.Trim(cmdString, "()")
	parts := strings.Split(inner, ",")

	if len(parts) == 1 {
		// Read: (Sender)
		return BenchmarkTransaction{
			FromID: strings.TrimSpace(parts[0]),
			OpType: pb.OpType_READ,
		}, nil
	} else if len(parts) == 3 {
		// Transfer: (Sender, Receiver, Amount)
		amt, err := strconv.Atoi(strings.TrimSpace(parts[2]))
		if err != nil {
			return BenchmarkTransaction{}, fmt.Errorf("invalid amount: %v", err)
		}
		return BenchmarkTransaction{
			FromID: strings.TrimSpace(parts[0]),
			ToID:   strings.TrimSpace(parts[1]),
			Amount: int64(amt),
			OpType: pb.OpType_TRANSFER,
		}, nil
	}

	return BenchmarkTransaction{}, fmt.Errorf("unknown transaction format: %s", cmdString)
}

// ResponseListener interface for benchmark
type ResponseListener interface {
	Register(clientId string, timestamp int64) chan *pb.ClientReply
	Deregister(clientId string, timestamp int64)
}

func broadcastToShard(
	ctx context.Context,
	request *pb.ClientRequest,
	shardID int,
	nodesPerCluster int,
	nodeClients map[string]pb.PaxosClient,
	connMu *sync.Mutex,
) error {
	basePort := 50100 + (shardID-1)*100
	var wg sync.WaitGroup
	var anySuccess int32

	for i := 1; i <= nodesPerCluster; i++ {
		port := basePort + i
		addr := fmt.Sprintf("localhost:%d", port)

		wg.Add(1)
		go func(address string) {
			defer wg.Done()
			connMu.Lock()
			client, ok := nodeClients[address]
			connMu.Unlock()

			if !ok {
				return
			}

			// Use a short timeout for broadcast
			reqCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()

			_, err := client.Request(reqCtx, request)
			if err == nil {
				atomic.StoreInt32(&anySuccess, 1)
			}
		}(addr)
	}

	wg.Wait()

	if atomic.LoadInt32(&anySuccess) == 1 {
		return nil
	}
	return fmt.Errorf("failed to broadcast to any node in shard %d", shardID)
}

// RunBenchmark executes a performance benchmark
func RunBenchmark(
	csvPath string,
	nodes []string,
	numShards int,
	nodesPerCluster int,
	testDuration time.Duration,
	listenerAddress string,
	listener ResponseListener,
	nodeClients map[string]pb.PaxosClient, // Pre-established clients
	connMu *sync.Mutex, // Mutex for accessing nodeClients
) (*BenchmarkResults, error) {

	// Initialize timestamp counter
	atomic.StoreInt64(&timestampCounter, time.Now().UnixNano())

	// Load transactions from CSV
	transactions, err := ParseCSV(csvPath)
	if err != nil {
		return nil, fmt.Errorf("failed to parse CSV: %v", err)
	}

	if len(transactions) == 0 {
		return nil, fmt.Errorf("no valid transactions found in CSV file")
	}

	log.Printf("Loaded %d transactions from CSV", len(transactions))

	benchmarkClientsMu.Lock()
	benchmarkClients = make(map[string]bool)
	for _, tx := range transactions {
		if tx.FromID != "" {
			benchmarkClients[tx.FromID] = true
		}
		if tx.ToID != "" {
			benchmarkClients[tx.ToID] = true
		}
	}
	benchmarkClientsMu.Unlock()
	log.Printf("Tracking %d unique clients for PrintDB", len(benchmarkClients))

	// Initialize transaction tracker for resharding
	if err := reshard.InitializeTracker(); err != nil {
		log.Printf("Warning: Failed to initialize transaction tracker: %v", err)
	}

	// Initialize shard leaders
	shardLeaders = make(map[int]string)
	for shard := 1; shard <= numShards; shard++ {
		basePort := 50100 + (shard-1)*100
		shardLeaders[shard] = fmt.Sprintf("localhost:%d", basePort+1)
	}

	// Metrics tracking
	var metricsMu sync.Mutex
	var latencies []time.Duration
	var totalTransactions int64
	var successfulTransactions int64
	var failedTransactions int64
	var completedRequests int64
	startTime := time.Now()

	// Create context with timeout for test duration
	testCtx, testCancel := context.WithTimeout(context.Background(), testDuration)
	defer testCancel()

	var wg sync.WaitGroup

	log.Printf("Starting benchmark test for %v...", testDuration)

	// Continuously submit transactions cycling through the list
	var txIndex int64 = 0

	for {
		// Check if test duration has expired
		select {
		case <-testCtx.Done():
			log.Printf("Test duration expired, stopping new transaction submissions...")
			goto DONE
		default:
		}

		// Cycle through transactions
		currentIndex := atomic.AddInt64(&txIndex, 1)
		tx := transactions[int(currentIndex-1)%len(transactions)]

		// Launch goroutine for this transaction
		wg.Add(1)
		go func(tx BenchmarkTransaction, txNum int64) {
			defer wg.Done()

			txStartTime := time.Now()
			timestamp := getUniqueTimestamp()

			// Register with listener to receive the result
			replyCh := listener.Register(tx.FromID, timestamp)

			// Submit transaction
			var txErr error
			var txSuccess bool
			var txCompleted bool

			// Try to submit the transaction to the appropriate shard
			shardID := getShardID(tx.FromID, numShards)

			// Get current leader from the map
			shardLeadersMu.RLock()
			leaderAddr := shardLeaders[shardID]
			shardLeadersMu.RUnlock()

			// Get client from pre-established clients map
			connMu.Lock()
			client, ok := nodeClients[leaderAddr]
			connMu.Unlock()

			if !ok {
				txErr = fmt.Errorf("no client for %s", leaderAddr)
				listener.Deregister(tx.FromID, timestamp)
			} else {
				requestCtx, requestCancel := context.WithTimeout(context.Background(), 400*time.Millisecond)

				request := &pb.ClientRequest{
					Transaction: &pb.Transaction{
						FromClientId: tx.FromID,
						ToClientId:   tx.ToID,
						Amount:       tx.Amount,
						Op:           tx.OpType,
					},
					Timestamp:    timestamp,
					ClientId:     tx.FromID,
					ReplyAddress: listenerAddress,
				}
				_, txErr = client.Request(requestCtx, request)
				requestCancel()

				// Log transaction for resharding analysis
				if txErr == nil {
					opTypeStr := "READ"
					if tx.OpType == pb.OpType_TRANSFER {
						opTypeStr = "TRANSFER"
					}
					reshard.LogRequest(tx.FromID, tx.ToID, tx.Amount, opTypeStr)
				}

				if txErr != nil {
					// Leader failed, try broadcasting to all nodes in the shard
					// log.Printf("[WARN] Leader request failed, broadcasting to shard %d: %v", shardID, txErr)
					broadcastCtx, broadcastCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
					txErr = broadcastToShard(broadcastCtx, request, shardID, nodesPerCluster, nodeClients, connMu)
					broadcastCancel()
				}

				if txErr != nil {
					// Request failed to send
					log.Printf("[ERROR] Request failed to send: %v", txErr)
					listener.Deregister(tx.FromID, timestamp)
				} else {
					select {
					case reply := <-replyCh:
						// Got reply from listener - this is the actual transaction result
						txSuccess = reply.GetResult() || reply.GetValue() == "Failure: Insufficient funds"
						if !txSuccess {
							//log.Printf("[WARN] Transaction marked as failed by server")
							txErr = fmt.Errorf("transaction failed")
						}
						// Update shard leader information from the reply
						updateShardLeaderFromReply(reply, numShards, nodesPerCluster)
					case <-testCtx.Done():
						// log.Printf("Test duration expired, stopping new transaction submissions...")
						return
					}
					listener.Deregister(tx.FromID, timestamp)
				}
			}

			// Check if transaction completed within test duration
			txEndTime := time.Now()
			if txEndTime.Before(startTime.Add(testDuration)) {
				txCompleted = true
			}

			latency := txEndTime.Sub(txStartTime)

			// Update metrics
			metricsMu.Lock()
			totalTransactions++
			if txErr == nil && txSuccess {
				if txCompleted {
					completedRequests++
					latencies = append(latencies, latency)
				}
				successfulTransactions++
			} else {
				failedTransactions++
			}
			metricsMu.Unlock()
		}(tx, currentIndex)

		// Small delay to avoid overwhelming the system
		time.Sleep(1 * time.Millisecond)
	}

DONE:
	// Wait for test duration to expire
	// The `testCtx.Done()` is already handled by the `goto DONE` in the loop.
	// We just need to wait for in-flight transactions.
	endTime := time.Now()
	totalDuration := endTime.Sub(startTime)
	log.Printf("Test duration expired. Waiting for in-flight transactions to complete...")

	// Give some time for in-flight transactions to complete
	time.Sleep(2 * time.Second)

	// Wait for all goroutines to finish
	wg.Wait()

	metricsMu.Lock()
	defer metricsMu.Unlock()

	// Calculate average latency
	var avgLatency time.Duration
	if len(latencies) > 0 {
		var totalLatency time.Duration
		for _, lat := range latencies {
			totalLatency += lat
		}
		avgLatency = totalLatency / time.Duration(len(latencies))
	}

	// Calculate throughput (transactions per second)
	var throughput float64
	if totalDuration.Seconds() > 0 {
		throughput = float64(completedRequests) / totalDuration.Seconds()
	}

	return &BenchmarkResults{
		TestDuration:           testDuration,
		CompletedRequests:      completedRequests,
		TotalSubmitted:         totalTransactions,
		SuccessfulTransactions: successfulTransactions,
		FailedTransactions:     failedTransactions,
		AverageLatency:         avgLatency,
		Throughput:             throughput,
		Latencies:              latencies,
	}, nil
}

// PrintResults displays benchmark results
func PrintResults(results *BenchmarkResults) {
	fmt.Println("\n" + strings.Repeat("=", 60))
	fmt.Println("BENCHMARK RESULTS")
	fmt.Println(strings.Repeat("=", 60))
	fmt.Printf("Test Duration:          %v\n", results.TestDuration)
	fmt.Printf("Completed Requests:     %d\n", results.CompletedRequests)
	fmt.Printf("Total Submitted:        %d\n", results.TotalSubmitted)
	fmt.Printf("Successful:             %d\n", results.SuccessfulTransactions)
	fmt.Printf("Failed:                 %d\n", results.FailedTransactions)
	if len(results.Latencies) > 0 {
		fmt.Printf("Average Latency:        %v\n", results.AverageLatency)
	} else {
		fmt.Printf("Average Latency:        N/A (no successful transactions)\n")
	}
	fmt.Printf("Throughput:             %.2f requests/second\n", results.Throughput)
	fmt.Println(strings.Repeat("=", 60))
}

func getShardID(clientID string, numShards int) int {
	// Use resharded mapping if available, otherwise falls back to range-based
	return reshard.GetShardForClient(clientID, numShards)
}

// GetShardLeaders returns a copy of the current shard leaders map
func GetShardLeaders() map[int]string {
	shardLeadersMu.RLock()
	defer shardLeadersMu.RUnlock()
	result := make(map[int]string)
	for k, v := range shardLeaders {
		result[k] = v
	}
	return result
}

func GetBenchmarkClients() []string {
	benchmarkClientsMu.RLock()
	defer benchmarkClientsMu.RUnlock()
	result := make([]string, 0, len(benchmarkClients))
	for clientId := range benchmarkClients {
		result = append(result, clientId)
	}
	return result
}

func ClearBenchmarkClients() {
	benchmarkClientsMu.Lock()
	defer benchmarkClientsMu.Unlock()
	benchmarkClients = make(map[string]bool)
}
