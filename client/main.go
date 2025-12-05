package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"paxos/benchmark"
	"paxos/proto"
	"paxos/reshard"
	"paxos/utils"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
)

type Client struct {
	id      string
	timeout time.Duration
}

type CommandType int

const (
	CmdTransaction CommandType = iota
	CmdFailNode
	CmdRecoverNode
)

type Command struct {
	Type CommandType

	TxInfo TransactionInfo

	NodeID string // "n1", "n2"
}

type TransactionInfo struct {
	fromId           string
	toId             string
	amount           int64
	opType           proto.OpType
	consistencyLevel proto.ConsistencyLevel
}

type TransactionSet struct {
	id        string
	commands  []Command
	liveNodes []string // e.g., ["n1", "n2", "n3"]
}

var (
	shardLeaders   map[int]string
	shardLeadersMu sync.RWMutex

	connMu      sync.Mutex
	nodeConns   map[string]*grpc.ClientConn
	nodeClients map[string]proto.PaxosClient

	listener        *ResponseListener
	listenerAddress string

	timestampCounter int64
	nodesPerCluster  int // Number of nodes per cluster
	numShards        int // Number of shards
)

func initShardLeaders() {
	shardLeaders = make(map[int]string)
	for shard := 1; shard <= numShards; shard++ {
		basePort := 50100 + (shard-1)*100
		shardLeaders[shard] = fmt.Sprintf("localhost:%d", basePort+1)
	}
}

func getShardID(clientID string) int {
	// Use resharded mapping if available, otherwise falls back to range-based
	return reshard.GetShardForClient(clientID, numShards)
}

func getLeaderForClient(clientID string) string {
	shardID := getShardID(clientID)
	shardLeadersMu.RLock()
	defer shardLeadersMu.RUnlock()
	if leader, ok := shardLeaders[shardID]; ok {
		return leader
	}
	return "localhost:50101"
}

func updateShardLeaderFromReply(reply *proto.ClientReply) {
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
		log.Printf("Updating Leader for Shard %d: %s -> %s", shardID, shardLeaders[shardID], leaderAddr)
		shardLeaders[shardID] = leaderAddr
	}
}

func getAllNodes() []string {
	var nodes []string
	for shard := 1; shard <= numShards; shard++ {
		basePort := 50100 + (shard-1)*100
		for i := 1; i <= nodesPerCluster; i++ {
			nodes = append(nodes, fmt.Sprintf("localhost:%d", basePort+i))
		}
	}
	return nodes
}

func getNodes(cluster int) []string {
	var nodes []string
	basePort := 50000 + cluster*100
	for i := 1; i <= nodesPerCluster; i++ {
		nodes = append(nodes, fmt.Sprintf("localhost:%d", basePort+i))
	}
	return nodes
}

func getNodeAddress(nodeName string) string {
	nodeNumStr := strings.TrimPrefix(nodeName, "n")
	nodeNum, err := strconv.Atoi(nodeNumStr)
	if err != nil {
		return ""
	}

	// Calculate which cluster and position within cluster
	// Node numbering: n1, n2, ..., n(nodesPerCluster) = Shard 1
	// n(nodesPerCluster+1), ..., n(2*nodesPerCluster) = Shard 2
	// etc.
	shard := (nodeNum - 1) / nodesPerCluster
	positionInCluster := ((nodeNum - 1) % nodesPerCluster) + 1

	if shard < 0 || shard >= numShards {
		return ""
	}

	basePort := 50000 + (shard+1)*100
	port := basePort + positionInCluster
	return fmt.Sprintf("localhost:%d", port)
}

func getPaxosClientForNode(node string) (proto.PaxosClient, error) {
	if node == "" {
		return nil, fmt.Errorf("node address is empty")
	}
	connMu.Lock()
	defer connMu.Unlock()
	if nodeClients == nil {
		nodeClients = make(map[string]proto.PaxosClient)
	}
	if nodeConns == nil {
		nodeConns = make(map[string]*grpc.ClientConn)
	}
	if client, ok := nodeClients[node]; ok {
		return client, nil
	}
	conn, err := utils.Connect(node)
	if err != nil {
		return nil, err
	}
	nodeConns[node] = conn
	client := proto.NewPaxosClient(conn)
	nodeClients[node] = client
	return client, nil
}

func invalidateNodeConnection(node string) {
	connMu.Lock()
	defer connMu.Unlock()
	if conn, ok := nodeConns[node]; ok {
		conn.Close()
		delete(nodeConns, node)
	}
	delete(nodeClients, node)
}

func closeAllConnections() {
	connMu.Lock()
	defer connMu.Unlock()
	for addr, conn := range nodeConns {
		conn.Close()
		delete(nodeConns, addr)
	}
	for addr := range nodeClients {
		delete(nodeClients, addr)
	}
}

func readCSV(file *os.File) ([][]string, error) {
	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}
	return records, nil
}

func parseCommand(cmdString string) (Command, error) {
	cmdString = strings.TrimSpace(cmdString)

	// Check for Fail: F(ni)
	if strings.HasPrefix(cmdString, "F(") && strings.HasSuffix(cmdString, ")") {
		node := strings.TrimSuffix(strings.TrimPrefix(cmdString, "F("), ")")
		return Command{Type: CmdFailNode, NodeID: strings.TrimSpace(node)}, nil
	}

	// Check for Recover: R(ni)
	if strings.HasPrefix(cmdString, "R(") && strings.HasSuffix(cmdString, ")") {
		node := strings.TrimSuffix(strings.TrimPrefix(cmdString, "R("), ")")
		return Command{Type: CmdRecoverNode, NodeID: strings.TrimSpace(node)}, nil
	}

	// Transaction parsing
	// Remove parentheses
	inner := strings.Trim(cmdString, "()")
	parts := strings.Split(inner, ",")

	if len(parts) == 1 {
		// Read with default (linearizable): (Sender)
		return Command{
			Type: CmdTransaction,
			TxInfo: TransactionInfo{
				fromId:           strings.TrimSpace(parts[0]),
				opType:           proto.OpType_READ,
				consistencyLevel: proto.ConsistencyLevel_LINEARIZABLE,
			},
		}, nil
	} else if len(parts) == 2 {
		// Read with consistency level: (Sender, L) or (Sender, E)
		consistency := strings.ToUpper(strings.TrimSpace(parts[1]))
		var level proto.ConsistencyLevel
		if consistency == "E" {
			level = proto.ConsistencyLevel_EVENTUAL
		} else {
			level = proto.ConsistencyLevel_LINEARIZABLE // Default to L
		}
		return Command{
			Type: CmdTransaction,
			TxInfo: TransactionInfo{
				fromId:           strings.TrimSpace(parts[0]),
				opType:           proto.OpType_READ,
				consistencyLevel: level,
			},
		}, nil
	} else if len(parts) == 3 {
		// Transfer with default (linearizable): (Sender, Receiver, Amount)
		amt, err := strconv.Atoi(strings.TrimSpace(parts[2]))
		if err != nil {
			return Command{}, fmt.Errorf("invalid amount: %v", err)
		}
		return Command{
			Type: CmdTransaction,
			TxInfo: TransactionInfo{
				fromId:           strings.TrimSpace(parts[0]),
				toId:             strings.TrimSpace(parts[1]),
				amount:           int64(amt),
				opType:           proto.OpType_TRANSFER,
				consistencyLevel: proto.ConsistencyLevel_LINEARIZABLE,
			},
		}, nil
	} else if len(parts) == 4 {
		// Transfer with consistency level: (Sender, Receiver, Amount, L/E)
		amt, err := strconv.Atoi(strings.TrimSpace(parts[2]))
		if err != nil {
			return Command{}, fmt.Errorf("invalid amount: %v", err)
		}
		consistency := strings.ToUpper(strings.TrimSpace(parts[3]))
		var level proto.ConsistencyLevel
		if consistency == "E" {
			level = proto.ConsistencyLevel_EVENTUAL
		} else {
			level = proto.ConsistencyLevel_LINEARIZABLE
		}
		return Command{
			Type: CmdTransaction,
			TxInfo: TransactionInfo{
				fromId:           strings.TrimSpace(parts[0]),
				toId:             strings.TrimSpace(parts[1]),
				amount:           int64(amt),
				opType:           proto.OpType_TRANSFER,
				consistencyLevel: level,
			},
		}, nil
	}

	return Command{}, fmt.Errorf("unknown command format: %s", cmdString)
}

func parseLiveNodes(nodeStr string) []string {
	nodeStr = strings.TrimSpace(nodeStr)
	nodeStr = strings.Trim(nodeStr, "[]")
	if nodeStr == "" {
		return nil
	}
	parts := strings.Split(nodeStr, ",")
	var nodes []string
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			nodes = append(nodes, trimmed)
		}
	}
	return nodes
}

func preProcess(records [][]string) ([]TransactionSet, error) {
	transactionSets := []TransactionSet{}
	currentSet := "0"
	var currentLiveNodes []string

	for i, record := range records {
		if i == 0 {
			continue // Skip header
		}

		if len(record) < 2 {
			log.Println("Skipping malformed row ", i+1, "record", record)
			continue
		}

		setIdstring := strings.TrimSpace(record[0])
		cmdString := strings.TrimSpace(record[1])
		var nodesString string
		if len(record) >= 3 {
			nodesString = strings.TrimSpace(record[2])
		}

		// If we have a new set number, start a new set
		if setIdstring != "" && setIdstring != currentSet {
			// Save live nodes from previous set if any
			if currentSet != "0" && len(currentLiveNodes) > 0 {
				lastIdx := len(transactionSets) - 1
				if lastIdx >= 0 {
					transactionSets[lastIdx].liveNodes = currentLiveNodes
				}
			}

			transactionSets = append(transactionSets, TransactionSet{
				id:        setIdstring,
				commands:  []Command{},
				liveNodes: []string{},
			})
			currentSet = setIdstring
			currentLiveNodes = []string{}
		}

		// Parse live nodes if provided
		if nodesString != "" {
			currentLiveNodes = parseLiveNodes(nodesString)
		}

		// Parse command
		if cmdString != "" {
			cmd, err := parseCommand(cmdString)
			if err != nil {
				log.Printf("Failed to parse command '%s' at row %d: %v", cmdString, i+1, err)
				continue
			}

			lastSet := len(transactionSets) - 1
			if lastSet >= 0 {
				transactionSets[lastSet].commands = append(transactionSets[lastSet].commands, cmd)
			}
		}
	}

	// Set live nodes for the last set
	if len(transactionSets) > 0 && len(currentLiveNodes) > 0 {
		transactionSets[len(transactionSets)-1].liveNodes = currentLiveNodes
	}

	return transactionSets, nil
}

func (c *Client) SubmitTransaction(ctx context.Context, paxosClient proto.PaxosClient, tx TransactionInfo, timestamp int64) (*proto.ClientReply, error) {
	//log.Printf("Client '%s' is submitting transaction: %s -> %s, Amount: %d\n", c.id, c.id, toId, amount)

	replyCh := listener.Register(c.id, timestamp)
	defer listener.Deregister(c.id, timestamp)

	request := &proto.ClientRequest{
		Transaction: &proto.Transaction{
			FromClientId:     tx.fromId,
			ToClientId:       tx.toId,
			Amount:           tx.amount,
			Op:               tx.opType,
			ConsistencyLevel: tx.consistencyLevel,
		},
		Timestamp:    timestamp,
		ClientId:     c.id,
		ReplyAddress: listenerAddress,
	}

	_, err := paxosClient.Request(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("Client %s, failed to submit transaction: %w", c.id, err)
	}

	// Log transaction for resharding analysis
	opTypeStr := "READ"
	if tx.opType == proto.OpType_TRANSFER {
		opTypeStr = "TRANSFER"
	}
	reshard.LogRequest(tx.fromId, tx.toId, tx.amount, opTypeStr)

	select {
	case reply := <-replyCh:
		return reply, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("timeout waiting for reply")
	}
}

func fireTransactionsInParallel(transactionSet TransactionSet, clients map[string]*Client) {
	// Extract transactions from commands
	var transactions []TransactionInfo
	for _, cmd := range transactionSet.commands {
		if cmd.Type == CmdTransaction {
			transactions = append(transactions, cmd.TxInfo)
		}
	}

	if len(transactions) == 0 {
		return
	}

	//log.Println("Starting to fire transactions for set", transactionSet.id)

	// wait group
	var wg sync.WaitGroup

	for _, tx := range transactions {
		wg.Go(func() {
			client := clients[tx.fromId]
			timestamp := atomic.AddInt64(&timestampCounter, 1)
			success := false
			leaderAddr := getLeaderForClient(tx.fromId)
			shardId := getShardID(tx.fromId)
			for !success {
				success = trySendTransaction(client, tx, timestamp, shardId, leaderAddr)
			}
		})
	}
	wg.Wait()
	//log.Println("Finished executing", len(transactions), "transactions in set", transactionSet.id)
}

func trySendTransaction(client *Client, tx TransactionInfo, timestamp int64, shardId int, leaderAddr string) bool {
	attempted := make(map[string]bool)
	nodes := getNodes(shardId)
	var message string
	var success bool
	if success, message = sendTransactionToNode(client, tx, timestamp, leaderAddr); success || message == "Failure: Insufficient funds" {
		return true
	}
	attempted[leaderAddr] = true

	for _, node := range nodes {
		if attempted[node] {
			continue
		}
		if success, message = sendTransactionToNode(client, tx, timestamp, node); success || message == "Failure: Insufficient funds" {
			return true
		}
	}
	return false
}

func sendTransactionToNode(client *Client, tx TransactionInfo, timestamp int64, nodeAddr string) (bool, string) {
	paxosClient, err := getPaxosClientForNode(nodeAddr)
	if err != nil {
		return false, ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), client.timeout)
	defer cancel()

	reply, err := client.SubmitTransaction(ctx, paxosClient, tx, timestamp)
	if err != nil {
		invalidateNodeConnection(nodeAddr)
		return false, ""
	}

	updateShardLeaderFromReply(reply)
	return reply.GetResult(), reply.GetValue()
}

// collectAllBalances retrieves all client balances from each shard leader before resharding
func collectAllBalances(numShards, nodesPerCluster int) (map[string]int64, error) {
	allBalances := make(map[string]int64)

	// Contact leader of each shard (use tracked leaders instead of assuming first node)
	for shard := 1; shard <= numShards; shard++ {
		shardLeadersMu.RLock()
		leaderAddr := shardLeaders[shard]
		shardLeadersMu.RUnlock()

		// Fallback to first node if no leader is tracked
		if leaderAddr == "" {
			basePort := 50000 + (shard * 100)
			leaderAddr = fmt.Sprintf("localhost:%d", basePort+1)
		}

		paxosClient, err := getPaxosClientForNode(leaderAddr)
		if err != nil {
			return nil, fmt.Errorf("failed to connect to leader of shard %d: %v", shard, err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		response, err := paxosClient.GetAllBalances(ctx, &proto.GetAllBalancesRequest{})
		cancel()

		if err != nil {
			return nil, fmt.Errorf("failed to get balances from shard %d leader: %v", shard, err)
		}

		// Merge balances from this shard
		for _, entry := range response.Balances {
			allBalances[entry.ClientId] = entry.Balance
		}

		log.Printf("Collected %d balances from shard %d", len(response.Balances), shard)
	}

	return allBalances, nil
}

// restoreBalancesToNewShards distributes client balances to their new shard assignments
func restoreBalancesToNewShards(balances map[string]int64, partition *reshard.Partition, numShards, nodesPerCluster int) error {
	// Group balances by new shard assignment
	shardBalances := make(map[int][]*proto.ClientBalanceEntry)

	for clientID, balance := range balances {
		newShard := partition.ClientToShard[clientID]
		if shardBalances[newShard] == nil {
			shardBalances[newShard] = []*proto.ClientBalanceEntry{}
		}
		shardBalances[newShard] = append(shardBalances[newShard], &proto.ClientBalanceEntry{
			ClientId: clientID,
			Balance:  balance,
		})
	}

	// Send balances to each shard (to all nodes in each cluster for replication)
	for shard := 0; shard < numShards; shard++ {
		entries := shardBalances[shard]
		if len(entries) == 0 {
			continue
		}

		basePort := 50000 + ((shard + 1) * 100)

		// Send to all nodes in this cluster for consistency
		for nodeOffset := 1; nodeOffset <= nodesPerCluster; nodeOffset++ {
			nodePort := basePort + nodeOffset
			nodeAddr := fmt.Sprintf("localhost:%d", nodePort)

			paxosClient, err := getPaxosClientForNode(nodeAddr)
			if err != nil {
				log.Printf("Warning: Failed to connect to node %s: %v", nodeAddr, err)
				continue
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

			_, err = paxosClient.SetBalances(ctx, &proto.SetBalancesRequest{
				Balances: entries,
			})
			cancel()

			if err != nil {
				log.Printf("Warning: Failed to set balances on node %s: %v", nodeAddr, err)
			} else {
				log.Printf("Set %d balances on node %s (shard %d)", len(entries), nodeAddr, shard+1)
			}
		}
	}

	return nil
}

func executeFailNode(nodeName string) {
	nodeAddr := getNodeAddress(nodeName)
	if nodeAddr == "" {
		log.Printf("Invalid node name: %s", nodeName)
		return
	}

	conn, err := utils.Connect(nodeAddr)
	if err != nil {
		log.Printf("Could not connect to node %s (%s): %v", nodeName, nodeAddr, err)
		return
	}
	defer conn.Close()

	paxosClient := proto.NewPaxosClient(conn)
	ctx := context.Background()

	_, err = paxosClient.KillRessurrect(ctx, &proto.KillRessurrectRequest{
		Alive: false,
	})
	if err != nil {
		log.Printf("Could not kill node %s (%s): %v", nodeName, nodeAddr, err)
		return
	}
	log.Printf("Killed node %s (%s)", nodeName, nodeAddr)
}

func executeRecoverNode(nodeName string) {
	nodeAddr := getNodeAddress(nodeName)
	if nodeAddr == "" {
		log.Printf("Invalid node name: %s", nodeName)
		return
	}

	conn, err := utils.Connect(nodeAddr)
	if err != nil {
		log.Printf("Could not connect to node %s (%s): %v", nodeName, nodeAddr, err)
		return
	}
	defer conn.Close()

	paxosClient := proto.NewPaxosClient(conn)
	ctx := context.Background()
	_, err = paxosClient.KillRessurrect(ctx, &proto.KillRessurrectRequest{
		Alive: true,
	})
	if err != nil {
		log.Printf("Could not recover node %s (%s): %v", nodeName, nodeAddr, err)
		return
	}
	log.Printf("Recovered node %s (%s)", nodeName, nodeAddr)
}

func configureLiveNodes(liveNodes []string) {
	// Create a map of live nodes for quick lookup
	liveNodeMap := make(map[string]bool)
	for _, nodeName := range liveNodes {
		liveNodeMap[nodeName] = true
	}

	// Get all possible nodes (n1 through n(3*nodesPerCluster))
	totalNodes := 3 * nodesPerCluster
	var allNodes []string
	for i := 1; i <= totalNodes; i++ {
		allNodes = append(allNodes, fmt.Sprintf("n%d", i))
	}

	// Configure each node
	for _, nodeName := range allNodes {
		nodeAddr := getNodeAddress(nodeName)
		if nodeAddr == "" {
			continue
		}

		conn, err := utils.Connect(nodeAddr)
		if err != nil {
			// Node might be down, skip
			continue
		}

		paxosClient := proto.NewPaxosClient(conn)
		ctx := context.Background()

		if liveNodeMap[nodeName] {
			// Node should be alive
			_, err = paxosClient.KillRessurrect(ctx, &proto.KillRessurrectRequest{
				Alive: true,
			})
			if err == nil {
				log.Printf("Configured node %s (%s) as alive", nodeName, nodeAddr)
			}
		} else {
			// Node should be dead
			_, err = paxosClient.KillRessurrect(ctx, &proto.KillRessurrectRequest{
				Alive: false,
			})
			if err == nil {
				log.Printf("Configured node %s (%s) as dead", nodeName, nodeAddr)
			}
		}
		conn.Close()
	}
}

func examineNodes(nodes []string, stopChan chan<- struct{}) {
	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Println("\n-- Enter a command --")
		fmt.Println("1. PrintDB")
		fmt.Println("2. PrintView")
		fmt.Println("3. Exit")
		fmt.Println("4. Kill Node")
		fmt.Println("5. Resurrect Node")
		fmt.Println("6. PrintBalance")
		fmt.Println("7. Performance")
		fmt.Println("8. Reshard")
		fmt.Print("> ")

		input, _ := reader.ReadString('\n')
		input = strings.TrimSpace(input)
		switch input {
		case "1":
			utils.CallPrintDB(nodes)
		case "2":
			utils.CallPrintView(nodes)
		case "3":
			// Signal to stop transaction processing
			close(stopChan)
			time.Sleep(2 * time.Second)
			// Close all connections before reset to prevent memory leaks
			closeAllConnections()
			utils.CallResetState(nodesPerCluster, numShards)
			initShardLeaders() // Reset shard leaders to default after reset
			return
		case "4":
			maxNode := numShards * nodesPerCluster
			fmt.Printf("Enter node number to kill (1-%d): ", maxNode)
			nodeInput, _ := reader.ReadString('\n')
			nodeInput = strings.TrimSpace(nodeInput)
			nodeNum, err := strconv.Atoi(nodeInput)
			if err != nil || nodeNum < 1 || nodeNum > maxNode {
				fmt.Printf("Invalid node number (must be 1-%d)", maxNode)
				continue
			}
			nodeName := fmt.Sprintf("n%d", nodeNum)
			nodeAddr := getNodeAddress(nodeName)
			conn, err := utils.Connect(nodeAddr)
			if err != nil {
				continue
			}
			defer conn.Close()
			paxosClient := proto.NewPaxosClient(conn)
			ctx := context.Background()
			_, err = paxosClient.KillRessurrect(ctx, &proto.KillRessurrectRequest{
				Alive: false,
			})
			if err != nil {
				log.Println("Could not kill node", nodeNum, "error", err)
				continue
			}
		case "5":
			maxNode := numShards * nodesPerCluster
			fmt.Printf("Enter node number to resurrect (1-%d): ", maxNode)
			nodeInput, _ := reader.ReadString('\n')
			nodeInput = strings.TrimSpace(nodeInput)
			nodeNum, err := strconv.Atoi(nodeInput)
			if err != nil || nodeNum < 1 || nodeNum > maxNode {
				fmt.Printf("Invalid node number (must be 1-%d)", maxNode)
				continue
			}
			nodeName := fmt.Sprintf("n%d", nodeNum)
			nodeAddr := getNodeAddress(nodeName)
			conn, err := utils.Connect(nodeAddr)
			if err != nil {
				//log.Println("Could not connect to node", i, "error", err)
				continue
			}
			defer conn.Close()
			paxosClient := proto.NewPaxosClient(conn)
			ctx := context.Background()
			_, err = paxosClient.KillRessurrect(ctx, &proto.KillRessurrectRequest{
				Alive: true,
			})
			if err != nil {
				log.Println("Could not resurrect node", nodeNum, "error", err)
				continue
			}
		case "6":
			// PrintBalance
			fmt.Print("Enter client ID: ")
			clientInput, _ := reader.ReadString('\n')
			clientInput = strings.TrimSpace(clientInput)
			if clientInput == "" {
				fmt.Println("Client ID cannot be empty")
				continue
			}

			// Determine which shard this client belongs to
			// Use reshard.GetShardForClient: checks for custom mapping first, falls back to range
			shard := reshard.GetShardForClient(clientInput, numShards)

			// Get all nodes in that shard
			basePort := 50100 + (shard-1)*100
			var balances []string

			// Query each node in the shard
			for i := 1; i <= nodesPerCluster; i++ {
				nodeNum := (shard-1)*nodesPerCluster + i
				nodeAddr := fmt.Sprintf("localhost:%d", basePort+i)

				conn, err := utils.Connect(nodeAddr)
				if err != nil {
					balances = append(balances, fmt.Sprintf("n%d: ERROR", nodeNum))
					continue
				}

				paxosClient := proto.NewPaxosClient(conn)
				ctx := context.Background()
				response, err := paxosClient.PrintBalance(ctx, &proto.PrintBalanceRequest{
					ClientId: clientInput,
				})
				conn.Close()

				if err != nil {
					balances = append(balances, fmt.Sprintf("n%d: ERROR", nodeNum))
				} else {
					balances = append(balances, fmt.Sprintf("n%d: %s", nodeNum, response.GetBalance()))
				}
			}

			// Print in the format: PrintBalance(4005): n4: 8, n5: 8, n6: 10
			fmt.Printf("PrintBalance(%s): %s\n", clientInput, strings.Join(balances, ", "))
		case "7":
			// Performance Benchmark
			// Close all connections before reset to prevent memory leaks
			closeAllConnections()
			utils.CallResetState(nodesPerCluster, numShards)
			initShardLeaders() // Reset shard leaders to default after reset

			// Ensure connections to all nodes exist (especially important if some nodes
			// were in dead state initially and didn't have connections established)
			log.Println("Ensuring connections to all nodes after reset...")
			for _, nodeAddr := range nodes {
				_, err := getPaxosClientForNode(nodeAddr)
				if err != nil {
					log.Printf("Warning: Could not connect to %s: %v", nodeAddr, err)
				}
			}

			fmt.Println("\n=== Performance Benchmark Configuration ===")

			// Ask if user wants to generate new workload
			fmt.Print("Generate new workload? (y/n, default: n): ")
			generateInput, _ := reader.ReadString('\n')
			generateInput = strings.TrimSpace(strings.ToLower(generateInput))

			csvPath := "data/load.csv"

			if generateInput == "y" || generateInput == "yes" {
				// Workload generation parameters
				fmt.Println("\n--- Workload Generation Parameters ---")

				// Total transactions
				fmt.Print("Total transactions to generate (default: 1000): ")
				totalTxInput, _ := reader.ReadString('\n')
				totalTxInput = strings.TrimSpace(totalTxInput)
				totalTransactions := 1000
				if totalTxInput != "" {
					if tx, err := strconv.Atoi(totalTxInput); err == nil && tx > 0 {
						totalTransactions = tx
					}
				}

				// Read-only percentage
				fmt.Print("Read-only transaction percentage (0-100, default: 50): ")
				readOnlyInput, _ := reader.ReadString('\n')
				readOnlyInput = strings.TrimSpace(readOnlyInput)
				readOnlyPercent := 50
				if readOnlyInput != "" {
					if ro, err := strconv.Atoi(readOnlyInput); err == nil && ro >= 0 && ro <= 100 {
						readOnlyPercent = ro
					}
				}

				// Cross-shard percentage
				fmt.Print("Cross-shard transaction percentage (0-100, default: 30): ")
				crossShardInput, _ := reader.ReadString('\n')
				crossShardInput = strings.TrimSpace(crossShardInput)
				crossShardPercent := 30
				if crossShardInput != "" {
					if cs, err := strconv.Atoi(crossShardInput); err == nil && cs >= 0 && cs <= 100 {
						crossShardPercent = cs
					}
				}

				// Number of clients
				fmt.Print("Number of client IDs to use (default: 100): ")
				numClientsInput, _ := reader.ReadString('\n')
				numClientsInput = strings.TrimSpace(numClientsInput)
				numClients := 100
				if numClientsInput != "" {
					if nc, err := strconv.Atoi(numClientsInput); err == nil && nc > 0 {
						numClients = nc
					}
				}

				// Hotspot size
				defaultHotspotSize := numClients / 5 // 20% of clients
				if defaultHotspotSize < 1 {
					defaultHotspotSize = 1
				}
				fmt.Printf("Hotspot size (number of hot clients, default: %d): ", defaultHotspotSize)
				hotspotSizeInput, _ := reader.ReadString('\n')
				hotspotSizeInput = strings.TrimSpace(hotspotSizeInput)
				hotspotSize := defaultHotspotSize
				if hotspotSizeInput != "" {
					if hs, err := strconv.Atoi(hotspotSizeInput); err == nil && hs > 0 && hs <= numClients {
						hotspotSize = hs
					}
				}

				// Hotspot percentage (skewness)
				fmt.Print("Hotspot percentage (0.0=uniform, 1.0=all hot, default: 0.5): ")
				hotspotPercentInput, _ := reader.ReadString('\n')
				hotspotPercentInput = strings.TrimSpace(hotspotPercentInput)
				hotspotPercent := 0.5
				if hotspotPercentInput != "" {
					if hp, err := strconv.ParseFloat(hotspotPercentInput, 64); err == nil && hp >= 0 && hp <= 1 {
						hotspotPercent = hp
					}
				}

				// Output file
				fmt.Print("Output CSV file path (default: data/load.csv): ")
				outputInput, _ := reader.ReadString('\n')
				outputInput = strings.TrimSpace(outputInput)
				if outputInput != "" {
					csvPath = outputInput
				}

				// Generate workload
				fmt.Println("\nGenerating workload...")
				config := benchmark.WorkloadConfig{
					TotalTransactions: totalTransactions,
					ReadOnlyPercent:   readOnlyPercent,
					CrossShardPercent: crossShardPercent,
					HotspotSize:       hotspotSize,
					HotspotPercent:    hotspotPercent,
					NumClients:        numClients,
					NumShards:         numShards,
					OutputFile:        csvPath,
				}

				if err := benchmark.GenerateWorkload(config); err != nil {
					fmt.Printf("Failed to generate workload: %v\n", err)
					continue
				}

				fmt.Printf("Workload generated successfully: %s\n", csvPath)
				fmt.Printf("  - Total transactions: %d\n", totalTransactions)
				fmt.Printf("  - Read-only: %d%%, Write: %d%%\n", readOnlyPercent, 100-readOnlyPercent)
				fmt.Printf("  - Cross-shard: %d%%, Intra-shard: %d%%\n", crossShardPercent, 100-crossShardPercent)
				fmt.Printf("  - Hotspot size: %d clients\n", hotspotSize)
				fmt.Printf("  - Hotspot percentage: %.2f\n", hotspotPercent)
			} else {
				// Use existing workload
				fmt.Print("Enter CSV file path (default: data/load.csv): ")
				csvInput, _ := reader.ReadString('\n')
				csvInput = strings.TrimSpace(csvInput)
				if csvInput != "" {
					csvPath = csvInput
				}
			}

			// Test duration
			fmt.Print("\nEnter test duration in seconds (default: 30): ")
			durationInput, _ := reader.ReadString('\n')
			durationInput = strings.TrimSpace(durationInput)
			testDurationSecs := 30
			if durationInput != "" {
				if d, err := strconv.Atoi(durationInput); err == nil && d > 0 {
					testDurationSecs = d
				}
			}

			testDuration := time.Duration(testDurationSecs) * time.Second
			fmt.Printf("\nStarting performance benchmark for %v...\n", testDuration)

			// Pre-load shard mapping into cache
			if _, err := reshard.LoadMapping(); err != nil {
				log.Printf("Warning: Failed to pre-load shard mapping: %v", err)
			} else {
				log.Println("Shard mapping pre-loaded into cache")
			}

			// Run benchmark
			results, err := benchmark.RunBenchmark(
				csvPath,
				nodes,
				numShards,
				nodesPerCluster,
				testDuration,
				listenerAddress,
				listener,
				nodeClients, // Pass existing clients
				&connMu,     // Pass mutex for accessing clients
			)

			if err != nil {
				fmt.Printf("Benchmark failed: %v\n", err)
				continue
			}

			// Print results
			benchmark.PrintResults(results)

			// Update main's shard leaders with benchmark's learned leaders
			benchmarkLeaders := benchmark.GetShardLeaders()
			shardLeadersMu.Lock()
			for shard, leader := range benchmarkLeaders {
				if shardLeaders[shard] != leader {
					log.Printf("Syncing shard %d leader from benchmark: %s -> %s", shard, shardLeaders[shard], leader)
					shardLeaders[shard] = leader
				}
			}
			shardLeadersMu.Unlock()
		case "8":
			// Resharding
			fmt.Println("\n=== Resharding System ===")

			// Ask for window size
			fmt.Print("Enter number of recent transactions to analyze (default: 200): ")
			windowInput, _ := reader.ReadString('\n')
			windowInput = strings.TrimSpace(windowInput)
			windowSize := 200
			if windowInput != "" {
				if w, err := strconv.Atoi(windowInput); err == nil && w > 0 {
					windowSize = w
				}
			}

			// Load recent transactions
			fmt.Printf("Loading last %d transactions...\n", windowSize)
			requests, err := reshard.LoadRecentRequests(windowSize)
			if err != nil {
				fmt.Printf("Failed to load transaction history: %v\n", err)
				fmt.Println("Make sure you have run some transactions first!")
				continue
			}

			if len(requests) == 0 {
				fmt.Println("No transaction history found!")
				fmt.Println("Run some transactions first (e.g., using Performance mode)")
				continue
			}

			fmt.Printf("Loaded %d transactions\n", len(requests))

			// Analyze current partitioning
			fmt.Println("\nAnalyzing current (range-based) partitioning...")
			currentPartition := reshard.GetCurrentPartition(requests, numShards)
			reshard.PrintPartitionStats(currentPartition, "Current Partitioning (Range-Based)")

			// Compute new partitioning using METIS
			fmt.Println("\nComputing optimal partitioning using METIS...")
			newPartition, err := reshard.ComputeShardMapping(requests, numShards)
			if err != nil {
				fmt.Printf("Failed to compute resharding: %v\n", err)
				continue
			}

			reshard.PrintPartitionStats(newPartition, "Proposed Partitioning (METIS-Based)")

			// Calculate improvement
			if currentPartition.TotalTxns > 0 && newPartition.TotalTxns > 0 {
				currentCrossPercent := float64(currentPartition.CrossShardTxns) * 100.0 / float64(currentPartition.TotalTxns)
				newCrossPercent := float64(newPartition.CrossShardTxns) * 100.0 / float64(newPartition.TotalTxns)
				improvement := currentCrossPercent - newCrossPercent
				fmt.Printf("\nImprovement: %.2f%% reduction in cross-shard transactions\n", improvement)
			}

			// Ask for confirmation
			fmt.Print("\n Apply this resharding? (y/n): ")
			confirmInput, _ := reader.ReadString('\n')
			confirmInput = strings.TrimSpace(strings.ToLower(confirmInput))

			if confirmInput == "y" || confirmInput == "yes" {
				// Step 1: Collect current balances from all shard leaders
				fmt.Println("\n=== Data Migration Process ===")
				fmt.Println("Step 1: Collecting current balances from shard leaders...")

				allBalances, err := collectAllBalances(numShards, nodesPerCluster)
				if err != nil {
					fmt.Printf("Failed to collect balances: %v\n", err)
					fmt.Println("Resharding cancelled.")
					continue
				}
				fmt.Printf("✓ Collected balances for %d clients\n", len(allBalances))

				// Step 2: Save the new mapping
				fmt.Println("\nStep 2: Saving new shard mapping...")
				if err := reshard.SaveMapping(newPartition, numShards); err != nil {
					fmt.Printf("Failed to save mapping: %v\n", err)
					continue
				}
				fmt.Println("✓ Resharding mapping saved successfully!")

				// Step 4: Restore balances to new shard assignments
				fmt.Println("\nStep 4: Restoring balances to new shard assignments...")
				if err := restoreBalancesToNewShards(allBalances, newPartition, numShards, nodesPerCluster); err != nil {
					fmt.Printf("Warning: Failed to restore some balances: %v\n", err)
				} else {
					fmt.Printf("✓ Restored balances for %d clients\n", len(allBalances))
				}

				fmt.Println("\n✓ Resharding completed successfully!")
				fmt.Println("✓ Data migration completed")
				fmt.Println("✓ System is ready with new shard assignments")
			} else {
				fmt.Println("Resharding cancelled.")
			}
		default:

			if err := CheckDBStateConsistency("logs", nodesPerCluster, numShards); err != nil {
				log.Printf("Error checking DB state consistency: %v", err)
				continue
			}
			fmt.Println("DB state consistency checked successfully")
		}
	}
}

func executeCommands(transactionSet TransactionSet, clients map[string]*Client, stopChan <-chan struct{}) {
	// log.Printf("Starting transaction processing for set %s...", transactionSet.id)
	var batchTransactions []Command

	for _, cmd := range transactionSet.commands {
		// Check if stop signal received
		select {
		case <-stopChan:
			log.Printf("Stopping transaction processing for set %s", transactionSet.id)
			return
		default:
		}

		switch cmd.Type {
		case CmdFailNode:
			// Execute any pending transactions before failing node
			if len(batchTransactions) > 0 {
				fireTransactionsInParallel(TransactionSet{
					id:       transactionSet.id,
					commands: batchTransactions,
				}, clients)
				batchTransactions = []Command{}
			}
			executeFailNode(cmd.NodeID)
			// Small delay to allow node to process the kill
			time.Sleep(100 * time.Millisecond)

		case CmdRecoverNode:
			// Execute any pending transactions before recovering node
			if len(batchTransactions) > 0 {
				fireTransactionsInParallel(TransactionSet{
					id:       transactionSet.id,
					commands: batchTransactions,
				}, clients)
				batchTransactions = []Command{}
			}
			executeRecoverNode(cmd.NodeID)
			// Small delay to allow node to process the recovery
			time.Sleep(100 * time.Millisecond)

		case CmdTransaction:
			batchTransactions = append(batchTransactions, cmd)
		}
	}

	// Execute any remaining transactions
	if len(batchTransactions) > 0 {
		// Check one more time before final batch
		select {
		case <-stopChan:
			log.Printf("Stopping transaction processing for set %s", transactionSet.id)
			return
		default:
		}
		fireTransactionsInParallel(TransactionSet{
			id:       transactionSet.id,
			commands: batchTransactions,
		}, clients)
	}
	// log.Printf("Completed transaction processing for set %s", transactionSet.id)
}

func main() {
	csvPath := flag.String("csv", "transactions.csv", "Path to the CSV file containing transactions")
	listenerPort := flag.Int("listen", 50056, "Port for the client listener")
	nodesPerClusterFlag := flag.Int("nodes", 3, "Number of nodes per cluster")
	numShardsFlag := flag.Int("shards", 3, "Number of shards")
	flag.Parse()

	// Set global variables
	nodesPerCluster = *nodesPerClusterFlag
	numShards = *numShardsFlag
	if nodesPerCluster < 1 {
		log.Fatalf("Number of nodes per cluster must be at least 1, got %d", nodesPerCluster)
	}
	if numShards < 1 {
		log.Fatalf("Number of shards must be at least 1, got %d", numShards)
	}

	log.Printf("Using %d shards with %d nodes per cluster (total: %d nodes)", numShards, nodesPerCluster, numShards*nodesPerCluster)

	// Initialize resharding configuration
	// Defaulting to 9000 clients as per project spec, but this makes it configurable
	reshard.InitializeConfig(9000, numShards, nodesPerCluster)

	initShardLeaders()

	listenerAddress = fmt.Sprintf("localhost:%d", *listenerPort)
	listener = NewResponseListener()
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *listenerPort))
	if err != nil {
		log.Fatalf("Failed to listen on port %d: %v", *listenerPort, err)
	}
	grpcServer := grpc.NewServer()
	proto.RegisterClientListenerServer(grpcServer, listener)
	log.Printf("Client Listener started on %s", listenerAddress)
	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("Failed to serve client listener: %v", err)
		}
	}()

	clients := make(map[string]*Client)
	// Initialize Clients based on config
	totalClients := reshard.GetConfig().TotalClients
	for i := 1; i <= totalClients; i++ {
		clientId := strconv.Itoa(i)
		clients[clientId] = &Client{
			id:      clientId,
			timeout: 500 * time.Millisecond,
		}
	}

	file, err := os.Open(*csvPath)
	if err != nil {
		log.Fatalln("Failed to open CSV file", "error", err)
		return
	}
	defer file.Close()

	records, err := readCSV(file)

	if err != nil {
		log.Fatalln("Failed to read CSV file", "error", err)
		return
	}

	transactionSets, err := preProcess(records)
	if err != nil {
		log.Fatalln("Failed to preprocess transactions", "error", err)
		return
	}

	scanner := bufio.NewScanner(os.Stdin)
	nodes := getAllNodes()
	nodeConns = make(map[string]*grpc.ClientConn)
	nodeClients = make(map[string]proto.PaxosClient)
	defer closeAllConnections()

	// clear logs folder
	os.RemoveAll("logs")
	os.Mkdir("logs", 0755)

	// Initialize transaction tracker for resharding
	if err := reshard.InitializeTracker(); err != nil {
		log.Printf("Warning: Failed to initialize transaction tracker: %v", err)
	}
	defer reshard.CloseTracker()

	utils.CallResetState(nodesPerCluster, numShards)
	initShardLeaders() // Reset shard leaders to default after reset

	for _, transactionSet := range transactionSets {
		fmt.Printf("Press 'y' to process Set %s, or 'n' to exit, or 's' to skip: ", transactionSet.id)
		scanner.Scan()
		input := scanner.Text()
		if strings.ToLower(input) == "y" {
			// Configure live nodes first
			if len(transactionSet.liveNodes) > 0 {
				configureLiveNodes(transactionSet.liveNodes)
			}

			// Channel to signal stopping transaction processing
			stopChan := make(chan struct{})

			// Start transaction processing in a goroutine (non-blocking)
			go executeCommands(transactionSet, clients, stopChan)

			// Examine nodes - when user exits, stopChan will be closed
			examineNodes(nodes, stopChan)

		} else if strings.ToLower(input) == "s" {
			log.Printf("Skipping Set %s\n", transactionSet.id)
			continue
		} else {
			break
		}
	}

	// Clear transaction history for next run
	log.Println("Clearing transaction history...")
	if err := reshard.ClearHistory(); err != nil {
		log.Printf("Warning: Failed to clear transaction history: %v", err)
	}

	utils.CallCleanupScript(nodesPerCluster, numShards)
	log.Println("Exiting...")
}
