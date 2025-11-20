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
	"paxos/proto"
	"paxos/utils"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
)

type Client struct {
	id      string
	timeout time.Duration
}

type TransactionInfo struct {
	fromId string
	toId   string
	amount int64
	opType proto.OpType
}

type TransactionSet struct {
	id           string
	transactions []TransactionInfo
	nodes        map[int]bool
}

var (
	primaryNode string
	primaryMu   sync.RWMutex

	connMu      sync.Mutex
	nodeConns   map[string]*grpc.ClientConn
	nodeClients map[string]proto.PaxosClient

	listener        *ResponseListener
	listenerAddress string
)

func setPrimaryNode(node string) {
	primaryMu.Lock()
	defer primaryMu.Unlock()
	primaryNode = node
}

func getPrimaryNode() string {
	primaryMu.RLock()
	defer primaryMu.RUnlock()
	return primaryNode
}

func updatePrimaryFromReply(reply *proto.ClientReply, nodes []string) {
	if reply == nil {
		return
	}
	ballot := reply.GetBallotNumber()
	if ballot == nil {
		return
	}
	processID := ballot.GetProcessId()
	if processID == 0 {
		return
	}
	leaderAddr := fmt.Sprintf("localhost:%d", processID)
	for _, node := range nodes {
		if node == leaderAddr {
			setPrimaryNode(leaderAddr)
			return
		}
	}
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

func parseTransactionString(txString string) (TransactionInfo, error) {
	reRead := regexp.MustCompile(`\(([^,)]+)\)`)
	readMatch := reRead.FindStringSubmatch(txString)

	if len(readMatch) == 2 && !strings.Contains(txString, ",") {
		return TransactionInfo{
			fromId: strings.TrimSpace(readMatch[1]),
			opType: proto.OpType_READ,
		}, nil
	}

	transactions := TransactionInfo{}

	if strings.Contains(txString, "LF") {
		return TransactionInfo{
			fromId: "LF",
			toId:   "LF",
			amount: 0,
			opType: proto.OpType_TRANSFER,
		}, nil
	}
	re := regexp.MustCompile(`\(([^,]+),([^,]+),([^)]+)\)`)
	matches := re.FindStringSubmatch(txString)
	if len(matches) != 4 {
		return TransactionInfo{}, fmt.Errorf("invalid transaction string: %s", txString)
	}
	transactions.fromId = strings.TrimSpace(matches[1])
	transactions.toId = strings.TrimSpace(matches[2])
	transactions.opType = proto.OpType_TRANSFER
	amountStr := strings.TrimSpace(matches[3])

	amount, err := strconv.Atoi(amountStr)
	if err != nil {
		return TransactionInfo{}, fmt.Errorf("invalid amount in transaction string: %s", txString)
	}
	transactions.amount = int64(amount)
	return transactions, nil
}

func parseNodesString(nodesString string) map[int]bool {
	nodes := make(map[int]bool)
	for i := 1; i < 6; i++ {
		nodename := fmt.Sprintf("n%d", i)
		if strings.Contains(nodesString, nodename) {
			nodes[i] = true
		} else {
			nodes[i] = false
		}
	}
	return nodes
}

func preProcess(records [][]string) ([]TransactionSet, error) {
	transactionSets := []TransactionSet{}
	currentSet := "0"

	for i, record := range records {
		if i == 0 {
			continue
		}

		if len(record) < 3 {
			log.Println("Skipping malformed row ", i+1, "record", record)
			continue
		}

		setIdstring := strings.TrimSpace(record[0])
		txString := strings.TrimSpace(record[1])
		nodesString := strings.TrimSpace(record[2])

		if setIdstring != currentSet && setIdstring != "" {
			transactionSets = append(transactionSets, TransactionSet{})
			transactionSets[len(transactionSets)-1].id = setIdstring
			transactionSets[len(transactionSets)-1].nodes = parseNodesString(nodesString)
			currentSet = setIdstring
		}

		tx, err := parseTransactionString(txString)
		if err != nil {
			log.Fatalln("Failed to parse transaction string", "error", err)
			continue
		}

		lastSet := len(transactionSets) - 1
		transactionSets[lastSet].transactions = append(transactionSets[lastSet].transactions, tx)
	}
	//log.Println("Transaction sets", transactionSets)
	return transactionSets, nil
}

func (c *Client) SubmitTransaction(ctx context.Context, paxosClient proto.PaxosClient, tx TransactionInfo, timestamp int64) (*proto.ClientReply, error) {
	//log.Printf("Client '%s' is submitting transaction: %s -> %s, Amount: %d\n", c.id, c.id, toId, amount)

	replyCh := listener.Register(c.id, timestamp)
	defer listener.Deregister(c.id, timestamp)

	request := &proto.ClientRequest{
		Transaction: &proto.Transaction{
			FromClientId: tx.fromId,
			ToClientId:   tx.toId,
			Amount:       tx.amount,
			Op:           tx.opType,
		},
		Timestamp:    timestamp,
		ClientId:     c.id,
		ReplyAddress: listenerAddress,
	}

	_, err := paxosClient.Request(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("Client %s, failed to submit transaction: %w", c.id, err)
	}
	select {
	case reply := <-replyCh:
		return reply, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("timeout waiting for reply")
	}
}

func fireTransactionsInParallel(transactions TransactionSet, clients map[string]*Client, nodes []string) {
	clientTxsInSet := make(map[string][]TransactionInfo)
	for _, tx := range transactions.transactions {
		clientTxsInSet[tx.fromId] = append(clientTxsInSet[tx.fromId], tx)
	}

	//log.Println("Starting to fire transactions for set", transactions.id)

	for ClientId, clientTxs := range clientTxsInSet {
		go func(ClientId string, clientTxs []TransactionInfo) {
			client := clients[ClientId]
			for _, tx := range clientTxs {
				timestamp := time.Now().UnixNano()
				success := false
				for !success {
					success = trySendTransaction(client, tx, timestamp, nodes)
				}
			}
		}(ClientId, clientTxs)
	}
	//log.Println("Finished executing", len(transactions.transactions), "transactions in set", transactions.id)
}

func trySendTransaction(client *Client, tx TransactionInfo, timestamp int64, nodes []string) bool {
	primary := getPrimaryNode()
	attempted := make(map[string]bool)

	if sendTransactionToNode(client, tx, timestamp, primary, nodes) {
		return true
	}
	attempted[primary] = true

	for _, node := range nodes {
		if attempted[node] {
			continue
		}
		if sendTransactionToNode(client, tx, timestamp, node, nodes) {
			return true
		}
	}
	return false
}

func sendTransactionToNode(client *Client, tx TransactionInfo, timestamp int64, nodeAddr string, nodes []string) bool {
	paxosClient, err := getPaxosClientForNode(nodeAddr)
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), client.timeout)
	defer cancel()

	reply, err := client.SubmitTransaction(ctx, paxosClient, tx, timestamp)
	if err != nil {
		invalidateNodeConnection(nodeAddr)
		return false
	}

	updatePrimaryFromReply(reply, nodes)
	return reply.GetResult()
}

func configureNodes(nodes map[int]bool) {
	for i := 1; i < 6; i++ {
		conn, err := utils.Connect(fmt.Sprintf("localhost:5005%d", i))
		if err != nil {
			//log.Println("Could not connect to node", i, "error", err)
			continue
		}
		defer conn.Close()
		paxosClient := proto.NewPaxosClient(conn)
		ctx := context.Background()
		if nodes[i] {
			//log.Printf("Resurrecting node n%d\n", i)
			_, err := paxosClient.KillRessurrect(ctx, &proto.KillRessurrectRequest{
				Alive: true,
			})
			if err != nil {
				log.Println("Could not resurrect node", i, "error", err)
				continue
			}
		} else {
			//log.Printf("Killing node n%d\n", i)
			_, err := paxosClient.KillRessurrect(ctx, &proto.KillRessurrectRequest{
				Alive: false,
			})
			if err != nil {
				log.Println("Could not kill node", i, "error", err)
				continue
			}
		}
	}
}

func examineNodes(nodes []string) {
	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Println("\n-- Enter a command --")
		fmt.Println("1. PrintDB")
		fmt.Println("2. PrintLog")
		fmt.Println("3. PrintState")
		fmt.Println("4. PrintView")
		fmt.Println("5. Exit")
		fmt.Println("6. Kill Leader")
		fmt.Println("7. Resurrect Node")
		fmt.Print("> ")

		input, _ := reader.ReadString('\n')
		input = strings.TrimSpace(input)
		switch input {
		case "1":
			utils.CallPrintDB(nodes)
		case "2":
			utils.CallPrintLog(nodes)
		case "3":
			// get sequence number from user
			fmt.Print("Enter sequence number: ")
			seqInput, _ := reader.ReadString('\n')
			seqInput = strings.TrimSpace(seqInput)
			seq, _ := strconv.ParseInt(seqInput, 10, 64)
			utils.CallPrintStatus(nodes, seq)
		case "4":
			utils.CallPrintView(nodes)
		case "5":
			return
		case "6":
			utils.CallKillLeader(nodes)
		case "7":
			fmt.Print("Enter node number to resurrect (1-5): ")
			nodeInput, _ := reader.ReadString('\n')
			nodeInput = strings.TrimSpace(nodeInput)
			nodeNum, err := strconv.Atoi(nodeInput)
			if err != nil || nodeNum < 1 || nodeNum > 5 {
				fmt.Println("Invalid node number")
				continue
			}
			conn, err := utils.Connect(fmt.Sprintf("localhost:5005%d", nodeNum))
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
		default:
			fmt.Println("Invalid command")
		}
	}
}

func segmentAndRunTransactions(transactions TransactionSet, clients map[string]*Client, nodes []string) {
	var batchTransactions []TransactionInfo

	for _, tx := range transactions.transactions {
		if tx.fromId == "LF" && tx.toId == "LF" && tx.amount == 0 {
			//log.Printf("Segmenting transactions at index %d\n", i)
			fireTransactionsInParallel(TransactionSet{
				id:           transactions.id,
				transactions: batchTransactions,
				nodes:        transactions.nodes,
			}, clients, nodes)
			batchTransactions = []TransactionInfo{}
			utils.CallKillLeader(nodes)
			continue
		}
		batchTransactions = append(batchTransactions, tx)
	}
	if len(batchTransactions) > 0 {
		// log.Printf("Firing remaining %d transactions\n", len(batchTransactions))
		fireTransactionsInParallel(TransactionSet{
			id:           transactions.id,
			transactions: batchTransactions,
			nodes:        transactions.nodes,
		}, clients, nodes)
	}
}

func main() {
	csvPath := flag.String("csv", "transactions.csv", "Path to the CSV file containing transactions")
	listenerPort := flag.Int("listen", 50056, "Port for the client listener")
	flag.Parse()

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
	for i := 0; i < 10; i++ {
		clientId := string(rune('A' + i))
		clients[clientId] = &Client{
			id:      clientId,
			timeout: 3 * time.Second,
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
	var nodes []string = []string{"localhost:50051", "localhost:50052", "localhost:50053", "localhost:50054", "localhost:50055"}
	nodeConns = make(map[string]*grpc.ClientConn)
	nodeClients = make(map[string]proto.PaxosClient)
	defer closeAllConnections()
	if len(nodes) > 0 {
		setPrimaryNode(nodes[0])
	}

	for set, transactions := range transactionSets {
		fmt.Printf("Press 'y' to process Set %d, or 'n' to exit: ", set+1)
		scanner.Scan()
		input := scanner.Text()
		if strings.ToLower(input) == "y" {
			configureNodes(transactions.nodes)
			segmentAndRunTransactions(transactions, clients, nodes)
			examineNodes(nodes)
		} else {
			log.Println("Exiting...")
			return
		}
	}
}
