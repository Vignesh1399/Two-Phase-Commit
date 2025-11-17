package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"os"
	"paxos/proto"
	"paxos/utils"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type Client struct {
	id      string
	timeout time.Duration
}

type TransactionInfo struct {
	fromId string
	toId   string
	amount int64
}

type TransactionSet struct {
	id           string
	transactions []TransactionInfo
	nodes        map[int]bool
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
	transactions := TransactionInfo{}

	if strings.Contains(txString, "LF") {
		return TransactionInfo{
			fromId: "LF",
			toId:   "LF",
			amount: 0,
		}, nil
	}
	re := regexp.MustCompile(`\(([^,]+),([^,]+),([^)]+)\)`)
	matches := re.FindStringSubmatch(txString)
	if len(matches) != 4 {
		return TransactionInfo{}, fmt.Errorf("invalid transaction string: %s", txString)
	}
	transactions.fromId = strings.TrimSpace(matches[1])
	transactions.toId = strings.TrimSpace(matches[2])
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

func (c *Client) SubmitTransaction(ctx context.Context, paxosClient proto.PaxosClient, toId string, amount int64, timestamp int64) (*proto.ClientReply, error) {
	//log.Printf("Client '%s' is submitting transaction: %s -> %s, Amount: %d\n", c.id, c.id, toId, amount)
	request := &proto.ClientRequest{
		Transaction: &proto.Transaction{
			FromClientId: c.id,
			ToClientId:   toId,
			Amount:       amount,
		},
		Timestamp: timestamp,
		ClientId:  c.id,
	}

	reply, err := paxosClient.Request(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("Client %s, failed to submit transaction: %w", c.id, err)
	}
	return reply, nil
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
				index := 0
				success := false
				timestamp := time.Now().UnixNano()
				for !success {
					conn, err := utils.Connect(nodes[index])
					if err != nil {
						//log.Printf("Client %s could not connect to node %s for transaction, error %v\n", client.id, nodes[index], err)
						index += 1
						continue
					}
					paxosClient := proto.NewPaxosClient(conn)
					ctx, cancel := context.WithTimeout(context.Background(), client.timeout)
					_, err = client.SubmitTransaction(ctx, paxosClient, tx.toId, tx.amount, timestamp)
					conn.Close()
					cancel()
					if err != nil {
						//log.Println("Transaction failed", "transaction number", i+1, "client", client.id, "error", err)
						index += 1
					} else {
						//log.Println("Transaction reply", reply.GetResult(), "transaction number", i+1, "client", client.id, "success")
						success = true
					}
					index = index % len(nodes)
				}
			}
		}(ClientId, clientTxs)
	}
	//log.Println("Finished executing", len(transactions.transactions), "transactions in set", transactions.id)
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
	flag.Parse()

	clients := make(map[string]*Client)
	for i := 0; i < 10; i++ {
		clientId := string('A' + i)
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
