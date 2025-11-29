package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"paxos/core"
	pb "paxos/proto"
	"paxos/reshard"
	"paxos/utils"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"google.golang.org/grpc"
)

var (
	port            = flag.Int("port", 50051, "The server port")
	redis_port      = flag.Int("redis_port", 6379, "The redis port")
	nodesPerCluster = flag.Int("nodes", 3, "Number of nodes per cluster")
	numShards       = flag.Int("shards", 3, "Number of shards")
)

func main() {
	flag.Parse()

	// Initialize resharding configuration
	// Defaulting to 9000 clients, but using configured shards/nodes
	reshard.InitializeConfig(9000, *numShards, *nodesPerCluster)
	log.Printf("Resharding config initialized: TotalClients=9000, NumShards=%d, NodesPerCluster=%d", *numShards, *nodesPerCluster)

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Println("failed to listen: ", err)
	}
	s := grpc.NewServer()
	rdb := redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("localhost:%d", *redis_port),
		Password: "", // no password set
		DB:       0,  // use default DB
	})
	defer rdb.Close()
	// hard code leader nodeId
	//LeadernodeId := int64(50051)
	nodeId := fmt.Sprintf("localhost:%d", *port)
	currentPort := *port

	// Determine shard dynamically based on port ranges
	// Each shard uses ports: 50100+shard*100+1 to 50100+shard*100+nodesPerCluster
	var myShard int
	myShard = 0
	for shard := 1; shard <= *numShards; shard++ {
		basePort := 50100 + (shard-1)*100
		minPort := basePort + 1
		maxPort := basePort + *nodesPerCluster
		if currentPort >= minPort && currentPort <= maxPort {
			myShard = shard
			break
		}
	}
	if myShard == 0 {
		log.Fatalf("Invalid port %d for configuration (nodesPerCluster=%d, numShards=%d)", currentPort, *nodesPerCluster, *numShards)
	}

	var peers []string
	clusterConns := make(map[string]pb.PaxosClient)
	connections := make(map[string]pb.PaxosClient)

	// Initialize all connections
	for shard := 1; shard <= *numShards; shard++ {
		shardNodes := core.GetClusterPorts(shard, *nodesPerCluster, *numShards)

		for _, nodeAddr := range shardNodes {
			// Connect to node
			conn, err := utils.Connect(nodeAddr)
			if err != nil {
				log.Printf("[Node: %s] Cannot connect to node %s: %v\n", nodeId, nodeAddr, err)
				continue
			}
			client := pb.NewPaxosClient(conn)

			if shard == myShard {
				peers = append(peers, nodeAddr)
				connections[nodeAddr] = client
			} else {
				clusterConns[nodeAddr] = client
			}
		}
	}

	ps := &core.PaxosServer{
		RedisClient:                rdb,
		NodeId:                     nodeId,
		Port:                       int64(*port),
		CurrentBallot:              nil,
		Log:                        make([]string, 0),
		State:                      core.Starting,
		Peers:                      peers,
		Connections:                connections,
		ClusterConnections:         clusterConns,
		ElectionTimer:              nil,
		LastPrepareReceived:        time.Now(),
		AllAcceptedEntries:         make(map[string]*pb.AcceptLogEntry),
		HighAcceptedSequenceNumber: 0,
		NewViewLog:                 make([]string, 0),
		RequestState:               make(map[string]core.RequestState),
		LastExecSeq:                0,
		Pending:                    make(map[string]*pb.AcceptLogEntry),
		ExecutionMessage:           make(map[string]string),
		ExecWaiters:                make(map[int64]chan core.ExecutionResult),
		PreparePromises:            make(map[int64][]*pb.Promise),
		AcceptVotes:                make(map[string]map[string]bool),
		NewViewAcks:                make(map[int64][]*pb.Accepted),
		LastReplyTimestamp:         make(map[string]int64),
		ReplyClients:               make(map[string]pb.ClientListenerClient),
		NodesPerCluster:            *nodesPerCluster,
		NumShards:                  *numShards,

		// 2PC-specific initialization
		LockTable:        make(map[string]bool),
		CoordinatorState: make(map[string]*core.TwoPCCoordinatorState),
		ParticipantState: make(map[string]*core.TwoPCParticipantState),
		IdempotencyTable: make(map[string]string),
	}

	replyAddr := "localhost:50056"
	replyConn, err := utils.Connect(replyAddr)
	if err != nil {
		log.Printf("[Node: %s] Failed to connect to reply listener %s: %v\n", ps.NodeId, replyAddr, err)
	} else {
		ps.ReplyClients[replyAddr] = pb.NewClientListenerClient(replyConn)
		defer replyConn.Close()
	}

	for _, peer := range peers {
		conn, err := utils.Connect(peer)
		client := pb.NewPaxosClient(conn)
		if err != nil {
			log.Printf("[Node: %s] Cannot connect to peer %s: %v\n", ps.NodeId, peer, err)
			continue
		}
		ps.Connections[peer] = client
	}

	pb.RegisterPaxosServer(s, ps)

	// If this is the first node in its cluster (port ends with 01), make it leader immediately
	// For cluster 1: 50101, cluster 2: 50201, cluster 3: 50301
	if *port%100 == 1 {
		ps.Mu.Lock()
		ps.CurrentBallot = &pb.BallotNum{
			BallotSequenceNumber: 0,
			ProcessId:            int64(*port),
		}
		ps.BecomeLeader()
		ps.Mu.Unlock()
		log.Printf("[Node: %s] Initialized as Leader. Starting heartbeat.\n", ps.NodeId)
	} else {
		log.Printf("[Node: %s] Server initialized. Resetting election timer to start consensus lifecycle.\n", ps.NodeId)
		time.Sleep(time.Second)
		// ps.CurrentBallot = &pb.BallotNum{
		// 	BallotSequenceNumber: 0,
		// 	ProcessId:            int64(*port)/100*100 + 1,
		// }
		ps.ResetElectionTimer()
	}

	log.Println("server listening at", lis.Addr())
	go func() {
		if err := s.Serve(lis); err != nil {
			log.Println("failed to serve:", err)
		}
	}()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	<-sigs
	s.GracefulStop()
	log.Println("Interrupt received, closing peer connections...")
}
