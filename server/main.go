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
	"paxos/utils"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"google.golang.org/grpc"
)

var (
	port       = flag.Int("port", 50051, "The server port")
	redis_port = flag.Int("redis_port", 6379, "The redis port")
)

func main() {
	flag.Parse()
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
	peers := []string{
		"localhost:50051",
		"localhost:50052",
		"localhost:50053",
		"localhost:50054",
		"localhost:50055",
	}
	ps := &core.PaxosServer{
		RedisClient: rdb,

		NodeId:        nodeId,
		Port:          int64(*port),
		CurrentBallot: nil,
		Log:           make([]string, 0),

		State:               core.Starting,
		Peers:               peers,
		Connections:         make(map[string]pb.PaxosClient),
		ElectionTimer:       nil,
		LastPrepareReceived: time.Now(),

		AllAcceptedEntries:         make(map[int64]*pb.AcceptLogEntry),
		HighAcceptedSequenceNumber: 0,
		NewViewLog:                 make([]string, 0),
		RequestState:               make(map[int64]core.RequestState),
		LastExecSeq:                0,
		Pending:                    make(map[int64]*pb.ClientRequest),

		ExecWaiters:        make(map[int64]chan core.ExecutionResult),
		PreparePromises:    make(map[int64][]*pb.Promise),
		AcceptVotes:        make(map[int64]map[string]bool),
		NewViewAcks:        make(map[int64][]*pb.Accepted),
		LastReplyTimestamp: make(map[string]int64),
		ReplyClients:       make(map[string]pb.ClientListenerClient),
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

	// If this is node n1 (port 50051), make it leader immediately
	if *port == 50051 {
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
