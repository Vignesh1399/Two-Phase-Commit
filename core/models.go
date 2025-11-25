package core

import (
	"sync"
	"time"

	pb "paxos/proto"

	"github.com/redis/go-redis/v9"
)

type ServerState int
type RequestState int

const (
	Follower ServerState = iota
	Candidate
	Leader
	Dead
	Starting
)

const (
	Accepted RequestState = iota
	Committed
	Executed
	NoStatus
)

type ExecutionResult struct {
	Success bool
	Value   string
}

func (s ServerState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	case Dead:
		return "Dead"
	case Starting:
		return "Starting"
	default:
		return "Unknown"
	}
}

func (s RequestState) String() string {
	switch s {
	case Accepted:
		return "Accepted"
	case Committed:
		return "Committed"
	case Executed:
		return "Executed"
	default:
		return "No Status"
	}
}

func IsDead(state ServerState) bool {
	return state == Dead
}

func (s *PaxosServer) IsRequestTimestampValid(clientId string, requestTimestamp int64) bool {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	lastReplyTimestamp, exists := s.LastReplyTimestamp[clientId]
	if !exists {
		return true
	}
	return requestTimestamp <= lastReplyTimestamp
}

func (s *PaxosServer) updateLastReplyTimestamp(clientId string, timestamp int64) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if s.LastReplyTimestamp == nil {
		s.LastReplyTimestamp = make(map[string]int64)
	}
	s.LastReplyTimestamp[clientId] = timestamp
}

type PaxosServer struct {
	pb.UnimplementedPaxosServer
	RedisClient    *redis.Client
	Mu             sync.RWMutex
	ReplyClientsMu sync.RWMutex
	ExecMu         sync.RWMutex

	NodeId        string
	Port          int64
	CurrentBallot *pb.BallotNum
	Log           []string

	ElectionTimer       *time.Timer
	State               ServerState
	Peers               []string
	LastPrepareReceived time.Time
	Connections         map[string]pb.PaxosClient
	ClusterConnections  map[string]pb.PaxosClient

	AllAcceptedEntries         map[int64]*pb.AcceptLogEntry
	HighAcceptedSequenceNumber int64
	RequestState               map[int64]RequestState
	NewViewLog                 []string
	LastExecSeq                int64
	Pending                    map[int64]*pb.ClientRequest

	ExecWaiters        map[int64]chan ExecutionResult
	PreparePromises    map[int64][]*pb.Promise
	AcceptVotes        map[int64]map[string]bool
	NewViewAcks        map[int64][]*pb.Accepted
	LastReplyTimestamp map[string]int64
	ReplyClients       map[string]pb.ClientListenerClient

	NodesPerCluster int // Number of nodes per cluster
	NumShards       int // Number of shards
}
