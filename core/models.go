package core

import (
	"fmt"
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

type PaxosServer struct {
	pb.UnimplementedPaxosServer
	RedisClient    *redis.Client
	Mu             sync.RWMutex
	ReplyClientsMu sync.RWMutex
	ExecMu         sync.RWMutex

	NodeId        string
	Port          int64
	CurrentBallot *pb.BallotNum

	ElectionTimer       *time.Timer
	State               ServerState
	Peers               []string
	LastPrepareReceived time.Time
	Connections         map[string]pb.PaxosClient
	ClusterConnections  map[string]pb.PaxosClient

	AllAcceptedEntries         map[string]*pb.AcceptLogEntry
	HighAcceptedSequenceNumber int64
	RequestState               map[string]RequestState
	NewViewLog                 []string
	LastExecSeq                int64
	Pending                    map[string]*pb.AcceptLogEntry
	ExecutionMessage           map[string]string

	ExecWaiters        map[int64]chan ExecutionResult
	PreparePromises    map[int64][]*pb.Promise
	AcceptVotes        map[string]map[string]bool
	NewViewAcks        map[int64][]*pb.Accepted
	LastReplyTimestamp map[string]int64
	ReplyClients       map[string]pb.ClientListenerClient

	NodesPerCluster int
	NumShards       int

	LockTable map[string]bool
	LockMu    sync.RWMutex

	CoordinatorState   map[string]*TwoPCCoordinatorState
	CoordinatorStateMu sync.RWMutex

	ParticipantState   map[string]*TwoPCParticipantState
	ParticipantStateMu sync.RWMutex

	IdempotencyTable map[string]string
	IdempotencyMu    sync.RWMutex
}

type TwoPCCoordinatorState struct {
	Transaction      *pb.Transaction
	Timestamp        int64
	ClientID         string
	SequenceNumber   int64
	PreparePhase     bool
	CommitPhase      bool
	ParticipantReady bool
	Aborted          bool
	DecisionAcked    bool
	PreparedChan     chan bool
}

type TwoPCParticipantState struct {
	Transaction    *pb.Transaction
	Timestamp      int64
	ClientID       string
	SequenceNumber int64
	PreparePhase   bool
	CommitPhase    bool
	Aborted        bool
}

func GetEntryKey(seq int64, phase pb.TwoPCPhase) string {
	return fmt.Sprintf("%d_%s", seq, phase)
}
