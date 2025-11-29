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
	Log           []string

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

	NodesPerCluster int // Number of nodes per cluster
	NumShards       int // Number of shards

	// Lock management (in-memory for fast access)
	LockTable map[string]bool // clientId -> locked status
	LockMu    sync.RWMutex    // Separate mutex for lock table

	// 2PC Coordinator state (for transactions where this cluster is coordinator)
	CoordinatorState   map[string]*TwoPCCoordinatorState // key: "timestamp_clientId"
	CoordinatorStateMu sync.RWMutex

	// 2PC Participant state (for transactions where this cluster is participant)
	ParticipantState   map[string]*TwoPCParticipantState // key: "timestamp_clientId"
	ParticipantStateMu sync.RWMutex

	// Idempotency (in-memory)
	IdempotencyTable map[string]string // key: "tx_id:..." -> status
	IdempotencyMu    sync.RWMutex
}

// TwoPCCoordinatorState tracks the state of a 2PC transaction from coordinator's perspective
type TwoPCCoordinatorState struct {
	Transaction      *pb.Transaction
	Timestamp        int64
	ClientID         string
	SequenceNumber   int64
	PreparePhase     bool      // true if prepare phase Paxos completed
	CommitPhase      bool      // true if commit phase Paxos completed
	ParticipantReady bool      // true if participant sent PREPARED
	Aborted          bool      // true if transaction was aborted
	DecisionAcked    bool      // true if participant acknowledged COMMIT/ABORT
	PreparedChan     chan bool // Channel to receive PREPARED/ABORT response (async)
}

// TwoPCParticipantState tracks the state of a 2PC transaction from participant's perspective
type TwoPCParticipantState struct {
	Transaction    *pb.Transaction
	Timestamp      int64
	ClientID       string
	SequenceNumber int64
	PreparePhase   bool // true if prepare phase Paxos completed
	CommitPhase    bool // true if commit phase Paxos completed
	Aborted        bool // true if transaction was aborted
}

func GetEntryKey(seq int64, phase pb.TwoPCPhase) string {
	return fmt.Sprintf("%d_%s", seq, phase)
}
