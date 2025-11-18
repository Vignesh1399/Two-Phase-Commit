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
	RedisClient                *redis.Client
	Mu                         sync.Mutex
	LastExecSeq                int64
	Pending                    map[int64]*pb.ClientRequest
	NodeId                     string
	Peers                      []string
	CurrentBallot              *pb.BallotNum
	ElectionTimer              *time.Timer
	State                      ServerState
	LastPrepareReceived        time.Time
	Port                       int64
	AllAcceptedEntries         map[int64]*pb.AcceptLogEntry
	HighAcceptedSequenceNumber int64
	Log                        []string
	RequestState               map[int64]RequestState
	NewViewLog                 []string
	Connections                map[string]pb.PaxosClient
	LastReplyTimestamp         map[string]int64
	ExecWaiters                map[int64]chan bool
}
