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
}
