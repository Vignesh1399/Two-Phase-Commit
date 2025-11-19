package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	pb "paxos/proto"
	"paxos/utils"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *PaxosServer) Accept(ctx context.Context, request *pb.AcceptRequest) (*emptypb.Empty, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &emptypb.Empty{}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}
	s.ResetElectionTimer()
	requestStr := fmt.Sprintf("%+v", request)
	s.Log = append(s.Log, requestStr)

	promisedBallotKey := "ballot:promised"
	promisedBallotJSON, err := s.RedisClient.Get(context.Background(), promisedBallotKey).Result()

	var promisedBallot *pb.BallotNum
	if err == redis.Nil {
		promisedBallot = &pb.BallotNum{
			BallotSequenceNumber: 0,
			ProcessId:            0,
		}
	} else if err != nil {
		return nil, fmt.Errorf("failed to get promised ballot from redis: %w", err)
	} else {
		err := json.Unmarshal([]byte(promisedBallotJSON), &promisedBallot)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal promised ballot: %w", err)
		}
	}

	if !utils.IsBallotGreaterThanEqual(request.GetBallotNumber(), promisedBallot) {
		log.Printf("[Node: %s] Rejected ACCEPT: ballot %v is older than promised ballot %v\n", s.NodeId, request.GetBallotNumber(), promisedBallot)
		return &emptypb.Empty{}, nil
	}
	acceptLogKey := fmt.Sprintf("accept_log:%d", request.GetSequenceNumber())

	entry := &pb.AcceptLogEntry{
		AcceptNum: request.GetBallotNumber(),
		AcceptVal: request.GetMessage(),
		AcceptSeq: request.GetSequenceNumber(),
	}
	entryJSON, err := json.Marshal(entry)
	entryJSONStr := string(entryJSON)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal accept log entry: %w", err)
	}
	err = s.RedisClient.Set(context.Background(), acceptLogKey, entryJSONStr, 0).Err()
	if err != nil {
		return nil, fmt.Errorf("failed to write to accept log in redis: %w", err)
	}
	log.Printf("Accepted proposal for seq %d with ballot %v\n", request.GetSequenceNumber(), request.GetBallotNumber())

	accepted := &pb.Accepted{
		BallotNumber:   request.GetBallotNumber(),
		SequenceNumber: request.GetSequenceNumber(),
		Message:        request.GetMessage(),
		NodeId:         s.NodeId,
	}
	go s.sendAcceptReply(request.GetNodeId(), accepted)

	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) AcceptReply(ctx context.Context, accepted *pb.Accepted) (*emptypb.Empty, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &emptypb.Empty{}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}

	if s.State != Leader {
		log.Printf("[Node: %s] Not a leader, ignoring accept reply\n", s.NodeId)
		return &emptypb.Empty{}, nil
	}

	if s.State != Leader {
		log.Printf("[Node: %s] Not a leader, ignoring accept reply\n", s.NodeId)
		return &emptypb.Empty{}, nil
	}

	seq := accepted.GetSequenceNumber()
	if s.RequestState[seq] == Committed || s.RequestState[seq] == Executed {
		return &emptypb.Empty{}, nil
	}

	if s.AcceptVotes == nil {
		s.AcceptVotes = make(map[int64]map[string]bool)
	}
	if s.AcceptVotes[seq] == nil {
		s.AcceptVotes[seq] = make(map[string]bool)
	}

	s.AcceptVotes[seq][accepted.GetNodeId()] = true
	voteCount := len(s.AcceptVotes[seq])
	quorum := len(s.Peers)/2 + 1

	if voteCount >= quorum {
		log.Printf("[Node: %s] Quorum reached for seq %d. Committing.", s.NodeId, seq)
		s.RequestState[seq] = Committed

		// Commit Locally / Trigger Execution
		s.commitAndNotify(seq, accepted.GetMessage())

		// Broadcast Commit
		commitReq := &pb.CommitRequest{
			BallotNumber:   s.CurrentBallot,
			SequenceNumber: seq,
			Message:        accepted.GetMessage(),
		}
		for _, peerAddr := range s.Peers {
			go s.sendCommit(context.Background(), peerAddr, commitReq)
		}
	}

	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) BroadcastAccept(ctx context.Context, request *pb.AcceptRequest) {
	s.Mu.Lock()
	if s.AcceptVotes == nil {
		s.AcceptVotes = make(map[int64]map[string]bool)
	}
	if s.AcceptVotes[request.SequenceNumber] == nil {
		s.AcceptVotes[request.SequenceNumber] = make(map[string]bool)
	}
	s.AcceptVotes[request.SequenceNumber][s.NodeId] = true
	s.Mu.Unlock()

	for _, peerAddr := range s.Peers {
		if peerAddr == s.NodeId {
			continue
		}
		go s.sendAccept(context.Background(), peerAddr, request)
	}
}

func (s *PaxosServer) commitAndNotify(seq int64, msg *pb.ClientRequest) {

	if ch, ok := s.ExecWaiters[seq]; ok {
		select {
		case ch <- true:
		default:
		}
		close(ch)
		delete(s.ExecWaiters, seq)
	}
}

func (s *PaxosServer) sendAccept(ctx context.Context, peer string, request *pb.AcceptRequest) {
	s.Mu.RLock()
	client, ok := s.Connections[peer]
	s.Mu.RUnlock()
	if !ok {
		return
	}

	_, err := client.Accept(ctx, request)
	if err != nil {
		log.Printf("Error sending Accept to %s: %v", peer, err)
	}
}

func (s *PaxosServer) sendAcceptReply(peer string, accepted *pb.Accepted) {
	s.Mu.RLock()
	client, ok := s.Connections[peer]
	s.Mu.RUnlock()
	if !ok {
		return
	}

	_, err := client.AcceptReply(context.Background(), accepted)
	if err != nil {
		log.Printf("Error sending AcceptReply to %s: %v", peer, err)
	}
}
