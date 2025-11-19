package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	pb "paxos/proto"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *PaxosServer) Prepare(ctx context.Context, request *pb.PrepareRequest) (*emptypb.Empty, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &emptypb.Empty{}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}

	// add to log
	requestStr := fmt.Sprintf("%+v", request)
	s.Log = append(s.Log, requestStr)

	s.LastPrepareReceived = time.Now()

	if s.CurrentBallot == nil || request.GetBallotNumber().GetBallotSequenceNumber() > s.CurrentBallot.BallotSequenceNumber || (request.GetBallotNumber().GetBallotSequenceNumber() == s.CurrentBallot.BallotSequenceNumber && request.GetBallotNumber().GetProcessId() > s.CurrentBallot.GetProcessId()) {
		s.CurrentBallot = request.GetBallotNumber()
		log.Printf("[Node: %s] Promised to vote for candidate with ballot %v\n", s.NodeId, request.GetBallotNumber())
		minBallotKey := "ballot:promised"
		currentBallotJSON, _ := json.Marshal(s.CurrentBallot)
		currentBallotJSONStr := string(currentBallotJSON)
		err := s.RedisClient.Set(context.Background(), minBallotKey, currentBallotJSONStr, 0).Err()
		if err != nil {
			log.Printf("[Node: %s] Failed to persist min_ballot to Redis: %v\n", s.NodeId, err)
		}

		acceptLog, err := s.GetAcceptLog()
		if err != nil {
			return nil, fmt.Errorf("failed to get accept log: %w", err)
		}

		log.Printf("[Node: %s] Node became follower after receiving prepare request from %s", s.NodeId, request.GetNodeId())
		s.State = Follower
		// is required?
		s.ResetElectionTimer()

		promise := &pb.Promise{
			BallotNumber: s.CurrentBallot,
			AcceptLog:    acceptLog,
			NodeId:       s.NodeId,
		}
		go s.sendPrepareReply(context.Background(), request.GetNodeId(), promise)
		return &emptypb.Empty{}, nil
	}
	log.Printf("[Node: %s] Rejected vote for candidate with ballot %v (our ballot is %v)\n", s.NodeId, request.GetBallotNumber(), s.CurrentBallot)
	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) PrepareReply(ctx context.Context, promise *pb.Promise) (*emptypb.Empty, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &emptypb.Empty{}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}
	if s.State != Candidate {
		log.Printf("[Node: %s] Not a candidate, ignoring prepare reply\n", s.NodeId)
		return &emptypb.Empty{}, nil
	}

	if promise.GetBallotNumber().GetBallotSequenceNumber() != s.CurrentBallot.GetBallotSequenceNumber() ||
		promise.GetBallotNumber().GetProcessId() != s.CurrentBallot.GetProcessId() {
		log.Printf("[Node: %s] Prepare reply ballot number mismatch, ignoring\n", s.NodeId)
		return &emptypb.Empty{}, nil
	}

	ballotSeq := s.CurrentBallot.GetBallotSequenceNumber()
	if s.PreparePromises == nil {
		s.PreparePromises = make(map[int64][]*pb.Promise)
	}

	for _, existing := range s.PreparePromises[ballotSeq] {
		if existing.NodeId == promise.NodeId {
			log.Printf("[Node: %s] Ignoring duplicate promise from %s", s.NodeId, promise.NodeId)
			return &emptypb.Empty{}, nil
		}
	}
	s.PreparePromises[ballotSeq] = append(s.PreparePromises[ballotSeq], promise)

	for _, entry := range promise.GetAcceptLog() {
		if existing, ok := s.AllAcceptedEntries[entry.GetAcceptSeq()]; ok {
			if entry.GetAcceptNum().GetBallotSequenceNumber() > existing.GetAcceptNum().GetBallotSequenceNumber() {
				s.AllAcceptedEntries[entry.GetAcceptSeq()] = entry
			}
		} else {
			s.AllAcceptedEntries[entry.GetAcceptSeq()] = entry
		}
		if entry.GetAcceptSeq() > s.HighAcceptedSequenceNumber {
			s.HighAcceptedSequenceNumber = entry.GetAcceptSeq()
		}
	}

	quorum := len(s.Peers)/2 + 1
	if len(s.PreparePromises[ballotSeq]) >= quorum {
		log.Printf("[Node: %s] Quorum of promises received (%d). Becoming Leader.\n", s.NodeId, len(s.PreparePromises[ballotSeq]))
		s.BecomeLeader()
		delete(s.PreparePromises, ballotSeq)
	}

	return &emptypb.Empty{}, nil

}

func (s *PaxosServer) GetAcceptLog() ([]*pb.AcceptLogEntry, error) {
	keys, err := s.RedisClient.Keys(context.Background(), "accept_log:*").Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get accept log keys from redis: %w", err)
	}
	if len(keys) == 0 {
		return []*pb.AcceptLogEntry{}, nil
	}
	values, err := s.RedisClient.MGet(context.Background(), keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get accept log values from redis: %w", err)
	}
	var acceptLog []*pb.AcceptLogEntry
	for _, value := range values {
		if value == nil {
			continue
		}
		entryJSON, ok := value.(string)
		if !ok {
			log.Println("failed to convert accept log value to string")
			continue
		}
		var entry *pb.AcceptLogEntry
		if err := json.Unmarshal([]byte(entryJSON), &entry); err == nil {
			acceptLog = append(acceptLog, entry)
		}
	}
	return acceptLog, nil

}

func (s *PaxosServer) sendPrepare(ctx context.Context, peer string, request *pb.PrepareRequest) {
	s.Mu.RLock()
	client, ok := s.Connections[peer]
	s.Mu.RUnlock()

	if !ok {
		log.Printf("Cannot find connection for peer %s", peer)
		return
	}
	_, err := client.Prepare(ctx, request)
	if err != nil {
		log.Printf("Failed to send Prepare to %s: %v", peer, err)
	}
}

func (s *PaxosServer) sendPrepareReply(ctx context.Context, peer string, promise *pb.Promise) {
	s.Mu.RLock()
	client, ok := s.Connections[peer]
	s.Mu.RUnlock()

	if !ok {
		log.Printf("Cannot find connection for peer %s", peer)
		return
	}

	_, err := client.PrepareReply(ctx, promise)
	if err != nil {
		log.Printf("Failed to send PrepareReply to %s: %v", peer, err)
	}
}
