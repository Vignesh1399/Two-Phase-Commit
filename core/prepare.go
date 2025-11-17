package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	pb "paxos/proto"
	"time"
)

func (s *PaxosServer) Prepare(ctx context.Context, request *pb.PrepareRequest) (*pb.Promise, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &pb.Promise{}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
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
		s.State = Follower
		return &pb.Promise{
			BallotNumber: s.CurrentBallot,
			AcceptLog:    acceptLog,
		}, nil
	}
	log.Printf("[Node: %s] Rejected vote for candidate with ballot %v (our ballot is %v)\n", s.NodeId, request.GetBallotNumber(), s.CurrentBallot)
	return nil, fmt.Errorf("rejected vote for candidate with ballot %v (our ballot is %v)", request.GetBallotNumber(), s.CurrentBallot)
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

func (s *PaxosServer) sendPrepare(ctx context.Context, peer string, request *pb.PrepareRequest) (*pb.Promise, error) {

	client := s.Connections[peer]
	return client.Prepare(ctx, request)
}
