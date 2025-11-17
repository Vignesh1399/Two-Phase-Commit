package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	pb "paxos/proto"
	"paxos/utils"

	"github.com/redis/go-redis/v9"
)

func (s *PaxosServer) Accept(ctx context.Context, request *pb.AcceptRequest) (*pb.Accepted, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &pb.Accepted{}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}
	s.ResetElectionTimer()
	requestStr := fmt.Sprintf("%+v", request)
	s.Log = append(s.Log, requestStr)
	promisedBallotKey := "ballot:promised"
	promisedBallotJSON, err := s.RedisClient.Get(ctx, promisedBallotKey).Result()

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
		msg := fmt.Sprintf("Rejected ACCEPT: ballot %v is older than promised ballot %v", request.GetBallotNumber(), promisedBallot)
		log.Println(msg)
		return nil, fmt.Errorf("%s", msg)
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
	err = s.RedisClient.Set(ctx, acceptLogKey, entryJSONStr, 0).Err()
	if err != nil {
		return nil, fmt.Errorf("failed to write to accept log in redis: %w", err)
	}
	log.Printf("Accepted proposal for seq %d with ballot %v\n", request.GetSequenceNumber(), request.GetBallotNumber())

	return &pb.Accepted{
		BallotNumber:   request.GetBallotNumber(),
		SequenceNumber: request.GetSequenceNumber(),
		Message:        request.GetMessage(),
		NodeId:         s.NodeId,
	}, nil
}

func (s *PaxosServer) sendAccept(ctx context.Context, peer string, request *pb.AcceptRequest) (*pb.Accepted, error) {

	client := s.Connections[peer]

	accepted, err := client.Accept(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("could not get acceptance from %s: %w", peer, err)
	}
	return accepted, nil

}

func (s *PaxosServer) BroadcastAcceptAndWaitForVotes(ctx context.Context, request *pb.AcceptRequest) int {
	responses := make(chan *pb.Accepted, len(s.Peers))
	for _, peerAddr := range s.Peers {
		go func(peer string) {
			accepted, err := s.sendAccept(ctx, peer, request)
			if err != nil {
				log.Printf("[Node: %s] Error sending Accept to %s: %v\n", s.NodeId, peer, err)
				responses <- nil
				return
			}
			responses <- accepted
		}(peerAddr)
	}
	var acceptedCount int = 0
	for i := 0; i < len(s.Peers); i++ {
		resp := <-responses
		if resp != nil {
			acceptedCount++
		}
	}
	return acceptedCount
}
