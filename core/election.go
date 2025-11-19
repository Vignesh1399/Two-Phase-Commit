package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	pb "paxos/proto"
	"time"
)

var tp = time.Duration(50) * time.Millisecond

func (s *PaxosServer) ResetElectionTimer() {
	rand.NewSource(time.Now().UnixNano())
	te := time.Duration(rand.Intn(100)+100) * time.Millisecond
	if s.ElectionTimer != nil {
		s.ElectionTimer.Stop()
	}

	if s.State == Leader {
		return
	}

	s.ElectionTimer = time.AfterFunc(te, func() {
		s.handleElectionTimeout()
	})
}

func (s *PaxosServer) handleElectionTimeout() {
	s.Mu.Lock()
	defer s.Mu.Unlock()

	if time.Since(s.LastPrepareReceived) < tp {
		log.Printf("[Node: %s] received a Prepare message recently.\n", s.NodeId)
		s.ResetElectionTimer()
		return
	}

	s.startElection()
}

func (s *PaxosServer) startElection() {
	// lock grabbed by the caller
	s.State = Candidate
	s.LastPrepareReceived = time.Now()

	log.Printf("[Node: %s] Starting new election.\n", s.NodeId)

	// Use background context for Redis operations
	redisCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if s.CurrentBallot == nil {
		minBallotKey := "ballot:promised"
		ballotJSON, err := s.RedisClient.Get(redisCtx, minBallotKey).Result()
		// Ballot json str to Ballot object
		var lastBallot *pb.BallotNum
		if err == nil {
			if json.Unmarshal([]byte(ballotJSON), &lastBallot) == nil {
				s.CurrentBallot = lastBallot
			}
		}
	}
	if s.CurrentBallot == nil {
		s.CurrentBallot = &pb.BallotNum{
			BallotSequenceNumber: 0,
			ProcessId:            s.Port,
		}
	}

	s.CurrentBallot.BallotSequenceNumber++
	s.CurrentBallot.ProcessId = s.Port

	s.PreparePromises = make(map[int64][]*pb.Promise)
	localLog, _ := s.GetAcceptLog()
	s.PreparePromises[s.CurrentBallot.BallotSequenceNumber] = append(s.PreparePromises[s.CurrentBallot.BallotSequenceNumber], &pb.Promise{
		BallotNumber: s.CurrentBallot,
		AcceptLog:    localLog,
		NodeId:       s.NodeId,
	})

	s.ResetElectionTimer()

	prepareRequest := &pb.PrepareRequest{
		BallotNumber: s.CurrentBallot,
		NodeId:       s.NodeId,
	}

	for _, peerAddr := range s.Peers {
		if peerAddr == s.NodeId {
			continue
		}
		go s.sendPrepare(context.Background(), peerAddr, prepareRequest)
	}
}

func (s *PaxosServer) BecomeLeader() {
	// just send new view don't wait for accpet log to be written
	s.State = Leader

	s.ResetElectionTimer()

	log.Printf("\n[Node: %s] Became Leader with ballot %v\n\n", s.NodeId, s.CurrentBallot)
	go s.startHearBeat()
	go s.ProposeNewView()
	//log.Printf("\n[Node: %s] Became Leader with ballot %v\n\n", s.NodeId, s.CurrentBallot)
	//go s.startHearBeat()
}

func (s *PaxosServer) HeartBeat(ctx context.Context, request *pb.HeartBeatRequest) (*pb.HeartBeatResponse, error) {
	//log.Printf("[Node %s] HearBeat received from leader\n", s.NodeId)
	//s.ElectionTimer.Stop()
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &pb.HeartBeatResponse{}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}

	if s.State == Candidate || s.State == Leader {
		s.State = Follower
	}

	s.ResetElectionTimer()
	s.LastPrepareReceived = time.Now()
	return &pb.HeartBeatResponse{}, nil
}

func (s *PaxosServer) startHearBeat() {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		<-ticker.C
		s.Mu.Lock()
		if s.State != Leader {
			s.Mu.Unlock()
			log.Printf("[Node %s] is not the leader, stopping hearbeat \n", s.NodeId)
			return
		}
		s.Mu.Unlock()
		for _, peerAddr := range s.Peers {
			if peerAddr == s.NodeId {
				s.Mu.Lock()
				s.ResetElectionTimer()
				s.LastPrepareReceived = time.Now()
				s.Mu.Unlock()
				continue
			}
			go s.SendHeartBeat(peerAddr)
		}
	}
}

func (s *PaxosServer) SendHeartBeat(peer string) {
	s.Mu.RLock()
	client, ok := s.Connections[peer]
	s.Mu.RUnlock()
	if !ok {
		return
	}
	client.HeartBeat(context.Background(), &pb.HeartBeatRequest{})
}

func (s *PaxosServer) BecomeFollower() {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.State = Follower
	log.Printf("[Node: %s] Became Follower\n", s.NodeId)
	s.ResetElectionTimer()
}
