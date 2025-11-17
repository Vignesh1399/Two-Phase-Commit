package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	pb "paxos/proto"
	"sync"
	"time"
)

var tp = time.Duration(50) * time.Millisecond

func (s *PaxosServer) ResetElectionTimer() {
	rand.NewSource(time.Now().UnixNano())
	te := time.Duration(rand.Intn(100)+100) * time.Millisecond
	if s.ElectionTimer != nil {
		s.ElectionTimer.Stop()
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
		//s.ResetElectionTimer()
		return
	}

	s.startElection()
}

func (s *PaxosServer) startElection() {
	// lock grabbed by the caller
	s.State = Candidate
	log.Printf("[Node: %s] Starting new election.\n", s.NodeId)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel() // Important: ensures the context is cleaned up

	if s.CurrentBallot == nil {
		minBallotKey := "ballot:promised"
		ballotJSON, err := s.RedisClient.Get(ctx, minBallotKey).Result()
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
	prepareRequest := &pb.PrepareRequest{
		BallotNumber: s.CurrentBallot,
	}
	quorum := len(s.Peers)/2 + 1
	var wg sync.WaitGroup
	promises := make(chan *pb.Promise, len(s.Peers))

	localLog, _ := s.GetAcceptLog()
	promises <- &pb.Promise{
		BallotNumber: s.CurrentBallot,
		AcceptLog:    localLog,
	}

	minBallotKey := "ballot:promised"
	currentBallotJSON, _ := json.Marshal(s.CurrentBallot)
	currentBallotJSONStr := string(currentBallotJSON)
	err := s.RedisClient.Set(context.Background(), minBallotKey, currentBallotJSONStr, 0).Err()
	if err != nil {
		log.Printf("[Node: %s] Failed to persist min_ballot to Redis: %v\n", s.NodeId, err)
	}

	for _, peerAddr := range s.Peers {
		if peerAddr == s.NodeId {
			continue
		}
		wg.Go(func() {
			promise, err := s.sendPrepare(ctx, peerAddr, prepareRequest)
			if err != nil {
				log.Printf("[Node: %s] Error sending Prepare to %s: %v\n", s.NodeId, peerAddr, err)
				//return
			} else {
				promises <- promise
			}
		})
	}
	wg.Wait()
	close(promises)

	var receivedPromises []*pb.Promise
	for promise := range promises {
		if promise == nil {
			continue
		}
		receivedPromises = append(receivedPromises, promise)
		for _, entry := range promise.GetAcceptLog() {
			// check if key exists, put compare in separate function
			if _, ok := s.AllAcceptedEntries[entry.GetAcceptSeq()]; ok {
				if entry.GetAcceptNum().GetBallotSequenceNumber() > s.AllAcceptedEntries[entry.GetAcceptSeq()].GetAcceptNum().GetBallotSequenceNumber() || (entry.GetAcceptNum().GetBallotSequenceNumber() == s.AllAcceptedEntries[entry.GetAcceptSeq()].GetAcceptNum().GetBallotSequenceNumber() && entry.GetAcceptNum().GetProcessId() > s.AllAcceptedEntries[entry.GetAcceptSeq()].GetAcceptNum().GetProcessId()) {
					s.AllAcceptedEntries[entry.GetAcceptSeq()] = entry
					if entry.GetAcceptSeq() > s.HighAcceptedSequenceNumber {
						s.HighAcceptedSequenceNumber = entry.GetAcceptSeq()
					}
				}
				continue
			}
			s.AllAcceptedEntries[entry.GetAcceptSeq()] = entry
			if entry.GetAcceptSeq() > s.HighAcceptedSequenceNumber {
				s.HighAcceptedSequenceNumber = entry.GetAcceptSeq()
			}
		}
	}
	if len(receivedPromises) >= quorum {
		log.Printf("[Node: %s] Quorum of promises received.\n", s.NodeId)
		s.BecomeLeader()
	} else {
		log.Printf("[Node: %s] Quorum of promises not received.\n", s.NodeId)
		s.State = Follower
		s.ResetElectionTimer()
	}
}

func (s *PaxosServer) BecomeLeader() {
	// just send new view don't wait for accpet log to be written
	s.State = Leader
	log.Printf("\n[Node: %s] Became Leader with ballot %v\n\n", s.NodeId, s.CurrentBallot)
	go s.startHearBeat()
	s.ProposeNewView()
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
	client := s.Connections[peer]
	_, err := client.HeartBeat(context.Background(), &pb.HeartBeatRequest{})
	if err != nil {
		// log.Printf("[Node: %s] Error sending hearbeat to %s: %v\n", s.NodeId, peer, err)
		return
	}
	//log.Printf("[Node: %s] Sent hearbeat to %s\n", s.NodeId, peer)
}

func (s *PaxosServer) BecomeFollower() {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.State = Follower
	log.Printf("[Node: %s] Became Follower\n", s.NodeId)
	s.ResetElectionTimer()
}
