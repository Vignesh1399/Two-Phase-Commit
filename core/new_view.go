package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	pb "paxos/proto"
	"paxos/utils"
	"sync"
	"time"
)

func (s *PaxosServer) ProposeNewView() {
	// lock grabbed by caller
	log.Printf("[Node: %s] Becoming leader. Building and proposing a new view to synchronize logs.", s.NodeId)
	var newViewLog []*pb.AcceptLogEntry
	for seq := int64(1); seq <= s.HighAcceptedSequenceNumber; seq++ {
		var messageToPropose *pb.ClientRequest
		entry, hasEntry := s.AllAcceptedEntries[seq]
		if hasEntry {
			messageToPropose = entry.GetAcceptVal()
		} else {
			log.Printf("[Node: %s] Found gap at sequence %d. Inserting No-Op.", s.NodeId, seq)
			messageToPropose = &pb.ClientRequest{
				Transaction: &pb.Transaction{
					FromClientId: "NO-OP",
					ToClientId:   "NO-OP",
					Amount:       0,
				},
				Timestamp: time.Now().UnixNano(),
				ClientId:  "NO-OP",
			}
			s.AllAcceptedEntries[seq] = &pb.AcceptLogEntry{
				AcceptNum: s.CurrentBallot,
				AcceptVal: messageToPropose,
				AcceptSeq: seq,
			}
		}
		acceptReq := &pb.AcceptLogEntry{
			AcceptNum: s.CurrentBallot,
			AcceptSeq: seq,
			AcceptVal: messageToPropose,
		}
		newViewLog = append(newViewLog, acceptReq)
	}
	if len(newViewLog) == 0 {
		log.Printf("[Node: %s] Logs are already synchronized. No NewView needed.", s.NodeId)
		return
	}
	log.Printf("[Node: %s] Leader persisting new view to its own log.", s.NodeId)
	ctx := context.Background()
	for _, acceptEntry := range newViewLog {
		acceptLogKey := fmt.Sprintf("accept_log:%d", acceptEntry.GetAcceptSeq())
		entry := &pb.AcceptLogEntry{
			AcceptNum: acceptEntry.GetAcceptNum(),
			AcceptVal: acceptEntry.GetAcceptVal(),
			AcceptSeq: acceptEntry.GetAcceptSeq(),
		}
		entryJSON, err := json.Marshal(entry)
		if err != nil {
			log.Printf("[ERROR] [Node: %s] Failed to marshal its own log entry for seq %d: %v", s.NodeId, entry.AcceptSeq, err)
			continue
		}
		err = s.RedisClient.Set(ctx, acceptLogKey, string(entryJSON), 0).Err()
		if err != nil {
			log.Printf("[ERROR] [Node: %s] Failed to write its own log for seq %d to Redis: %v", s.NodeId, entry.AcceptSeq, err)
		}
	}
	newViewReq := &pb.NewViewRequest{
		BallotNumber: s.CurrentBallot,
		AcceptLog:    newViewLog,
	}
	quorum := len(s.Peers)/2 + 1
	responses := make(chan *pb.NewViewResponse, len(s.Peers))
	var wg sync.WaitGroup
	for _, peerAddr := range s.Peers {
		if peerAddr == s.NodeId {
			continue
		}
		wg.Go(func() {
			resp, err := s.sendNewViewRPC(peerAddr, newViewReq)
			if err != nil {
				return
			}
			responses <- resp
		})
	}
	wg.Wait()
	close(responses)
	acceptedCount := 1 // Leader always accepts its own view
	for resp := range responses {
		if resp != nil {
			acceptedCount++
		}
	}

	if acceptedCount >= quorum {
		log.Printf("[Node: %s] NewView accepted by quorum (%d/%d). Broadcasting commits.", s.NodeId, acceptedCount, len(s.Peers))
		for seq := int64(1); seq <= s.HighAcceptedSequenceNumber; seq++ {
			entry := s.AllAcceptedEntries[seq]
			commitReq := &pb.CommitRequest{
				BallotNumber:   s.CurrentBallot,
				SequenceNumber: seq,
				Message:        entry.GetAcceptVal(),
			}
			for _, peerAddr := range s.Peers {
				go s.sendCommit(context.Background(), peerAddr, commitReq)
			}
		}
	} else {
		log.Printf("[Node: %s] Quorum FAILED for NewView (%d/%d). Stepping down.", s.NodeId, acceptedCount, len(s.Peers))
		s.State = Follower
		s.ResetElectionTimer()
	}
}

func (s *PaxosServer) sendNewViewRPC(peer string, req *pb.NewViewRequest) (*pb.NewViewResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	client := s.Connections[peer]
	resp, err := client.NewView(ctx, req)
	if err != nil {
		log.Printf("[Node: %s] Error sending NewView to %s: %v\n", s.NodeId, peer, err)
		return nil, err
	}
	return resp, nil

}

func (s *PaxosServer) NewView(ctx context.Context, request *pb.NewViewRequest) (*pb.NewViewResponse, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &pb.NewViewResponse{}, fmt.Errorf("node %s is dead, cannot process commit", s.NodeId)
	}

	// add to log
	requestStr := fmt.Sprintf("%+v", request)
	s.Log = append(s.Log, requestStr)

	// add to New View log
	s.NewViewLog = append(s.NewViewLog, requestStr)

	log.Printf("[Node: %s] Received NewView from leader with ballot %v", s.NodeId, request.GetBallotNumber())
	if !utils.IsBallotGreaterThanEqual(request.GetBallotNumber(), s.CurrentBallot) {
		msg := fmt.Sprintf("Rejected NEW-VIEW: ballot %v is older than our current ballot %v", request.GetBallotNumber(), s.CurrentBallot)
		log.Println(msg)
		return nil, fmt.Errorf("rejected NEW-VIEW: ballot %v is older than our current ballot %v", request.GetBallotNumber(), s.CurrentBallot)
	}
	s.CurrentBallot = request.GetBallotNumber()
	s.ResetElectionTimer()

	var acceptedAcks []*pb.Accepted
	for _, acceptEntry := range request.GetAcceptLog() {
		acceptLogKey := fmt.Sprintf("accept_log:%d", acceptEntry.GetAcceptSeq())
		entry := &pb.AcceptLogEntry{
			AcceptNum: acceptEntry.GetAcceptNum(),
			AcceptVal: acceptEntry.GetAcceptVal(),
			AcceptSeq: acceptEntry.GetAcceptSeq(),
		}
		entryJSON, err := json.Marshal(entry)
		if err != nil {
			log.Printf("[Node: %s] Failed to marshal accept log entry for seq %d: %v", s.NodeId, entry.AcceptSeq, err)
			continue
		}
		err = s.RedisClient.Set(ctx, acceptLogKey, string(entryJSON), 0).Err()
		if err != nil {
			log.Printf("[Node: %s] Failed to write accept log for seq %d to Redis: %v", s.NodeId, entry.AcceptSeq, err)
			continue
		}

		acceptedAcks = append(acceptedAcks, &pb.Accepted{
			BallotNumber:   acceptEntry.GetAcceptNum(),
			SequenceNumber: acceptEntry.GetAcceptSeq(),
			Message:        acceptEntry.GetAcceptVal(),
			NodeId:         s.NodeId,
		})
	}

	return &pb.NewViewResponse{AcceptedLog: acceptedAcks, NodeId: s.NodeId}, nil
}
