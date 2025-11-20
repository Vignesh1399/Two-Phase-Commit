package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	pb "paxos/proto"
	"paxos/utils"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *PaxosServer) ProposeNewView() {
	s.Mu.Lock()
	defer s.Mu.Unlock()

	log.Printf("[Node: %s] Becoming leader. Building and proposing a new view to synchronize logs.", s.NodeId)
	var newViewLog []*pb.AcceptLogEntry

	if s.AcceptVotes == nil {
		s.AcceptVotes = make(map[int64]map[string]bool)
	}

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

		s.RequestState[seq] = Accepted

		if s.AcceptVotes[seq] == nil {
			s.AcceptVotes[seq] = make(map[string]bool)
		}
		s.AcceptVotes[seq][s.NodeId] = true

		newViewLog = append(newViewLog, &pb.AcceptLogEntry{
			AcceptNum: s.CurrentBallot,
			AcceptSeq: seq,
			AcceptVal: messageToPropose,
		})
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
		NodeId:       s.NodeId,
	}

	log.Printf("[Node: %s] NewView proposed. Waiting for Accepted messages from backups.", s.NodeId)
	for _, peerAddr := range s.Peers {
		if peerAddr == s.NodeId {
			continue
		}
		go s.sendNewView(peerAddr, newViewReq)
	}
}

func (s *PaxosServer) sendNewView(peer string, req *pb.NewViewRequest) {
	s.Mu.RLock()
	client, ok := s.Connections[peer]
	s.Mu.RUnlock()
	if !ok {
		return
	}
	client.NewView(context.Background(), req)
}

func (s *PaxosServer) NewView(ctx context.Context, request *pb.NewViewRequest) (*emptypb.Empty, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &emptypb.Empty{}, fmt.Errorf("node %s is dead, cannot process commit", s.NodeId)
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
	leaderId := request.GetNodeId()

	for _, acceptEntry := range request.GetAcceptLog() {
		acceptLogKey := fmt.Sprintf("accept_log:%d", acceptEntry.GetAcceptSeq())
		entryJSON, _ := json.Marshal(acceptEntry)
		s.RedisClient.Set(ctx, acceptLogKey, string(entryJSON), 0)

		s.AllAcceptedEntries[acceptEntry.GetAcceptSeq()] = acceptEntry
		if state := s.RequestState[acceptEntry.GetAcceptSeq()]; state != Committed && state != Executed {
			s.RequestState[acceptEntry.GetAcceptSeq()] = Accepted
		}
		if acceptEntry.GetAcceptSeq() > s.HighAcceptedSequenceNumber {
			s.HighAcceptedSequenceNumber = acceptEntry.GetAcceptSeq()
		}

		// Construct Accepted message
		accepted := &pb.Accepted{
			BallotNumber:   acceptEntry.GetAcceptNum(),
			SequenceNumber: acceptEntry.GetAcceptSeq(),
			Message:        acceptEntry.GetAcceptVal(),
			NodeId:         s.NodeId,
		}
		// shoudl I update request state to accepted?

		go s.sendAcceptReply(leaderId, accepted)
	}

	return &emptypb.Empty{}, nil
}
