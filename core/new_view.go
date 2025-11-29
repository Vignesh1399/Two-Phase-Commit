package core

import (
	"context"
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
		s.AcceptVotes = make(map[string]map[string]bool)
	}

	for seq := int64(1); seq <= s.HighAcceptedSequenceNumber; seq++ {
		foundAny := false

		// Check for all phases in order of importance/lifecycle
		phases := []pb.TwoPCPhase{pb.TwoPCPhase_INTRA_SHARD, pb.TwoPCPhase_PREPARE, pb.TwoPCPhase_COMMIT, pb.TwoPCPhase_ABORT}

		for _, phase := range phases {
			key := GetEntryKey(seq, phase)
			entry, hasEntry := s.AllAcceptedEntries[key]

			if hasEntry {
				foundAny = true
				s.RequestState[key] = Accepted

				if s.AcceptVotes[key] == nil {
					s.AcceptVotes[key] = make(map[string]bool)
				}
				s.AcceptVotes[key][s.NodeId] = true

				newViewLog = append(newViewLog, &pb.AcceptLogEntry{
					AcceptNum: s.CurrentBallot,
					AcceptSeq: seq,
					AcceptVal: entry.GetAcceptVal(),
					Phase:     entry.GetPhase(),
				})
			}
		}

		if !foundAny {
			log.Printf("[Node: %s] Found gap at sequence %d. Inserting No-Op.", s.NodeId, seq)
			messageToPropose := &pb.ClientRequest{
				Transaction: &pb.Transaction{
					FromClientId: "NO-OP",
					ToClientId:   "NO-OP",
					Amount:       0,
				},
				Timestamp: time.Now().UnixNano(),
				ClientId:  "NO-OP",
			}

			// Create NO-OP entry
			phase := pb.TwoPCPhase_INTRA_SHARD
			key := GetEntryKey(seq, phase)

			entry := &pb.AcceptLogEntry{
				AcceptNum: s.CurrentBallot,
				AcceptVal: messageToPropose,
				AcceptSeq: seq,
				Phase:     phase,
			}
			s.AllAcceptedEntries[key] = entry

			s.RequestState[key] = Accepted
			if s.AcceptVotes[key] == nil {
				s.AcceptVotes[key] = make(map[string]bool)
			}
			s.AcceptVotes[key][s.NodeId] = true

			newViewLog = append(newViewLog, &pb.AcceptLogEntry{
				AcceptNum: s.CurrentBallot,
				AcceptSeq: seq,
				AcceptVal: messageToPropose,
				Phase:     phase,
			})
		}
	}

	if len(newViewLog) == 0 {
		log.Printf("[Node: %s] Logs are already synchronized. No NewView needed.", s.NodeId)
		return
	}

	newViewReq := &pb.NewViewRequest{
		BallotNumber: s.CurrentBallot,
		AcceptLog:    newViewLog,
		NodeId:       s.NodeId,
	}

	// Append to local logs (since we don't send NewView to self)
	requestStr := fmt.Sprintf("%+v", newViewReq)
	s.Log = append(s.Log, requestStr)
	s.NewViewLog = append(s.NewViewLog, requestStr)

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
		key := GetEntryKey(acceptEntry.GetAcceptSeq(), acceptEntry.GetPhase())
		s.AllAcceptedEntries[key] = acceptEntry

		if state := s.RequestState[key]; state != Committed && state != Executed {
			s.RequestState[key] = Accepted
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
			Phase:          acceptEntry.GetPhase(),
		}

		go s.sendAcceptReply(leaderId, accepted)
	}

	return &emptypb.Empty{}, nil
}
