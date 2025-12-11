package core

import (
	"context"
	"fmt"
	"log"

	pb "paxos/proto"
	"paxos/utils"

	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *PaxosServer) getRequiredVotes(level pb.ConsistencyLevel) int {
	switch level {
	case pb.ConsistencyLevel_ALL:
		return len(s.Peers)
	default:
		return len(s.Peers)/2 + 1
	}
}

func (s *PaxosServer) Accept(ctx context.Context, request *pb.AcceptRequest) (*emptypb.Empty, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &emptypb.Empty{}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}
	s.ResetElectionTimer()

	if !utils.IsBallotGreaterThanEqual(request.GetBallotNumber(), s.CurrentBallot) {
		log.Printf("[Node: %s] Rejected ACCEPT: ballot %v is older than promised ballot %v\n", s.NodeId, request.GetBallotNumber(), s.CurrentBallot)
		return &emptypb.Empty{}, nil
	}

	entry := &pb.AcceptLogEntry{
		AcceptNum: request.GetBallotNumber(),
		AcceptVal: request.GetMessage(),
		AcceptSeq: request.GetSequenceNumber(),
		Phase:     request.GetPhase(),
	}

	log.Printf("Accepted proposal for seq %d with ballot %v\n", request.GetSequenceNumber(), request.GetBallotNumber())

	key := GetEntryKey(entry.AcceptSeq, entry.Phase)
	s.AllAcceptedEntries[key] = entry
	if entry.AcceptSeq > s.HighAcceptedSequenceNumber {
		s.HighAcceptedSequenceNumber = entry.AcceptSeq
	}

	accepted := &pb.Accepted{
		BallotNumber:   request.GetBallotNumber(),
		SequenceNumber: request.GetSequenceNumber(),
		Message:        request.GetMessage(),
		NodeId:         s.NodeId,
		Phase:          request.GetPhase(),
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

	seq := accepted.GetSequenceNumber()
	phase := accepted.GetPhase()
	key := GetEntryKey(seq, phase)

	if s.RequestState[key] == Committed || s.RequestState[key] == Executed {
		return &emptypb.Empty{}, nil
	}

	if s.AcceptVotes == nil {
		s.AcceptVotes = make(map[string]map[string]bool)
	}
	if s.AcceptVotes[key] == nil {
		s.AcceptVotes[key] = make(map[string]bool)
	}

	s.AcceptVotes[key][accepted.GetNodeId()] = true
	voteCount := len(s.AcceptVotes[key])

	// Get required votes based on consistency level
	msg := accepted.GetMessage()
	tx := msg.GetTransaction()
	requiredVotes := s.getRequiredVotes(tx.GetConsistencyLevel())

	if voteCount >= requiredVotes {
		if tx.GetConsistencyLevel() == pb.ConsistencyLevel_ALL {
			log.Printf("[Node: %s] ALL consistency: All %d nodes responded for seq %d phase %v. Committing.", s.NodeId, voteCount, seq, phase)
		} else {
			log.Printf("[Node: %s] Quorum reached for seq %d phase %v. Committing.", s.NodeId, seq, phase)
		}
		s.RequestState[key] = Committed

		commitReq := &pb.CommitRequest{
			BallotNumber:   s.CurrentBallot,
			SequenceNumber: seq,
			Message:        accepted.GetMessage(),
			Phase:          accepted.GetPhase(),
		}
		for _, peerAddr := range s.Peers {
			go s.sendCommit(context.Background(), peerAddr, commitReq)
		}

		msg := accepted.GetMessage()
		tx := msg.GetTransaction()
		fromClient := tx.GetFromClientId()

		myShard := s.GetNodeShardID(int(s.Port))
		fromShard := s.GetShardID(fromClient)

		isCoordinator := fromShard == myShard
		if (phase == pb.TwoPCPhase_INTRA_SHARD || phase == pb.TwoPCPhase_COMMIT) &&
			tx.GetConsistencyLevel() == pb.ConsistencyLevel_EVENTUAL {
			replyAddr := msg.GetReplyAddress()
			if replyAddr != "" {
				if s.ExecWaiters != nil {
					if ch, ok := s.ExecWaiters[seq]; ok {
						close(ch)
						delete(s.ExecWaiters, seq)
					}
				}

				go func() {
					client, ok := s.getReplyClient(replyAddr)
					if !ok {
						log.Printf("[Node: %s] No reply client for %s", s.NodeId, replyAddr)
						return
					}
					reply := &pb.ClientReply{
						BallotNumber: s.CurrentBallot,
						Timestamp:    msg.GetTimestamp(),
						ClientId:     msg.GetClientId(),
						Result:       true,
						Value:        "Accepted",
					}
					_, err := client.Reply(context.Background(), reply)
					if err != nil {
						log.Printf("[Node: %s] Failed to send early reply: %v", s.NodeId, err)
					} else {
						log.Printf("[Node: %s] EVENTUAL CONSISTENCY: Sent early reply for seq %d phase %v", s.NodeId, seq, phase)
					}
				}()
			}
		}

		switch phase {
		case pb.TwoPCPhase_COMMIT:
			if isCoordinator {
				go s.sendCommitToParticipant(msg)
			} else {
				go s.sendAckToCoordinator(msg)
			}
		case pb.TwoPCPhase_ABORT:
			if isCoordinator {
				go s.sendAbortToParticipant(msg)
			} else {
				go s.sendAckToCoordinator(msg)
			}
		}

		s.Mu.Unlock()
		s.Commit(context.Background(), commitReq)
		s.Mu.Lock()
	}

	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) BroadcastAccept(ctx context.Context, request *pb.AcceptRequest) {
	s.Mu.Lock()

	key := GetEntryKey(request.SequenceNumber, request.Phase)

	if s.AcceptVotes == nil {
		s.AcceptVotes = make(map[string]map[string]bool)
	}
	if s.AcceptVotes[key] == nil {
		s.AcceptVotes[key] = make(map[string]bool)
	}
	s.AcceptVotes[key][s.NodeId] = true

	s.AllAcceptedEntries[key] = &pb.AcceptLogEntry{
		AcceptNum: request.BallotNumber,
		AcceptSeq: request.SequenceNumber,
		AcceptVal: request.Message,
		Phase:     request.Phase,
	}

	s.Mu.Unlock()

	for _, peerAddr := range s.Peers {
		if peerAddr == s.NodeId {
			continue
		}
		go s.sendAccept(context.Background(), peerAddr, request)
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
