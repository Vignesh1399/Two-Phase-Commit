package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"
)

func (s *PaxosServer) Request(ctx context.Context, request *pb.ClientRequest) (*pb.ClientReply, error) {
	s.Mu.Lock()
	if IsDead(s.State) {
		s.Mu.Unlock()
		return &pb.ClientReply{
			Result: false,
		}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}
	if s.State == Starting {
		s.startElection()
		s.ResetElectionTimer()
		// s.Mu.Unlock()
		// return &pb.ClientReply{
		// 	Result: false,
		// }, fmt.Errorf("%s node is starting election", s.NodeId)
	}
	if s.State != Leader {
		ballot := s.CurrentBallot
		nodeId := s.NodeId
		s.Mu.Unlock()
		return &pb.ClientReply{
			Result:       false,
			BallotNumber: ballot,
		}, fmt.Errorf("%s node is not the leader", nodeId)
	}

	requestStr := fmt.Sprintf("%+v", request)
	s.Log = append(s.Log, requestStr)

	s.HighAcceptedSequenceNumber++
	currentSequence := s.HighAcceptedSequenceNumber
	currentBallot := s.CurrentBallot
	s.Mu.Unlock()
	log.Printf("%s Leader received request, assigning seq %d\n", s.NodeId, currentSequence)
	acceptReq := &pb.AcceptRequest{
		BallotNumber:   currentBallot,
		SequenceNumber: currentSequence,
		Message:        request,
	}
	quorum := len(s.Peers)/2 + 1
	acceptedCount := s.BroadcastAcceptAndWaitForVotes(ctx, acceptReq)
	success := acceptedCount >= quorum
	if success {
		log.Printf("[Node: %s] Quorum reached for seq %d (%d/%d votes)\n", s.NodeId, currentSequence, acceptedCount, len(s.Peers))
		s.Mu.Lock()
		s.RequestState[currentSequence] = Accepted
		alreadyExecuted := s.LastExecSeq >= currentSequence
		var execCh chan bool
		if !alreadyExecuted {
			if s.ExecWaiters == nil {
				s.ExecWaiters = make(map[int64]chan bool)
			}
			execCh = make(chan bool, 1)
			s.ExecWaiters[currentSequence] = execCh
		}
		s.Mu.Unlock()
		commitReq := &pb.CommitRequest{
			BallotNumber:   currentBallot,
			SequenceNumber: currentSequence,
			Message:        request,
		}

		for _, peerAddr := range s.Peers {
			go s.sendCommit(context.Background(), peerAddr, commitReq)
		}

		if alreadyExecuted {
			reply := &pb.ClientReply{
				BallotNumber: currentBallot,
				Timestamp:    request.GetTimestamp(),
				ClientId:     request.GetClientId(),
				Result:       true,
			}
			s.updateLastReplyTimestamp(request.GetClientId(), request.GetTimestamp())
			return reply, nil
		}

		select {
		case <-execCh:
			reply := &pb.ClientReply{
				BallotNumber: currentBallot,
				Timestamp:    request.GetTimestamp(),
				ClientId:     request.GetClientId(),
				Result:       true,
			}
			s.updateLastReplyTimestamp(request.GetClientId(), request.GetTimestamp())
			return reply, nil
		case <-ctx.Done():
			s.Mu.Lock()
			delete(s.ExecWaiters, currentSequence)
			s.Mu.Unlock()
			return &pb.ClientReply{
				BallotNumber: currentBallot,
				Result:       false,
			}, ctx.Err()
		}

	} else {
		log.Printf("[Node: %s] Quorum FAILED for seq %d (%d/%d votes)\n", s.NodeId, currentSequence, acceptedCount, len(s.Peers))
		s.BecomeFollower()
		return &pb.ClientReply{
			BallotNumber: currentBallot,
			Result:       false,
		}, fmt.Errorf("%s Accept Quorum failed for Node", s.NodeId)
	}
}
