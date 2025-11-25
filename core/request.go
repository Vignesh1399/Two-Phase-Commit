package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *PaxosServer) Request(ctx context.Context, request *pb.ClientRequest) (*emptypb.Empty, error) {
	s.Mu.RLock()
	if IsDead(s.State) {
		s.Mu.RUnlock()
		return &emptypb.Empty{}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}
	if s.State == Starting {
		s.Mu.RUnlock()
		return &emptypb.Empty{}, fmt.Errorf("node starting")
	}
	if s.State != Leader {
		nodeId := s.NodeId
		s.Mu.RUnlock()
		return &emptypb.Empty{}, fmt.Errorf("%s not leader", nodeId)
	}
	s.Mu.RUnlock()

	tx := request.GetTransaction()
	fromClient := tx.GetFromClientId()
	toClient := tx.GetToClientId()

	// Check if this is a cross-shard transaction
	// For now, we'll handle intra-shard transactions with lock checking
	// Cross-shard routing will be added in Phase 3
	fromShard := s.GetShardID(fromClient)
	toShard := s.GetShardID(toClient)
	myShard := s.GetNodeShardID(int(s.Port))

	// For intra-shard transactions, check locks before processing
	if fromShard == toShard && fromShard == myShard {
		// Intra-shard transaction - check locks
		if tx.GetOp() == pb.OpType_READ {
			// Read operation - only need lock on sender
			if s.IsLocked(fromClient) {
				log.Printf("[Node: %s] SKIPPING READ transaction for %s (locked)", s.NodeId, fromClient)
				// Return success but don't process - transaction is skipped
				return &emptypb.Empty{}, nil
			}
		} else {
			// Transfer operation - need locks on both sender and receiver
			if s.IsLocked(fromClient) || s.IsLocked(toClient) {
				log.Printf("[Node: %s] SKIPPING TRANSFER transaction %s->%s (one or both locked)", s.NodeId, fromClient, toClient)
				// Return success but don't process - transaction is skipped
				return &emptypb.Empty{}, nil
			}
		}
	}
	// TODO: Phase 3 - Add cross-shard transaction routing here

	s.Mu.Lock()

	requestStr := fmt.Sprintf("%+v", request)
	s.Log = append(s.Log, requestStr)

	s.HighAcceptedSequenceNumber++
	currentSequence := s.HighAcceptedSequenceNumber
	currentBallot := s.CurrentBallot
	if s.ExecWaiters == nil {
		s.ExecWaiters = make(map[int64]chan ExecutionResult)
	}
	execCh := make(chan ExecutionResult, 1)
	s.ExecWaiters[currentSequence] = execCh
	s.Mu.Unlock()

	log.Printf("%s Leader received request, assigning seq %d\n", s.NodeId, currentSequence)
	acceptReq := &pb.AcceptRequest{
		BallotNumber:   currentBallot,
		SequenceNumber: currentSequence,
		Message:        request,
		NodeId:         s.NodeId,
		Phase:          pb.TwoPCPhase_INTRA_SHARD, // Intra-shard transaction (no 2PC)
	}
	s.BroadcastAccept(context.Background(), acceptReq)

	// 2. ASYNC: Wait for consensus in background, then call back client
	go s.waitForConsensusAndReply(currentSequence, currentBallot, request, execCh)

	// 3. Return immediately to client
	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) waitForConsensusAndReply(seq int64, ballot *pb.BallotNum, req *pb.ClientRequest, execCh chan ExecutionResult) {
	waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var result ExecutionResult
	success := false

	select {
	case res := <-execCh:
		result = res
		success = res.Success
	case <-waitCtx.Done():
		success = false
		s.Mu.Lock()
		delete(s.ExecWaiters, seq)
		s.Mu.Unlock()
	}

	if success {
		s.updateLastReplyTimestamp(req.GetClientId(), req.GetTimestamp())
	}

	reply := &pb.ClientReply{
		BallotNumber: ballot,
		Timestamp:    req.GetTimestamp(),
		ClientId:     req.GetClientId(),
		Result:       success,
		Value:        result.Value,
	}

	replyAddr := req.GetReplyAddress()
	if replyAddr == "" {
		return
	}

	client, ok := s.getReplyClient(replyAddr)
	if !ok {
		log.Printf("No reply client configured for %s", replyAddr)
		return
	}

	_, err := client.Reply(context.Background(), reply)
	if err != nil {
		log.Printf("Failed to send callback to client: %v", err)
	}
}

func (s *PaxosServer) getReplyClient(address string) (pb.ClientListenerClient, bool) {
	s.ReplyClientsMu.RLock()
	client, ok := s.ReplyClients[address]
	s.ReplyClientsMu.RUnlock()
	return client, ok
}
