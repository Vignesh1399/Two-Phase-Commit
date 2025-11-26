package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"
)

// TwoPCPrepareRPC is called by the Coordinator to initiate the Prepare phase on the Participant
func (s *PaxosServer) TwoPCPrepareRPC(ctx context.Context, req *pb.TwoPCPrepare) (*emptypb.Empty, error) {
	s.Mu.RLock()
	if s.State != Leader {
		s.Mu.RUnlock()
		return &emptypb.Empty{}, fmt.Errorf("not leader")
	}
	s.Mu.RUnlock()

	log.Printf("[Node: %s] Received TwoPCPrepareRPC for transaction %s_%d", s.NodeId, req.ClientId, req.Timestamp)

	tx := req.Transaction
	toClient := tx.GetToClientId()

	// Check if receiver is locked
	if s.IsLocked(toClient) {
		log.Printf("[Node: %s] Participant rejecting PREPARE: receiver %s is locked", s.NodeId, toClient)

		// Propose ABORT to local cluster
		s.Mu.Lock()
		s.HighAcceptedSequenceNumber++
		currentSequence := s.HighAcceptedSequenceNumber
		currentBallot := s.CurrentBallot
		s.Mu.Unlock()

		clientReq := &pb.ClientRequest{
			Transaction: req.Transaction,
			Timestamp:   req.Timestamp,
			ClientId:    req.ClientId,
		}

		acceptReq := &pb.AcceptRequest{
			BallotNumber:   currentBallot,
			SequenceNumber: currentSequence,
			Message:        clientReq,
			NodeId:         s.NodeId,
			Phase:          pb.TwoPCPhase_ABORT,
		}
		s.BroadcastAccept(context.Background(), acceptReq)

		// Send ABORT back to coordinator
		go s.sendAbortToCoordinator(req)

		return &emptypb.Empty{}, nil
	}

	// Acquire lock on receiver
	if !s.TryAcquireLock(toClient) {
		log.Printf("[Node: %s] Participant failed to acquire lock on %s", s.NodeId, toClient)

		// Send ABORT back to coordinator
		go s.sendAbortToCoordinator(req)

		return &emptypb.Empty{}, nil
	}

	// Propose PREPARE to local Paxos cluster
	clientReq := &pb.ClientRequest{
		Transaction: req.Transaction,
		Timestamp:   req.Timestamp,
		ClientId:    req.ClientId,
	}

	s.Mu.Lock()
	s.HighAcceptedSequenceNumber++
	currentSequence := s.HighAcceptedSequenceNumber
	currentBallot := s.CurrentBallot
	s.Mu.Unlock()

	acceptReq := &pb.AcceptRequest{
		BallotNumber:   currentBallot,
		SequenceNumber: currentSequence,
		Message:        clientReq,
		NodeId:         s.NodeId,
		Phase:          pb.TwoPCPhase_PREPARE,
	}

	log.Printf("[Node: %s] Participant proposing PREPARE for seq %d", s.NodeId, currentSequence)
	s.BroadcastAccept(context.Background(), acceptReq)

	// After consensus, send PREPARED to coordinator
	// We'll do this asynchronously after the PREPARE is committed
	go s.waitForPrepareAndNotifyCoordinator(currentSequence, req)

	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) waitForPrepareAndNotifyCoordinator(seq int64, prepareReq *pb.TwoPCPrepare) {
	// Wait for the PREPARE to be executed
	// We check RequestState periodically
	key := GetEntryKey(seq, pb.TwoPCPhase_PREPARE)
	for i := 0; i < 50; i++ {
		s.Mu.RLock()
		state, ok := s.RequestState[key]
		s.Mu.RUnlock()

		if ok && state == Executed {
			// PREPARE executed, send PREPARED to coordinator
			s.sendPreparedToCoordinator(prepareReq)
			return
		}

		time.Sleep(5 * time.Millisecond)
	}

	log.Printf("[Node: %s] Timeout waiting for PREPARE seq %d to execute", s.NodeId, seq)
}

func (s *PaxosServer) sendPreparedToCoordinator(prepareReq *pb.TwoPCPrepare) {
	// Broadcast to all nodes in coordinator cluster
	fromClient := prepareReq.Transaction.GetFromClientId()
	coordinatorShard := s.GetShardID(fromClient)
	coordinatorNodes := GetClusterPorts(coordinatorShard, s.NodesPerCluster, s.NumShards)

	preparedMsg := &pb.TwoPCPrepared{
		Transaction: prepareReq.Transaction,
		Timestamp:   prepareReq.Timestamp,
		ClientId:    prepareReq.ClientId,
	}

	for _, nodeAddr := range coordinatorNodes {
		if client, ok := s.ClusterConnections[nodeAddr]; ok {
			_, err := client.TwoPCPreparedRPC(context.Background(), preparedMsg)
			if err == nil {
				log.Printf("[Node: %s] Sent PREPARED to coordinator node %s", s.NodeId, nodeAddr)
				return // Success
			}
		}
	}

	log.Printf("[Node: %s] Failed to send PREPARED to any coordinator node", s.NodeId)
}

func (s *PaxosServer) sendAbortToCoordinator(prepareReq *pb.TwoPCPrepare) {
	fromClient := prepareReq.Transaction.GetFromClientId()
	coordinatorShard := s.GetShardID(fromClient)
	coordinatorNodes := GetClusterPorts(coordinatorShard, s.NodesPerCluster, s.NumShards)

	abortMsg := &pb.TwoPCAbort{
		Transaction: prepareReq.Transaction,
		Timestamp:   prepareReq.Timestamp,
		ClientId:    prepareReq.ClientId,
	}

	for _, nodeAddr := range coordinatorNodes {
		if client, ok := s.ClusterConnections[nodeAddr]; ok {
			_, err := client.TwoPCAbortRPC(context.Background(), abortMsg)
			if err == nil {
				log.Printf("[Node: %s] Sent ABORT to coordinator node %s", s.NodeId, nodeAddr)
				return
			}
		}
	}
}

// TwoPCPreparedRPC is called by the Participant to signal that it is Prepared
func (s *PaxosServer) TwoPCPreparedRPC(ctx context.Context, req *pb.TwoPCPrepared) (*emptypb.Empty, error) {
	s.Mu.RLock()
	if s.State != Leader {
		s.Mu.RUnlock()
		return &emptypb.Empty{}, fmt.Errorf("not leader")
	}
	s.Mu.RUnlock()

	log.Printf("[Node: %s] Received TwoPCPreparedRPC for transaction %s_%d", s.NodeId, req.ClientId, req.Timestamp)

	s.CoordinatorStateMu.Lock()
	stateKey := fmt.Sprintf("%d_%s", req.Timestamp, req.ClientId)
	state, ok := s.CoordinatorState[stateKey]
	s.CoordinatorStateMu.Unlock()

	if ok && state.PreparedChan != nil {
		select {
		case state.PreparedChan <- true:
			log.Printf("[Node: %s] Notified coordinator state for %s", s.NodeId, stateKey)
		default:
			log.Printf("[Node: %s] Channel full or closed for %s", s.NodeId, stateKey)
		}
	} else {
		log.Printf("[Node: %s] No coordinator state found for %s", s.NodeId, stateKey)
	}

	return &emptypb.Empty{}, nil
}

// TwoPCCommitRPC is called by the Coordinator to signal Commit
func (s *PaxosServer) TwoPCCommitRPC(ctx context.Context, req *pb.TwoPCCommit) (*emptypb.Empty, error) {
	s.Mu.RLock()
	if s.State != Leader {
		s.Mu.RUnlock()
		return &emptypb.Empty{}, fmt.Errorf("not leader")
	}
	s.Mu.RUnlock()

	log.Printf("[Node: %s] Received TwoPCCommitRPC for transaction %s_%d", s.NodeId, req.ClientId, req.Timestamp)

	clientReq := &pb.ClientRequest{
		Transaction: req.Transaction,
		Timestamp:   req.Timestamp,
		ClientId:    req.ClientId,
	}

	// Find the sequence number used for PREPARE
	// We need to use the SAME sequence number for COMMIT
	s.Mu.Lock()
	var prepareSeq int64 = -1
	for _, entry := range s.Pending {
		if entry.Phase == pb.TwoPCPhase_PREPARE &&
			entry.AcceptVal.GetTimestamp() == req.Timestamp &&
			entry.AcceptVal.GetClientId() == req.ClientId {
			prepareSeq = entry.AcceptSeq
			break
		}
	}

	if prepareSeq == -1 {
		// PREPARE already executed, check AllAcceptedEntries
		for _, entry := range s.AllAcceptedEntries {
			if entry.Phase == pb.TwoPCPhase_PREPARE &&
				entry.AcceptVal.GetTimestamp() == req.Timestamp &&
				entry.AcceptVal.GetClientId() == req.ClientId {
				prepareSeq = entry.AcceptSeq
				break
			}
		}
	}

	if prepareSeq == -1 {
		s.Mu.Unlock()
		return &emptypb.Empty{}, fmt.Errorf("PREPARE not found for transaction")
	}

	currentBallot := s.CurrentBallot
	s.Mu.Unlock()

	acceptReq := &pb.AcceptRequest{
		BallotNumber:   currentBallot,
		SequenceNumber: prepareSeq, // Same sequence as PREPARE
		Message:        clientReq,
		NodeId:         s.NodeId,
		Phase:          pb.TwoPCPhase_COMMIT,
	}

	log.Printf("[Node: %s] Participant proposing COMMIT for seq %d", s.NodeId, prepareSeq)
	s.BroadcastAccept(context.Background(), acceptReq)

	return &emptypb.Empty{}, nil
}

// TwoPCAbortRPC is called by the Coordinator to signal Abort
func (s *PaxosServer) TwoPCAbortRPC(ctx context.Context, req *pb.TwoPCAbort) (*emptypb.Empty, error) {
	s.Mu.RLock()
	if s.State != Leader {
		s.Mu.RUnlock()
		return &emptypb.Empty{}, fmt.Errorf("not leader")
	}
	s.Mu.RUnlock()

	log.Printf("[Node: %s] Received TwoPCAbortRPC for transaction %s_%d", s.NodeId, req.ClientId, req.Timestamp)

	clientReq := &pb.ClientRequest{
		Transaction: req.Transaction,
		Timestamp:   req.Timestamp,
		ClientId:    req.ClientId,
	}

	// Find the sequence number used for PREPARE
	s.Mu.Lock()
	var prepareSeq int64 = -1
	for _, entry := range s.Pending {
		if entry.Phase == pb.TwoPCPhase_PREPARE &&
			entry.AcceptVal.GetTimestamp() == req.Timestamp &&
			entry.AcceptVal.GetClientId() == req.ClientId {
			prepareSeq = entry.AcceptSeq
			break
		}
	}

	if prepareSeq == -1 {
		for _, entry := range s.AllAcceptedEntries {
			if entry.Phase == pb.TwoPCPhase_PREPARE &&
				entry.AcceptVal.GetTimestamp() == req.Timestamp &&
				entry.AcceptVal.GetClientId() == req.ClientId {
				prepareSeq = entry.AcceptSeq
				break
			}
		}
	}

	if prepareSeq == -1 {
		s.Mu.Unlock()
		return &emptypb.Empty{}, fmt.Errorf("PREPARE not found for transaction")
	}

	currentBallot := s.CurrentBallot
	s.Mu.Unlock()

	acceptReq := &pb.AcceptRequest{
		BallotNumber:   currentBallot,
		SequenceNumber: prepareSeq, // Same sequence as PREPARE
		Message:        clientReq,
		NodeId:         s.NodeId,
		Phase:          pb.TwoPCPhase_ABORT,
	}

	log.Printf("[Node: %s] Participant proposing ABORT for seq %d", s.NodeId, prepareSeq)
	s.BroadcastAccept(context.Background(), acceptReq)

	return &emptypb.Empty{}, nil
}

// TwoPCAckRPC is called by Participant to Ack the Commit/Abort (optional, for cleanup)
func (s *PaxosServer) TwoPCAckRPC(ctx context.Context, req *pb.TwoPCAck) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}
