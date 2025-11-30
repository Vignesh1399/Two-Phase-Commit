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

	s.Mu.Lock()
	requestStr := fmt.Sprintf("%+v", req)
	s.Log = append(s.Log, requestStr)
	s.Mu.Unlock()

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
	for i := 0; i < 20; i++ {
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

	s.Mu.Lock()
	requestStr := fmt.Sprintf("%+v", req)
	s.Log = append(s.Log, requestStr)
	s.Mu.Unlock()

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
	requestStr := fmt.Sprintf("%+v", req)
	s.Log = append(s.Log, requestStr)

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

	// Idempotency check: Check if COMMIT already executed for this transaction
	commitKey := GetEntryKey(prepareSeq, pb.TwoPCPhase_COMMIT)
	if state, exists := s.RequestState[commitKey]; exists && (state == Committed || state == Executed) {
		s.Mu.Unlock()
		log.Printf("[Node: %s] COMMIT already processed for seq %d (state: %v), sending ACK and skipping", s.NodeId, prepareSeq, state)
		// Send ACK to coordinator even though we're skipping re-execution
		go s.sendAckToCoordinator(req)
		return &emptypb.Empty{}, nil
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

	requestStr := fmt.Sprintf("%+v", req)
	s.Log = append(s.Log, requestStr)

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
		return &emptypb.Empty{}, nil
	}

	// Idempotency check: Check if ABORT already executed for this transaction
	abortKey := GetEntryKey(prepareSeq, pb.TwoPCPhase_ABORT)
	if state, exists := s.RequestState[abortKey]; exists && (state == Committed || state == Executed) {
		s.Mu.Unlock()
		log.Printf("[Node: %s] ABORT already processed for seq %d (state: %v), sending ACK and skipping", s.NodeId, prepareSeq, state)
		// Send ACK to coordinator even though we're skipping re-execution
		go s.sendAckToCoordinator(req)
		return &emptypb.Empty{}, nil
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

// TwoPCAckRPC is called by Participant to Ack the Commit/Abort
func (s *PaxosServer) TwoPCAckRPC(ctx context.Context, req *pb.TwoPCAck) (*emptypb.Empty, error) {
	log.Printf("[Node: %s] Received ACK for transaction %s_%d", s.NodeId, req.ClientId, req.Timestamp)

	s.Mu.Lock()
	requestStr := fmt.Sprintf("%+v", req)
	s.Log = append(s.Log, requestStr)
	s.Mu.Unlock()

	// Mark the transaction as acknowledged in coordinator state
	s.CoordinatorStateMu.Lock()
	stateKey := fmt.Sprintf("%d_%s", req.Timestamp, req.ClientId)
	if state, ok := s.CoordinatorState[stateKey]; ok {
		state.DecisionAcked = true
		log.Printf("[Node: %s] Marked transaction %s as ACKed", s.NodeId, stateKey)
	}
	s.CoordinatorStateMu.Unlock()

	return &emptypb.Empty{}, nil
}

// sendAckToCoordinator sends ACK to the coordinator shard
func (s *PaxosServer) sendAckToCoordinator(req interface{}) {
	var tx *pb.Transaction
	var timestamp int64
	var clientId string

	// Extract transaction details from COMMIT, ABORT, or ClientRequest
	switch r := req.(type) {
	case *pb.TwoPCCommit:
		tx = r.Transaction
		timestamp = r.Timestamp
		clientId = r.ClientId
	case *pb.TwoPCAbort:
		tx = r.Transaction
		timestamp = r.Timestamp
		clientId = r.ClientId
	case *pb.ClientRequest:
		tx = r.Transaction
		timestamp = r.Timestamp
		clientId = r.ClientId
	default:
		log.Printf("[Node: %s] sendAckToCoordinator called with unsupported type: %T", s.NodeId, req)
		return
	}

	fromClient := tx.GetFromClientId()
	coordinatorShard := s.GetShardID(fromClient)
	coordinatorNodes := GetClusterPorts(coordinatorShard, s.NodesPerCluster, s.NumShards)

	ackMsg := &pb.TwoPCAck{
		Transaction:    tx,
		Timestamp:      timestamp,
		ClientId:       clientId,
		SequenceNumber: 0, // Not used
		Success:        true,
	}

	for _, nodeAddr := range coordinatorNodes {
		if client, ok := s.ClusterConnections[nodeAddr]; ok {
			_, err := client.TwoPCAckRPC(context.Background(), ackMsg)
			if err == nil {
				log.Printf("[Node: %s] Sent ACK to coordinator node %s", s.NodeId, nodeAddr)
				return
			}
		}
	}

	log.Printf("[Node: %s] Failed to send ACK to any coordinator node", s.NodeId)
}
