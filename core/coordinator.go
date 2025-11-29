package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"
	"time"
)

// StartCoordinator initiates the 2PC process as the Coordinator
// This is called after the Coordinator Cluster has executed the PREPARE phase
func (s *PaxosServer) StartCoordinator(ctx context.Context, seq int64, msg *pb.ClientRequest) {
	// Only the Leader should run the coordinator logic
	s.Mu.RLock()
	isLeader := s.State == Leader
	s.Mu.RUnlock()

	if !isLeader {
		return
	}

	go s.runCoordinatorLogic(seq, msg)
}

func (s *PaxosServer) runCoordinatorLogic(seq int64, msg *pb.ClientRequest) {
	tx := msg.GetTransaction()
	toClient := tx.GetToClientId()
	participantShard := s.GetShardID(toClient)

	log.Printf("[Node: %s] Coordinator starting 2PC for seq %d (Participant Shard: %d)", s.NodeId, seq, participantShard)

	// 1. Send PREPARE to Participant cluster (broadcast to all nodes)
	participantNodes := GetClusterPorts(participantShard, s.NodesPerCluster, s.NumShards)

	prepareMsg := &pb.TwoPCPrepare{
		Transaction:    tx,
		Timestamp:      msg.GetTimestamp(),
		ClientId:       msg.GetClientId(),
		SequenceNumber: seq,
	}

	sent := false
	for _, nodeAddr := range participantNodes {
		client, ok := s.ClusterConnections[nodeAddr]
		if !ok {
			continue
		}

		log.Printf("[Node: %s] Sending TwoPCPrepareRPC to %s", s.NodeId, nodeAddr)

		_, err := client.TwoPCPrepareRPC(context.Background(), prepareMsg)
		if err == nil {
			// Success (Node is Leader and accepted)
			log.Printf("[Node: %s] TwoPCPrepareRPC accepted by %s", s.NodeId, nodeAddr)
			sent = true
			break
		} else {
			log.Printf("[Node: %s] TwoPCPrepareRPC failed for %s: %v", s.NodeId, nodeAddr, err)
		}
	}

	if !sent {
		log.Printf("[Node: %s] Failed to send Prepare to any node in shard %d", s.NodeId, participantShard)
		s.proposeAbort(seq, msg, "Failed to contact participant cluster")
		return
	}

	// 2. Wait for PREPARED or ABORT response from participant
	respChan := make(chan bool, 1)

	s.CoordinatorStateMu.Lock()
	stateKey := fmt.Sprintf("%d_%s", msg.GetTimestamp(), msg.GetClientId())
	s.CoordinatorState[stateKey] = &TwoPCCoordinatorState{
		Transaction:    tx,
		Timestamp:      msg.GetTimestamp(),
		ClientID:       msg.GetClientId(),
		SequenceNumber: seq,
		PreparePhase:   true,
		PreparedChan:   respChan,
	}
	s.CoordinatorStateMu.Unlock()

	// Wait for response with timeout
	select {
	case success := <-respChan:
		if success {
			log.Printf("[Node: %s] Received PREPARED from participant. Committing...", s.NodeId)
			s.proposeCommit(seq, msg)
		} else {
			log.Printf("[Node: %s] Received ABORT from participant. Aborting...", s.NodeId)
			s.proposeAbort(seq, msg, "Participant aborted")
		}
	case <-time.After(100 * time.Millisecond):
		log.Printf("[Node: %s] Timeout waiting for participant. Aborting...", s.NodeId)
		s.proposeAbort(seq, msg, "Timeout")
	}

	// NOTE: Do NOT delete CoordinatorState here!
	// The state is needed by sendCommitToParticipant/sendAbortToParticipant
	// to check for ACK. It will be cleaned up after ACK is received.
}

func (s *PaxosServer) proposeCommit(seq int64, msg *pb.ClientRequest) {
	// Propose COMMIT phase to own cluster using the SAME sequence number
	s.Mu.Lock()
	currentBallot := s.CurrentBallot
	s.Mu.Unlock()

	acceptReq := &pb.AcceptRequest{
		BallotNumber:   currentBallot,
		SequenceNumber: seq, // Same sequence as PREPARE
		Message:        msg,
		NodeId:         s.NodeId,
		Phase:          pb.TwoPCPhase_COMMIT,
	}

	log.Printf("[Node: %s] Coordinator proposing COMMIT for seq %d", s.NodeId, seq)
	s.BroadcastAccept(context.Background(), acceptReq)
}

func (s *PaxosServer) proposeAbort(seq int64, msg *pb.ClientRequest, reason string) {
	log.Printf("[Node: %s] Coordinator aborting transaction (reason: %s)", s.NodeId, reason)

	// Propose ABORT phase to own cluster using the SAME sequence number
	s.Mu.Lock()
	currentBallot := s.CurrentBallot
	s.Mu.Unlock()

	acceptReq := &pb.AcceptRequest{
		BallotNumber:   currentBallot,
		SequenceNumber: seq, // Same sequence as PREPARE
		Message:        msg,
		NodeId:         s.NodeId,
		Phase:          pb.TwoPCPhase_ABORT,
	}

	log.Printf("[Node: %s] Coordinator proposing ABORT for seq %d", s.NodeId, seq)
	s.BroadcastAccept(context.Background(), acceptReq)
}

func (s *PaxosServer) sendCommitToParticipant(msg *pb.ClientRequest) {
	tx := msg.GetTransaction()
	toClient := tx.GetToClientId()
	participantShard := s.GetShardID(toClient)
	participantNodes := GetClusterPorts(participantShard, s.NodesPerCluster, s.NumShards)

	commitMsg := &pb.TwoPCCommit{
		Transaction: tx,
		Timestamp:   msg.GetTimestamp(),
		ClientId:    msg.GetClientId(),
	}

	// Retry until ACK is received
	stateKey := fmt.Sprintf("%d_%s", msg.GetTimestamp(), msg.GetClientId())
	for {
		// Check if ACK received
		s.CoordinatorStateMu.RLock()
		state, ok := s.CoordinatorState[stateKey]
		if ok && state.DecisionAcked {
			s.CoordinatorStateMu.RUnlock()
			log.Printf("[Node: %s] ACK received for COMMIT, stopping retry", s.NodeId)

			// Cleanup coordinator state now that ACK is received
			s.CoordinatorStateMu.Lock()
			delete(s.CoordinatorState, stateKey)
			s.CoordinatorStateMu.Unlock()
			return
		}
		s.CoordinatorStateMu.RUnlock()

		// Send COMMIT to participant
		for _, nodeAddr := range participantNodes {
			if client, ok := s.ClusterConnections[nodeAddr]; ok {
				_, err := client.TwoPCCommitRPC(context.Background(), commitMsg)
				if err == nil {
					log.Printf("[Node: %s] Sent COMMIT to participant node %s", s.NodeId, nodeAddr)
					break
				}
			}
		}

		// Wait before retry
		time.Sleep(5 * time.Millisecond)
	}
}

func (s *PaxosServer) sendAbortToParticipant(msg *pb.ClientRequest) {
	tx := msg.GetTransaction()
	toClient := tx.GetToClientId()
	participantShard := s.GetShardID(toClient)
	participantNodes := GetClusterPorts(participantShard, s.NodesPerCluster, s.NumShards)

	abortMsg := &pb.TwoPCAbort{
		Transaction: tx,
		Timestamp:   msg.GetTimestamp(),
		ClientId:    msg.GetClientId(),
	}

	// Retry until ACK is received
	stateKey := fmt.Sprintf("%d_%s", msg.GetTimestamp(), msg.GetClientId())
	for {
		// Check if ACK received
		s.CoordinatorStateMu.RLock()
		state, ok := s.CoordinatorState[stateKey]
		if ok && state.DecisionAcked {
			s.CoordinatorStateMu.RUnlock()
			log.Printf("[Node: %s] ACK received for ABORT, stopping retry", s.NodeId)

			// Cleanup coordinator state now that ACK is received
			s.CoordinatorStateMu.Lock()
			delete(s.CoordinatorState, stateKey)
			s.CoordinatorStateMu.Unlock()
			return
		}
		s.CoordinatorStateMu.RUnlock()

		// Send ABORT to participant
		for _, nodeAddr := range participantNodes {
			if client, ok := s.ClusterConnections[nodeAddr]; ok {
				_, err := client.TwoPCAbortRPC(context.Background(), abortMsg)
				if err == nil {
					log.Printf("[Node: %s] Sent ABORT to participant node %s", s.NodeId, nodeAddr)
					break
				}
			}
		}

		// Wait before retry
		time.Sleep(5 * time.Millisecond)
	}
}
