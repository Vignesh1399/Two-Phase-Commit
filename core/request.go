package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"
	"strconv"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *PaxosServer) Request(ctx context.Context, request *pb.ClientRequest) (*emptypb.Empty, error) {
	tx := request.GetTransaction()
	fromClient := tx.GetFromClientId()

	if tx.GetOp() == pb.OpType_READ && tx.GetConsistencyLevel() == pb.ConsistencyLevel_EVENTUAL {
		s.Mu.RLock()
		if IsDead(s.State) {
			s.Mu.RUnlock()
			return &emptypb.Empty{}, fmt.Errorf("node %s is dead", s.NodeId)
		}
		s.Mu.RUnlock()

		balanceStr, err := s.RedisClient.Get(ctx, fromClient).Result()
		var currentBalance int64 = 10
		if err == nil {
			currentBalance, _ = strconv.ParseInt(balanceStr, 10, 64)
		}

		replyAddr := request.GetReplyAddress()
		if replyAddr != "" {
			if client, ok := s.getReplyClient(replyAddr); ok {
				reply := &pb.ClientReply{
					Timestamp: request.GetTimestamp(),
					ClientId:  request.GetClientId(),
					Result:    true,
					Value:     fmt.Sprintf("%d", currentBalance),
				}
				client.Reply(context.Background(), reply)
			}
		}

		log.Printf("[Node: %s] EVENTUAL READ for %s: %d", s.NodeId, fromClient, currentBalance)
		return &emptypb.Empty{}, nil
	}

	s.Mu.Lock()
	if IsDead(s.State) {
		log.Printf("[Node %s State is dead]", s.NodeId)
		s.Mu.Unlock()
		return &emptypb.Empty{}, fmt.Errorf("node %s is dead, cannot process request", s.NodeId)
	}

	if s.State == Starting {
		log.Printf("[Node %s State is starting]", s.NodeId)
		s.Mu.Unlock()
		return &emptypb.Empty{}, fmt.Errorf("node starting")
	}
	if s.State != Leader {
		nodeId := s.NodeId
		log.Printf("[Node %s State is not leader]", s.NodeId)
		s.Mu.Unlock()
		return &emptypb.Empty{}, fmt.Errorf("%s not leader", nodeId)
	}
	s.Mu.Unlock()

	toClient := tx.GetToClientId()

	fromShard := s.GetShardID(fromClient)
	toShard := s.GetShardID(toClient)
	myShard := s.GetNodeShardID(int(s.Port))

	isReadOnly := tx.GetOp() == pb.OpType_READ

	if !isReadOnly && fromShard != toShard {
		idempotencyKey := fmt.Sprintf("tx_id:%s_%d", request.GetClientId(), request.GetTimestamp())

		s.IdempotencyMu.RLock()
		status, exists := s.IdempotencyTable[idempotencyKey]
		s.IdempotencyMu.RUnlock()

		if exists {
			log.Printf("[Node: %s] Detected duplicate cross-shard request (key: %s, status: %s)", s.NodeId, idempotencyKey, status)

			replyAddr := request.GetReplyAddress()
			if replyAddr != "" {
				if client, ok := s.getReplyClient(replyAddr); ok {
					reply := &pb.ClientReply{
						Timestamp: request.GetTimestamp(),
						ClientId:  request.GetClientId(),
						Result:    true,
						Value:     "Duplicate",
					}
					client.Reply(context.Background(), reply)
				}
			}
			return &emptypb.Empty{}, nil
		}

		if fromShard != myShard {
			return &emptypb.Empty{}, fmt.Errorf("received cross-shard tx but I am not coordinator (my: %d, sender: %d)", myShard, fromShard)
		}

		if s.IsLocked(fromClient) {
			log.Printf("[Node: %s] SKIPPING CROSS-SHARD transaction %s->%s (sender locked)", s.NodeId, fromClient, toClient)
			return &emptypb.Empty{}, nil
		}

		balanceStr, err := s.RedisClient.Get(ctx, fromClient).Result()
		var senderBalance int64 = 10
		if err == nil {
			senderBalance, _ = strconv.ParseInt(balanceStr, 10, 64)
		}
		if senderBalance < tx.GetAmount() {
			log.Printf("[Node: %s] SKIPPING CROSS-SHARD transaction %s->%s: insufficient funds (balance: %d, amount: %d)", s.NodeId, fromClient, toClient, senderBalance, tx.GetAmount())
			return &emptypb.Empty{}, nil
		}

		if !s.TryAcquireLock(fromClient) {
			log.Printf("[Node: %s] Failed to acquire lock on sender %s", s.NodeId, fromClient)
			return &emptypb.Empty{}, nil
		}

		s.Mu.Lock()
		s.HighAcceptedSequenceNumber++
		currentSequence := s.HighAcceptedSequenceNumber
		currentBallot := s.CurrentBallot
		if s.ExecWaiters == nil {
			s.ExecWaiters = make(map[int64]chan ExecutionResult)
		}
		execCh := make(chan ExecutionResult, 1)
		s.ExecWaiters[currentSequence] = execCh
		s.Mu.Unlock()

		log.Printf("%s Coordinator starting AcceptRequest, assigning seq %d, phase %v\n", s.NodeId, currentSequence, pb.TwoPCPhase_PREPARE)
		acceptReq := &pb.AcceptRequest{
			BallotNumber:   currentBallot,
			SequenceNumber: currentSequence,
			Message:        request,
			NodeId:         s.NodeId,
			Phase:          pb.TwoPCPhase_PREPARE,
		}
		s.BroadcastAccept(context.Background(), acceptReq)

		go s.waitForConsensusAndReply(currentSequence, currentBallot, request, execCh)

		return &emptypb.Empty{}, nil
	}

	isIntraShard := false
	if isReadOnly {
		isIntraShard = (fromShard == myShard)
	} else {
		isIntraShard = (fromShard == toShard && fromShard == myShard)
	}

	if isIntraShard {
		idempotencyKey := fmt.Sprintf("tx_id:%s_%d", request.GetClientId(), request.GetTimestamp())

		s.IdempotencyMu.RLock()
		status, exists := s.IdempotencyTable[idempotencyKey]
		s.IdempotencyMu.RUnlock()

		if exists {
			log.Printf("[Node: %s] Detected duplicate intra-shard request (key: %s, status: %s)", s.NodeId, idempotencyKey, status)

			replyAddr := request.GetReplyAddress()
			if replyAddr != "" {
				if client, ok := s.getReplyClient(replyAddr); ok {
					reply := &pb.ClientReply{
						Timestamp: request.GetTimestamp(),
						ClientId:  request.GetClientId(),
						Result:    true,
						Value:     "Duplicate",
					}
					client.Reply(context.Background(), reply)
				}
			}
			return &emptypb.Empty{}, nil
		}

		if tx.GetOp() == pb.OpType_READ {
			if s.IsLocked(fromClient) {
				log.Printf("[Node: %s] SKIPPING READ transaction for %s (locked)", s.NodeId, fromClient)
				return &emptypb.Empty{}, nil
			}

			balanceStr, err := s.RedisClient.Get(ctx, fromClient).Result()
			var currentBalance int64 = 10
			if err == nil {
				currentBalance, _ = strconv.ParseInt(balanceStr, 10, 64)
			}

			replyAddr := request.GetReplyAddress()
			if replyAddr != "" {
				if client, ok := s.getReplyClient(replyAddr); ok {
					reply := &pb.ClientReply{
						BallotNumber: s.CurrentBallot,
						Timestamp:    request.GetTimestamp(),
						ClientId:     request.GetClientId(),
						Result:       true,
						Value:        fmt.Sprintf("%d", currentBalance),
					}
					_, err := client.Reply(context.Background(), reply)
					if err != nil {
						log.Printf("[Node: %s] Failed to send read reply: %v", s.NodeId, err)
					}
				}
			}

			log.Printf("[Node: %s] READ (fast-path) for %s: %d", s.NodeId, fromClient, currentBalance)
			return &emptypb.Empty{}, nil
		} else {
			if s.IsLocked(fromClient) || s.IsLocked(toClient) {
				log.Printf("[Node: %s] SKIPPING TRANSFER transaction %s->%s (one or both locked)", s.NodeId, fromClient, toClient)
				return &emptypb.Empty{}, nil
			}
		}
	}

	s.Mu.Lock()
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
		Phase:          pb.TwoPCPhase_INTRA_SHARD,
	}
	s.BroadcastAccept(context.Background(), acceptReq)

	go s.waitForConsensusAndReply(currentSequence, currentBallot, request, execCh)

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
