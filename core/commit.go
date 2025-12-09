package core

import (
	"context"
	"fmt"
	"log"
	"strconv"

	pb "paxos/proto"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *PaxosServer) Commit(ctx context.Context, request *pb.CommitRequest) (*emptypb.Empty, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if IsDead(s.State) {
		return &emptypb.Empty{}, fmt.Errorf("node %s is dead, cannot process commit", s.NodeId)
	}
	s.ResetElectionTimer()

	seq := request.GetSequenceNumber()
	msg := request.GetMessage()
	phase := request.GetPhase()

	if seq <= s.LastExecSeq {
		log.Println("Ignore already execute request, sequence number", seq)
		return &emptypb.Empty{}, nil
	}

	log.Printf("Received commit for sequence number %d, phase %s", seq, phase)
	log.Println("Storing in buffer")

	entry := &pb.AcceptLogEntry{
		AcceptNum: request.BallotNumber,
		AcceptSeq: seq,
		AcceptVal: msg,
		Phase:     phase,
	}
	key := GetEntryKey(seq, phase)
	if s.RequestState[key] != Executed {
		s.Pending[key] = entry
		s.RequestState[key] = Committed
	}

	for {
		nextSeq := s.LastExecSeq + 1

		keyIntra := GetEntryKey(nextSeq, pb.TwoPCPhase_INTRA_SHARD)
		if entry, ok := s.Pending[keyIntra]; ok {
			val, success, err := s.executeTransaction(context.Background(), nextSeq, entry)
			if err != nil {
				log.Println("Failed to execute transaction:", "sequence number", nextSeq, "error", err)
				return nil, fmt.Errorf("failed to execute transaction: %v", err)
			}
			delete(s.Pending, keyIntra)
			s.LastExecSeq = nextSeq
			s.RequestState[keyIntra] = Executed
			log.Printf("[Node: %s] Successfully executed and persisted sequence %d (Phase: INTRA_SHARD).", s.NodeId, nextSeq)

			if s.ExecWaiters != nil {
				if ch, ok := s.ExecWaiters[nextSeq]; ok {
					ch <- ExecutionResult{Success: success, Value: val}
					close(ch)
					delete(s.ExecWaiters, nextSeq)
				}
			}
			continue
		}

		keyPrepare := GetEntryKey(nextSeq, pb.TwoPCPhase_PREPARE)
		if entry, ok := s.Pending[keyPrepare]; ok {
			if s.RequestState[keyPrepare] != Executed {
				executedMessage, _, err := s.executeTransaction(context.Background(), nextSeq, entry)
				if err != nil {
					log.Println("Failed to execute transaction:", "sequence number", nextSeq, "error", err)
					return nil, fmt.Errorf("failed to execute transaction: %v", err)
				}
				log.Printf("[Node: %s] Executed PREPARE for sequence %d (not advancing LastExecSeq)", s.NodeId, nextSeq)
				s.RequestState[keyPrepare] = Executed
				s.ExecutionMessage[keyPrepare] = executedMessage
			}
			delete(s.Pending, keyPrepare)
		}

		keyCommit := GetEntryKey(nextSeq, pb.TwoPCPhase_COMMIT)
		keyAbort := GetEntryKey(nextSeq, pb.TwoPCPhase_ABORT)

		var entryToExecute *pb.AcceptLogEntry
		var finalKey string

		if entry, ok := s.Pending[keyCommit]; ok {
			entryToExecute = entry
			finalKey = keyCommit
		} else if entry, ok := s.Pending[keyAbort]; ok {
			entryToExecute = entry
			finalKey = keyAbort
		}

		if entryToExecute != nil {
			// Ensure PREPARE is executed before COMMIT/ABORT
			if s.RequestState[keyPrepare] != Executed {
				log.Printf("[Node: %s] Waiting for PREPARE before executing %s for seq %d", s.NodeId, entryToExecute.Phase, nextSeq)
				break
			}
			val, success, err := s.executeTransaction(context.Background(), nextSeq, entryToExecute)
			if err != nil {
				log.Println("Failed to execute transaction:", "sequence number", nextSeq, "error", err)
				return nil, fmt.Errorf("failed to execute transaction: %v", err)
			}
			delete(s.Pending, finalKey)
			s.LastExecSeq = nextSeq
			s.RequestState[finalKey] = Executed
			log.Printf("[Node: %s] Successfully executed and persisted sequence %d (Phase: %s).", s.NodeId, nextSeq, entryToExecute.Phase)

			if s.ExecWaiters != nil {
				if ch, ok := s.ExecWaiters[nextSeq]; ok {
					if s.ExecutionMessage[keyPrepare] == "Failure: Insufficient funds" {
						val = "Failure: Insufficient funds"
						success = false
					}
					ch <- ExecutionResult{Success: success, Value: val}
					close(ch)
					delete(s.ExecWaiters, nextSeq)
				}
			}
			continue
		}

		break
	}
	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) executeTransaction(ctx context.Context, seq int64, entry *pb.AcceptLogEntry) (string, bool, error) {
	msg := entry.AcceptVal
	phase := entry.Phase

	idempotencyKey := fmt.Sprintf("tx_id:%s_%d", msg.GetClientId(), msg.GetTimestamp())

	tx := msg.GetTransaction()
	fromClient := tx.GetFromClientId()
	toClient := tx.GetToClientId()
	amount := tx.GetAmount()

	log.Printf("[Node: %s] Executing seq %d (Phase: %s): From %s, To %s, Op %s, Amount %d", s.NodeId, seq, phase, fromClient, toClient, tx.GetOp().String(), amount)

	switch phase {
	case pb.TwoPCPhase_INTRA_SHARD:
		return s.executeIntraShard(ctx, seq, msg, idempotencyKey)

	case pb.TwoPCPhase_PREPARE:
		return s.executePrepare(ctx, seq, msg)

	case pb.TwoPCPhase_COMMIT:
		return s.executeCommit(ctx, seq, msg)

	case pb.TwoPCPhase_ABORT:
		return s.executeAbort(ctx, seq, msg)

	default:
		return s.executeIntraShard(ctx, seq, msg, idempotencyKey)
	}
}

func (s *PaxosServer) executeIntraShard(ctx context.Context, seq int64, msg *pb.ClientRequest, idempotencyKey string) (string, bool, error) {
	// Check idempotency
	s.IdempotencyMu.RLock()
	_, exists := s.IdempotencyTable[idempotencyKey]
	s.IdempotencyMu.RUnlock()

	if exists {
		log.Printf("[Node: %s] Detected duplicate transaction for seq %d", s.NodeId, seq)
		return "Duplicate", true, nil
	}

	tx := msg.GetTransaction()
	fromClient := tx.GetFromClientId()

	balanceStr, err := s.RedisClient.Get(ctx, fromClient).Result()
	if err != nil && err != redis.Nil {
		return "", false, fmt.Errorf("failed to get balance for client %s: %v", fromClient, err)
	}

	var currentBalance int64
	if err == redis.Nil {
		currentBalance = 10
	} else {
		currentBalance, _ = strconv.ParseInt(balanceStr, 10, 64)
	}

	amount := tx.GetAmount()
	if currentBalance < amount {
		log.Printf("[Node %s] Transaction FAILED: Insufficient funds for %s", s.NodeId, fromClient)
		s.RedisClient.Set(ctx, idempotencyKey, "done", 0)
		return "Failure: Insufficient funds", false, nil
	}

	pipe := s.RedisClient.TxPipeline()
	pipe.SetNX(ctx, tx.GetFromClientId(), 10, 0)
	pipe.SetNX(ctx, tx.GetToClientId(), 10, 0)
	pipe.IncrBy(ctx, tx.GetFromClientId(), -int64(amount))
	pipe.IncrBy(ctx, tx.GetToClientId(), int64(amount))
	_, err = pipe.Exec(ctx)
	if err != nil {
		return "", false, fmt.Errorf("failed to execute transaction: %v", err)
	}

	s.IdempotencyMu.Lock()
	s.IdempotencyTable[idempotencyKey] = "done"
	s.IdempotencyMu.Unlock()
	return "Success", true, nil
}

func (s *PaxosServer) executePrepare(ctx context.Context, seq int64, msg *pb.ClientRequest) (string, bool, error) {
	tx := msg.GetTransaction()
	fromClient := tx.GetFromClientId()
	toClient := tx.GetToClientId()
	amount := tx.GetAmount()

	// Identify which client is on this shard
	myShard := s.GetNodeShardID(int(s.Port))
	fromShard := s.GetShardID(fromClient)
	toShard := s.GetShardID(toClient)

	targetClient := ""
	isSender := false

	if fromShard == myShard {
		targetClient = fromClient
		isSender = true
	} else if toShard == myShard {
		targetClient = toClient
		isSender = false
	} else {
		// Not involved in this transaction
		return "Ignored", true, nil
	}

	walKey := fmt.Sprintf("wal:%d", seq)
	_, err := s.RedisClient.Get(ctx, walKey).Result()
	if err == nil {
		log.Printf("[Node: %s] Prepare already executed for seq %d (WAL exists), skipping.", s.NodeId, seq)
		return "Prepared", true, nil
	}

	idempotencyKey := fmt.Sprintf("tx_id:%s_%d", msg.GetClientId(), msg.GetTimestamp())

	s.IdempotencyMu.RLock()
	status, exists := s.IdempotencyTable[idempotencyKey]
	s.IdempotencyMu.RUnlock()

	log.Printf("[Node: %s] Idempotency check for %s: status='%s', exists=%v", s.NodeId, idempotencyKey, status, exists)

	if exists {
		if status == "pending" {
			log.Printf("[Node: %s] Transaction %s already prepared (pending), skipping deduction.", s.NodeId, idempotencyKey)
			return "Prepared", true, nil
		}
		if status == "committed" {
			log.Printf("[Node: %s] Transaction %s already committed, skipping.", s.NodeId, idempotencyKey)
			return "Committed", true, nil
		}
	}

	if !s.IsLocked(targetClient) {
		if !s.TryAcquireLock(targetClient) {
			log.Printf("[Node: %s] Failed to acquire lock on %s during PREPARE (locked by another transaction)", s.NodeId, targetClient)
			return "Failed", false, fmt.Errorf("failed to acquire lock on %s", targetClient)
		}
		log.Printf("[Node: %s] Lock acquired on %s for seq %d", s.NodeId, targetClient, seq)
	} else {
		log.Printf("[Node: %s] Lock already held on %s for seq %d (leader node)", s.NodeId, targetClient, seq)
	}

	if isSender {
		balanceStr, err := s.RedisClient.Get(ctx, targetClient).Result()
		if err != nil && err != redis.Nil {
			return "", false, fmt.Errorf("failed to get balance for client %s: %v", targetClient, err)
		}

		var currentBalance int64
		if err == redis.Nil {
			currentBalance = 10
			s.RedisClient.Set(ctx, targetClient, 10, 0)
		} else {
			currentBalance, _ = strconv.ParseInt(balanceStr, 10, 64)
		}

		if currentBalance < amount {
			log.Printf("[Node %s] Transaction FAILED: Insufficient funds for %s", s.NodeId, targetClient)

			go func() {
				acceptReq := &pb.AcceptRequest{
					BallotNumber:   s.CurrentBallot,
					SequenceNumber: seq,
					Message:        msg,
					NodeId:         s.NodeId,
					Phase:          pb.TwoPCPhase_ABORT,
				}
				log.Printf("[Node: %s] Auto-proposing ABORT for seq %d (lock unavailable)", s.NodeId, seq)
				s.BroadcastAccept(context.Background(), acceptReq)
			}()
			return "Failure: Insufficient funds", false, nil
		}

		err = s.RecordToWAL(ctx, seq, currentBalance)
		if err != nil {
			return "", false, err
		}

		_, err = s.RedisClient.IncrBy(ctx, targetClient, -int64(amount)).Result()
		if err != nil {
			return "", false, err
		}

		s.IdempotencyMu.Lock()
		s.IdempotencyTable[idempotencyKey] = "pending"
		s.IdempotencyMu.Unlock()
	} else {
		balanceStr, err := s.RedisClient.Get(ctx, targetClient).Result()
		var currentBalance int64 = 10
		switch err {
		case nil:
			currentBalance, _ = strconv.ParseInt(balanceStr, 10, 64)
		case redis.Nil:
			s.RedisClient.Set(ctx, targetClient, 10, 0)
		}
		err = s.RecordToWAL(ctx, seq, currentBalance)
		if err != nil {
			return "", false, err
		}

		_, err = s.RedisClient.IncrBy(ctx, targetClient, int64(amount)).Result()
		if err != nil {
			return "", false, err
		}

		s.IdempotencyMu.Lock()
		s.IdempotencyTable[idempotencyKey] = "pending"
		s.IdempotencyMu.Unlock()
	}

	if isSender {
		go s.StartCoordinator(ctx, seq, msg)
	} else {
		preparedReq := &pb.TwoPCPrepare{
			Transaction:    tx,
			Timestamp:      msg.GetTimestamp(),
			ClientId:       msg.GetClientId(),
			SequenceNumber: seq,
		}
		go s.sendPreparedToCoordinator(preparedReq)
	}

	return "Prepared", true, nil
}

func (s *PaxosServer) executeCommit(ctx context.Context, seq int64, msg *pb.ClientRequest) (string, bool, error) {
	tx := msg.GetTransaction()
	fromClient := tx.GetFromClientId()
	toClient := tx.GetToClientId()

	myShard := s.GetNodeShardID(int(s.Port))
	targetClient := ""

	if s.GetShardID(fromClient) == myShard {
		targetClient = fromClient
	} else if s.GetShardID(toClient) == myShard {
		targetClient = toClient
	} else {
		return "Ignored", true, nil
	}

	idempotencyKey := fmt.Sprintf("tx_id:%s_%d", msg.GetClientId(), msg.GetTimestamp())

	s.IdempotencyMu.RLock()
	_, exists := s.IdempotencyTable[idempotencyKey]
	s.IdempotencyMu.RUnlock()

	if exists && s.IdempotencyTable[idempotencyKey] == "committed" {
		log.Printf("[Node: %s] Commit already executed for seq %d (idempotency key exists), skipping.", s.NodeId, seq)
		return "Committed", true, nil
	}

	s.ClearWAL(ctx, seq)

	if s.IsLocked(targetClient) {
		s.ReleaseLock(targetClient)
	}

	s.IdempotencyMu.Lock()
	s.IdempotencyTable[idempotencyKey] = "committed"
	s.IdempotencyMu.Unlock()

	return "Committed", true, nil
}

func (s *PaxosServer) executeAbort(ctx context.Context, seq int64, msg *pb.ClientRequest) (string, bool, error) {
	tx := msg.GetTransaction()
	fromClient := tx.GetFromClientId()
	toClient := tx.GetToClientId()

	myShard := s.GetNodeShardID(int(s.Port))
	targetClient := ""
	isSender := s.GetShardID(fromClient) == myShard

	if isSender {
		targetClient = fromClient
	} else if s.GetShardID(toClient) == myShard {
		targetClient = toClient
	} else {
		return "Ignored", true, nil
	}

	idempotencyKey := fmt.Sprintf("tx_id:%s_%d", msg.GetClientId(), msg.GetTimestamp())

	s.IdempotencyMu.RLock()
	status, exists := s.IdempotencyTable[idempotencyKey]
	s.IdempotencyMu.RUnlock()

	if exists && status == "aborted" {
		log.Printf("[Node: %s] Abort already executed for seq %d (idempotency key exists), skipping.", s.NodeId, seq)
		return "Aborted", true, nil
	}

	if !s.IsLocked(targetClient) {
		log.Printf("[Node: %s] Abort already executed for seq %d (lock not held), skipping.", s.NodeId, seq)
		return "Aborted", true, nil
	}

	s.UndoFromWAL(ctx, seq, targetClient)
	s.ReleaseLock(targetClient)

	s.IdempotencyMu.Lock()
	s.IdempotencyTable[idempotencyKey] = "aborted"
	s.IdempotencyMu.Unlock()

	return "Aborted", true, nil
}

func (s *PaxosServer) sendCommit(ctx context.Context, peer string, request *pb.CommitRequest) {
	client := s.Connections[peer]
	_, err := client.Commit(ctx, request)
	if err != nil {
		log.Printf("[Node: %s] Error sending commit to %s: %v\n", s.NodeId, peer, err)
	}
}
