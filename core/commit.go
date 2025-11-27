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

	// add to log
	requestStr := fmt.Sprintf("%+v", request)
	s.Log = append(s.Log, requestStr)

	seq := request.GetSequenceNumber()
	msg := request.GetMessage()
	phase := request.GetPhase()

	if seq <= s.LastExecSeq {
		log.Println("Ignore already execute request, sequence number", seq)
		return &emptypb.Empty{}, nil
	}

	log.Printf("Received commit for sequence number %d, phase %s", seq, phase)
	log.Println("Storing in buffer")

	// Store as AcceptLogEntry to preserve phase info
	// Store as AcceptLogEntry to preserve phase info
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

		// Check for INTRA_SHARD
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

			// Notify ExecWaiters
			if s.ExecWaiters != nil {
				if ch, ok := s.ExecWaiters[nextSeq]; ok {
					ch <- ExecutionResult{Success: success, Value: val}
					close(ch)
					delete(s.ExecWaiters, nextSeq)
				}
			}
			continue
		}

		// Check for PREPARE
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
			// Don't delete from Pending yet? Actually we can delete if we mark as Executed.
			// But if we delete, we can't re-execute if needed (idempotency handles re-execution).
			// Let's delete to keep Pending clean.
			delete(s.Pending, keyPrepare)
		}

		// Check for COMMIT or ABORT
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

			// Notify ExecWaiters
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

		// If we are here, we either executed PREPARE and are waiting for COMMIT/ABORT,
		// or we didn't find anything for nextSeq.
		break
	}
	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) executeTransaction(ctx context.Context, seq int64, entry *pb.AcceptLogEntry) (string, bool, error) {
	msg := entry.AcceptVal
	phase := entry.Phase

	idempotencyKey := fmt.Sprintf("tx_id:%s_%d", msg.GetClientId(), msg.GetTimestamp())

	// For 2PC phases, we might execute multiple times (Prepare, Commit), so simple idempotency check
	// based on ID might be too aggressive if it blocks Commit after Prepare.
	// However, for now, let's keep it simple and assume different phases have different effects.

	tx := msg.GetTransaction()
	fromClient := tx.GetFromClientId()
	toClient := tx.GetToClientId()
	amount := tx.GetAmount()

	log.Printf("[Node: %s] Executing seq %d (Phase: %s): From %s, To %s, Op %s, Amount %d", s.NodeId, seq, phase, fromClient, toClient, tx.GetOp().String(), amount)

	// Handle different phases
	switch phase {
	case pb.TwoPCPhase_INTRA_SHARD:
		return s.executeIntraShard(ctx, seq, msg, idempotencyKey)

	case pb.TwoPCPhase_PREPARE:
		// 1. Acquire locks
		// 2. Check balance
		// 3. Record WAL
		// 4. Apply change
		return s.executePrepare(ctx, seq, msg)

	case pb.TwoPCPhase_COMMIT:
		// 1. Clear WAL
		// 2. Release locks
		return s.executeCommit(ctx, seq, msg)

	case pb.TwoPCPhase_ABORT:
		// 1. Undo from WAL
		// 2. Release locks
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

	if tx.GetOp() == pb.OpType_READ {
		// Get Balance
		balanceStr, err := s.RedisClient.Get(ctx, fromClient).Result()
		var currentBalance int64 = 0
		switch err {
		case redis.Nil:
			currentBalance = 10 // Default
		case nil:
			currentBalance, _ = strconv.ParseInt(balanceStr, 10, 64)
		default:
			return "", false, fmt.Errorf("failed to read balance for %s: %v", fromClient, err)
		}

		// Persist execution state
		s.IdempotencyMu.Lock()
		s.IdempotencyTable[idempotencyKey] = "done"
		s.IdempotencyMu.Unlock()
		return fmt.Sprintf("%d", currentBalance), true, nil
	}

	// Transfer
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

	// Execute transaction atomically
	pipe := s.RedisClient.TxPipeline()
	pipe.SetNX(ctx, tx.GetFromClientId(), 10, 0)
	pipe.SetNX(ctx, tx.GetToClientId(), 10, 0)
	pipe.IncrBy(ctx, tx.GetFromClientId(), -int64(amount))
	pipe.IncrBy(ctx, tx.GetToClientId(), int64(amount))
	// pipe.Set(ctx, idempotencyKey, "done", 0) // Removed: Idempotency is now in-memory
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

	// Idempotency check: If WAL exists, we already executed Prepare for THIS sequence
	walKey := fmt.Sprintf("wal:%d", seq)
	_, err := s.RedisClient.Get(ctx, walKey).Result()
	if err == nil {
		log.Printf("[Node: %s] Prepare already executed for seq %d (WAL exists), skipping.", s.NodeId, seq)
		return "Prepared", true, nil
	}

	// Global Idempotency Check: Check if this transaction (Client+Timestamp) was already prepared/committed
	// This handles retries that get assigned NEW sequence numbers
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

	// 1. Acquire lock if not already held (handles recovery after leader change)
	// if !s.IsLocked(targetClient) {
	// 	log.Printf("[Node: %s] Lock not held for %s, attempting to acquire (recovery scenario)", s.NodeId, targetClient)

	// 	if !s.TryAcquireLock(targetClient) {
	// 		log.Printf("[Node: %s] FAILED PREPARE: Cannot acquire lock for %s - will auto-propose ABORT", s.NodeId, targetClient)

	// 		// Auto-propose ABORT so we can make progress
	// 		// Note: We're called from Commit() which holds s.Mu, so we can safely read state
	// 		currentBallot := s.CurrentBallot
	// 		currentNodeId := s.NodeId
	// 		isLeader := s.State == Leader

	// 		if isLeader {
	// 			go func() {
	// 				acceptReq := &pb.AcceptRequest{
	// 					BallotNumber:   currentBallot,
	// 					SequenceNumber: seq,
	// 					Message:        msg,
	// 					NodeId:         currentNodeId,
	// 					Phase:          pb.TwoPCPhase_ABORT,
	// 				}
	// 				log.Printf("[Node: %s] Auto-proposing ABORT for seq %d (lock unavailable)", currentNodeId, seq)
	// 				s.BroadcastAccept(context.Background(), acceptReq)
	// 			}()
	// 		}

	// 		return "Prepare failed: Lock unavailable", false, nil
	// 	}

	// 	log.Printf("[Node: %s] Successfully acquired lock for %s during PREPARE", s.NodeId, targetClient)
	// }

	// 2. Check Balance & Record WAL (only for sender)
	if isSender {
		balanceStr, err := s.RedisClient.Get(ctx, targetClient).Result()
		if err != nil && err != redis.Nil {
			return "", false, fmt.Errorf("failed to get balance for client %s: %v", targetClient, err)
		}

		var currentBalance int64
		if err == redis.Nil {
			currentBalance = 10
			// Initialize key in Redis if missing, so IncrBy works correctly (starts from 10, not 0)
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

		// Record WAL
		err = s.RecordToWAL(ctx, seq, currentBalance)
		if err != nil {
			return "", false, err
		}

		// Apply change (decrement)
		_, err = s.RedisClient.IncrBy(ctx, targetClient, -int64(amount)).Result()
		if err != nil {
			return "", false, err
		}

		// Mark as pending
		s.IdempotencyMu.Lock()
		s.IdempotencyTable[idempotencyKey] = "pending"
		s.IdempotencyMu.Unlock()
	} else {
		// Receiver: Just record WAL (for undoing the increment if needed)
		balanceStr, err := s.RedisClient.Get(ctx, targetClient).Result()
		var currentBalance int64 = 10
		switch err {
		case nil:
			currentBalance, _ = strconv.ParseInt(balanceStr, 10, 64)
		case redis.Nil:
			// Initialize key in Redis if missing
			s.RedisClient.Set(ctx, targetClient, 10, 0)
		}

		// Record WAL
		err = s.RecordToWAL(ctx, seq, currentBalance)
		if err != nil {
			return "", false, err
		}

		// Apply change (increment)
		_, err = s.RedisClient.IncrBy(ctx, targetClient, int64(amount)).Result()
		if err != nil {
			return "", false, err
		}

		// Mark as pending
		s.IdempotencyMu.Lock()
		s.IdempotencyTable[idempotencyKey] = "pending"
		s.IdempotencyMu.Unlock()
		// send prepared to coordinator

	}

	// Start Coordinator Logic (for sender's cluster)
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

	// Idempotency check: Check if idempotency key already set
	idempotencyKey := fmt.Sprintf("tx_id:%s_%d", msg.GetClientId(), msg.GetTimestamp())

	s.IdempotencyMu.RLock()
	_, exists := s.IdempotencyTable[idempotencyKey]
	s.IdempotencyMu.RUnlock()

	if exists && s.IdempotencyTable[idempotencyKey] == "committed" {
		log.Printf("[Node: %s] Commit already executed for seq %d (idempotency key exists), skipping.", s.NodeId, seq)
		return "Committed", true, nil
	}

	// 1. Clear WAL
	s.ClearWAL(ctx, seq)

	// 2. Release Lock
	s.ReleaseLock(targetClient)

	// 3. Set Idempotency Key (Transaction Completed)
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

	// Idempotency check: Check if lock is still held
	// If lock is not held, we already executed Abort
	if !s.IsLocked(targetClient) {
		log.Printf("[Node: %s] Abort already executed for seq %d (lock not held), skipping.", s.NodeId, seq)
		return "Aborted", true, nil
	}

	// 1. Undo from WAL
	s.UndoFromWAL(ctx, seq, targetClient)

	// 2. Release Lock
	s.ReleaseLock(targetClient)

	return "Aborted", true, nil
}

func (s *PaxosServer) sendCommit(ctx context.Context, peer string, request *pb.CommitRequest) {
	client := s.Connections[peer]
	_, err := client.Commit(ctx, request)
	if err != nil {
		log.Printf("[Node: %s] Error sending commit to %s: %v\n", s.NodeId, peer, err)
	}
}
