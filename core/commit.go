package core

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"time"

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

	if s.LastExecSeq == 0 {
		redisCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		lastSeqStr, err := s.RedisClient.Get(redisCtx, "last_seq").Result()
		cancel()
		if err == nil {
			valInt, parseErr := strconv.ParseInt(lastSeqStr, 10, 64)
			if parseErr == nil {
				s.LastExecSeq = valInt
				log.Printf("[Node: %s] Recovered last executed sequence from Redis: %d", s.NodeId, s.LastExecSeq)
			}
		}

	}

	seq := request.GetSequenceNumber()
	msg := request.GetMessage()

	if seq <= s.LastExecSeq {
		log.Println("Ignore already execute request, sequence number", seq)
		return &emptypb.Empty{}, nil
	}

	log.Println("Received commit for sequence number", seq)
	log.Println("Storing in buffer")
	s.Pending[seq] = msg
	s.RequestState[seq] = Committed

	for {
		nextSeq := s.LastExecSeq + 1
		msgToExecute, ok := s.Pending[nextSeq]
		if !ok {
			break
		}
		val, success, err := s.executeTransaction(context.Background(), nextSeq, msgToExecute)
		if err != nil {
			log.Println("Failed to execute transaction:", "sequence number", seq, "error", err)
			return nil, fmt.Errorf("failed to execute transaction: %v", err)
		}
		delete(s.Pending, nextSeq)
		s.LastExecSeq = nextSeq
		log.Printf("[Node: %s] Successfully executed and persisted sequence %d.", s.NodeId, nextSeq)
		s.RequestState[nextSeq] = Executed
		if s.ExecWaiters != nil {
			if ch, ok := s.ExecWaiters[nextSeq]; ok {
				ch <- ExecutionResult{Success: success, Value: val}
				close(ch)
				delete(s.ExecWaiters, nextSeq)
			}
		}
	}
	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) executeTransaction(ctx context.Context, seq int64, msg *pb.ClientRequest) (string, bool, error) {
	idempotencyKey := fmt.Sprintf("tx_id:%s_%d", msg.GetClientId(), msg.GetTimestamp())
	_, err := s.RedisClient.Get(ctx, idempotencyKey).Result()
	if err == nil {
		log.Printf("[Node: %s] Detected duplicate transaction for seq %d (key: %s)", s.NodeId, seq, idempotencyKey)
		return "Duplicate", true, nil
	}
	if err != redis.Nil {
		return "", false, fmt.Errorf("failed to check idempotency key for seq %d: %v", seq, err)
	}

	tx := msg.GetTransaction()
	fromClient := tx.GetFromClientId()

	if tx.GetOp() == pb.OpType_READ {
		// Get Balance
		balanceStr, err := s.RedisClient.Get(ctx, fromClient).Result()
		var currentBalance int64 = 0
		if err == redis.Nil {
			currentBalance = 10 // Default
		} else if err == nil {
			currentBalance, _ = strconv.ParseInt(balanceStr, 10, 64)
		} else {
			return "", false, fmt.Errorf("failed to read balance for %s: %v", fromClient, err)
		}

		// Persist execution state
		pipe := s.RedisClient.TxPipeline()
		pipe.Set(ctx, "last_seq", seq, 0)
		pipe.Set(ctx, idempotencyKey, "done", 0)
		_, err = pipe.Exec(ctx)
		if err != nil {
			return "", false, fmt.Errorf("failed to persist read operation metadata: %v", err)
		}

		log.Printf("[Node %s] Executed READ for %s, Balance: %d", s.NodeId, fromClient, currentBalance)
		return fmt.Sprintf("%d", currentBalance), true, nil
	}

	balanceStr, err := s.RedisClient.Get(ctx, fromClient).Result()
	if err != nil && err != redis.Nil {
		return "", false, fmt.Errorf("failed to get balance for client %s: %v", fromClient, err)
	}

	// balance check
	var currentBalance int64
	if err == redis.Nil { // If the key does not exist
		currentBalance = 10
	} else { // if key exists, parse it
		currentBalance, _ = strconv.ParseInt(balanceStr, 10, 64)
	}
	amount := msg.GetTransaction().GetAmount()
	if currentBalance < amount {
		log.Printf("[Node %s] Transaction FAILED: Insufficient funds for %s (has %d, needs %d)", s.NodeId, fromClient, currentBalance, amount)
		pipe := s.RedisClient.TxPipeline()
		pipe.Set(ctx, "last_seq", seq, 0)
		pipe.Set(ctx, idempotencyKey, "done", 0)
		_, err = pipe.Exec(ctx)
		if err != nil {
			return "", false, fmt.Errorf("failed to persist failed-tx metadata: %v", err)
		}

		return "Failure: Insufficient funds", true, nil
	}

	// Execute transaction atomically
	pipe := s.RedisClient.TxPipeline()
	pipe.SetNX(ctx, msg.GetTransaction().GetFromClientId(), 10, 0)
	pipe.SetNX(ctx, msg.GetTransaction().GetToClientId(), 10, 0)
	pipe.IncrBy(ctx, msg.GetTransaction().GetFromClientId(), -int64(amount))
	pipe.IncrBy(ctx, msg.GetTransaction().GetToClientId(), int64(amount))
	pipe.Set(ctx, "last_seq", seq, 0)
	pipe.Set(ctx, idempotencyKey, "done", 0)
	_, err = pipe.Exec(ctx)
	if err != nil {
		return "", false, fmt.Errorf("failed to execute transaction: %v", err)
	}
	return "Success", true, nil
}

func (s *PaxosServer) sendCommit(ctx context.Context, peer string, request *pb.CommitRequest) {

	client := s.Connections[peer]
	_, err := client.Commit(ctx, request)
	if err != nil {
		log.Printf("[Node: %s] Error sending commit to %s: %v\n", s.NodeId, peer, err)
	}
}
