package core

import (
	"context"
	"fmt"
	"log"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// RecordToWAL persists the old balance to Redis before modification
// Key: wal:{seq} -> Value: oldBalance
func (s *PaxosServer) RecordToWAL(ctx context.Context, seq int64, oldBalance int64) error {
	// Key format: wal:{seq}
	key := fmt.Sprintf("wal:%d", seq)

	// Store simple string value
	err := s.RedisClient.Set(ctx, key, oldBalance, 0).Err()
	if err != nil {
		log.Printf("[Node: %s] Failed to write WAL entry for %s: %v", s.NodeId, key, err)
		return err
	}

	log.Printf("[Node: %s] Recorded WAL entry for seq %d (OldBalance: %d)", s.NodeId, seq, oldBalance)
	return nil
}

// UndoFromWAL reverts a change using the WAL entry
func (s *PaxosServer) UndoFromWAL(ctx context.Context, seq int64, clientId string) error {
	key := fmt.Sprintf("wal:%d", seq)

	// Get old balance
	val, err := s.RedisClient.Get(ctx, key).Result()
	if err == redis.Nil {
		log.Printf("[Node: %s] No WAL entry found for %s, nothing to undo", s.NodeId, key)
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read WAL entry: %v", err)
	}

	oldBalance, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return fmt.Errorf("failed to parse WAL entry: %v", err)
	}

	// Restore old balance
	err = s.RedisClient.Set(ctx, clientId, oldBalance, 0).Err()
	if err != nil {
		return fmt.Errorf("failed to restore balance for %s: %v", clientId, err)
	}

	log.Printf("[Node: %s] Undid transaction for %s, restored balance to %d", s.NodeId, clientId, oldBalance)

	// Clean up WAL entry
	s.RedisClient.Del(ctx, key)

	return nil
}

// ClearWAL removes a WAL entry without undoing (used on Commit)
func (s *PaxosServer) ClearWAL(ctx context.Context, seq int64) error {
	key := fmt.Sprintf("wal:%d", seq)

	err := s.RedisClient.Del(ctx, key).Err()
	if err != nil {
		log.Printf("[Node: %s] Failed to clear WAL entry %s: %v", s.NodeId, key, err)
		return err
	}

	log.Printf("[Node: %s] Cleared WAL entry for seq %d (Commit successful)", s.NodeId, seq)
	return nil
}
