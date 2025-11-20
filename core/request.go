package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"
	"paxos/utils"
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

	// Callback to client
	if req.GetReplyAddress() != "" {
		conn, err := utils.Connect(req.GetReplyAddress())
		if err != nil {
			log.Printf("Failed to connect to client at %s: %v", req.GetReplyAddress(), err)
			return
		}
		defer conn.Close()

		// TODO: cache the client and use it to send the reply

		client := pb.NewClientListenerClient(conn)
		// UPDATED: Calling Response instead of OnTransactionComplete
		_, err = client.Reply(context.Background(), reply)
		if err != nil {
			log.Printf("Failed to send callback to client: %v", err)
		}
	}
}
