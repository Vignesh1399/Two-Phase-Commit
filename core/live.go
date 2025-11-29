package core

import (
	"context"
	"fmt"
	"log"
	pb "paxos/proto"

	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *PaxosServer) KillRessurrect(ctx context.Context, request *pb.KillRessurrectRequest) (*emptypb.Empty, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if request.GetAlive() && s.State == Dead {
		log.Printf("[Node: %s] Ressurecting node\n", s.NodeId)
		s.State = Follower
		s.ResetElectionTimer()
	} else if request.GetAlive() && s.State != Dead {
		log.Printf("[Node: %s] Node is already alive\n", s.NodeId)
	} else {
		log.Printf("[Node: %s] Killing node\n", s.NodeId)
		s.State = Dead
		if s.ElectionTimer != nil {
			s.ElectionTimer.Stop()
		}
		// Release all locks held by this node
		s.ReleaseAllLocks()
	}
	return &emptypb.Empty{}, nil
}

func (s *PaxosServer) KillLeader(ctx context.Context, request *pb.KillLeaderRequest) (*pb.KillLeaderResponse, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if s.State == Leader {
		log.Printf("[Node: %s] Killing leader node\n", s.NodeId)
		s.State = Dead
		if s.ElectionTimer != nil {
			s.ElectionTimer.Stop()
		}
		// Release all locks held by this node
		s.ReleaseAllLocks()
		return &pb.KillLeaderResponse{}, nil
	}
	log.Printf("[Node: %s] Node is not the leader, cannot kill\n", s.NodeId)
	return &pb.KillLeaderResponse{}, fmt.Errorf("node is not the leader, cannot kill")
}
