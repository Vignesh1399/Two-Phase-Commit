package utils

import (
	"context"
	"fmt"
	"log"
	"sync"

	pb "paxos/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func Connect(node string) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(node, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Println("Failed to connect to node ", node, "error", err)
	} else {
		// log.Println("Connected to node: ", node)
		return conn, nil
	}
	return nil, fmt.Errorf("failed to connect to node %s", node)
}

func IsBallotGreaterThanEqual(b1, b2 *pb.BallotNum) bool {
	if b1 == nil || b2 == nil {
		return b1 != nil
	}
	if b1.GetBallotSequenceNumber() > b2.GetBallotSequenceNumber() {
		return true
	}
	if b1.GetBallotSequenceNumber() == b2.GetBallotSequenceNumber() {
		return b1.GetProcessId() >= b2.GetProcessId()
	}
	return false
}

func RemoveAllByValue(s []string, value string) []string {
	result := make([]string, 0, len(s))
	for _, v := range s {
		if v != value {
			result = append(result, v)
		}
	}
	return result
}

func CallPrintLog(nodes []string) {
	for _, node := range nodes {
		conn, err := Connect(node)
		if err != nil {
			//log.Printf("Failed to connect to node %s: %v", node, err)
			continue
		}
		defer conn.Close()

		client := pb.NewPaxosClient(conn)
		resp, err := client.PrintLog(context.Background(), &pb.PrintLogRequest{})
		if err != nil {
			//log.Printf("Error calling PrintLog on node %s: %v", node, err)
			continue
		}
		log.Printf("Log from node (%s):\n%s", node, resp.GetLog())
	}
}

func CallPrintStatus(nodes []string, seq int64) {
	for _, node := range nodes {
		conn, err := Connect(node)
		if err != nil {
			//log.Printf("Failed to connect to node %s: %v", node, err)
			continue
		}
		defer conn.Close()

		client := pb.NewPaxosClient(conn)
		resp, err := client.PrintStatus(context.Background(), &pb.PrintStatusRequest{SequenceNumber: seq})
		if err != nil {
			//log.Printf("Error calling PrintStatus on node %s: %v", node, err)
			continue
		}
		log.Printf("Status from node (%s) for seq %d: %s", node, seq, resp.GetStatus())
	}
}

func CallPrintView(nodes []string) {
	for _, node := range nodes {
		conn, err := Connect(node)
		if err != nil {
			//log.Printf("Failed to connect to node %s: %v", node, err)
			continue
		}
		defer conn.Close()

		client := pb.NewPaxosClient(conn)
		resp, err := client.PrintView(context.Background(), &pb.PrintLogRequest{})
		if err != nil {
			//log.Printf("Error calling PrintLog on node %s: %v", node, err)
			continue
		}
		log.Printf("View from node (%s):\n%s", node, resp.GetLog())
	}
}

func CallPrintDB(nodes []string) {

	var wg sync.WaitGroup
	for _, node := range nodes {
		wg.Go(func() {
			conn, err := Connect(node)
			if err != nil {
				//log.Printf("Failed to connect to node %s: %v", node, err)
				return
			}
			defer conn.Close()
			client := pb.NewPaxosClient(conn)
			resp, err := client.PrintDB(context.Background(), &pb.PrintDBRequest{})
			if err != nil {
				return
			}
			log.Printf("DB from node (%s):\n%s", node, resp.GetDbState())
		})
	}
	wg.Wait()
}

func CallKillLeader(nodes []string) {
	for _, node := range nodes {
		conn, err := Connect(node)
		if err != nil {
			//log.Printf("Failed to connect to node %s: %v", node, err)
			continue
		}
		defer conn.Close()

		client := pb.NewPaxosClient(conn)
		_, err = client.KillLeader(context.Background(), &pb.KillLeaderRequest{})
		if err != nil {
			log.Printf("Error calling KillLeader on node %s: %v", node, err)
			continue
		} else {
			log.Printf("Killed leader on node (%s)", node)
			return
		}
	}
}

func CallResetState(nodes []string) {
	log.Println("Resetting state on all nodes...")
	var wg sync.WaitGroup
	for _, node := range nodes {
		wg.Go(func() {
			conn, err := Connect(node)
			if err != nil {
				log.Printf("Failed to connect to node %s: %v", node, err)
				return
			}
			defer conn.Close()

			client := pb.NewPaxosClient(conn)
			resp, err := client.ResetState(context.Background(), &pb.ResetStateRequest{})
			if err != nil {
				log.Printf("Error calling ResetState on node %s: %v", node, err)
				return
			}
			if resp.GetSuccess() {
				log.Printf("Successfully reset state on node (%s)", node)
			} else {
				log.Printf("Failed to reset state on node (%s)", node)
			}
		})
	}
	wg.Wait()
	log.Println("State reset complete on all nodes")
}
