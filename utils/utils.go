package utils

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"sync"
	"time"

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
			resp, err := client.PrintLog(context.Background(), &pb.PrintLogRequest{})
			if err != nil {
				//log.Printf("Error calling PrintLog on node %s: %v", node, err)
				return
			}
			log.Printf("Log from node (%s):\n%s", node, resp.GetLog())
		})
	}
	wg.Wait()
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
			resp, err := client.PrintView(context.Background(), &pb.PrintLogRequest{})
			if err != nil {
				//log.Printf("Error calling PrintView on node %s: %v", node, err)
				return
			}
			log.Printf("View from node (%s):\n%s", node, resp.GetLog())
		})
	}
	wg.Wait()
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

func CallResetState(nodesPerCluster, numShards int) {
	log.Println("Restarting all servers...")

	cmd := exec.Command("./reset.sh", fmt.Sprintf("%d", nodesPerCluster), fmt.Sprintf("%d", numShards))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	err := cmd.Run()
	if err != nil {
		log.Printf("Failed to restart servers: %v", err)
		return
	}

	log.Println("Servers restarted successfully. Waiting for them to initialize...")
	time.Sleep(3 * time.Second) // Wait for servers to come up
}

func CallCleanupScript(nodesPerCluster, numShards int) {
	log.Println("Cleaning up servers and docker containers...")

	cmd := exec.Command("./cleanup.sh", fmt.Sprintf("%d", nodesPerCluster), fmt.Sprintf("%d", numShards))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	err := cmd.Run()
	if err != nil {
		log.Printf("Failed to cleanup: %v", err)
		return
	}

	log.Println("Cleanup completed successfully.")
}
