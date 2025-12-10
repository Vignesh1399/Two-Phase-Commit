package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

func CheckDBStateConsistency(logsDir string, nodesPerCluster int, numShards int) error {
	if logsDir == "" {
		logsDir = "logs"
	}

	files, err := filepath.Glob(filepath.Join(logsDir, "db_state_*.txt"))
	if err != nil {
		return fmt.Errorf("error finding db_state files: %v", err)
	}

	if len(files) == 0 {
		fmt.Println("No db_state files found in", logsDir)
		return nil
	}

	shardFiles := make(map[int][]string)
	for _, file := range files {
		filename := filepath.Base(file)
		portStr := strings.TrimPrefix(strings.TrimSuffix(filename, ".txt"), "db_state_")
		port, err := strconv.Atoi(portStr)
		if err != nil {
			continue
		}

		var shard int
		shard = 0
		for s := 1; s <= numShards; s++ {
			basePort := 50100 + (s-1)*100
			minPort := basePort + 1
			maxPort := basePort + nodesPerCluster
			if port >= minPort && port <= maxPort {
				shard = s
				break
			}
		}
		if shard == 0 {
			continue
		}

		shardFiles[shard] = append(shardFiles[shard], file)
	}

	allConsistent := true
	for shard := 1; shard <= numShards; shard++ {
		files := shardFiles[shard]
		if len(files) == 0 {
			continue
		}

		sort.Strings(files)
		fmt.Printf("\nChecking Shard %d \n", shard)
		fmt.Printf("Files: %v\n", files)

		fileContents := make(map[string][]string)
		for _, file := range files {
			content, err := readFileLines(file)
			if err != nil {
				fmt.Printf("Error reading %s: %v\n", file, err)
				continue
			}
			fileContents[file] = content
		}

		if len(fileContents) < 2 {
			fmt.Printf("Shard %d: Only %d file(s) found, skipping comparison\n", shard, len(fileContents))
			continue
		}

		differences := compareAllFiles(fileContents)
		if len(differences) > 0 {
			allConsistent = false
			fmt.Printf("\nDifferences found across nodes in Shard %d:\n", shard)
			for _, diff := range differences {
				fmt.Println(diff)
			}
		} else {
			fmt.Printf("Shard %d: All nodes have consistent database state\n", shard)
		}
	}

	if allConsistent {
		fmt.Println("\nAll shards have consistent database states across all nodes")
	} else {
		fmt.Println("\nDatabase state inconsistencies found (see above)")
	}

	return nil
}

// readFileLines reads a file and returns its lines as a slice
func readFileLines(filepath string) ([]string, error) {
	data, err := os.ReadFile(filepath)
	if err != nil {
		return nil, err
	}

	lines := strings.Split(string(data), "\n")
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}

	return lines, nil
}

// compareAllFiles compares all files in a shard and returns lines that differ across nodes
func compareAllFiles(fileContents map[string][]string) []string {
	var differences []string

	maxLen := 0
	for _, lines := range fileContents {
		if len(lines) > maxLen {
			maxLen = len(lines)
		}
	}

	for lineNum := 0; lineNum < maxLen; lineNum++ {
		valueToFiles := make(map[string][]string)
		allSame := true
		var firstValue string

		for file, lines := range fileContents {
			var lineValue string
			if lineNum < len(lines) {
				lineValue = lines[lineNum]
			} else {
				lineValue = "<missing>"
			}

			if firstValue == "" {
				firstValue = lineValue
			} else if lineValue != firstValue {
				allSame = false
			}

			valueToFiles[lineValue] = append(valueToFiles[lineValue], filepath.Base(file))
		}

		if !allSame {
			var diffLines []string
			diffLines = append(diffLines, fmt.Sprintf("  Line %d:", lineNum+1))
			for value, files := range valueToFiles {
				sort.Strings(files)
				diffLines = append(diffLines, fmt.Sprintf("    %s: %s", strings.Join(files, ", "), value))
			}

			differences = append(differences, strings.Join(diffLines, "\n"))
		}
	}

	return differences
}
