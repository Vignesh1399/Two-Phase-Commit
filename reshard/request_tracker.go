package reshard

import (
	"encoding/csv"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"
)

// RequestRecord represents a transaction request for tracking
type RequestRecord struct {
	Timestamp    int64
	FromClientID string
	ToClientID   string
	Amount       int64
	OpType       string // "READ" or "TRANSFER"
}

// logEntry represents a log request to be written asynchronously
type logEntry struct {
	fromClientID string
	toClientID   string
	amount       int64
	opType       string
	timestamp    int64
}

var (
	// File access synchronization
	fileMu    sync.Mutex
	logFile   *os.File
	logWriter *csv.Writer

	// Async logging channel and control
	logChannel chan logEntry
	stopChan   chan struct{}
	writerWg   sync.WaitGroup

	// Tracker state
	trackerInitialized bool
	trackerMu          sync.RWMutex
)

var TransactionHistoryFile = "data/transaction_history.csv"

const (
	logBufferSize = 1000                   // Buffer size for async logging channel
	flushInterval = 100 * time.Millisecond // Auto-flush interval
)

// InitializeTracker initializes the transaction tracking system with async logging
func InitializeTracker() error {
	trackerMu.Lock()
	defer trackerMu.Unlock()

	if trackerInitialized {
		return nil // Already initialized
	}

	// Check if file exists
	fileMu.Lock()
	fileExists := false
	if _, err := os.Stat(TransactionHistoryFile); err == nil {
		fileExists = true
	}

	// Open file in append mode
	var err error
	logFile, err = os.OpenFile(TransactionHistoryFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		fileMu.Unlock()
		return fmt.Errorf("failed to open transaction history file: %v", err)
	}

	logWriter = csv.NewWriter(logFile)

	// Write header if new file
	if !fileExists {
		header := []string{"Timestamp", "FromClientID", "ToClientID", "Amount", "OpType"}
		if err := logWriter.Write(header); err != nil {
			fileMu.Unlock()
			return fmt.Errorf("failed to write header: %v", err)
		}
		logWriter.Flush()
	}
	fileMu.Unlock()

	// Initialize async logging
	logChannel = make(chan logEntry, logBufferSize)
	stopChan = make(chan struct{})

	// Start background writer goroutine
	writerWg.Add(1)
	go backgroundWriter()

	trackerInitialized = true
	return nil
}

// backgroundWriter processes log entries asynchronously
func backgroundWriter() {
	defer writerWg.Done()

	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	for {
		select {
		case entry := <-logChannel:
			// Write entry to file (with lock)
			fileMu.Lock()
			if logWriter != nil {
				record := []string{
					strconv.FormatInt(entry.timestamp, 10),
					entry.fromClientID,
					entry.toClientID,
					strconv.FormatInt(entry.amount, 10),
					entry.opType,
				}
				logWriter.Write(record)
			}
			fileMu.Unlock()

		case <-ticker.C:
			// Periodic flush
			fileMu.Lock()
			if logWriter != nil {
				logWriter.Flush()
			}
			fileMu.Unlock()

		case <-stopChan:
			// Drain remaining entries
			for {
				select {
				case entry := <-logChannel:
					fileMu.Lock()
					if logWriter != nil {
						record := []string{
							strconv.FormatInt(entry.timestamp, 10),
							entry.fromClientID,
							entry.toClientID,
							strconv.FormatInt(entry.amount, 10),
							entry.opType,
						}
						logWriter.Write(record)
					}
					fileMu.Unlock()
				default:
					// No more entries, flush and exit
					fileMu.Lock()
					if logWriter != nil {
						logWriter.Flush()
					}
					fileMu.Unlock()
					return
				}
			}
		}
	}
}

// CloseTracker closes the transaction tracking file and stops async logging
func CloseTracker() error {
	trackerMu.Lock()
	defer trackerMu.Unlock()

	if !trackerInitialized {
		return nil
	}

	// Signal background writer to stop
	close(stopChan)

	// Wait for background writer to finish
	writerWg.Wait()

	// Close file (with lock)
	fileMu.Lock()
	defer fileMu.Unlock()

	if logWriter != nil {
		logWriter.Flush()
		logWriter = nil
	}
	if logFile != nil {
		err := logFile.Close()
		logFile = nil
		trackerInitialized = false
		return err
	}

	trackerInitialized = false
	return nil
}

// LogRequest logs a transaction request asynchronously (non-blocking)
func LogRequest(fromClientID, toClientID string, amount int64, opType string) {
	trackerMu.RLock()
	defer trackerMu.RUnlock()

	if !trackerInitialized {
		// Silently ignore if not initialized
		return
	}

	// Send to channel (non-blocking with timeout)
	entry := logEntry{
		fromClientID: fromClientID,
		toClientID:   toClientID,
		amount:       amount,
		opType:       opType,
		timestamp:    time.Now().UnixNano(),
	}

	select {
	case logChannel <- entry:
		// Successfully queued
	default:
		// Channel full, drop request (or could block briefly)
		// This prevents blocking transaction processing
	}
}

// LoadRecentRequests loads the last N requests from the history file
func LoadRecentRequests(n int) ([]RequestRecord, error) {
	// Lock to prevent concurrent reads during file operations
	fileMu.Lock()
	defer fileMu.Unlock()

	file, err := os.Open(TransactionHistoryFile)
	if err != nil {
		if os.IsNotExist(err) {
			return []RequestRecord{}, nil
		}
		return nil, fmt.Errorf("failed to open transaction history: %v", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("failed to read CSV: %v", err)
	}

	// Skip header
	if len(records) > 0 {
		records = records[1:]
	}

	// Get last N records
	startIdx := 0
	if len(records) > n {
		startIdx = len(records) - n
	}

	var requests []RequestRecord
	for _, record := range records[startIdx:] {
		if len(record) < 5 {
			continue
		}

		timestamp, _ := strconv.ParseInt(record[0], 10, 64)
		amount, _ := strconv.ParseInt(record[3], 10, 64)

		requests = append(requests, RequestRecord{
			Timestamp:    timestamp,
			FromClientID: record[1],
			ToClientID:   record[2],
			Amount:       amount,
			OpType:       record[4],
		})
	}

	return requests, nil
}

// ClearHistory clears the transaction history file
func ClearHistory() error {
	trackerMu.Lock()
	defer trackerMu.Unlock()

	// Stop background writer
	if trackerInitialized {
		close(stopChan)
		writerWg.Wait()
	}

	fileMu.Lock()
	// Close existing file
	if logWriter != nil {
		logWriter.Flush()
		logWriter = nil
	}
	if logFile != nil {
		logFile.Close()
		logFile = nil
	}
	fileMu.Unlock()

	// Remove file (with lock)
	fileMu.Lock()
	err := os.Remove(TransactionHistoryFile)
	fileMu.Unlock()

	if err != nil && !os.IsNotExist(err) {
		return err
	}

	trackerInitialized = false

	// Reinitialize
	trackerMu.Unlock()
	initErr := InitializeTracker()
	trackerMu.Lock()
	return initErr
}

// FlushLogs forces an immediate flush of pending log entries (useful for testing)
func FlushLogs() {
	fileMu.Lock()
	defer fileMu.Unlock()

	if logWriter != nil {
		logWriter.Flush()
	}
}
