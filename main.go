package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	LokiURL     = "http://localhost:3101/loki/api/v1/push"
	Concurrency = 100   // Number of simultaneous workers
	Requests    = 10000 // Total requests per worker
)

type LokiPayload struct {
	Streams []Stream `json:"streams"`
}

type Stream struct {
	Labels map[string]string `json:"stream"`
	Values [][]string        `json:"values"`
}

var client = &http.Client{
	Timeout: 5 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	},
}

func sendLogs(workerID int, wg *sync.WaitGroup) {
	defer wg.Done()

	for i := 0; i < Requests; i++ {
		if i%2000 == 0 && i > 0 {
			fmt.Printf("Worker %d: sent %d requests\n", workerID, i)
		}
		
		payload := LokiPayload{
			Streams: []Stream{
				{
					Labels: map[string]string{
						"job":      "stress-test",
						"worker":   fmt.Sprintf("%d", workerID),
						"severity": "debug",
					},
					Values: [][]string{
						{fmt.Sprintf("%d", time.Now().UnixNano()), fmt.Sprintf("Stress test log line %d from worker %d", i, workerID)},
					},
				},
			},
		}

		body, _ := json.Marshal(payload)
		resp, err := client.Post(LokiURL, "application/json", bytes.NewBuffer(body))
		
		if err != nil {
			fmt.Printf("Worker %d failed: %v\n", workerID, err)
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		time.Sleep(1 * time.Millisecond)
	}
	fmt.Printf("Worker %d finished sending %d logs\n", workerID, Requests)
}

func main() {
	var wg sync.WaitGroup
	start := time.Now()

	fmt.Printf("Starting stress test with %d workers...\n", Concurrency)
	for i := 0; i < Concurrency; i++ {
		wg.Add(1)
		go sendLogs(i, &wg)
	}

	wg.Wait()
	fmt.Printf("Finished in %v\n", time.Since(start))
}