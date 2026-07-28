package report

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/miguelkapicius/job-auditoria-go/internal/mock"
)

type Report struct {
	mu              sync.Mutex
	EventsPerRegion map[string]map[string]int
	EventsQtd       int
	Errors          []error
}

func NewReport() *Report {
	return &Report{
		EventsPerRegion: map[string]map[string]int{},
		EventsQtd:       0,
		Errors:          []error{},
	}
}

func (r *Report) AddEvent(event mock.Event) {
	if r.EventsPerRegion[event.Region] == nil {
		r.EventsPerRegion[event.Region] = make(map[string]int)
	}
	r.EventsPerRegion[event.Region][event.EventType] = r.EventsPerRegion[event.Region][event.EventType] + 1
	r.EventsQtd++
}

func (r *Report) AddEventSafe(event mock.Event) {
	r.mu.Lock()
	if r.EventsPerRegion[event.Region] == nil {
		r.EventsPerRegion[event.Region] = make(map[string]int)
	}
	r.EventsPerRegion[event.Region][event.EventType] = r.EventsPerRegion[event.Region][event.EventType] + 1
	r.EventsQtd++
	r.mu.Unlock()
}

func (r *Report) AddError(err error) {
	r.Errors = append(r.Errors, err)
}

func (r *Report) AddErrorSafe(err error) {
	r.mu.Lock()
	r.Errors = append(r.Errors, err)
	r.mu.Unlock()
}

func ProcessSequentialFiles(files []string) *Report {
	start := time.Now()

	eventReport := NewReport()

	for _, file := range files {
		JSONFile, err := os.Open(filepath.Join("files", file))
		if err != nil {
			panic(fmt.Errorf("Erro ao ler arquivo: %s", err.Error()))
		}
		defer JSONFile.Close()

		scanner := bufio.NewScanner(JSONFile)
		for scanner.Scan() {
			line := scanner.Bytes()

			var event mock.Event
			if err := json.Unmarshal(line, &event); err != nil {
				eventReport.AddError(err)
				continue
			}

			eventReport.AddEvent(event)
		}
		if err := scanner.Err(); err != nil {
			panic(err)
		}
	}

	elapsed := time.Since(start)
	fmt.Printf("The sequential took %v to run.\n", elapsed)

	return eventReport
}

func ProcessConcurrentNaive(files []string) *Report {
	start := time.Now()

	eventReport := NewReport()
	wg := sync.WaitGroup{}

	for _, filename := range files {
		wg.Add(1)
		go func(filename string) {
			defer wg.Done()
			JSONFile, err := os.Open(filepath.Join("files", filename))
			if err != nil {
				panic(err)
			}
			defer JSONFile.Close()

			scanner := bufio.NewScanner(JSONFile)

			for scanner.Scan() {
				line := scanner.Bytes()
				var event mock.Event
				if err := json.Unmarshal(line, &event); err != nil {
					eventReport.AddError(err)
					continue
				}
				eventReport.AddEvent(event)
			}

			if err := scanner.Err(); err != nil {
				panic(err)
			}
		}(filename)
	}

	wg.Wait()

	elapsed := time.Since(start)
	fmt.Printf("The concurrent took %v to run.\n", elapsed)

	return eventReport
}

func ProcessConcurrentMutex(files []string) *Report {
	start := time.Now()

	eventReport := NewReport()
	wg := sync.WaitGroup{}

	for _, filename := range files {
		wg.Add(1)
		go func(filename string) {
			defer wg.Done()
			JSONFile, err := os.Open(filepath.Join("files", filename))
			if err != nil {
				panic(err)
			}
			defer JSONFile.Close()

			scanner := bufio.NewScanner(JSONFile)

			for scanner.Scan() {
				line := scanner.Bytes()
				var event mock.Event
				if err := json.Unmarshal(line, &event); err != nil {
					eventReport.AddErrorSafe(err)
					continue
				}
				eventReport.AddEventSafe(event)
			}

			if err := scanner.Err(); err != nil {
				panic(err)
			}
		}(filename)
	}

	wg.Wait()

	elapsed := time.Since(start)
	fmt.Printf("The concurrent took %v to run.\n", elapsed)

	return eventReport
}

type ProcessResult struct {
	event mock.Event
	err   error
}

func ProcessPipeline(files []string, numWorkers int) *Report {
	start := time.Now()

	jobs := make(chan string, len(files))
	results := make(chan ProcessResult, 1000)
	wg := sync.WaitGroup{}

	for _, file := range files {
		jobs <- file
	}
	close(jobs)

	for range numWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for filename := range jobs {
				JSONFile, err := os.Open(filepath.Join("files", filename))
				if err != nil {
					panic(err)
				}
				defer JSONFile.Close()

				scanner := bufio.NewScanner(JSONFile)

				for scanner.Scan() {
					line := scanner.Bytes()
					var event mock.Event
					if err := json.Unmarshal(line, &event); err != nil {
						results <- ProcessResult{
							err: err,
						}
						continue
					}
					results <- ProcessResult{
						event: event,
					}
				}

				if err := scanner.Err(); err != nil {
					results <- ProcessResult{
						err: err,
					}
				}
			}
		}()

	}

	go func() {
		wg.Wait()
		close(results)
	}()

	eventReport := NewReport()
	for res := range results {
		if res.err != nil {
			eventReport.AddError(res.err)
			continue
		}
		eventReport.AddEvent(res.event)
	}

	elapsed := time.Since(start)
	fmt.Printf("The pipeline took %v to run.\n", elapsed)
	return eventReport
}
