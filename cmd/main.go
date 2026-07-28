package main

import (
	"fmt"
	"os"
	"runtime"

	"github.com/miguelkapicius/job-auditoria-go/internal/mock"
	"github.com/miguelkapicius/job-auditoria-go/internal/report"
)

func main() {
	if err := mock.GenerateMockFiles("files", 100, 10000); err != nil {
		panic(fmt.Errorf("Erro ao gerar mock: %s", err.Error()))
	}

	entries, err := os.ReadDir("files")
	if err != nil {
		panic(fmt.Errorf("Erro ao ler pasta: %s", err.Error()))
	}

	var files []string

	for _, file := range entries {
		files = append(files, file.Name())
	}

	sequentialReport := report.ProcessSequentialFiles(files)
	fmt.Println(sequentialReport.EventsQtd)

	// da erro intencional
	// concurrentReport := report.ProcessConcurrentNaive(files)
	// fmt.Println(concurrentReport.EventsQtd)

	concurrentMutexReport := report.ProcessConcurrentMutex(files)
	fmt.Println(concurrentMutexReport.EventsQtd)

	pipelineReport := report.ProcessPipeline(files, runtime.NumCPU())
	fmt.Println(pipelineReport.EventsQtd)
}
