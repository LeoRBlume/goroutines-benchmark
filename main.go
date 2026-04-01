package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

// ─────────────────────────────────────────────
// Model
// ─────────────────────────────────────────────

type Message struct {
	ID        string    `json:"id"`
	Payload   string    `json:"payload"`
	Timestamp time.Time `json:"timestamp"`
	Source    string    `json:"source"`
	SeqNumber int       `json:"seq_number"`
}

// ─────────────────────────────────────────────
// Mock Kafka Writer
// ─────────────────────────────────────────────

type MockKafkaWriter struct {
	latency time.Duration
}

func (m *MockKafkaWriter) WriteMessages(data []byte) error {
	time.Sleep(m.latency)
	return nil
}

// ─────────────────────────────────────────────
// Job & Worker Pool
// ─────────────────────────────────────────────

type job struct {
	data []byte
	done func(err error)
}

type producerService struct {
	writer *MockKafkaWriter
	jobs   chan job
}

func newProducerService(workerCount, channelSize int, latency time.Duration) *producerService {
	svc := &producerService{
		writer: &MockKafkaWriter{latency: latency},
		jobs:   make(chan job, channelSize),
	}
	for i := 0; i < workerCount; i++ {
		go svc.worker()
	}
	return svc
}

func (s *producerService) worker() {
	for j := range s.jobs {
		j.done(s.writer.WriteMessages(j.data))
	}
}

func (s *producerService) close() {
	close(s.jobs)
}

// ─────────────────────────────────────────────
// Produce
// ─────────────────────────────────────────────

func (s *producerService) produce(ctx context.Context, count int) (sent, errs int64, duration time.Duration) {
	start := time.Now()
	var sentA, errsA atomic.Int64
	var wg sync.WaitGroup

	for i := 0; i < count; i++ {
		msg := Message{
			ID:        uuid.New().String(),
			Payload:   fmt.Sprintf("payload-%d", i),
			Timestamp: time.Now(),
			Source:    "benchmark",
			SeqNumber: i,
		}
		data, err := json.Marshal(msg)
		if err != nil {
			errsA.Add(1)
			continue
		}

		wg.Add(1)
		select {
		case s.jobs <- job{
			data: data,
			done: func(err error) {
				defer wg.Done()
				if err != nil {
					errsA.Add(1)
				} else {
					sentA.Add(1)
				}
			},
		}:
		case <-ctx.Done():
			wg.Done()
			goto wait
		}
	}

wait:
	wg.Wait()
	return sentA.Load(), errsA.Load(), time.Since(start)
}

// ─────────────────────────────────────────────
// Benchmark result
// ─────────────────────────────────────────────

type result struct {
	workers    int
	chanSize   int
	chanRatio  float64
	latencyMs  int
	msgCount   int
	throughput float64
	durationMs int64
	memDeltaMB float64
	goroutines int
	numCPU     int
	gomaxprocs int
}

// runOnce executa uma única rodada e retorna o resultado
func runOnce(workers, chanSize, msgCount int, latency time.Duration) result {
	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	svc := newProducerService(workers, chanSize, latency)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()

	sent, _, duration := svc.produce(ctx, msgCount)
	svc.close()

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	memDelta := float64(memAfter.Alloc)/1024/1024 - float64(memBefore.Alloc)/1024/1024

	return result{
		workers:    workers,
		chanSize:   chanSize,
		chanRatio:  float64(chanSize) / float64(workers),
		latencyMs:  int(latency.Milliseconds()),
		msgCount:   msgCount,
		throughput: float64(sent) / duration.Seconds(),
		durationMs: duration.Milliseconds(),
		memDeltaMB: memDelta,
		goroutines: runtime.NumGoroutine(),
		numCPU:     runtime.NumCPU(),
		gomaxprocs: runtime.GOMAXPROCS(0),
	}
}

// runBenchmark executa N rodadas e retorna média e desvio padrão de throughput
func runBenchmark(workers, chanSize, msgCount, rounds int, latency time.Duration) (avg result, stddev float64) {
	var throughputs []float64
	var last result

	for r := 0; r < rounds; r++ {
		res := runOnce(workers, chanSize, msgCount, latency)
		throughputs = append(throughputs, res.throughput)
		last = res
	}

	// média
	sum := 0.0
	for _, t := range throughputs {
		sum += t
	}
	mean := sum / float64(rounds)

	// desvio padrão
	variance := 0.0
	for _, t := range throughputs {
		variance += (t - mean) * (t - mean)
	}
	stddev = math.Sqrt(variance / float64(rounds))

	last.throughput = mean
	return last, stddev
}

// channelSizesFor gera channel sizes relativos ao número de workers
// ratios: 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 50
// com mínimo de 10 e máximo de 500_000
func channelSizesFor(workers int) []int {
	ratios := []float64{0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0}
	seen := map[int]bool{}
	var sizes []int
	for _, r := range ratios {
		v := int(float64(workers) * r)
		if v < 10 {
			v = 10
		}
		if v > 500_000 {
			v = 500_000
		}
		if !seen[v] {
			seen[v] = true
			sizes = append(sizes, v)
		}
	}
	return sizes
}

// ─────────────────────────────────────────────
// CSV Writer
// ─────────────────────────────────────────────

func writeCSVHeader(w *csv.Writer) {
	w.Write([]string{
		"workers", "chan_size", "chan_ratio", "latency_ms",
		"msg_count", "throughput_avg", "throughput_stddev",
		"duration_ms", "mem_delta_mb", "goroutines",
		"num_cpu", "gomaxprocs",
	})
}

func writeCSVRow(w *csv.Writer, r result, stddev float64) {
	w.Write([]string{
		strconv.Itoa(r.workers),
		strconv.Itoa(r.chanSize),
		strconv.FormatFloat(r.chanRatio, 'f', 2, 64),
		strconv.Itoa(r.latencyMs),
		strconv.Itoa(r.msgCount),
		strconv.FormatFloat(r.throughput, 'f', 2, 64),
		strconv.FormatFloat(stddev, 'f', 2, 64),
		strconv.FormatInt(r.durationMs, 10),
		strconv.FormatFloat(r.memDeltaMB, 'f', 4, 64),
		strconv.Itoa(r.goroutines),
		strconv.Itoa(r.numCPU),
		strconv.Itoa(r.gomaxprocs),
	})
}

// ─────────────────────────────────────────────
// Main
// ─────────────────────────────────────────────

func main() {
	// ── Configurações ────────────────────────────────────────────
	msgCount := 50_000
	rounds := 3 // rodadas por combinação para média/stddev confiáveis
	latency := 5 * time.Millisecond

	// Workers: de 100 até 50.000
	// Distribuição logarítmica para cobrir bem as faixas baixa, média e alta
	workerCounts := []int{
		100, 250, 500, 750,
		1_000, 1_500, 2_000, 2_500,
		3_000, 4_000, 5_000, 7_500,
		10_000, 15_000, 20_000, 30_000, 50_000,
	}

	// ── CSV output ───────────────────────────────────────────────
	csvFile, err := os.Create("benchmark_results.csv")
	if err != nil {
		fmt.Fprintf(os.Stderr, "erro ao criar CSV: %v\n", err)
		os.Exit(1)
	}
	defer csvFile.Close()
	csvWriter := csv.NewWriter(csvFile)
	defer csvWriter.Flush()
	writeCSVHeader(csvWriter)

	// ── Header do terminal ───────────────────────────────────────
	numCPU := runtime.NumCPU()
	totalCombinations := 0
	for _, w := range workerCounts {
		totalCombinations += len(channelSizesFor(w))
	}

	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════════════════════════════╗")
	fmt.Println("║      Worker Pool Benchmark — Amplitude Total (workers × channel × rounds)   ║")
	fmt.Println("╚══════════════════════════════════════════════════════════════════════════════╝")
	fmt.Printf("  NumCPU:        %d\n", numCPU)
	fmt.Printf("  GOMAXPROCS:    %d\n", runtime.GOMAXPROCS(0))
	fmt.Printf("  Messages:      %d por rodada\n", msgCount)
	fmt.Printf("  Rounds:        %d por combinação (média + stddev)\n", rounds)
	fmt.Printf("  KafkaLatency:  %v\n", latency)
	fmt.Printf("  Workers range: 100 até 50.000 (%d patamares)\n", len(workerCounts))
	fmt.Printf("  Chan ratios:   0.1x até 50x (%d variações)\n", 9)
	fmt.Printf("  Combinações:   %d\n", totalCombinations)
	fmt.Printf("  Output CSV:    benchmark_results.csv\n")
	fmt.Println()

	// Fórmula teórica
	schedulingOverheadMs := 0.05
	theoreticalIdeal := int(float64(latency.Milliseconds())/schedulingOverheadMs) * numCPU
	fmt.Printf("  Ideal teórico: (%.0fms / %.2fms) × %d CPUs = ~%d workers\n\n",
		float64(latency.Milliseconds()), schedulingOverheadMs, numCPU, theoreticalIdeal)

	// ── Execução ─────────────────────────────────────────────────
	fmt.Printf("%-10s %-12s %-8s %-16s %-12s %-14s %-12s\n",
		"Workers", "ChanSize", "Ratio", "Throughput avg", "Stddev", "Duration(ms)", "MemDelta(MB)")
	fmt.Println(string(make([]byte, 90)))

	var best result
	var bestStddev float64
	done := 0

	for _, workers := range workerCounts {
		fmt.Printf("\n[ workers = %d ]\n", workers)

		for _, chanSize := range channelSizesFor(workers) {
			r, stddev := runBenchmark(workers, chanSize, msgCount, rounds, latency)

			marker := ""
			if r.throughput > best.throughput {
				best = r
				bestStddev = stddev
				marker = " ◀ best"
			}

			fmt.Printf("%-10d %-12d %-8.1f %-16.0f %-12.0f %-14d %-12.4f%s\n",
				r.workers, r.chanSize, r.chanRatio,
				r.throughput, stddev,
				r.durationMs, r.memDeltaMB, marker,
			)

			writeCSVRow(csvWriter, r, stddev)
			csvWriter.Flush()

			done++
			pct := float64(done) / float64(totalCombinations) * 100
			fmt.Printf("  [%.0f%% concluído — %d/%d combinações]\r", pct, done, totalCombinations)
		}
	}

	// ── Resumo final ─────────────────────────────────────────────
	fmt.Println()
	fmt.Println()
	fmt.Println("══════════════════════════════════════════════════════")
	fmt.Println("  MELHOR CONFIGURAÇÃO ENCONTRADA")
	fmt.Println("══════════════════════════════════════════════════════")
	fmt.Printf("  Workers:          %d\n", best.workers)
	fmt.Printf("  ChanSize:         %d\n", best.chanSize)
	fmt.Printf("  Chan ratio:       %.1fx\n", best.chanRatio)
	fmt.Printf("  Throughput avg:   %.0f msgs/s\n", best.throughput)
	fmt.Printf("  Throughput stddev:%.0f msgs/s\n", bestStddev)
	fmt.Printf("  Duration:         %dms\n", best.durationMs)
	fmt.Printf("  MemDelta:         %.4f MB\n", best.memDeltaMB)
	fmt.Println()
	fmt.Printf("  Ideal teórico:    ~%d workers\n", theoreticalIdeal)
	fmt.Println()
	fmt.Println("  CSV gerado: benchmark_results.csv")
	fmt.Println("  Abra o Jupyter notebook para gerar os gráficos e a análise completa.")
	fmt.Println()
}
