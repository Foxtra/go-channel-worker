package main

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// Job описывает единицу работы для воркера.
type Job struct {
	ID  int
	URL string
}

// Result — результат обработки задания.
type Result struct {
	Job      Job
	Status   string
	Duration time.Duration
}

const numWorkers = 5

func worker(jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()
	for job := range jobs {
		start := time.Now()
		simulateFetch()
		duration := time.Since(start)

		status := "success"
		if rand.IntN(10) == 0 {
			status = "error"
		}

		results <- Result{
			Job:      job,
			Status:   status,
			Duration: duration,
		}
	}
}

// simulateFetch имитирует сетевой запрос случайной длительности.
func simulateFetch() {
	delay := time.Duration(50+rand.IntN(250)) * time.Millisecond
	time.Sleep(delay)
}

func main() {
	urls := []string{
		"https://example.com/a",
		"https://example.com/b",
		"https://example.com/c",
		"https://example.org/1",
		"https://example.org/2",
		"https://example.net/x",
		"https://example.net/y",
		"https://example.io/foo",
		"https://example.io/bar",
		"https://example.dev/baz",
	}

	n := len(urls)
	// Буфер jobs: отправитель не блокирует, пока воркеры забирают задания.
	jobs := make(chan Job, n)
	// Буфер results: воркеры редко блокируются на отправке, пока main читает.
	results := make(chan Result, n)

	var wg sync.WaitGroup
	wg.Add(numWorkers)
	for range numWorkers {
		go worker(jobs, results, &wg)
	}

	for i, u := range urls {
		jobs <- Job{ID: i + 1, URL: u}
	}
	close(jobs)

	go func() {
		wg.Wait()
		close(results)
	}()

	var collected []Result
	for r := range results {
		collected = append(collected, r)
	}

	if len(collected) != n {
		fmt.Printf("ВНИМАНИЕ: ожидалось %d результатов, получено %d\n", n, len(collected))
	}

	fmt.Println("=== Отчёт по URL ===")
	var sum time.Duration
	success := 0
	for _, r := range collected {
		fmt.Printf("  [%d] %s — %s, длительность: %v мс\n", r.Job.ID, r.Job.URL, r.Status, float64(r.Duration.Milliseconds()))
		sum += r.Duration
		if r.Status == "success" {
			success++
		}
	}

	fmt.Println("\n=== Сводка ===")
	fmt.Printf("Всего заданий:     %d\n", len(collected))
	fmt.Printf("Успешно:           %d\n", success)
	fmt.Printf("С ошибкой:         %d\n", len(collected)-success)
	if len(collected) > 0 {
		avg := sum / time.Duration(len(collected))
		fmt.Printf("Среднее время:     %v мс\n", float64(avg.Milliseconds()))
		fmt.Printf("Суммарное время:   %.2f с (параллельно реальное wall time меньше)\n", sum.Seconds())
	}
}
