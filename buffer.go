package main

import (
	"log"
	"sync"
	"time"
)

// Buffer is the interface for the in-memory write buffer. Mocked in handler tests.
type Buffer interface {
	Add(r Reading)
	Close()
}

// payload bundles a batch of readings with its retry count.
type payload struct {
	readings []Reading
	attempts int
}

// writeBuffer implements Buffer with swap-flush and retry logic.
type writeBuffer struct {
	mu            sync.Mutex
	buf           []Reading
	maxSize       int
	flushInterval time.Duration
	flushFn       func([]Reading) error
	maxRetries    int
	done          chan struct{}
	stopOnce      sync.Once
}

// NewWriteBuffer creates a buffer and starts its background flush ticker.
func NewWriteBuffer(maxSize int, flushInterval time.Duration, flushFn func([]Reading) error, maxRetries int) Buffer {
	wb := &writeBuffer{
		buf:           make([]Reading, 0, maxSize),
		maxSize:       maxSize,
		flushInterval: flushInterval,
		flushFn:       flushFn,
		maxRetries:    maxRetries,
		done:          make(chan struct{}),
	}
	go wb.flushLoop()
	return wb
}

// Add enqueues a reading. If the buffer reaches maxSize, a flush is triggered
// in a background goroutine (swap happens under lock, flush proceeds unlocked).
func (wb *writeBuffer) Add(r Reading) {
	wb.mu.Lock()
	wb.buf = append(wb.buf, r)
	shouldFlush := len(wb.buf) >= wb.maxSize
	wb.mu.Unlock()

	if shouldFlush {
		go wb.flushAndSwap()
	}
}

// flushLoop periodically flushes the buffer on the timer tick.
func (wb *writeBuffer) flushLoop() {
	ticker := time.NewTicker(wb.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-wb.done:
			return
		case <-ticker.C:
			wb.flushAndSwap()
		}
	}
}

// flushAndSwap atomically swaps the current buffer with an empty one,
// then flushes the swapped-out slice. Retries on failure up to maxRetries.
func (wb *writeBuffer) flushAndSwap() {
	wb.mu.Lock()
	if len(wb.buf) == 0 {
		wb.mu.Unlock()
		return
	}
	p := payload{
		readings: wb.buf,
	}
	wb.buf = make([]Reading, 0, wb.maxSize)
	wb.mu.Unlock()

	wb.flushWithRetry(&p)
}

// flushWithRetry attempts to flush a payload up to maxRetries times.
// On failure, the payload is re-enqueued by prepending to the buffer.
// After maxRetries, the readings are dropped.
func (wb *writeBuffer) flushWithRetry(p *payload) {
	for {
		err := wb.flushFn(p.readings)
		if err == nil {
			return
		}

		p.attempts++
		log.Printf("buffer flush attempt %d failed: %v", p.attempts, err)

		if p.attempts >= wb.maxRetries {
			log.Printf("buffer flush dropped %d readings after %d retries", len(p.readings), wb.maxRetries)
			return
		}

		// Re-enqueue: prepend to the current buffer.
		wb.mu.Lock()
		wb.buf = append(p.readings, wb.buf...)
		wb.mu.Unlock()

		time.Sleep(100 * time.Millisecond)
	}
}

// Close stops the background ticker and performs a final drain of the buffer.
func (wb *writeBuffer) Close() {
	wb.stopOnce.Do(func() {
		close(wb.done)
	})

	wb.mu.Lock()
	if len(wb.buf) == 0 {
		wb.mu.Unlock()
		return
	}
	p := payload{
		readings: wb.buf,
	}
	wb.buf = nil
	wb.mu.Unlock()

	wb.flushWithRetry(&p)
}

var _ Buffer = (*writeBuffer)(nil)
