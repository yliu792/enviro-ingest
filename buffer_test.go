package main

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func newTestReading(id string) Reading {
	return Reading{
		SensorID:  id,
		Metric:    "pm25",
		Value:     35.2,
		Timestamp: baseNow,
	}
}

// ---------------------------------------------------------------------------
// Test: Size-triggered flush
// ---------------------------------------------------------------------------

func TestBuffer_SizeTriggeredFlush(t *testing.T) {
	const maxSize = 5
	var flushedCount int32
	var mu sync.Mutex
	var flushedReadings [][]Reading

	flushFn := func(readings []Reading) error {
		atomic.AddInt32(&flushedCount, 1)
		mu.Lock()
		flushedReadings = append(flushedReadings, readings)
		mu.Unlock()
		return nil
	}

	wb := NewWriteBuffer(maxSize, 10*time.Second, flushFn, 3).(*writeBuffer)
	defer wb.Close()

	for i := 0; i < maxSize; i++ {
		wb.Add(newTestReading("s-flush"))
	}

	time.Sleep(100 * time.Millisecond)

	if atomic.LoadInt32(&flushedCount) < 1 {
		t.Fatalf("expected at least 1 flush, got %d", flushedCount)
	}

	mu.Lock()
	batch := flushedReadings[0]
	mu.Unlock()
	if len(batch) != maxSize {
		t.Errorf("flushed batch size = %d, want %d", len(batch), maxSize)
	}

	wb.mu.Lock()
	remaining := len(wb.buf)
	wb.mu.Unlock()
	if remaining != 0 {
		t.Errorf("buffer should be empty after flush, got %d", remaining)
	}
}

// ---------------------------------------------------------------------------
// Test: Timer-triggered flush
// ---------------------------------------------------------------------------

func TestBuffer_TimerTriggeredFlush(t *testing.T) {
	var flushedCount int32
	var mu sync.Mutex
	var flushed [][]Reading

	flushFn := func(readings []Reading) error {
		atomic.AddInt32(&flushedCount, 1)
		mu.Lock()
		flushed = append(flushed, readings)
		mu.Unlock()
		return nil
	}

	flushInterval := 100 * time.Millisecond
	wb := NewWriteBuffer(100, flushInterval, flushFn, 3).(*writeBuffer)
	defer wb.Close()

	wb.Add(newTestReading("s-timer"))

	time.Sleep(flushInterval + 50*time.Millisecond)

	mu.Lock()
	count := len(flushed)
	mu.Unlock()
	if count < 1 {
		t.Fatalf("expected at least 1 flush via timer, got %d", count)
	}

	mu.Lock()
	batch := flushed[0]
	mu.Unlock()
	if len(batch) != 1 {
		t.Errorf("flushed batch size = %d, want 1", len(batch))
	}
}

// ---------------------------------------------------------------------------
// Test: Timer does not flush when buffer is empty
// ---------------------------------------------------------------------------

func TestBuffer_TimerNoFlushWhenEmpty(t *testing.T) {
	var flushedCount int32

	flushFn := func(readings []Reading) error {
		atomic.AddInt32(&flushedCount, 1)
		return nil
	}

	wb := NewWriteBuffer(10, 50*time.Millisecond, flushFn, 3).(*writeBuffer)
	defer wb.Close()

	time.Sleep(200 * time.Millisecond)

	if atomic.LoadInt32(&flushedCount) != 0 {
		t.Errorf("expected 0 flushes on empty buffer, got %d", flushedCount)
	}
}

// ---------------------------------------------------------------------------
// Test: Swap isolation — writes during flush go to fresh buffer
// ---------------------------------------------------------------------------

func TestBuffer_SwapIsolation(t *testing.T) {
	var mu sync.Mutex
	flushStarted := false
	allowFlush := make(chan struct{})
	var flushedPayload []Reading

	flushFn := func(readings []Reading) error {
		mu.Lock()
		if !flushStarted {
			flushStarted = true
			flushedPayload = readings
		}
		mu.Unlock()
		<-allowFlush
		return nil
	}

	wb := NewWriteBuffer(10, 10*time.Second, flushFn, 3).(*writeBuffer)

	for i := 0; i < 10; i++ {
		wb.Add(newTestReading("s-old"))
	}

	for {
		mu.Lock()
		started := flushStarted
		mu.Unlock()
		if started {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	wb.Add(newTestReading("s-new"))
	close(allowFlush)
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	payloadLen := len(flushedPayload)
	mu.Unlock()
	if payloadLen != 10 {
		t.Errorf("flushed payload = %d readings, want 10", payloadLen)
	}

	wb.mu.Lock()
	newBufLen := len(wb.buf)
	wb.mu.Unlock()
	if newBufLen != 1 {
		t.Errorf("new buffer should have 1 reading, got %d", newBufLen)
	}

	wb.Close()
}

// ---------------------------------------------------------------------------
// Test: Retry on failure — flushFn fails once, succeeds on retry
// ---------------------------------------------------------------------------

func TestBuffer_RetryOnFailure(t *testing.T) {
	var attempts int32
	var done sync.Once
	flushed := make(chan struct{})

	flushFn := func(readings []Reading) error {
		a := atomic.AddInt32(&attempts, 1)
		if a == 1 {
			return errors.New("simulated failure")
		}
		done.Do(func() { close(flushed) })
		return nil
	}

	wb := NewWriteBuffer(2, 10*time.Second, flushFn, 3).(*writeBuffer)

	wb.Add(newTestReading("s-retry-1"))
	wb.Add(newTestReading("s-retry-2"))

	select {
	case <-flushed:
		// success
	case <-time.After(2 * time.Second):
		t.Fatal("flush did not succeed after retry")
	}

	if atomic.LoadInt32(&attempts) != 2 {
		t.Errorf("expected 2 flush attempts, got %d", attempts)
	}

	wb.Close()
}

// ---------------------------------------------------------------------------
// Test: Drop after max retries
// ---------------------------------------------------------------------------

func TestBuffer_DropAfterMaxRetries(t *testing.T) {
	maxRetries := 2
	var attempts int32

	flushFn := func(readings []Reading) error {
		atomic.AddInt32(&attempts, 1)
		return errors.New("always fails")
	}

	wb := NewWriteBuffer(2, 10*time.Second, flushFn, maxRetries).(*writeBuffer)

	wb.Add(newTestReading("s-drop-1"))
	wb.Add(newTestReading("s-drop-2"))

	time.Sleep(time.Duration(maxRetries) * 200 * time.Millisecond)

	a := atomic.LoadInt32(&attempts)
	if a != int32(maxRetries) {
		t.Errorf("expected %d flush attempts, got %d", maxRetries, a)
	}

	wb.Close()
}

// ---------------------------------------------------------------------------
// Test: Graceful shutdown — Close() flushes remaining readings
// ---------------------------------------------------------------------------

func TestBuffer_GracefulShutdown(t *testing.T) {
	flushed := make(chan []Reading, 1)

	flushFn := func(readings []Reading) error {
		flushed <- readings
		return nil
	}

	wb := NewWriteBuffer(100, 10*time.Second, flushFn, 3).(*writeBuffer)

	for i := 0; i < 7; i++ {
		wb.Add(newTestReading("s-close"))
	}

	wb.Close()

	select {
	case readings := <-flushed:
		if len(readings) != 7 {
			t.Errorf("final flush had %d readings, want 7", len(readings))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close() did not flush remaining readings")
	}
}

// ---------------------------------------------------------------------------
// Test: Close is idempotent
// ---------------------------------------------------------------------------

func TestBuffer_CloseIdempotent(t *testing.T) {
	var flushedCount int32
	flushFn := func(readings []Reading) error {
		atomic.AddInt32(&flushedCount, 1)
		return nil
	}

	wb := NewWriteBuffer(10, 10*time.Second, flushFn, 3).(*writeBuffer)

	wb.Add(newTestReading("s-idem"))
	wb.Close()

	count1 := atomic.LoadInt32(&flushedCount)
	wb.Close()
	count2 := atomic.LoadInt32(&flushedCount)

	if count1 != count2 {
		t.Errorf("Close should be idempotent; got %d then %d flushes", count1, count2)
	}
}

// ---------------------------------------------------------------------------
// Test: Interface compliance
// ---------------------------------------------------------------------------

func TestBuffer_InterfaceCompliance(t *testing.T) {
	var b Buffer = NewWriteBuffer(10, 1*time.Second, func(r []Reading) error {
		return nil
	}, 3)
	defer b.Close()

	b.Add(newTestReading("iface"))
}
