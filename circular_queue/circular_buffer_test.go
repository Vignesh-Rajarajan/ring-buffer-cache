package circular_queue

import (
	"bytes"
	"github.com/stretchr/testify/assert"
	"log"
	"os"
	"testing"
)

var logger = log.New(os.Stdout, "test: ", log.LstdFlags)

func TestPushAndPop(t *testing.T) {
	t.Parallel()
	q := NewByteStorageQueue(10, 0, logger)
	data := []byte("hello")
	idx, err := q.Enqueue(data)
	assert.NoError(t, err)
	if idx != 1 {
		t.Errorf("expected 1, got %d", idx)
	}
	data, err = q.Dequeue()
	if err != nil {
		t.Errorf("expected nil, got %s", err)
	}
	if string(data) != "hello" {
		t.Errorf("expected hello, got %s", string(data))
	}
}

func TestPeek(t *testing.T) {
	t.Parallel()
	q := NewByteStorageQueue(10, 0, logger)
	data := []byte("hello")
	q.Enqueue(data)
	data, _ = q.Peek()
	if string(data) != "hello" {
		t.Errorf("expected hello, got %s", string(data))
	}
}

func TestAvailableSpace(t *testing.T) {
	t.Parallel()
	q := NewByteStorageQueue(100, 0, logger)
	q.Enqueue(blob('a', 70))
	q.Enqueue(blob('b', 20))
	_, _ = q.Dequeue()
	q.Enqueue(blob('c', 20))

	assert.Equal(t, 100, q.Capacity())
	val, _ := q.Dequeue()
	assert.Equal(t, blob('b', 20), val)
}

func TestAllocateSpace(t *testing.T) {
	t.Parallel()
	q := NewByteStorageQueue(10, 0, logger)
	q.Enqueue([]byte("hello"))
	q.Enqueue([]byte("hello1"))

	assert.Equal(t, 20, q.Capacity())
}

func TestAdditionalSpaceForBiggerData(t *testing.T) {
	t.Parallel()
	q := NewByteStorageQueue(11, 0, logger)
	q.Enqueue(make([]byte, 100))
	res, _ := q.Dequeue()
	assert.Equal(t, make([]byte, 100), res)
	assert.Equal(t, 230, q.Capacity())

	q = NewByteStorageQueue(25, 0, logger)
	q.Enqueue(blob('a', 3)) // header+entry+leftMargin = 8 bytes
	q.Enqueue(blob('b', 6)) // header+entry = 10 bytes
	q.Dequeue()             // space freed = 7 bytes
	q.Enqueue(blob('c', 6)) // header+entry = 10 bytes needed 14 available but not in contiguous space
	assert.Equal(t, 50, q.Capacity())
}

func TestUnchangedEntriesAfterAdditionalSpacer(t *testing.T) {
	t.Parallel()
	q := NewByteStorageQueue(25, 0, logger)
	q.Enqueue(blob('a', 3))
	index, _ := q.Enqueue(blob('b', 6))
	q.Dequeue()
	q.Enqueue(blob('c', 6))

	assert.Equal(t, 50, q.Capacity())
	val, err := q.Get(index)
	assert.NoError(t, err)
	assert.Equal(t, blob('b', 6), val)
}

func TestAdditionalSpaceForFragmentedData(t *testing.T) {
	t.Parallel()
	q := NewByteStorageQueue(100, 0, logger)
	q.Enqueue(blob('a', 70)) // header+entry+leftMargin = 75 bytes
	q.Enqueue(blob('b', 10)) // header+entry = 14 bytes = 89 bytes
	q.Dequeue()              // space freed = 74 bytes at beginning
	q.Enqueue(blob('c', 30)) // 34 bytes used at front, now tail is before head
	q.Enqueue(blob('d', 40)) // 44 bytes needed but not available in contiguous space

	assert.Equal(t, 200, q.Capacity())
	assert.Equal(t, 3, q.Size())
	assert.Equal(t, blob('b', 10), pop(q))
	assert.Equal(t, blob('c', 30), pop(q))
	assert.Equal(t, blob('d', 40), pop(q))
	assert.Equal(t, 0, q.Size())

}

func TestMaxLimitReached(t *testing.T) {
	t.Parallel()
	q := NewByteStorageQueue(30, 50, logger)

	q.Enqueue(blob('a', 25))
	q.Enqueue(blob('b', 5))
	cap := q.Capacity()
	_, err := q.Enqueue(blob('c', 15))
	assert.Error(t, err)
	assert.EqualError(t, err, "queue is full, max limit of 50 reached")
	assert.Equal(t, 50, cap)
}

func TestGrowUpToMaxCapacity(t *testing.T) {
	t.Parallel()
	q := NewByteStorageQueue(60, 100, logger)
	_, err := q.Enqueue(blob('a', 70))
	assert.NoError(t, err)
	assert.Equal(t, 100, q.Capacity())
	assert.Equal(t, blob('a', 70), pop(q))
}

func TestWrappedQueueAtMaxCapacityIsFull(t *testing.T) {
	t.Parallel()
	q := NewByteStorageQueue(100, 100, logger)
	q.Enqueue(blob('a', 60))
	q.Enqueue(blob('b', 10))
	q.Dequeue()
	q.Enqueue(blob('c', 20)) // wraps to the front

	_, err := q.Enqueue(blob('d', 10))
	assert.Error(t, err)
	assert.Equal(t, 2, q.Size())
}

// wrappedQueue holds b at index 75 (older) and c at index 1 (newer)
func wrappedQueue(maxCapacity int) *ByteStorageQueue {
	q := NewByteStorageQueue(100, maxCapacity, logger)
	q.Enqueue(blob('a', 70))
	q.Enqueue(blob('b', 10))
	q.Dequeue()
	q.Enqueue(blob('c', 30))
	return q
}

func TestGrowWrappedQueueReportsNewPositions(t *testing.T) {
	t.Parallel()
	q := wrappedQueue(0)
	var moved []int
	q.OnRelocate = func(newPos func(int) int) {
		moved = append(moved, newPos(75), newPos(1))
	}

	d, err := q.Enqueue(blob('d', 40))
	assert.NoError(t, err)
	assert.Equal(t, []int{1, 15}, moved)
	assert.Equal(t, 49, d)
	for idx, want := range map[int][]byte{1: blob('b', 10), 15: blob('c', 30), d: blob('d', 40)} {
		got, err := q.Get(idx)
		assert.NoError(t, err)
		assert.Equal(t, want, got)
	}
}

func TestGrowContiguousQueueKeepsPositions(t *testing.T) {
	t.Parallel()
	for _, capacity := range []int{0, 10} {
		q := NewByteStorageQueue(capacity, 0, logger)
		q.OnRelocate = func(func(int) int) { t.Error("nothing should move") }
		first, _ := q.Enqueue(blob('a', 5))
		q.Enqueue(blob('b', 50))
		got, err := q.Get(first)
		assert.NoError(t, err)
		assert.Equal(t, blob('a', 5), got)
	}
}

func TestGrowWrappedQueueUpToMaxCapacity(t *testing.T) {
	t.Parallel()
	q := wrappedQueue(130)
	d, err := q.Enqueue(blob('d', 77))
	assert.NoError(t, err)
	assert.Equal(t, 49, d)
	assert.Equal(t, 130, q.Capacity())

	q = wrappedQueue(130)
	_, err = q.Enqueue(blob('d', 78))
	assert.Error(t, err)
	assert.Equal(t, 100, q.Capacity())
	assert.Equal(t, blob('b', 10), pop(q))
	assert.Equal(t, blob('c', 30), pop(q))
}

func TestRepeatedWrapAndGrow(t *testing.T) {
	t.Parallel()
	type item struct {
		idx  int
		data []byte
	}
	q := NewByteStorageQueue(256, 0, logger)
	var model []item
	relocations := 0
	q.OnRelocate = func(newPos func(int) int) {
		relocations++
		for i := range model {
			model[i].idx = newPos(model[i].idx)
		}
	}

	for i := 0; relocations < 5; i++ {
		if i >= 10000 {
			t.Fatalf("only %d relocations", relocations)
		}
		data := blob(byte(i%251), 4+i%17)
		idx, err := q.Enqueue(data)
		assert.NoError(t, err)
		model = append(model, item{idx, data})
		if i%3 == 2 {
			assert.Equal(t, model[0].data, pop(q))
			model = model[1:]
		}
		assert.Equal(t, len(model), q.Size())
		for _, m := range model {
			got, _ := q.Get(m.idx)
			if !bytes.Equal(m.data, got) {
				t.Fatalf("step %d: wrong data at index %d", i, m.idx)
			}
		}
	}

	for _, m := range model {
		assert.Equal(t, m.data, pop(q))
	}
	assert.Equal(t, []int{1, 1, 1}, []int{q.head, q.tail, q.rightMargin})
}

func blob(b byte, length int) []byte {
	buff := make([]byte, length)
	for idx := range buff {
		buff[idx] = b
	}
	return buff
}

func TestReset(t *testing.T) {
	queue := NewByteStorageQueue(100, 0, logger)
	queue.Enqueue([]byte("hello"))
	queue.Enqueue([]byte("world"))
	queue.Enqueue([]byte("hello"))
	queue.Reset()

	val, err := queue.Peek()
	assert.Error(t, err)
	assert.Nil(t, val)

	queue.Enqueue([]byte("hello"))
	val, err = queue.Peek()
	assert.NoError(t, err)
	assert.Equal(t, []byte("hello"), val)
}

func pop(q *ByteStorageQueue) []byte {
	val, _ := q.Dequeue()
	return val
}
