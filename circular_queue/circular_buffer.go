package circular_queue

import (
	"encoding/binary"
	"fmt"
	"log"
	"sync"
)

/*
1 ensures that there is always at least one position left unoccupied between the head and the tail when the circular_queue wraps around.
This helps distinguish between an empty circular_queue (head == tail) and a full circular_queue (head == tail + 1).
*/
const (
	leftMarginIdx   = 1
	headerEntrySize = 4
	minimumCapacity = 32 + headerEntrySize
) //position reserved before the head pointer

type ByteStorageQueue struct {
	storage     []byte
	capacity    int
	head        int
	tail        int
	count       int
	rightMargin int
	logger      *log.Logger
	headerBuff  []byte
	mutex       sync.RWMutex
	maxCapacity int
	// OnRelocate is called when growing moves entries. newPos maps the old index of
	// any live entry to its new one. It runs while the queue is locked, so it must
	// not call back into the queue.
	OnRelocate func(newPos func(oldPos int) int)
}

func NewByteStorageQueue(capacity, maxCapacity int, logger *log.Logger) *ByteStorageQueue {
	return &ByteStorageQueue{
		storage:     make([]byte, capacity),
		capacity:    capacity,
		headerBuff:  make([]byte, headerEntrySize),
		head:        leftMarginIdx,
		tail:        leftMarginIdx,
		logger:      logger,
		rightMargin: leftMarginIdx,
		mutex:       sync.RWMutex{},
		maxCapacity: maxCapacity,
	}
}

func (q *ByteStorageQueue) Enqueue(data []byte) (int, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	dataLen := len(data)

	/**
	Let's say the circular_queue capacity is 10, dataLen is 4,
	q.headerEntrySize is 1, leftMarginIdx is 1, and the current state is: Head: 8, Tail: 9
	In this case, q.availableSpaceAfterTail() is 1 (10 - 9),
	which is less than dataLen+q.headerEntrySize (4 + 1 = 5).
	However, q.availableSpaceBeforeHead() is 7 (10 - 1), which is greater than or equal to 5.
	So, the code will set q.tail to 1, wrapping around the tail to the beginning of the circular_queue after the left margin.
	*/
	if q.availableSpaceAfterTail() < dataLen+headerEntrySize {
		if q.availableSpaceBeforeHead() >= dataLen+headerEntrySize {
			q.tail = leftMarginIdx
		} else if q.maxCapacity > 0 && (q.capacity >= q.maxCapacity || q.tailAfterGrowth()+headerEntrySize+dataLen > q.maxCapacity) {
			// growing compacts the entries, so the new one has to fit after them
			return -1, fmt.Errorf("queue is full, max limit of %d reached", q.maxCapacity)
		} else {
			q.allocateAdditionalSpace(dataLen + headerEntrySize)
		}
	}
	idx := q.tail
	q.push(data, dataLen)
	return idx, nil
}

// Fits reports whether an entry of dataLen bytes can be stored in an empty queue
func (q *ByteStorageQueue) Fits(dataLen int) bool {
	return q.maxCapacity <= 0 || leftMarginIdx+headerEntrySize+dataLen <= q.maxCapacity
}

func (q *ByteStorageQueue) push(data []byte, dataLen int) {
	binary.LittleEndian.PutUint32(q.headerBuff, uint32(dataLen))
	q.copy(q.headerBuff, headerEntrySize)
	q.copy(data, dataLen)
	if q.tail > q.head {
		q.rightMargin = q.tail
	}
	q.count++
}

func (q *ByteStorageQueue) copy(data []byte, dataLen int) {
	q.tail += copy(q.storage[q.tail:], data[:dataLen])
}

func (q *ByteStorageQueue) Dequeue() ([]byte, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	if q.count == 0 {
		return nil, fmt.Errorf("queue is empty")
	}
	data, size := q.peek(q.head)
	q.head += size + headerEntrySize
	q.count--
	if q.head == q.rightMargin {
		q.head = leftMarginIdx
		if q.tail == q.rightMargin {
			q.tail = leftMarginIdx
		}
		q.rightMargin = q.tail
	}
	return data, nil

}

func (q *ByteStorageQueue) Peek() ([]byte, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	if q.count == 0 {
		return nil, fmt.Errorf("queue is empty")
	}
	data, _ := q.peek(q.head)
	return data, nil
}

// Get returns the entry at idx. An index is valid until its entry is dequeued,
// but growing can move it, which OnRelocate reports.
func (q *ByteStorageQueue) Get(idx int) ([]byte, error) {
	q.mutex.RLock()
	defer q.mutex.RUnlock()
	if idx <= 0 {
		return nil, fmt.Errorf("invalid index")
	}
	data, _ := q.peek(idx)
	return data, nil
}

func (q *ByteStorageQueue) Size() int {
	return q.count
}

func (q *ByteStorageQueue) Capacity() int {
	return q.capacity
}

func (q *ByteStorageQueue) peek(idx int) ([]byte, int) {
	// idx to idx+4 is the header
	dataLen := int(binary.LittleEndian.Uint32(q.storage[idx : idx+headerEntrySize]))
	// idx+4 to idx+4+dataLen is the data
	return q.storage[idx+headerEntrySize : idx+headerEntrySize+dataLen], dataLen
}

func (q *ByteStorageQueue) allocateAdditionalSpace(minLen int) {
	//start := time.Now()
	if q.capacity < minLen {
		q.capacity += minLen
	}
	q.capacity = q.capacity * 2
	if q.capacity > q.maxCapacity && q.maxCapacity > 0 {
		q.capacity = q.maxCapacity
	}
	oldBuff := q.storage
	q.storage = make([]byte, q.capacity)
	if q.count == 0 {
		return
	}
	if q.tail > q.head {
		copy(q.storage, oldBuff[:q.rightMargin]) // contiguous: indices stay valid
		return
	}

	// wrapped: older entries (head..rightMargin) go first, newer ones (1..tail) follow
	oldHead := q.head
	split := leftMarginIdx + copy(q.storage[leftMarginIdx:], oldBuff[oldHead:q.rightMargin])
	newTail := split + copy(q.storage[split:], oldBuff[leftMarginIdx:q.tail])
	q.head, q.tail, q.rightMargin = leftMarginIdx, newTail, newTail

	if q.OnRelocate != nil {
		q.OnRelocate(func(oldPos int) int {
			if oldPos >= oldHead {
				return oldPos - oldHead + leftMarginIdx
			}
			return oldPos - leftMarginIdx + split
		})
	}
}

// tailAfterGrowth is the index the next entry gets if the storage grows now
func (q *ByteStorageQueue) tailAfterGrowth() int {
	if q.tail < q.head {
		return q.rightMargin - q.head + q.tail
	}
	return q.tail
}

// availableSpaceAfterTail is the space an entry can use at the current tail.
// Once wrapped (tail < head) that is the gap up to head, minus minimumCapacity bytes
// which are always kept free so that a wrapped queue never has tail == head.
func (q *ByteStorageQueue) availableSpaceAfterTail() int {
	//If the tail position is greater than the head position, it means the used portion is contiguous
	if q.tail >= q.head {
		return q.capacity - q.tail
	}
	//If the tail position is less than or equal to the head position
	//it means the used portion of the circular_queue wraps around the end of the circular_queue
	return q.head - q.tail - minimumCapacity
}

// availableSpaceBeforeHead is the space an entry can use by wrapping to the front,
// again keeping minimumCapacity bytes free before head.
func (q *ByteStorageQueue) availableSpaceBeforeHead() int {
	if q.tail >= q.head {
		return q.head - leftMarginIdx - minimumCapacity
	}
	return q.head - q.tail - minimumCapacity
}

func (q *ByteStorageQueue) Reset() {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	q.head = leftMarginIdx
	q.tail = leftMarginIdx
	q.count = 0
	q.rightMargin = leftMarginIdx
}
