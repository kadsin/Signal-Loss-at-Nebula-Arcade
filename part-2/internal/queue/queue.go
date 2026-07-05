package queue

import (
	"errors"
	"sync"
)

var (
	ErrInvalidPartitionKey = errors.New("invalid partition key")
	ErrInvalidOffset       = errors.New("invalid offset")
	ErrCommitOutOfOrder    = errors.New("commit offset is out of order")
)

type Message struct {
	Offset int64
	Value  []byte
}

type Queue struct {
	mu                   sync.RWMutex
	messagesByPartition  [][]Message
	committedByPartition []int64
	partitionCount       uint8
}

func New(partitionCount uint8) *Queue {
	committed := make([]int64, partitionCount)
	for i := range committed {
		committed[i] = -1
	}

	return &Queue{
		messagesByPartition:  make([][]Message, partitionCount),
		committedByPartition: committed,
		partitionCount:       partitionCount,
	}
}

func (q *Queue) Publish(partitionKey uint8, value []byte) (Message, error) {
	if partitionKey >= q.partitionCount {
		return Message{}, ErrInvalidPartitionKey
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	nextOffset := int64(len(q.messagesByPartition[partitionKey]))
	message := Message{
		Offset: nextOffset,
		Value:  append([]byte(nil), value...),
	}

	q.messagesByPartition[partitionKey] = append(q.messagesByPartition[partitionKey], message)

	return message, nil
}

func (q *Queue) Fetch(partitionKey uint8, limit uint) ([]Message, error) {
	if partitionKey >= q.partitionCount {
		return nil, ErrInvalidPartitionKey
	}

	q.mu.RLock()
	defer q.mu.RUnlock()

	startOffset := q.committedByPartition[partitionKey] + 1
	return q.fetchFromOffset(partitionKey, startOffset, limit), nil
}

func (q *Queue) fetchFromOffset(partitionKey uint8, startOffset int64, limit uint) []Message {
	if startOffset < 0 {
		startOffset = 0
	}

	messages := q.messagesByPartition[partitionKey]
	if startOffset >= int64(len(messages)) {
		return []Message{}
	}

	endOffset := startOffset + int64(limit)
	if endOffset > int64(len(messages)) {
		endOffset = int64(len(messages))
	}

	result := make([]Message, 0, endOffset-startOffset)
	for _, message := range messages[startOffset:endOffset] {
		result = append(result, Message{
			Offset: message.Offset,
			Value:  append([]byte(nil), message.Value...),
		})
	}

	return result
}

func (q *Queue) Commit(partitionKey uint8, offset int64) error {
	if partitionKey >= q.partitionCount {
		return ErrInvalidPartitionKey
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	messages := q.messagesByPartition[partitionKey]
	if offset < 0 || offset >= int64(len(messages)) {
		return ErrInvalidOffset
	}

	current := q.committedByPartition[partitionKey]
	if offset < current {
		return ErrCommitOutOfOrder
	}

	q.committedByPartition[partitionKey] = offset
	return nil
}

func (q *Queue) PartitionCount() uint8 {
	return q.partitionCount
}
