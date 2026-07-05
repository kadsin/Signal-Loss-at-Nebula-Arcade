package queue_test

import (
	"testing"

	"github.com/kadsin/in-game-wallet/part-2/internal/queue"
	"github.com/stretchr/testify/require"
)

func Test_Queue_FetchAndCommitFlow(t *testing.T) {
	q := queue.New(1)

	_, err := q.Publish(0, []byte("a"))
	require.NoError(t, err)
	_, err = q.Publish(0, []byte("b"))
	require.NoError(t, err)
	_, err = q.Publish(0, []byte("c"))
	require.NoError(t, err)

	batch, err := q.Fetch(0, 2)
	require.NoError(t, err)
	require.Len(t, batch, 2)
	require.Equal(t, int64(0), batch[0].Offset)
	require.Equal(t, int64(1), batch[1].Offset)

	err = q.Commit(0, 1)
	require.NoError(t, err)

	batch, err = q.Fetch(0, 10)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, int64(2), batch[0].Offset)
	require.Equal(t, []byte("c"), batch[0].Value)
}

func Test_Queue_CommitValidation(t *testing.T) {
	q := queue.New(1)
	_, err := q.Publish(0, []byte("a"))
	require.NoError(t, err)

	err = q.Commit(0, -1)
	require.ErrorIs(t, err, queue.ErrInvalidOffset)

	err = q.Commit(0, 0)
	require.NoError(t, err)

	err = q.Commit(0, 0)
	require.NoError(t, err)
}

func Test_Queue_PartitionCount(t *testing.T) {
	q := queue.New(3)
	require.Equal(t, uint8(3), q.PartitionCount())
}
