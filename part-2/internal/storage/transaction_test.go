package storage_test

import (
	"testing"
	"time"

	"github.com/kadsin/in-game-wallet/part-2/internal/storage"
	"github.com/stretchr/testify/require"
)

func Test_TransactionRepository_GetByUser_EmptyRepository(t *testing.T) {
	t.Parallel()

	repo := storage.NewTransactionRepository()

	transactions, ok := repo.GetByUser("user-1")

	require.False(t, ok)
	require.Empty(t, transactions)
}

func Test_TransactionRepository_AddAndGetByUser_ReturnsUserTransactions(t *testing.T) {
	t.Parallel()

	repo := storage.NewTransactionRepository()

	now := time.Now()

	tx1 := storage.Transaction{
		ID:        "tx-1",
		UserID:    "user-1",
		Amount:    100,
		Status:    storage.TransactionStatusApplied,
		CreatedAt: now,
	}
	tx2 := storage.Transaction{
		ID:        "tx-2",
		UserID:    "user-1",
		Amount:    200,
		CreatedAt: now.Add(time.Second),
	}
	tx3 := storage.Transaction{
		ID:        "tx-3",
		UserID:    "user-2",
		Amount:    300,
		CreatedAt: now.Add(2 * time.Second),
	}

	repo.Add(tx1)
	repo.Add(tx2)
	repo.Add(tx3)

	transactions, ok := repo.GetByUser("user-1")

	require.True(t, ok)
	require.Len(t, transactions, 2)
	require.Equal(t, tx1, transactions[0])
	require.Equal(t, tx2, transactions[1])
}

func Test_TransactionRepository_GetByUser_UserNotFound(t *testing.T) {
	t.Parallel()

	repo := storage.NewTransactionRepository()

	repo.Add(storage.Transaction{
		ID:        "tx-1",
		UserID:    "user-1",
		Amount:    100,
		CreatedAt: time.Now(),
	})

	transactions, ok := repo.GetByUser("user-2")

	require.False(t, ok)
	require.Empty(t, transactions)
}
