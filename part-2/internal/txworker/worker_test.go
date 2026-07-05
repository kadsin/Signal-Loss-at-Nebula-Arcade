package txworker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/kadsin/in-game-wallet/part-2/internal/cache"
	"github.com/kadsin/in-game-wallet/part-2/internal/dto"
	"github.com/kadsin/in-game-wallet/part-2/internal/queue"
	"github.com/kadsin/in-game-wallet/part-2/internal/storage"
	"github.com/kadsin/in-game-wallet/part-2/internal/txworker"
	"github.com/kadsin/in-game-wallet/part-2/internal/wallet"
	"github.com/stretchr/testify/require"
)

const (
	eventuallyTimeout = 2 * time.Second
	eventuallyTick    = 10 * time.Millisecond
)

func startWorker(t *testing.T, w *txworker.Worker) (stop func()) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- w.Run(ctx)
	}()

	return func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err, "worker should shut down cleanly on cancel")
		case <-time.After(eventuallyTimeout):
			t.Fatal("worker did not stop after context cancellation")
		}
	}
}

func mustPublish(t *testing.T, q *queue.Queue, partition uint8, msg dto.BalanceUpdateMessage) int64 {
	t.Helper()

	payload, err := json.Marshal(msg)
	require.NoError(t, err)

	m, err := q.Publish(partition, payload)
	require.NoError(t, err)
	return m.Offset
}

func Test_Worker_RunProcessesPartitionedMessages(t *testing.T) {
	q := queue.New(2)
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	userRepo.Add(storage.User{ID: "player-1", Balance: 100})

	mustPublish(t, q, 1, dto.BalanceUpdateMessage{
		UserID: "player-1",
		Amount: 25,
	})

	stop := startWorker(t, txworker.New(q, cache.New(), userRepo, txRepo))
	defer stop()

	require.Eventually(t, func() bool {
		user, ok := userRepo.Get("player-1")
		return ok && user.Balance == 125
	}, eventuallyTimeout, eventuallyTick, "balance should reach 125")

	transactions, ok := txRepo.GetByUser("player-1")
	require.True(t, ok)
	require.Len(t, transactions, 1)
	require.EqualValues(t, 25, transactions[0].Amount)
}

func Test_Worker_RunProcessesMessagesConcurrentlyAcrossPartitions(t *testing.T) {
	q := queue.New(2)
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	users := []string{"player-1", "player-2"}
	for _, userID := range users {
		userRepo.Add(storage.User{ID: userID, Balance: 100})
	}

	for partitionKey := uint8(0); partitionKey < 2; partitionKey++ {
		for amount := int64(1); amount <= 25; amount++ {
			mustPublish(t, q, partitionKey, dto.BalanceUpdateMessage{
				UserID: users[partitionKey],
				Amount: amount,
			})
		}
	}

	stop := startWorker(t, txworker.New(q, cache.New(), userRepo, txRepo))
	defer stop()

	// 100 + sum(1..25) = 425
	for _, userID := range users {
		userID := userID
		require.Eventually(t, func() bool {
			user, ok := userRepo.Get(userID)
			return ok && user.Balance == 425
		}, eventuallyTimeout, eventuallyTick, "balance of %s should reach 425", userID)

		transactions, ok := txRepo.GetByUser(userID)
		require.True(t, ok)
		require.Len(t, transactions, 25)
	}
}

func Test_Worker_RunStopsOnContextCancellation(t *testing.T) {
	q := queue.New(2)
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	stop := startWorker(t, txworker.New(q, cache.New(), userRepo, txRepo))
	stop()
}

func Test_Worker_SkipsAlreadyAppliedMessages(t *testing.T) {
	q := queue.New(2)
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	userRepo.Add(storage.User{ID: "player-1", Balance: 100})

	const partition = uint8(1)
	offset := mustPublish(t, q, partition, dto.BalanceUpdateMessage{
		UserID: "player-1",
		Amount: 25,
	})

	txRepo.Add(storage.Transaction{
		ID:        fmt.Sprintf("player-1:p%d:o%d", partition, offset),
		UserID:    "player-1",
		Amount:    25,
		Status:    storage.TransactionStatusApplied,
		CreatedAt: time.Now(),
	})

	stop := startWorker(t, txworker.New(q, cache.New(), userRepo, txRepo))
	defer stop()

	require.Never(t, func() bool {
		user, _ := userRepo.Get("player-1")
		txs, _ := txRepo.GetByUser("player-1")
		return user.Balance != 100 || len(txs) != 1
	}, 300*time.Millisecond, eventuallyTick, "already-applied message must not be re-applied")
}

func Test_Worker_SkipsPoisonMessagesAndContinues(t *testing.T) {
	q := queue.New(2)
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	userRepo.Add(storage.User{ID: "player-1", Balance: 100})

	_, err := q.Publish(1, []byte("not-json"))
	require.NoError(t, err)

	mustPublish(t, q, 1, dto.BalanceUpdateMessage{
		UserID: "player-1",
		Amount: 25,
	})

	stop := startWorker(t, txworker.New(q, cache.New(), userRepo, txRepo))
	defer stop()

	require.Eventually(t, func() bool {
		user, ok := userRepo.Get("player-1")
		return ok && user.Balance == 125
	}, eventuallyTimeout, eventuallyTick, "valid message behind a poison message should still be applied")

	transactions, ok := txRepo.GetByUser("player-1")
	require.True(t, ok)
	require.Len(t, transactions, 1)
}

func Test_Worker_RejectsTransactionThatWouldPushBalanceNegative(t *testing.T) {
	q := queue.New(1)
	balances := cache.New()
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	userRepo.Add(storage.User{ID: "player-1", Balance: 50})

	// A debit that must be rejected, followed by a valid credit: the
	// worker must survive the rejection and keep processing.
	mustPublish(t, q, 0, dto.BalanceUpdateMessage{UserID: "player-1", Amount: -100})
	mustPublish(t, q, 0, dto.BalanceUpdateMessage{UserID: "player-1", Amount: 30})

	stop := startWorker(t, txworker.New(q, balances, userRepo, txRepo))
	defer stop()

	require.Eventually(t, func() bool {
		user, ok := userRepo.Get("player-1")
		return ok && user.Balance == 80
	}, eventuallyTimeout, eventuallyTick, "valid credit after the rejected debit should still apply")

	transactions, ok := txRepo.GetByUser("player-1")
	require.True(t, ok)
	require.Len(t, transactions, 2, "rejected event must be recorded, not lost")
	require.Equal(t, storage.TransactionStatusRejected, transactions[0].Status)
	require.EqualValues(t, -100, transactions[0].Amount)
	require.Equal(t, storage.TransactionStatusApplied, transactions[1].Status)
}

func Test_Worker_RefreshesBalanceCacheAfterApply(t *testing.T) {
	q := queue.New(1)
	balances := cache.New()
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	userRepo.Add(storage.User{ID: "player-1", Balance: 100})

	mustPublish(t, q, 0, dto.BalanceUpdateMessage{UserID: "player-1", Amount: 25})

	stop := startWorker(t, txworker.New(q, balances, userRepo, txRepo))
	defer stop()

	require.Eventually(t, func() bool {
		value, err := balances.Get(wallet.BalanceCacheKey("player-1"))
		return err == nil && value == "125"
	}, eventuallyTimeout, eventuallyTick, "cache read model should reflect the applied transaction")
}

// Test_Worker_ConcurrentWritesToSameWallet is the end-to-end version of the
// requirement: many concurrent producers hitting one wallet through the
// pipeline must yield an exact final balance with no lost or double-applied
// events.
func Test_Worker_ConcurrentWritesToSameWallet(t *testing.T) {
	const (
		producers         = 20
		eventsPerProducer = 50
	)

	q := queue.New(4)
	balances := cache.New()
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	svc := wallet.New(q, balances, userRepo, txRepo)
	_, err := svc.CreateUser("player-1", 0)
	require.NoError(t, err)

	stop := startWorker(t, txworker.New(q, balances, userRepo, txRepo))
	defer stop()

	var wg sync.WaitGroup
	wg.Add(producers)
	for range producers {
		go func() {
			defer wg.Done()
			for range eventsPerProducer {
				require.NoError(t, svc.ModifyBalance("player-1", 1))
			}
		}()
	}
	wg.Wait()

	const want = producers * eventsPerProducer
	require.Eventually(t, func() bool {
		user, ok := userRepo.Get("player-1")
		return ok && user.Balance == want
	}, eventuallyTimeout, eventuallyTick, "all concurrent credits must be applied exactly once")

	transactions, ok := txRepo.GetByUser("player-1")
	require.True(t, ok)
	require.Len(t, transactions, want)

	balance, err := svc.GetBalance("player-1")
	require.NoError(t, err)
	require.EqualValues(t, want, balance)
}
