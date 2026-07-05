package txworker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/kadsin/in-game-wallet/part-2/internal/cache"
	"github.com/kadsin/in-game-wallet/part-2/internal/dto"
	"github.com/kadsin/in-game-wallet/part-2/internal/queue"
	"github.com/kadsin/in-game-wallet/part-2/internal/storage"
	"github.com/kadsin/in-game-wallet/part-2/internal/wallet"
)

const (
	defaultBatchSize    = 100
	defaultPollInterval = 50 * time.Millisecond
)

type Worker struct {
	q        *queue.Queue
	balances *cache.Cache
	userRepo *storage.UserRepository
	txRepo   *storage.TransactionRepository

	logger       *slog.Logger
	batchSize    uint
	pollInterval time.Duration
}

func New(q *queue.Queue, balances *cache.Cache, userRepo *storage.UserRepository, txRepo *storage.TransactionRepository) *Worker {
	return &Worker{
		q:            q,
		balances:     balances,
		userRepo:     userRepo,
		txRepo:       txRepo,
		logger:       slog.Default(),
		batchSize:    defaultBatchSize,
		pollInterval: defaultPollInterval,
	}
}

func (w *Worker) Run(ctx context.Context) error {
	if w.q == nil || w.balances == nil || w.userRepo == nil || w.txRepo == nil {
		return errors.New("txworker: queue, cache and repositories must be non-nil")
	}

	partitionCount := int(w.q.PartitionCount())
	if partitionCount == 0 {
		return errors.New("txworker: queue has no partitions")
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var wg sync.WaitGroup
	for p := 0; p < partitionCount; p++ {
		wg.Add(1)

		go func(partition uint8) {
			defer wg.Done()

			if err := w.consumePartition(ctx, partition); err != nil {
				w.logger.Error("partition consumer failed", "partition", partition, "error", err)
				cancel(fmt.Errorf("txworker: partition %d: %w", partition, err))
			}
		}(uint8(p))
	}
	wg.Wait()

	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, ctx.Err()) {
		return cause
	}
	return nil
}

func (w *Worker) consumePartition(ctx context.Context, partition uint8) error {
	for {
		if ctx.Err() != nil {
			return nil
		}

		batch, err := w.q.Fetch(partition, w.batchSize)
		if err != nil {
			w.logger.Debug("fetch failed, retrying", "partition", partition, "error", err)

			select {
			case <-ctx.Done():
				return nil
			case <-time.After(w.pollInterval):
			}

			continue
		}

		if len(batch) == 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(w.pollInterval):
			}
			continue
		}

		for _, msg := range batch {
			if ctx.Err() != nil {
				return nil
			}

			if err := w.handleMessage(partition, msg); err != nil {
				return fmt.Errorf("handle offset %d: %w", msg.Offset, err)
			}

			if err := w.q.Commit(partition, msg.Offset); err != nil {
				return fmt.Errorf("commit offset %d: %w", msg.Offset, err)
			}
		}
	}
}

func (w *Worker) handleMessage(partition uint8, msg queue.Message) error {
	var payload dto.BalanceUpdateMessage
	if err := json.Unmarshal(msg.Value, &payload); err != nil {
		w.logger.Warn("skipping malformed message", "partition", partition, "offset", msg.Offset, "error", err)
		return nil
	}

	txID := transactionID(payload.UserID, partition, msg.Offset)

	if w.transactionExists(payload.UserID, txID) {
		w.logger.Info("skipping already-applied message", "partition", partition, "offset", msg.Offset, "user", payload.UserID)
		return nil
	}

	newBalance, err := w.userRepo.ApplyDelta(payload.UserID, payload.Amount)
	switch {
	case errors.Is(err, storage.ErrUserNotFound):
		w.logger.Warn("skipping update for unknown user",
			"partition", partition, "offset", msg.Offset, "user", payload.UserID)
		return nil

	case errors.Is(err, storage.ErrInsufficientFunds):
		w.logger.Warn("transaction rejected: would push balance negative",
			"reason", "insufficient_funds",
			"partition", partition,
			"offset", msg.Offset,
			"user", payload.UserID,
			"amount", payload.Amount,
			"current_balance", newBalance,
		)
		w.recordTransaction(txID, payload, storage.TransactionStatusRejected)
		return nil

	case err != nil:
		return fmt.Errorf("apply delta for user %q: %w", payload.UserID, err)
	}

	w.recordTransaction(txID, payload, storage.TransactionStatusApplied)
	w.refreshBalanceCache(payload.UserID, newBalance)

	return nil
}

func (w *Worker) recordTransaction(txID string, payload dto.BalanceUpdateMessage, status string) {
	w.txRepo.Add(storage.Transaction{
		ID:        txID,
		UserID:    payload.UserID,
		Amount:    payload.Amount,
		Status:    status,
		CreatedAt: time.Now(),
	})
}

func (w *Worker) refreshBalanceCache(userID string, balance int64) {
	key := wallet.BalanceCacheKey(userID)
	if err := w.balances.Set(key, strconv.FormatInt(balance, 10)); err != nil {
		w.logger.Warn("failed to refresh balance cache", "user", userID, "error", err)
	}
}

func transactionID(userID string, partition uint8, offset int64) string {
	return fmt.Sprintf("%s:p%d:o%d", userID, partition, offset)
}

func (w *Worker) transactionExists(userID, txID string) bool {
	txs, ok := w.txRepo.GetByUser(userID)
	if !ok {
		return false
	}

	for _, tx := range txs {
		if tx.ID == txID {
			return true
		}
	}

	return false
}
