package wallet

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strconv"

	"github.com/kadsin/in-game-wallet/part-2/internal/cache"
	"github.com/kadsin/in-game-wallet/part-2/internal/dto"
	"github.com/kadsin/in-game-wallet/part-2/internal/queue"
	"github.com/kadsin/in-game-wallet/part-2/internal/storage"
)

func BalanceCacheKey(userID string) string {
	return fmt.Sprintf("balance:%s", userID)
}

type WalletService struct {
	q        *queue.Queue
	c        *cache.Cache
	userRepo *storage.UserRepository
	txRepo   *storage.TransactionRepository
}

func New(q *queue.Queue, c *cache.Cache, userRepo *storage.UserRepository, txRepo *storage.TransactionRepository) *WalletService {
	return &WalletService{
		q:        q,
		c:        c,
		userRepo: userRepo,
		txRepo:   txRepo,
	}
}

func (w *WalletService) CreateUser(userID string, initialBalance int64) (storage.User, error) {
	if userID == "" {
		return storage.User{}, fmt.Errorf("user id is required")
	}
	if initialBalance < 0 {
		return storage.User{}, fmt.Errorf("initial balance must not be negative")
	}

	user := storage.User{ID: userID, Balance: initialBalance}
	w.userRepo.Add(user)

	if err := w.c.Set(BalanceCacheKey(userID), strconv.FormatInt(user.Balance, 10)); err != nil {
		return storage.User{}, err
	}

	return user, nil
}

func (w *WalletService) ModifyBalance(userID string, amount int64) error {
	if _, ok := w.userRepo.Get(userID); !ok {
		return fmt.Errorf("user %q: %w", userID, storage.ErrUserNotFound)
	}

	payload, err := json.Marshal(dto.BalanceUpdateMessage{
		UserID: userID,
		Amount: amount,
	})
	if err != nil {
		return err
	}

	if _, err := w.q.Publish(w.PartitionKey(userID), payload); err != nil {
		return err
	}

	return nil
}

func (w *WalletService) GetBalance(userID string) (int64, error) {
	return w.getBalanceCache(BalanceCacheKey(userID), userID)
}

func (w *WalletService) GetTransactionHistory(userID string) ([]storage.Transaction, error) {
	transactions, ok := w.txRepo.GetByUser(userID)
	if !ok {
		return []storage.Transaction{}, nil
	}

	return transactions, nil
}

func (w *WalletService) getBalanceCache(key, userID string) (int64, error) {
	value, err := w.c.Get(key)
	if err == nil {
		balance, parseErr := strconv.ParseInt(value, 10, 64)
		if parseErr != nil {
			return 0, fmt.Errorf("cache value for %s is invalid: %w", key, parseErr)
		}
		return balance, nil
	}
	if err != cache.ErrKeyNotFound {
		return 0, err
	}

	user, ok := w.userRepo.Get(userID)
	if !ok {
		return 0, fmt.Errorf("user %q: %w", userID, storage.ErrUserNotFound)
	}

	if err := w.c.Set(key, strconv.FormatInt(user.Balance, 10)); err != nil {
		return 0, err
	}

	return user.Balance, nil
}

func (w *WalletService) PartitionKey(userID string) uint8 {
	if w.q == nil {
		return 0
	}

	count := w.q.PartitionCount()
	if count == 0 {
		return 0
	}

	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(userID))
	return uint8(hasher.Sum32() % uint32(count))
}
