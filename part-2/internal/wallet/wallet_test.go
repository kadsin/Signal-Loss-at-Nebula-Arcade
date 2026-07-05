package wallet_test

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/kadsin/in-game-wallet/part-2/internal/cache"
	"github.com/kadsin/in-game-wallet/part-2/internal/dto"
	"github.com/kadsin/in-game-wallet/part-2/internal/queue"
	"github.com/kadsin/in-game-wallet/part-2/internal/storage"
	"github.com/kadsin/in-game-wallet/part-2/internal/wallet"
	"github.com/stretchr/testify/require"
)

func TestHandlers_GetBalance_WarmsCacheFromRepository(t *testing.T) {
	q := queue.New(1)
	c := cache.New()
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	userRepo.Add(storage.User{ID: "player-1", Balance: 42})

	h := wallet.New(q, c, userRepo, txRepo)

	balance, err := h.GetBalance("player-1")
	require.NoError(t, err)
	require.EqualValues(t, 42, balance)

	cached, err := c.Get("balance:player-1")
	require.NoError(t, err)
	require.Equal(t, "42", cached)
}

func TestHandlers_CreateUser_CreatesUserAndCachesBalance(t *testing.T) {
	q := queue.New(1)
	c := cache.New()
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	h := wallet.New(q, c, userRepo, txRepo)

	user, err := h.CreateUser("player-2", 50)
	require.NoError(t, err)
	require.Equal(t, "player-2", user.ID)
	require.EqualValues(t, 50, user.Balance)

	cached, err := c.Get("balance:player-2")
	require.NoError(t, err)
	require.Equal(t, "50", cached)
}

func TestHandlers_ModifyBalance_PublishesDeltaEvent(t *testing.T) {
	q := queue.New(1)
	c := cache.New()
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	userRepo.Add(storage.User{ID: "player-1", Balance: 100})

	h := wallet.New(q, c, userRepo, txRepo)

	require.NoError(t, h.ModifyBalance("player-1", 25))

	messages, err := q.Fetch(0, 10)
	require.NoError(t, err)
	require.Len(t, messages, 1)

	var msg dto.BalanceUpdateMessage
	require.NoError(t, json.Unmarshal(messages[0].Value, &msg))
	require.Equal(t, "player-1", msg.UserID)
	require.EqualValues(t, 25, msg.Amount)

	user, ok := userRepo.Get("player-1")
	require.True(t, ok)
	require.EqualValues(t, 100, user.Balance)
}

func TestHandlers_ModifyBalance_UnknownUser(t *testing.T) {
	q := queue.New(1)
	c := cache.New()
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	h := wallet.New(q, c, userRepo, txRepo)

	err := h.ModifyBalance("ghost", 25)
	require.ErrorIs(t, err, storage.ErrUserNotFound)

	messages, err := q.Fetch(0, 10)
	require.NoError(t, err)
	require.Empty(t, messages, "no event should be published for an unknown user")
}

func TestWalletService_PartitionKey_IsDeterministic(t *testing.T) {
	svc := newWalletService(t, 4)

	for _, userID := range []string{"abc", "player-1", uuid.NewString()} {
		first := svc.PartitionKey(userID)

		for i := 0; i < 10; i++ {
			require.Equal(t, first, svc.PartitionKey(userID),
				"partition key must be stable for user %q", userID)
		}
	}
}

func TestWalletService_PartitionKey_AlwaysWithinPartitionRange(t *testing.T) {
	const partitions = 4
	svc := newWalletService(t, partitions)

	for i := 0; i < 1000; i++ {
		key := svc.PartitionKey(uuid.NewString())
		require.Less(t, key, uint8(partitions))
	}
}

func TestWalletService_PartitionKey_DistributesAcrossPartitions(t *testing.T) {
	const (
		partitions = 4
		users      = 1000
	)
	svc := newWalletService(t, partitions)

	counts := make(map[uint8]int, partitions)
	for i := 0; i < users; i++ {
		counts[svc.PartitionKey(fmt.Sprintf("user-%d", i))]++
	}

	require.Len(t, counts, partitions, "every partition should receive at least one user")
	for partition, count := range counts {
		require.Less(t, count, users/2,
			"partition %d is disproportionately hot with %d users", partition, count)
	}
}

func newWalletService(t *testing.T, partitions uint8) *wallet.WalletService {
	t.Helper()
	return wallet.New(
		queue.New(partitions),
		cache.New(),
		storage.NewUserRepository(),
		storage.NewTransactionRepository(),
	)
}
