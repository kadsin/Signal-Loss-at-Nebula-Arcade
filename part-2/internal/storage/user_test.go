package storage_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kadsin/in-game-wallet/part-2/internal/storage"
)

func Test_UserRepository_Add(t *testing.T) {
	repo := storage.NewUserRepository()

	want := storage.User{
		ID:      "user-1",
		Balance: 100,
	}

	repo.Add(want)

	got, ok := repo.Get(want.ID)

	require.True(t, ok)
	require.Equal(t, want, got)
}

func Test_UserRepository_Get_ExistingUser(t *testing.T) {
	repo := storage.NewUserRepository()

	want := storage.User{
		ID:      "user-1",
		Balance: 100,
	}

	repo.Add(want)

	got, ok := repo.Get("user-1")

	require.True(t, ok)
	require.Equal(t, want.ID, got.ID)
	require.Equal(t, want.Balance, got.Balance)
}

func Test_UserRepository_Get_MissingUser(t *testing.T) {
	repo := storage.NewUserRepository()

	_, ok := repo.Get("missing")

	require.False(t, ok)
}

func Test_UserRepository_ApplyDelta_ExistingUser(t *testing.T) {
	repo := storage.NewUserRepository()

	repo.Add(storage.User{
		ID:      "user-1",
		Balance: 100,
	})

	newBalance, err := repo.ApplyDelta("user-1", 50)
	require.NoError(t, err)
	require.EqualValues(t, 150, newBalance)

	user, ok := repo.Get("user-1")
	require.True(t, ok)

	require.EqualValues(t, 150, user.Balance)
}

func Test_UserRepository_ApplyDelta_MissingUser(t *testing.T) {
	repo := storage.NewUserRepository()

	_, err := repo.ApplyDelta("missing", 10)

	require.ErrorIs(t, err, storage.ErrUserNotFound)
}

func Test_UserRepository_ApplyDelta_RejectsNegativeBalance(t *testing.T) {
	repo := storage.NewUserRepository()

	repo.Add(storage.User{
		ID:      "user-1",
		Balance: 100,
	})

	balance, err := repo.ApplyDelta("user-1", -101)
	require.ErrorIs(t, err, storage.ErrInsufficientFunds)
	require.EqualValues(t, 100, balance, "rejected delta must not change the balance")

	user, ok := repo.Get("user-1")
	require.True(t, ok)
	require.EqualValues(t, 100, user.Balance)
}

func Test_UserRepository_ApplyDelta_Concurrent(t *testing.T) {
	repo := storage.NewUserRepository()

	repo.Add(storage.User{
		ID:      "user-1",
		Balance: 0,
	})

	const (
		workers = 100
		updates = 1000
	)

	var wg sync.WaitGroup
	wg.Add(workers)

	for range workers {
		go func() {
			defer wg.Done()

			for range updates {
				_, err := repo.ApplyDelta("user-1", 1)
				require.NoError(t, err)
			}
		}()
	}

	wg.Wait()

	user, ok := repo.Get("user-1")

	require.True(t, ok)
	require.EqualValues(t, workers*updates, user.Balance)
}
