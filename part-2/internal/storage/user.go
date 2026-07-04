package storage

import (
	"errors"
	"sync"
)

var (
	ErrUserNotFound      = errors.New("user not found")
	ErrInsufficientFunds = errors.New("insufficient funds")
)

type User struct {
	ID      string `json:"id"`
	Balance int64  `json:"balance"`
}

type UserRepository struct {
	users map[string]*User
	mux   sync.Mutex
}

func NewUserRepository() *UserRepository {
	return &UserRepository{
		users: make(map[string]*User),
	}
}

func (r *UserRepository) Get(id string) (User, bool) {
	r.mux.Lock()
	defer r.mux.Unlock()

	user, exists := r.users[id]
	if !exists {
		return User{}, false
	}

	return *user, true
}

func (r *UserRepository) Add(user User) {
	r.mux.Lock()
	defer r.mux.Unlock()

	r.users[user.ID] = &user
}

func (r *UserRepository) ApplyDelta(id string, delta int64) (int64, error) {
	r.mux.Lock()
	defer r.mux.Unlock()

	user, exists := r.users[id]
	if !exists {
		return 0, ErrUserNotFound
	}

	newBalance := user.Balance + delta
	if newBalance < 0 {
		return user.Balance, ErrInsufficientFunds
	}

	user.Balance = newBalance
	return newBalance, nil
}
