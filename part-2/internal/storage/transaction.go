package storage

import (
	"sync"
	"time"
)

const (
	TransactionStatusApplied  = "applied"
	TransactionStatusRejected = "rejected"
)

type Transaction struct {
	ID        string    `json:"id"`
	UserID    string    `json:"user_id"`
	Amount    int64     `json:"amount"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type TransactionRepository struct {
	transactions []*Transaction
	mux          sync.Mutex
}

func NewTransactionRepository() *TransactionRepository {
	return &TransactionRepository{
		transactions: []*Transaction{},
	}
}

func (r *TransactionRepository) GetByUser(userId string) ([]Transaction, bool) {
	r.mux.Lock()
	defer r.mux.Unlock()

	var transactions []Transaction
	for _, tx := range r.transactions {
		if tx.UserID == userId {
			transactions = append(transactions, *tx)
		}
	}
	return transactions, len(transactions) > 0
}

func (r *TransactionRepository) Add(transaction Transaction) {
	r.mux.Lock()
	defer r.mux.Unlock()

	r.transactions = append(r.transactions, &transaction)
}
