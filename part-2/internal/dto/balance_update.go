package dto

type BalanceUpdateMessage struct {
	UserID string `json:"user_id"`
	Amount int64  `json:"amount"`
}
