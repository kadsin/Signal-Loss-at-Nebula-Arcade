package httpapi

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	"github.com/kadsin/in-game-wallet/part-2/internal/storage"
	"github.com/kadsin/in-game-wallet/part-2/internal/wallet"
)

type Server struct {
	wallet *wallet.WalletService
	logger *slog.Logger
}

func New(w *wallet.WalletService) *Server {
	return &Server{
		wallet: w,
		logger: slog.Default(),
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /users", s.createUser)
	mux.HandleFunc("GET /users/{id}/balance", s.getBalance)
	mux.HandleFunc("POST /users/{id}/transactions", s.createTransaction)
	mux.HandleFunc("GET /users/{id}/transactions", s.getTransactions)

	return mux
}

type createUserRequest struct {
	Balance int64 `json:"balance"`
}

func (s *Server) createUser(w http.ResponseWriter, r *http.Request) {
	var req createUserRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	user, err := s.wallet.CreateUser(uuid.NewString(), req.Balance)
	if err != nil {
		s.writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}

	s.writeJSON(w, http.StatusCreated, user)
}

func (s *Server) getBalance(w http.ResponseWriter, r *http.Request) {
	userID := r.PathValue("id")

	balance, err := s.wallet.GetBalance(userID)
	if errors.Is(err, storage.ErrUserNotFound) {
		s.writeError(w, http.StatusNotFound, err.Error())
		return
	}
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"user_id": userID,
		"balance": balance,
	})
}

type createTransactionRequest struct {
	Amount int64 `json:"amount"`
}

func (s *Server) createTransaction(w http.ResponseWriter, r *http.Request) {
	userID := r.PathValue("id")

	var req createTransactionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	err := s.wallet.ModifyBalance(userID, req.Amount)
	if errors.Is(err, storage.ErrUserNotFound) {
		s.writeError(w, http.StatusNotFound, err.Error())
		return
	}
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.writeJSON(w, http.StatusAccepted, map[string]any{
		"status":  "accepted",
		"user_id": userID,
		"amount":  req.Amount,
	})
}

func (s *Server) getTransactions(w http.ResponseWriter, r *http.Request) {
	userID := r.PathValue("id")

	transactions, err := s.wallet.GetTransactionHistory(userID)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"user_id":      userID,
		"transactions": transactions,
	})
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")

	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(body); err != nil {
		s.logger.Error("failed to encode response", "error", err)
	}
}

func (s *Server) writeError(w http.ResponseWriter, status int, message string) {
	s.writeJSON(w, status, map[string]string{"error": message})
}
