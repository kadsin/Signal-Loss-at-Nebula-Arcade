package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kadsin/in-game-wallet/part-2/internal/cache"
	"github.com/kadsin/in-game-wallet/part-2/internal/httpapi"
	"github.com/kadsin/in-game-wallet/part-2/internal/queue"
	"github.com/kadsin/in-game-wallet/part-2/internal/storage"
	"github.com/kadsin/in-game-wallet/part-2/internal/txworker"
	"github.com/kadsin/in-game-wallet/part-2/internal/wallet"
	"github.com/stretchr/testify/require"
)

func Test_Server_FullTransactionFlow(t *testing.T) {
	q := queue.New(2)
	balances := cache.New()
	userRepo := storage.NewUserRepository()
	txRepo := storage.NewTransactionRepository()

	svc := wallet.New(q, balances, userRepo, txRepo)
	handler := httpapi.New(svc).Handler()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = txworker.New(q, balances, userRepo, txRepo).Run(ctx) }()

	// Create the user.
	res := doRequest(t, handler, http.MethodPost, "/users", `{"balance":100}`)
	require.Equal(t, http.StatusCreated, res.Code)
	var user storage.User
	require.NoError(t, json.Unmarshal(res.Body.Bytes(), &user))

	// Submit a credit: the write side only accepts and publishes.
	res = doRequest(t, handler, http.MethodPost, "/users/"+user.ID+"/transactions", `{"amount":25}`)
	require.Equal(t, http.StatusAccepted, res.Code)

	// The read side eventually reflects the applied event.
	require.Eventually(t, func() bool {
		res := doRequest(t, handler, http.MethodGet, "/users/"+user.ID+"/balance", "")

		if res.Code != http.StatusOK {
			return false
		}

		var body struct {
			Balance int64 `json:"balance"`
		}
		require.NoError(t, json.Unmarshal(res.Body.Bytes(), &body))

		return body.Balance == 125
	}, 2*time.Second, 10*time.Millisecond)

	res = doRequest(t, handler, http.MethodGet, "/users/"+user.ID+"/transactions", "")
	require.Equal(t, http.StatusOK, res.Code)

	var history struct {
		Transactions []storage.Transaction `json:"transactions"`
	}
	require.NoError(t, json.Unmarshal(res.Body.Bytes(), &history))
	require.Len(t, history.Transactions, 1)
	require.EqualValues(t, 25, history.Transactions[0].Amount)
	require.Equal(t, storage.TransactionStatusApplied, history.Transactions[0].Status)
}

func Test_Server_UnknownUserReturnsNotFound(t *testing.T) {
	q := queue.New(1)
	svc := wallet.New(q, cache.New(), storage.NewUserRepository(), storage.NewTransactionRepository())
	handler := httpapi.New(svc).Handler()

	res := doRequest(t, handler, http.MethodGet, "/users/ghost/balance", "")
	require.Equal(t, http.StatusNotFound, res.Code)

	res = doRequest(t, handler, http.MethodPost, "/users/ghost/transactions", `{"amount":10}`)
	require.Equal(t, http.StatusNotFound, res.Code)
}

func doRequest(t *testing.T, handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}
