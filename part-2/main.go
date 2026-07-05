package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kadsin/in-game-wallet/part-2/internal/cache"
	"github.com/kadsin/in-game-wallet/part-2/internal/httpapi"
	"github.com/kadsin/in-game-wallet/part-2/internal/queue"
	"github.com/kadsin/in-game-wallet/part-2/internal/storage"
	"github.com/kadsin/in-game-wallet/part-2/internal/txworker"
	"github.com/kadsin/in-game-wallet/part-2/internal/wallet"
)

const (
	listenAddr      = ":8080"
	partitionCount  = 4
	shutdownTimeout = 5 * time.Second
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	if err := run(logger); err != nil {
		logger.Error("service exited with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	q := queue.New(partitionCount)
	balances := cache.New()
	users := storage.NewUserRepository()
	transactions := storage.NewTransactionRepository()

	walletService := wallet.New(q, balances, users, transactions)
	worker := txworker.New(q, balances, users, transactions)

	workerDone := make(chan error, 1)
	go func() {
		logger.Info("transaction worker starting")
		workerDone <- worker.Run(ctx)
	}()

	server := &http.Server{
		Addr:    listenAddr,
		Handler: httpapi.New(walletService).Handler(),
	}

	serverDone := make(chan error, 1)
	go func() {
		logger.Info("http server listening", "addr", listenAddr)
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			serverDone <- err
			return
		}

		serverDone <- nil
	}()

	var runErr error
	workerStopped := false
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case runErr = <-workerDone:
		workerStopped = true
		logger.Error("transaction worker stopped", "error", runErr)
	case runErr = <-serverDone:
		logger.Error("http server stopped", "error", runErr)
	}
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil && runErr == nil {
		runErr = err
	}

	if !workerStopped {
		select {
		case err := <-workerDone:
			if err != nil && runErr == nil {
				runErr = err
			}
		case <-time.After(shutdownTimeout):
			logger.Warn("worker did not stop within shutdown timeout")
		}
	}

	return runErr
}
