package cache_test

import (
	"testing"

	"github.com/kadsin/in-game-wallet/part-2/internal/cache"
	"github.com/stretchr/testify/require"
)

func TestCacheSetAndGet(t *testing.T) {
	c := cache.New()

	err := c.Set("a", "1")
	require.NoError(t, err)

	value, err := c.Get("a")
	require.NoError(t, err)
	require.Equal(t, "1", value)
}

func TestCacheValidation(t *testing.T) {
	c := cache.New()

	_, err := c.Get("")
	require.ErrorIs(t, err, cache.ErrEmptyKey)

	err = c.Set("", "v")
	require.ErrorIs(t, err, cache.ErrEmptyKey)
}
