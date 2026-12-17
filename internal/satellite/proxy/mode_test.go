package proxy_test

import (
	"testing"

	"github.com/container-registry/harbor-satellite/internal/satellite/proxy"
	"github.com/stretchr/testify/require"
)

func TestParseMode(t *testing.T) {
	mode, err := proxy.ParseMode(" PROXY ")
	require.NoError(t, err)
	require.Equal(t, proxy.ModeProxy, mode)
	require.True(t, mode.AllowsUpstreamPull())

	mode, err = proxy.ParseMode("replica")
	require.NoError(t, err)
	require.Equal(t, proxy.ModeReplica, mode)
	require.False(t, mode.AllowsUpstreamPull())

	mode, err = proxy.ParseMode("cache")
	require.NoError(t, err)
	require.Equal(t, proxy.ModeCache, mode)

	mode, err = proxy.ParseMode(" CACHE ")
	require.NoError(t, err)
	require.Equal(t, proxy.ModeCache, mode)

	_, err = proxy.ParseMode("bogus")
	require.Error(t, err)
}

func TestModeCacheAllowsUpstreamPull(t *testing.T) {
	require.True(t, proxy.ModeCache.AllowsUpstreamPull())
}
