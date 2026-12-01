package collector

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/flashbots/mempool-dumpster/common"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func getReadyzStatus(c *Collector) int {
	rr := httptest.NewRecorder()
	c.handleReadyz(rr, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	return rr.Code
}

func TestCollectorReadyzRequiresFirstTx(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	tx := rpcReceiverTestTransaction(t, key, 0)

	c := New(CollectorOpts{Log: zap.NewNop().Sugar()})

	// Not ready before the collector is started
	require.Equal(t, http.StatusServiceUnavailable, getReadyzStatus(c))

	// Not ready after start, as long as no source has delivered a transaction
	c.Start()
	require.Equal(t, http.StatusServiceUnavailable, getReadyzStatus(c))

	// Ready once the first transaction from any source is received
	c.processor.txC <- common.TxIn{T: time.Now(), Tx: tx, Source: "test"}
	require.Eventually(t, func() bool {
		return getReadyzStatus(c) == http.StatusOK
	}, time.Second, 5*time.Millisecond)

	// Not ready anymore after shutdown
	c.Shutdown()
	require.Equal(t, http.StatusServiceUnavailable, getReadyzStatus(c))
}
