package collector

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/flashbots/mempool-dumpster/common"
	"github.com/stretchr/testify/require"
)

const testQueueKey = "mempool-dumpster:txq"

func TestRedisQueueReceiverPushesTransactions(t *testing.T) {
	mr := miniredis.RunT(t)
	key, _ := rpcReceiverTestKey(t)
	receiver, err := NewRedisQueueReceiver("redis://"+mr.Addr(), testQueueKey, 10)
	require.NoError(t, err)

	seenAt := time.UnixMilli(1_765_300_000_123)
	txs := []*types.Transaction{rpcReceiverTestTransaction(t, key, 0), rpcReceiverTestTransaction(t, key, 1)}
	for i, tx := range txs {
		require.NoError(t, receiver.SendTx(t.Context(), &common.TxIn{T: seenAt.Add(time.Duration(i) * time.Millisecond), Tx: tx, Source: "local1"}))
	}

	// consumers pop from the tail, so the first tx pushed comes out first
	items, err := mr.List(testQueueKey)
	require.NoError(t, err)
	require.Len(t, items, 2)
	for i, tx := range txs {
		var item redisQueueItem
		require.NoError(t, json.Unmarshal([]byte(items[len(items)-1-i]), &item))
		raw, err := tx.MarshalBinary()
		require.NoError(t, err)
		require.Equal(t, raw, []byte(item.Tx))
		require.Equal(t, seenAt.UnixMilli()+int64(i), item.SeenAt)
		require.Equal(t, "local1", item.Source)
	}
}

func TestRedisQueueReceiverItemFormat(t *testing.T) {
	mr := miniredis.RunT(t)
	key, _ := rpcReceiverTestKey(t)
	receiver, err := NewRedisQueueReceiver("redis://"+mr.Addr(), testQueueKey, 10)
	require.NoError(t, err)
	tx := rpcReceiverTestTransaction(t, key, 0)
	require.NoError(t, receiver.SendTx(t.Context(), &common.TxIn{T: time.UnixMilli(5), Tx: tx, Source: "bloxroute"}))

	// mev-share-node decodes exactly these fields
	items, err := mr.List(testQueueKey)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal([]byte(items[0]), &fields))
	require.Len(t, fields, 3)
	require.Regexp(t, `^0x[0-9a-f]+$`, fields["tx"])
	require.InDelta(t, 5, fields["seenAt"], 0)
	require.Equal(t, "bloxroute", fields["source"])
}

func TestRedisQueueReceiverKeepsMaxLen(t *testing.T) {
	mr := miniredis.RunT(t)
	key, _ := rpcReceiverTestKey(t)
	receiver, err := NewRedisQueueReceiver("redis://"+mr.Addr(), testQueueKey, 3)
	require.NoError(t, err)

	for nonce := range uint64(5) {
		tx := rpcReceiverTestTransaction(t, key, nonce)
		require.NoError(t, receiver.SendTx(t.Context(), &common.TxIn{T: time.Now(), Tx: tx, Source: "local1"}))
	}

	// the oldest txs are dropped: nonces 2, 3 and 4 are left
	items, err := mr.List(testQueueKey)
	require.NoError(t, err)
	require.Len(t, items, 3)
	var oldest redisQueueItem
	require.NoError(t, json.Unmarshal([]byte(items[len(items)-1]), &oldest))
	var tx types.Transaction
	require.NoError(t, tx.UnmarshalBinary(oldest.Tx))
	require.Equal(t, uint64(2), tx.Nonce())
}

func TestRedisQueueReceiverRedisDown(t *testing.T) {
	mr := miniredis.RunT(t)
	key, _ := rpcReceiverTestKey(t)
	receiver, err := NewRedisQueueReceiver("redis://"+mr.Addr(), testQueueKey, 10)
	require.NoError(t, err)
	mr.Close()

	err = receiver.SendTx(t.Context(), &common.TxIn{T: time.Now(), Tx: rpcReceiverTestTransaction(t, key, 0), Source: "local1"})
	require.Error(t, err)
}

func TestNewRedisQueueReceiverConfig(t *testing.T) {
	receiver, err := NewRedisQueueReceiver("redis://localhost:6379", "", 10)
	require.NoError(t, err)
	require.Nil(t, receiver, "an empty key disables the receiver")

	_, err = NewRedisQueueReceiver("", testQueueKey, 10)
	require.ErrorIs(t, err, errRedisQueueEndpoint)

	_, err = NewRedisQueueReceiver("redis://localhost:6379", testQueueKey, 0)
	require.ErrorIs(t, err, errRedisQueueMaxLen)

	_, err = NewRedisQueueReceiver("not a url", testQueueKey, 10)
	require.Error(t, err)
}
