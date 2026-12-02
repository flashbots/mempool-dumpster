package collector

import (
	"crypto/ecdsa"
	"math/big"
	"net"
	"testing"
	"time"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/flashbots/mempool-dumpster/collector/blockrazorpb"
	"github.com/flashbots/mempool-dumpster/common"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// fakeBlockRazorRelay is a minimal BlockRazor relay that checks the API key and streams fixed messages.
type fakeBlockRazorRelay struct {
	blockrazorpb.UnimplementedRelayServer

	apiKey   string
	msgs     []*blockrazorpb.NewTx
	hold     bool // keep the stream open after sending msgs
	requests chan *blockrazorpb.NewTxsRequest
}

func (s *fakeBlockRazorRelay) NewTxs(req *blockrazorpb.NewTxsRequest, stream grpc.ServerStreamingServer[blockrazorpb.NewTx]) error {
	md, _ := metadata.FromIncomingContext(stream.Context())
	if got := md.Get("apikey"); len(got) != 1 || got[0] != s.apiKey {
		return status.Error(codes.Unauthenticated, "invalid apikey")
	}
	s.requests <- req

	for _, msg := range s.msgs {
		if err := stream.Send(msg); err != nil {
			return err
		}
	}

	if s.hold {
		<-stream.Context().Done()
	}
	return nil
}

func startFakeBlockRazorRelay(t *testing.T, relay *fakeBlockRazorRelay) string {
	t.Helper()
	relay.requests = make(chan *blockrazorpb.NewTxsRequest, 10)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := grpc.NewServer()
	blockrazorpb.RegisterRelayServer(srv, relay)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	return lis.Addr().String()
}

func blockrazorTestDynamicFeeTx(t *testing.T, key *ecdsa.PrivateKey, nonce uint64) *types.Transaction {
	t.Helper()
	tx, err := types.SignNewTx(key, types.LatestSignerForChainID(big.NewInt(1)), &types.DynamicFeeTx{
		ChainID:   big.NewInt(1),
		Nonce:     nonce,
		GasTipCap: big.NewInt(1),
		GasFeeCap: big.NewInt(2),
		Gas:       21000,
		To:        &ethcommon.Address{},
	})
	require.NoError(t, err)
	return tx
}

func blockrazorTestBinary(t *testing.T, tx *types.Transaction) []byte {
	t.Helper()
	b, err := tx.MarshalBinary()
	require.NoError(t, err)
	return b
}

func blockrazorTestRLP(t *testing.T, tx *types.Transaction) []byte {
	t.Helper()
	b, err := rlp.EncodeToBytes(tx)
	require.NoError(t, err)
	require.NotEqual(t, blockrazorTestBinary(t, tx), b, "typed tx RLP encoding must differ from binary encoding")
	return b
}

func newTestBlockRazorConnection(url, apiKey string, txC chan common.TxIn, idleTimeout time.Duration) *BlockRazorNodeConnection {
	return NewBlockRazorNodeConnection(BlockRazorNodeOpts{
		TxC:         txC,
		Log:         zap.NewNop().Sugar(),
		APIKey:      apiKey,
		URL:         url,
		IdleTimeout: idleTimeout,
	})
}

func TestBlockRazorConnectionForwardsTransactions(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	legacyTx := rpcReceiverTestTransaction(t, key, 7)
	typedTx := blockrazorTestDynamicFeeTx(t, key, 8)
	typedTxRLP := blockrazorTestDynamicFeeTx(t, key, 9)

	relay := &fakeBlockRazorRelay{
		apiKey: "test-key",
		msgs: []*blockrazorpb.NewTx{
			{TxHash: "0x01"}, // hash only, no raw tx: skipped
			{TxHash: "0x02", RawTx: []byte{0xde, 0xad}}, // invalid raw tx: skipped
			{TxHash: legacyTx.Hash().Hex(), RawTx: blockrazorTestBinary(t, legacyTx)},
			{TxHash: typedTx.Hash().Hex(), RawTx: blockrazorTestBinary(t, typedTx)},
			{TxHash: typedTxRLP.Hash().Hex(), RawTx: blockrazorTestRLP(t, typedTxRLP)}, // typed tx wrapped in an RLP string
		},
	}
	url := startFakeBlockRazorRelay(t, relay)

	txC := make(chan common.TxIn, 10)
	nc := newTestBlockRazorConnection(url, "test-key", txC, time.Minute)
	nc.backoffSec = maxBackoffSec

	errC := make(chan error, 1)
	go func() { errC <- nc.connect() }()

	for _, want := range []*types.Transaction{legacyTx, typedTx, typedTxRLP} {
		select {
		case got := <-txC:
			require.Equal(t, want.Hash(), got.Tx.Hash())
			require.Equal(t, common.SourceTagBlockRazor, got.Source)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for transaction")
		}
	}

	select {
	case req := <-relay.requests:
		require.True(t, req.GetIncludeRawTx())
	default:
		t.Fatal("relay did not receive a NewTxs request")
	}

	// The fake relay closes the stream after the last message.
	select {
	case err := <-errC:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("connect did not return after the stream closed")
	}
	require.Empty(t, txC, "only valid transactions must be forwarded")
	require.Equal(t, initialBackoffSec, nc.backoffSec, "backoff must reset after the first message")
}

func TestBlockRazorConnectionRejectsWrongAPIKey(t *testing.T) {
	url := startFakeBlockRazorRelay(t, &fakeBlockRazorRelay{apiKey: "right-key"})

	nc := newTestBlockRazorConnection(url, "wrong-key", make(chan common.TxIn, 1), time.Minute)
	nc.backoffSec = maxBackoffSec

	err := nc.connect()
	require.Error(t, err)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Equal(t, maxBackoffSec, nc.backoffSec, "backoff must not reset when the relay rejects the key")
}

func TestBlockRazorConnectionReconnectsWhenIdle(t *testing.T) {
	url := startFakeBlockRazorRelay(t, &fakeBlockRazorRelay{apiKey: "test-key", hold: true})

	nc := newTestBlockRazorConnection(url, "test-key", make(chan common.TxIn, 1), 200*time.Millisecond)

	errC := make(chan error, 1)
	go func() { errC <- nc.connect() }()

	select {
	case err := <-errC:
		require.ErrorIs(t, err, errBlockRazorIdle)
	case <-time.After(5 * time.Second):
		t.Fatal("connect did not return on an idle stream")
	}
}

func TestDecodeBlockRazorTxAcceptsBothEncodings(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	tx := blockrazorTestDynamicFeeTx(t, key, 1)
	rlpBytes := blockrazorTestRLP(t, tx)

	// UnmarshalBinary alone rejects the RLP form of a typed tx, so the fallback is needed
	require.Error(t, new(types.Transaction).UnmarshalBinary(rlpBytes))

	for _, raw := range [][]byte{blockrazorTestBinary(t, tx), rlpBytes} {
		got, err := decodeBlockRazorTx(raw)
		require.NoError(t, err)
		require.Equal(t, tx.Hash(), got.Hash())
	}

	_, err = decodeBlockRazorTx([]byte{0xde, 0xad})
	require.Error(t, err)
}
