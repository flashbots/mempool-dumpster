package collector

// Plug into BlockRazor Public Mempool as mempool data source (via gRPC stream)
//
// BlockRazor sells streams per region. The stream count is shared across all regions:
// one purchased stream allows one connection in one region at a time.
// - https://docs.blockrazor.io/streams/public-mempool/ethereum/public-mempool
//
// The relay uses plaintext gRPC and sends the API key as "apikey" request metadata.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/flashbots/mempool-dumpster/collector/blockrazorpb"
	"github.com/flashbots/mempool-dumpster/common"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// blockrazorIdleTimeout is how long the stream may stay silent before we reconnect.
// Ethereum mainnet has new pending transactions every second, so a silent stream is a stuck stream.
const blockrazorIdleTimeout = 60 * time.Second

var errBlockRazorIdle = errors.New("no transactions received within idle timeout")

type BlockRazorNodeOpts struct {
	TxC         chan common.TxIn
	Log         *zap.SugaredLogger
	APIKey      string
	URL         string        // optional override, default: blockrazorDefaultURL
	SourceTag   string        // optional override, default: "blockrazor" (common.SourceTagBlockRazor)
	IdleTimeout time.Duration // optional override, default: blockrazorIdleTimeout
}

type BlockRazorNodeConnection struct {
	log         *zap.SugaredLogger
	apiKey      string
	url         string
	srcTag      string
	txC         chan common.TxIn
	idleTimeout time.Duration
	backoffSec  int
}

func NewBlockRazorNodeConnection(opts BlockRazorNodeOpts) *BlockRazorNodeConnection {
	url := opts.URL
	if url == "" {
		url = blockrazorDefaultURL
	}

	srcTag := opts.SourceTag
	if srcTag == "" {
		srcTag = common.SourceTagBlockRazor
	}

	idleTimeout := opts.IdleTimeout
	if idleTimeout == 0 {
		idleTimeout = blockrazorIdleTimeout
	}

	return &BlockRazorNodeConnection{
		log:         opts.Log.With("src", srcTag),
		apiKey:      opts.APIKey,
		url:         url,
		srcTag:      srcTag,
		txC:         opts.TxC,
		idleTimeout: idleTimeout,
		backoffSec:  initialBackoffSec,
	}
}

// Start connects and reconnects forever. It blocks, so run it in a goroutine.
func (nc *BlockRazorNodeConnection) Start() {
	for {
		err := nc.connect()

		backoffDuration := time.Duration(nc.backoffSec) * time.Second
		nc.log.Errorw("blockrazor stream closed, reconnecting in a bit...", "error", err, "backoff", backoffDuration.String())
		time.Sleep(backoffDuration)

		// increase backoff timeout for next try
		nc.backoffSec *= 2
		if nc.backoffSec > maxBackoffSec {
			nc.backoffSec = maxBackoffSec
		}
	}
}

// connect opens one NewTxs subscription and forwards transactions until the stream fails.
// It always returns a non-nil error that says why the stream ended.
func (nc *BlockRazorNodeConnection) connect() error {
	nc.log.Infow("connecting...", "uri", nc.url)

	conn, err := grpc.NewClient(nc.url,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(blockrazorAPIKey(nc.apiKey)),
		grpc.WithInitialWindowSize(common.GRPCWindowSize),
		grpc.WithInitialConnWindowSize(common.GRPCWindowSize),
	)
	if err != nil {
		return fmt.Errorf("failed to create gRPC client: %w", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	stream, err := blockrazorpb.NewRelayClient(conn).NewTxs(ctx, &blockrazorpb.NewTxsRequest{IncludeRawTx: true})
	if err != nil {
		return fmt.Errorf("failed to subscribe to NewTxs: %w", err)
	}

	// Cancel the stream if it goes silent. Reset on every message.
	idleTimer := time.AfterFunc(nc.idleTimeout, func() { cancel(errBlockRazorIdle) })
	defer idleTimer.Stop()

	receivedFirst := false
	for {
		msg, err := stream.Recv()
		if err != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			// Auth and stream limit errors arrive here, e.g. "data streams have exceeded its max limit [5]"
			return fmt.Errorf("failed to receive from stream: %w", err)
		}
		idleTimer.Reset(nc.idleTimeout)

		// Errors (bad API key, stream limit) only show up on the first Recv, so log success
		// and reset the backoff only after the first message.
		if !receivedFirst {
			receivedFirst = true
			nc.backoffSec = initialBackoffSec
			nc.log.Infow("connection successful", "uri", nc.url)
		}

		rawTx := msg.GetRawTx()
		if len(rawTx) == 0 {
			continue
		}

		tx, err := decodeBlockRazorTx(rawTx)
		if err != nil {
			nc.log.Errorw("failed to unmarshal tx", "error", err, "hash", msg.GetTxHash())
			continue
		}

		nc.txC <- common.TxIn{
			T:      time.Now().UTC(),
			Tx:     tx,
			Source: nc.srcTag,
		}
	}
}

// decodeBlockRazorTx accepts both the canonical binary encoding (as in eth_sendRawTransaction)
// and the RLP encoding, where typed transactions are wrapped in an RLP string. The Ethereum docs
// do not say which one raw_tx uses, and the BSC example decodes it with rlp.DecodeBytes.
// Legacy transactions are the same in both encodings.
func decodeBlockRazorTx(rawTx []byte) (*types.Transaction, error) {
	tx := new(types.Transaction)
	err := tx.UnmarshalBinary(rawTx)
	if err == nil {
		return tx, nil
	}

	rlpTx := new(types.Transaction)
	if rlpErr := rlp.DecodeBytes(rawTx, rlpTx); rlpErr == nil {
		return rlpTx, nil
	}
	return nil, err
}

// blockrazorAPIKey sends the API key as "apikey" metadata on every call.
// BlockRazor relays use plaintext gRPC, so it does not require transport security.
type blockrazorAPIKey string

func (k blockrazorAPIKey) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"apikey": string(k)}, nil
}

func (k blockrazorAPIKey) RequireTransportSecurity() bool {
	return false
}
