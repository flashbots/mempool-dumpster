package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/flashbots/mempool-dumpster/common"
	"github.com/flashbots/mempool-dumpster/metrics"
	"github.com/redis/go-redis/v9"
)

var (
	errRedisQueueEndpoint = errors.New("the Redis tx queue needs a Redis endpoint (--redis-endpoint)")
	errRedisQueueMaxLen   = errors.New("the Redis tx queue length limit must be positive")
)

// redisQueueItem is one tx in the Redis tx queue. Consumers (mev-share-node) decode it.
type redisQueueItem struct {
	Tx     hexutil.Bytes `json:"tx"`
	SeenAt int64         `json:"seenAt"` // unix ms, when the collector first saw the tx
	Source string        `json:"source"`
}

// RedisQueueReceiver pushes txs to the head of a Redis list. Consumers pop from the tail,
// so each tx goes to one consumer. The list is trimmed to maxLen, so it does not grow
// without limit when no consumer pops; the oldest txs are dropped first.
type RedisQueueReceiver struct {
	client *redis.Client
	key    string
	maxLen int64
}

// NewRedisQueueReceiver creates a receiver that pushes txs to the Redis list key.
// An empty key disables it: it returns nil.
func NewRedisQueueReceiver(endpoint, key string, maxLen int64) (*RedisQueueReceiver, error) {
	if key == "" {
		return nil, nil //nolint:nilnil // disabled
	}
	if endpoint == "" {
		return nil, errRedisQueueEndpoint
	}
	if maxLen <= 0 {
		return nil, errRedisQueueMaxLen
	}
	opts, err := redis.ParseURL(endpoint)
	if err != nil {
		return nil, fmt.Errorf("failed to parse redis endpoint: %w", err)
	}
	return &RedisQueueReceiver{client: redis.NewClient(opts), key: key, maxLen: maxLen}, nil
}

func (r *RedisQueueReceiver) SendTx(ctx context.Context, tx *common.TxIn) error {
	raw, err := tx.Tx.MarshalBinary()
	if err != nil {
		return fmt.Errorf("encode queue transaction: %w", err)
	}
	item, err := json.Marshal(redisQueueItem{Tx: raw, SeenAt: tx.T.UnixMilli(), Source: tx.Source})
	if err != nil {
		return fmt.Errorf("encode queue item: %w", err)
	}

	_, err = r.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.LPush(ctx, r.key, item)
		pipe.LTrim(ctx, r.key, 0, r.maxLen-1)
		return nil
	})
	if err != nil {
		metrics.IncTxRedisQueueReceiverOutcome("error")
		return fmt.Errorf("push tx to redis queue: %w", err)
	}
	metrics.IncTxRedisQueueReceiverOutcome("ok")
	return nil
}
