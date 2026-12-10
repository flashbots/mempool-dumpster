package cmd_collect //nolint:stylecheck

import (
	"os"
	"os/signal"
	"syscall"

	"github.com/flashbots/mempool-dumpster/collector"
	"github.com/flashbots/mempool-dumpster/common"
	"github.com/lithammer/shortuuid"
	"github.com/urfave/cli/v2"
)

var cliFlags = []cli.Flag{
	// Collector configuration
	&cli.BoolFlag{
		Name:     "debug",
		EnvVars:  []string{"DEBUG"},
		Usage:    "enable debug logging",
		Category: "Collector Configuration",
	},
	&cli.StringFlag{
		Name:     "out",
		EnvVars:  []string{"OUT"},
		Required: false,
		Usage:    "output base directory (optional, file writes disabled if not set)",
		Category: "Collector Configuration",
	},
	&cli.StringFlag{
		Name:     "uid",
		EnvVars:  []string{"UID"},
		Usage:    "collector uid, part of output CSV filenames (default: random)",
		Category: "Collector Configuration",
	},
	&cli.StringFlag{
		Name:     "location",
		EnvVars:  []string{"LOCATION"},
		Usage:    "collector location, will be stored as part of sourcelogs",
		Category: "Collector Configuration",
	},
	&cli.StringFlag{
		Name:     "check-node",
		EnvVars:  []string{"CHECK_NODE"},
		Usage:    "EL node URL to check incoming transactions",
		Category: "Collector Configuration",
	},
	&cli.StringFlag{
		Name:     "clickhouse-dsn",
		EnvVars:  []string{"CLICKHOUSE_DSN"},
		Usage:    "ClickHouse server DSN (e.g. clickhouse://user:password@host:9440/dbname?secure=true or clickhouse://default:password@clickhouse:9000/default)",
		Category: "Collector Configuration",
	},
	&cli.StringFlag{
		Name:     "redis-endpoint",
		EnvVars:  []string{"REDIS_ENDPOINT"},
		Usage:    "Redis endpoint for tx hash export (e.g. redis://localhost:6379)",
		Category: "Collector Configuration",
	},

	// Metrics API Endpoint
	&cli.StringFlag{
		Name:     "metrics-listen-addr",
		EnvVars:  []string{"METRICS_ADDR"},
		Value:    "localhost:9090",
		Required: false,
		Usage:    "Metrics listen address (host:port)",
		Category: "Collector Configuration",
	},

	// PPROF
	&cli.BoolFlag{
		Name:     "pprof",
		EnvVars:  []string{"ENABLE_PPROF"},
		Value:    false,
		Usage:    "Enable pprof on the metrics server",
		Category: "Collector Configuration",
	},

	// SSE TX Subscription API
	&cli.StringFlag{
		Name:     "api-listen-addr",
		EnvVars:  []string{"API_ADDR"},
		Usage:    "API listen address (host:port)",
		Category: "Collector Configuration",
	},

	// Sources
	&cli.StringSliceFlag{
		Name:     "node",
		Aliases:  []string{"nodes"},
		EnvVars:  []string{"NODE", "NODES"},
		Usage:    "EL node URL(s)",
		Category: "Sources Configuration",
	},
	&cli.StringSliceFlag{
		Name:     "blx",
		EnvVars:  []string{"BLX_AUTH"},
		Usage:    "bloXroute auth-header (or auth-header@url)",
		Category: "Sources Configuration",
	},
	&cli.StringSliceFlag{
		Name:     "eden",
		EnvVars:  []string{"EDEN_AUTH"},
		Usage:    "Eden auth-header (or auth-header@url)",
		Category: "Sources Configuration",
	},
	&cli.StringSliceFlag{
		Name:     "chainbound",
		EnvVars:  []string{"CHAINBOUND_AUTH"},
		Usage:    "Chainbound API key (or api-key@url)",
		Category: "Sources Configuration",
	},
	&cli.StringSliceFlag{
		Name:     "blockrazor",
		EnvVars:  []string{"BLOCKRAZOR_AUTH"},
		Usage:    "BlockRazor Public Mempool API key (or api-key@host:port)",
		Category: "Sources Configuration",
	},

	// Tx receivers
	&cli.StringSliceFlag{
		Name:     "tx-receivers",
		EnvVars:  []string{"TX_RECEIVERS"},
		Usage:    "URL(s) to send transactions to as octet-stream over http",
		Category: "Tx Receivers Configuration",
	},
	&cli.StringSliceFlag{
		Name:     "tx-rpc-receivers",
		EnvVars:  []string{"TX_RPC_RECEIVERS"},
		Usage:    "HTTPS JSON-RPC URLs for eth_sendRawTransaction with Flashbots v2 authentication",
		Category: "Tx Receivers Configuration",
	},
	&cli.StringFlag{
		Name:     "tx-rpc-signing-key-file",
		EnvVars:  []string{"TX_RPC_SIGNING_KEY_FILE"},
		Usage:    "file containing the hex-encoded private key for JSON-RPC receiver authentication",
		Category: "Tx Receivers Configuration",
	},
	&cli.StringFlag{
		Name:     "tx-redis-queue",
		EnvVars:  []string{"TX_REDIS_QUEUE"},
		Usage:    "Redis list (on --redis-endpoint) to push transactions to as JSON {tx, seenAt, source}, for mev-share-node",
		Category: "Tx Receivers Configuration",
	},
	&cli.Int64Flag{
		Name:     "tx-redis-queue-max-len",
		EnvVars:  []string{"TX_REDIS_QUEUE_MAX_LEN"},
		Value:    10_000,
		Usage:    "most transactions kept in the Redis tx queue, the oldest are dropped first",
		Category: "Tx Receivers Configuration",
	},
	&cli.StringSliceFlag{
		Name:     "tx-receivers-allowed-sources",
		EnvVars:  []string{"TX_RECEIVERS_ALLOWED_SOURCES"},
		Value:    cli.NewStringSlice("all"),
		Usage:    "sources of txs to send to receivers, or 'all' for all sources",
		Category: "Tx Receivers Configuration",
	},
}

var Command = cli.Command{
	Name:   "collect",
	Usage:  "collect mempool transactions from various sources",
	Flags:  cliFlags,
	Action: runCollector,
}

func runCollector(cCtx *cli.Context) error {
	var (
		debug                   = cCtx.Bool("debug")
		outDir                  = cCtx.String("out")
		uid                     = cCtx.String("uid")
		location                = cCtx.String("location")
		checkNodeURI            = cCtx.String("check-node")
		nodeURIs                = cCtx.StringSlice("node")
		blxAuth                 = cCtx.StringSlice("blx")
		edenAuth                = cCtx.StringSlice("eden")
		chainboundAuth          = cCtx.StringSlice("chainbound")
		blockrazorAuth          = cCtx.StringSlice("blockrazor")
		receivers               = cCtx.StringSlice("tx-receivers")
		receiversAllowedSources = cCtx.StringSlice("tx-receivers-allowed-sources")
		apiListenAddr           = cCtx.String("api-listen-addr")
		metricsListenAddr       = cCtx.String("metrics-listen-addr")
		enablePprof             = cCtx.Bool("pprof")
		clickhouseDSN           = cCtx.String("clickhouse-dsn")
		redisEndpoint           = cCtx.String("redis-endpoint")
	)

	rpcReceivers, err := collector.NewRPCReceivers(cCtx.StringSlice("tx-rpc-receivers"), cCtx.String("tx-rpc-signing-key-file"))
	if err != nil {
		return err
	}
	additionalReceivers := rpcReceivers
	queueReceiver, err := collector.NewRedisQueueReceiver(redisEndpoint, cCtx.String("tx-redis-queue"), cCtx.Int64("tx-redis-queue-max-len"))
	if err != nil {
		return err
	}
	if queueReceiver != nil {
		additionalReceivers = append(additionalReceivers, queueReceiver)
	}

	// Logger setup
	log := common.GetLogger(debug, false)
	defer func() { _ = log.Sync() }()

	if uid == "" {
		uid = shortuuid.New()[:6]
	}

	if len(nodeURIs) == 0 && len(blxAuth) == 0 && len(edenAuth) == 0 && len(chainboundAuth) == 0 && len(blockrazorAuth) == 0 {
		log.Fatal("No sources set (use --node <url> / --blx <token> / --eden <token> / --chainbound <key> / --blockrazor <key>)")
	}

	if outDir == "" && clickhouseDSN == "" && redisEndpoint == "" {
		log.Fatal("Either --out, --clickhouse-dsn, or --redis-endpoint must be specified")
	}

	log.Infow("Starting mempool-collector", "version", common.Version, "outDir", outDir, "uid", uid, "enablePprof", enablePprof)

	aliases := common.SourceAliasesFromEnv()
	if len(aliases) > 0 {
		log.Infow("Using source aliases:", "aliases", aliases)
	}

	// Start service components
	collector := collector.New(collector.CollectorOpts{
		Log:                     log,
		UID:                     uid,
		Location:                location,
		OutDir:                  outDir,
		CheckNodeURI:            checkNodeURI,
		ClickhouseDSN:           clickhouseDSN,
		RedisEndpoint:           redisEndpoint,
		Nodes:                   nodeURIs,
		BloxrouteAuth:           blxAuth,
		EdenAuth:                edenAuth,
		ChainboundAuth:          chainboundAuth,
		BlockRazorAuth:          blockrazorAuth,
		Receivers:               receivers,
		AdditionalReceivers:     additionalReceivers,
		ReceiversAllowedSources: receiversAllowedSources,
		APIListenAddr:           apiListenAddr,
		MetricsListenAddr:       metricsListenAddr,
		EnablePprof:             enablePprof,
	})
	collector.Start()

	// Wait for termination signal
	exit := make(chan os.Signal, 1)
	signal.Notify(exit, os.Interrupt, syscall.SIGTERM)
	<-exit

	// Shutdown collector gracefully
	log.Info("Received termination signal, shutting down collector...")
	collector.Shutdown()

	// All done, log goodbye message
	log.Info("bye")
	return nil
}
