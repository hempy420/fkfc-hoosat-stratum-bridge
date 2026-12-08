package htnstratum

import (
	"context"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/HoosatNetwork/htn-stratum-bridge/src/gostratum"
	"github.com/mattn/go-colorable"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

const bridgeName = "fkfc-bridge"
const bridgeTitle = "FKFC Hoosat Stratum Bridge"
const version = "0.1.1"
const upstreamVersion = "htn-stratum-bridge v1.9.0"
const minBlockWaitTime = 100 * time.Millisecond

// logRing keeps the latest log lines for the text interface.
type logRing struct {
	mu    sync.Mutex
	lines []string
	max   int
	part  string
}

func newLogRing(max int) *logRing { return &logRing{max: max} }

func (r *logRing) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	text := r.part + string(p)
	parts := strings.Split(text, "\n")
	r.part = parts[len(parts)-1]
	for _, line := range parts[:len(parts)-1] {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			continue
		}
		r.lines = append(r.lines, strings.ReplaceAll(line, "\t", " "))
	}
	if over := len(r.lines) - r.max; over > 0 {
		r.lines = append([]string(nil), r.lines[over:]...)
	}
	return len(p), nil
}

func (r *logRing) tail(n int) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n > len(r.lines) {
		n = len(r.lines)
	}
	return append([]string(nil), r.lines[len(r.lines)-n:]...)
}

func configureZap(cfg BridgeConfig, console io.Writer) (*zap.SugaredLogger, func()) {
	pe := zap.NewProductionEncoderConfig()
	pe.EncodeTime = zapcore.TimeEncoderOfLayout("15:04:05")
	fileCfg := zap.NewProductionEncoderConfig()
	fileCfg.EncodeTime = zapcore.RFC3339TimeEncoder
	fileEncoder := zapcore.NewJSONEncoder(fileCfg)
	consoleEncoder := zapcore.NewConsoleEncoder(pe)
	consoleCore := zapcore.NewCore(consoleEncoder, zapcore.AddSync(console), zap.InfoLevel)

	if !cfg.UseLogFile {
		return zap.New(consoleCore).Sugar(), func() {}
	}

	// log file fun
	logFile, err := os.OpenFile("bridge.log", os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0666)
	if err != nil {
		panic(err)
	}
	core := zapcore.NewTee(
		zapcore.NewCore(fileEncoder, zapcore.AddSync(logFile), zap.InfoLevel),
		consoleCore,
	)
	return zap.New(core).Sugar(), func() { logFile.Close() }
}

// Bridge is a running bridge: the pieces the text interface looks at.
type Bridge struct {
	Settings *Settings
	api      *HtnApi
	shares   *shareHandler
	clients  *clientListener
	logs     *logRing
	started  time.Time

	blockMu sync.Mutex
	blocks  []BlockEvent
	blockCh chan BlockEvent
}

func (b *Bridge) recordBlock(ev BlockEvent) {
	b.blockMu.Lock()
	b.blocks = append(b.blocks, ev)
	if len(b.blocks) > 50 {
		b.blocks = b.blocks[len(b.blocks)-50:]
	}
	b.blockMu.Unlock()
	select {
	case b.blockCh <- ev:
	default:
	}
}

func (b *Bridge) lastBlock() (BlockEvent, bool) {
	b.blockMu.Lock()
	defer b.blockMu.Unlock()
	if len(b.blocks) == 0 {
		return BlockEvent{}, false
	}
	return b.blocks[len(b.blocks)-1], true
}

// testBridgeHook lets tests reach the running bridge.
var testBridgeHook func(*Bridge)

// ListenAndServe runs the bridge until it fails or the user quits.
func ListenAndServe(cfg BridgeConfig, configPath string) error {
	return listenAndServe(context.Background(), cfg, configPath, nil)
}

func listenAndServe(parent context.Context, cfg BridgeConfig, configPath string, dial func(string) (nodeClient, error)) error {
	settings := NewSettings(cfg, configPath)
	cfg = settings.Get()

	useTUI := cfg.TUI && dial == nil && terminalAvailable()
	bridge := &Bridge{Settings: settings, started: time.Now(), logs: newLogRing(1000), blockCh: make(chan BlockEvent, 8)}

	var console io.Writer = colorable.NewColorableStdout()
	if useTUI {
		console = bridge.logs
		log.SetOutput(bridge.logs)
		log.SetFlags(log.Ltime)
	}
	logger, logCleanup := configureZap(cfg, console)
	defer logCleanup()

	if cfg.PromPort != "" {
		StartPromServer(logger, cfg.PromPort)
	}

	htnApi, err := NewHoosatAPI(settings, logger, dial)
	if err != nil {
		return err
	}
	bridge.api = htnApi

	if cfg.HealthCheckPort != "" {
		logger.Info("enabling health check on port " + cfg.HealthCheckPort)
		http.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})

		registerMinerRewardsHandlers(htnApi) // <- New Rewards handler

		go http.ListenAndServe(cfg.HealthCheckPort, nil)
	}

	shareHandler := newShareHandler(htnApi.nodes, cfg.RollingStats, htnApi.invalidateGBTCache, cfg.MineWhenNotSynced)
	shareHandler.settings = settings
	shareHandler.logger = logger
	shareHandler.isSynced = htnApi.IsSynced
	shareHandler.netHashrate = func() float64 { return float64(htnApi.netHashrate.Load()) }
	shareHandler.onBlock = bridge.recordBlock
	bridge.shares = shareHandler

	clientHandler := newClientListener(logger, shareHandler, settings, int8(cfg.ExtranonceSize))
	bridge.clients = clientHandler
	if testBridgeHook != nil {
		testBridgeHook(bridge)
	}
	shareHandler.onBlockSolved = func() {
		clientHandler.NewBlockAvailable(htnApi)
	}
	handlers := gostratum.DefaultHandlers()
	// override the submit handler with an actual useful handler
	handlers[string(gostratum.StratumMethodSubmit)] =
		func(ctx *gostratum.StratumContext, event gostratum.JsonRpcEvent) error {
			if err := shareHandler.HandleSubmit(ctx, event, settings.Get().SoloMining); err != nil {
				ctx.Logger.Debug("error handling submit", zap.Error(err))
			}
			return nil
		}

	// Foztor - create the stats handler here instead of blindly on connect
	// Moved from onConnet in 6ee4d39a9ffb437fb4230e2e964f208282868e8e
	handlers[string(gostratum.StratumMethodAuthorize)] =
		func(ctx *gostratum.StratumContext, event gostratum.JsonRpcEvent) error {
			if err := gostratum.HandleAuthorize(ctx, event); err != nil {
				return err
			}
			clientHandler.shareHandler.getCreateStats(ctx)
			logger.Info("miner connected: ", statsKey(ctx), " (", ctx.RemoteAddr, ", ", ctx.RemoteApp, ")")
			return nil
		}

	stratumConfig := gostratum.StratumListenerConfig{
		Port:           cfg.StratumPort,
		HandlerMap:     handlers,
		StateGenerator: MiningStateGenerator,
		ClientListener: clientHandler,
		Logger:         logger.Desugar(),
	}

	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	htnApi.Start(ctx, func() {
		clientHandler.NewBlockAvailable(htnApi)
	})

	go clientHandler.startTuneThread()

	if !useTUI {
		go shareHandler.startStatsThread()
	}

	logger.Info(bridgeTitle, " ", version, " (based on ", upstreamVersion, ") listening on ", cfg.StratumPort)

	errCh := make(chan error, 1)
	go func() { errCh <- gostratum.NewListener(stratumConfig).Listen(ctx) }()

	if useTUI {
		uiErr := runTUI(ctx, bridge)
		cancel()
		select {
		case err := <-errCh:
			if uiErr == nil && err != context.Canceled {
				return err
			}
		case <-time.After(2 * time.Second):
		}
		return uiErr
	}
	return <-errCh
}
