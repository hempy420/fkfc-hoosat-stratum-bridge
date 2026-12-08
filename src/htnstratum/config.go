package htnstratum

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
)

type BridgeConfig struct {
	StratumPort       string        `yaml:"stratum_port"`
	RPCServer         string        `yaml:"hoosat_address"`
	BackupNodes       []string      `yaml:"backup_nodes"`
	PromPort          string        `yaml:"prom_port"`
	PrintStats        bool          `yaml:"print_stats"`
	RollingStats      bool          `yaml:"rolling_stats"`
	UseLogFile        bool          `yaml:"log_to_file"`
	HealthCheckPort   string        `yaml:"health_check_port"`
	SoloMining        bool          `yaml:"solo_mining"`
	BlockWaitTime     time.Duration `yaml:"block_wait_time"`
	MinShareDiff      float64       `yaml:"min_share_diff"`
	VarDiff           bool          `yaml:"var_diff"`
	AutoTune          bool          `yaml:"auto_tune"`
	SharesPerMin      uint          `yaml:"shares_per_min"`
	VarDiffStats      bool          `yaml:"var_diff_stats"`
	ExtranonceSize    uint          `yaml:"extranonce_size"`
	MineWhenNotSynced bool          `yaml:"mine_when_not_synced"`
	Poll              int64         `yaml:"poll"`
	Vote              int64         `yaml:"vote"`

	// GbtCacheTTL is how long to cache GetBlockTemplate responses per payout address.
	// A value of 0 (the default) disables caching.
	GbtCacheTTL                 time.Duration `yaml:"gbt_cache_ttl"`
	RemoveDisconnectedFromStats bool          `yaml:"remove_disconnected_from_stats"`

	// TUI shows the full-screen text interface when the bridge runs in a terminal.
	TUI bool `yaml:"tui"`
	// BlockAnimation plays the owl when a block is found (text interface only).
	BlockAnimation bool `yaml:"block_animation"`
}

// DefaultConfig holds the values used for settings the config file leaves out.
func DefaultConfig() BridgeConfig {
	return BridgeConfig{
		StratumPort:                 ":5555",
		RPCServer:                   "127.0.0.1:42420",
		PrintStats:                  true,
		RollingStats:                true,
		MinShareDiff:                0.02,
		AutoTune:                    true,
		SharesPerMin:                20,
		BlockWaitTime:               100 * time.Millisecond,
		RemoveDisconnectedFromStats: true,
		TUI:                         true,
		BlockAnimation:              true,
	}
}

// Normalize fills in values that must never be zero.
func (c *BridgeConfig) Normalize() {
	if c.MinShareDiff <= 0 {
		c.MinShareDiff = 0.02
	}
	if c.SharesPerMin == 0 {
		c.SharesPerMin = 20
	}
	if c.BlockWaitTime < minBlockWaitTime {
		c.BlockWaitTime = minBlockWaitTime
	}
	if c.ExtranonceSize > 3 {
		c.ExtranonceSize = 3
	}
	c.BackupNodes = cleanNodeList(c.BackupNodes)
}

func (c BridgeConfig) autoTune() bool { return (c.AutoTune || c.VarDiff) && !c.SoloMining }

func (c BridgeConfig) nodeList() []string {
	return cleanNodeList(append([]string{c.RPCServer}, c.BackupNodes...))
}

// Settings is the configuration the running bridge reads. Most values can be
// changed while it runs (from the text interface) and take effect at once.
type Settings struct {
	mu      sync.RWMutex
	cfg     BridgeConfig
	path    string
	unsaved bool
	changed []func(old, new BridgeConfig)
}

func NewSettings(cfg BridgeConfig, path string) *Settings {
	cfg.Normalize()
	return &Settings{cfg: cfg, path: path}
}

func (s *Settings) Get() BridgeConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c := s.cfg
	c.BackupNodes = append([]string(nil), s.cfg.BackupNodes...)
	return c
}

func (s *Settings) Unsaved() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.unsaved
}

func (s *Settings) Path() string { return s.path }

// OnChange registers a function called after every Update.
func (s *Settings) OnChange(f func(old, new BridgeConfig)) {
	s.mu.Lock()
	s.changed = append(s.changed, f)
	s.mu.Unlock()
}

func (s *Settings) Update(f func(c *BridgeConfig)) {
	s.mu.Lock()
	old := s.cfg
	f(&s.cfg)
	s.cfg.Normalize()
	s.unsaved = true
	now := s.cfg
	hooks := append([]func(old, new BridgeConfig){}, s.changed...)
	s.mu.Unlock()
	for _, h := range hooks {
		h(old, now)
	}
}

// Save writes the settings to the config file. The previous file is kept once
// as <name>.bak.
func (s *Settings) Save() error {
	if s.path == "" {
		return fmt.Errorf("no config file path")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := os.Stat(s.path + ".bak"); os.IsNotExist(err) {
		if prev, rerr := os.ReadFile(s.path); rerr == nil {
			_ = os.WriteFile(s.path+".bak", prev, 0644)
		}
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, []byte(RenderConfig(s.cfg)), 0644); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return err
	}
	s.unsaved = false
	return nil
}

// RenderConfig writes a commented config.yaml for the given settings.
func RenderConfig(c BridgeConfig) string {
	var b strings.Builder
	w := func(format string, a ...any) { fmt.Fprintf(&b, format+"\n", a...) }
	w("# fkfc-bridge configuration. Written by the bridge; comments are regenerated on save.")
	w("")
	w("# stratum_port: where miners connect. `:PORT` listens on every address.")
	w("stratum_port: %q", c.StratumPort)
	w("")
	w("# hoosat_address: the node the bridge mines on (HTND RPC, usually port 42420).")
	w("hoosat_address: %q", c.RPCServer)
	w("")
	w("# backup_nodes: used in this order when the node above is down or not synced.")
	w("# The bridge goes back up the list once a node there is healthy again.")
	if len(c.BackupNodes) == 0 {
		w("backup_nodes: []")
		w("#  - 192.168.1.20:42420")
	} else {
		w("backup_nodes:")
		for _, n := range c.BackupNodes {
			w("  - %q", n)
		}
	}
	w("")
	w("# auto_tune: the bridge picks each miner's share difficulty so that it sends")
	w("# about shares_per_min shares a minute. Fast rigs stop flooding the bridge,")
	w("# slow ones send enough shares for a steady hashrate reading.")
	w("auto_tune: %t", c.AutoTune)
	w("shares_per_min: %d", c.SharesPerMin)
	w("")
	w("# min_share_diff: the share difficulty a miner starts with (and keeps, when")
	w("# auto_tune is off). 1 = 4.29 GH of work per share.")
	w("min_share_diff: %g", c.MinShareDiff)
	w("")
	w("# solo_mining: send miners the network difficulty, so they only report blocks.")
	w("# Blocks go to the node either way; leave this off to get hashrate readings.")
	w("solo_mining: %t", c.SoloMining)
	w("")
	w("# block_wait_time: ask the node for a new template this long after the last")
	w("# new-block message, in case a message was missed.")
	w("block_wait_time: %s", c.BlockWaitTime)
	w("")
	w("# gbt_cache_ttl: share one block template between miners of the same wallet")
	w("# for this long. 0 = off. On removes per-worker attribution in the explorer.")
	w("gbt_cache_ttl: %s", c.GbtCacheTTL)
	w("")
	w("# extranonce_size: bytes of extranonce (0-3) so miners do not repeat each")
	w("# other's work. Needs a restart.")
	w("extranonce_size: %d", c.ExtranonceSize)
	w("")
	w("# tui: full-screen text interface when started in a terminal. Under systemd,")
	w("# docker or a pipe the bridge prints the plain stats table instead.")
	w("tui: %t", c.TUI)
	w("# block_animation: the owl, when a block is found.")
	w("block_animation: %t", c.BlockAnimation)
	w("")
	w("# print_stats: print the stats table every 10 s when the text interface is off.")
	w("print_stats: %t", c.PrintStats)
	w("# rolling_stats: share counts cover the last 24 h instead of since connect.")
	w("rolling_stats: %t", c.RollingStats)
	w("# var_diff_stats: log every auto-tune difficulty change.")
	w("var_diff_stats: %t", c.VarDiffStats)
	w("# remove_disconnected_from_stats: drop a worker's row when it disconnects.")
	w("remove_disconnected_from_stats: %t", c.RemoveDisconnectedFromStats)
	w("")
	w("# log_to_file: also write the log to bridge.log next to the program.")
	w("log_to_file: %t", c.UseLogFile)
	w("# prom_port: serve prometheus metrics here (empty = off). Needs a restart.")
	w("prom_port: %q", c.PromPort)
	w("# health_check_port: serve /readyz and the rewards pages (empty = off).")
	w("health_check_port: %q", c.HealthCheckPort)
	w("")
	w("mine_when_not_synced: %t", c.MineWhenNotSynced)
	w("poll: %d", c.Poll)
	w("vote: %d", c.Vote)
	return b.String()
}
