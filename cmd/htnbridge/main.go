package main

import (
	"flag"
	"fmt"

	"log"
	"os"
	"path/filepath"

	htnstratum "github.com/HoosatNetwork/htn-stratum-bridge/src/htnstratum"
	"github.com/HoosatNetwork/htn-stratum-bridge/src/pow"
	"gopkg.in/yaml.v2"
)

func main() {
	// -config is needed before the other flags get their defaults from the file
	configPath := "config.yaml"
	for i, a := range os.Args[1:] {
		if (a == "-config" || a == "--config") && i+2 < len(os.Args) {
			configPath = os.Args[i+2]
		}
	}
	fullPath, _ := filepath.Abs(configPath)

	cfg := htnstratum.DefaultConfig()
	rawCfg, err := os.ReadFile(fullPath)
	if err != nil {
		log.Printf("config file not found: %s", err)
		log.Printf("writing a new one with default settings to %s", fullPath)
		if werr := os.WriteFile(fullPath, []byte(htnstratum.RenderConfig(cfg)), 0644); werr != nil {
			log.Printf("could not write it: %s", werr)
			os.Exit(1)
		}
	} else if err := yaml.Unmarshal(rawCfg, &cfg); err != nil {
		log.Printf("failed parsing config file: %s", err)
		os.Exit(1)
	}

	// override flag.Usage for better help output.
	flag.Usage = func() {
		flag.VisitAll(func(f *flag.Flag) {
			fmt.Fprintf(os.Stderr, "  -%v %v\n", f.Name, f.Value)
			fmt.Fprintf(os.Stderr, "    	%v (default \"%v\")\n", f.Usage, f.Value)
		})
	}

	pow.SetUseHoohashCLibrary(true) // Enables C library only on aarch64 Linux - everything else ignores this

	flag.String("config", configPath, "path of the config file")
	flag.StringVar(&cfg.StratumPort, "stratum", cfg.StratumPort, "stratum port to listen on")
	flag.BoolVar(&cfg.PrintStats, "stats", cfg.PrintStats, "true to show periodic stats to console")
	flag.StringVar(&cfg.RPCServer, "hoosat_address", cfg.RPCServer, "address of the hoosat node")
	flag.DurationVar(&cfg.BlockWaitTime, "blockwait", cfg.BlockWaitTime, "time in ms to wait before manually requesting new block")
	flag.Float64Var(&cfg.MinShareDiff, "mindiff", cfg.MinShareDiff, "share difficulty miners start with")
	flag.BoolVar(&cfg.VarDiff, "vardiff", cfg.VarDiff, "same as -autotune (kept for old command lines)")
	flag.BoolVar(&cfg.AutoTune, "autotune", cfg.AutoTune, "true to let the bridge pick each miner's share difficulty")
	flag.UintVar(&cfg.SharesPerMin, "sharespermin", cfg.SharesPerMin, "number of shares per minute auto-tune aims for, per miner")
	flag.BoolVar(&cfg.VarDiffStats, "vardiffstats", cfg.VarDiffStats, "log every auto-tune difficulty change")
	flag.BoolVar(&cfg.SoloMining, "solo", cfg.SoloMining, "true to use network diff instead of share difficulty")
	flag.UintVar(&cfg.ExtranonceSize, "extranonce", cfg.ExtranonceSize, "size in bytes of extranonce")
	flag.StringVar(&cfg.PromPort, "prom", cfg.PromPort, "address to serve prom stats")
	flag.BoolVar(&cfg.UseLogFile, "log", cfg.UseLogFile, "if true will output errors to log file")
	flag.StringVar(&cfg.HealthCheckPort, "hcp", cfg.HealthCheckPort, "(rarely used) if defined will expose a health check on /readyz")
	flag.BoolVar(&cfg.MineWhenNotSynced, "minewhennotsynced", cfg.MineWhenNotSynced, "mine when not synced")
	flag.Int64Var(&cfg.Poll, "poll", cfg.Poll, "Poll id for voting on blocks")
	flag.Int64Var(&cfg.Vote, "vote", cfg.Vote, "Vote id of the poll for voting on blocks")
	flag.BoolVar(&cfg.RemoveDisconnectedFromStats, "remove_disconnected_from_stats", cfg.RemoveDisconnectedFromStats,
		"when true, remove disconnected clients from printed stats (default: true)")
	flag.BoolVar(&cfg.TUI, "tui", cfg.TUI, "full-screen text interface when run in a terminal")
	backups := flag.String("backup_nodes", "", "comma separated backup nodes, used in order when the main node fails")

	flag.Parse()
	if *backups != "" {
		cfg.BackupNodes = splitList(*backups)
	}
	cfg.Normalize()

	log.Println("----------------------------------")
	log.Printf("config:\t\t\t%s", fullPath)
	log.Printf("hoosat:\t\t\t%s", cfg.RPCServer)
	log.Printf("backup nodes:\t\t%v", cfg.BackupNodes)
	log.Printf("stratum:\t\t\t%s", cfg.StratumPort)
	log.Printf("prom:\t\t\t%s", cfg.PromPort)
	log.Printf("start diff:\t\t\t%g", cfg.MinShareDiff)
	log.Printf("auto-tune:\t\t\t%t (%d shares/min)", cfg.AutoTune || cfg.VarDiff, cfg.SharesPerMin)
	log.Printf("solo difficulty:\t\t%t", cfg.SoloMining)
	log.Printf("block wait:\t\t\t%s", cfg.BlockWaitTime)
	log.Printf("extranonce size:\t\t%d", cfg.ExtranonceSize)
	log.Println("----------------------------------")

	if err := htnstratum.ListenAndServe(cfg, fullPath); err != nil {
		log.Println(err)
		os.Exit(1)
	}
}

func splitList(s string) []string {
	out := []string{}
	cur := ""
	for _, r := range s {
		if r == ',' {
			out = append(out, cur)
			cur = ""
			continue
		}
		cur += string(r)
	}
	return append(out, cur)
}
