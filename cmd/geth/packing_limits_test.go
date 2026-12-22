package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/eth/ethconfig"
)

func TestSequencerPackingConfig(t *testing.T) {
	file := filepath.Join(t.TempDir(), "geth.toml")
	load := func(input string) (*gethConfig, error) {
		t.Helper()
		if err := os.WriteFile(file, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		cfg := &gethConfig{Eth: ethconfig.OpBNBDefaults}
		return cfg, loadConfig(file, cfg)
	}
	old, err := load("[Eth]\nNetworkId = 204\n")
	if err != nil || old.Eth.Miner.PackingLimits != nil {
		t.Fatalf("legacy config: %v", err)
	}
	cfg, err := load("[Miner]\nMaxLog0 = 0\nMaxLog4 = -1\n")
	if err != nil {
		t.Fatal(err)
	}
	p := cfg.Eth.Miner.PackingLimits
	if p == nil || p.MaxLog0 == nil || *p.MaxLog0 != 0 || p.MaxLog4 == nil || *p.MaxLog4 != -1 ||
		p.MaxLog1 != nil || p.MaxTotalCreates != nil {
		t.Fatalf("partial config: %+v", p)
	}
	if cfg.Eth.Miner.TxGasLimit != old.Eth.Miner.TxGasLimit || cfg.Eth.Miner.GasCeil != old.Eth.Miner.GasCeil {
		t.Fatal("packing config changed existing limits")
	}
	full, err := load(`
[Eth.Miner]
TxGasLimit = 8000000
[Miner]
MaxCreate = 64
MaxCreate2 = 64
MaxTotalCreates = 64
MaxLog0 = 256
MaxLog1 = 256
MaxLog2 = 256
MaxLog3 = 256
MaxLog4 = 256
MaxTotalLogs = 256
MaxLogDataSize = 65536
RemoveExceededTx = true
ExceededTxCacheTTL = "5m"
ExceededTxCacheSize = 100000
`)
	if err != nil {
		t.Fatal(err)
	}
	limits := full.Eth.Miner.PackingLimits
	if full.Eth.Miner.TxGasLimit != 8000000 || limits == nil || limits.RemoveExceededTx == nil || !*limits.RemoveExceededTx ||
		limits.ExceededTxCacheSize == nil || *limits.ExceededTxCacheSize != 100000 ||
		limits.ExceededTxCacheTTL == nil || *limits.ExceededTxCacheTTL != "5m" {
		t.Fatalf("full config: %+v", limits)
	}
	if admission, err := limits.NewAdmission(); err != nil || admission == nil {
		t.Fatalf("full admission: %v", err)
	}
	for _, invalid := range []string{"MaxLog5 = 1", "MaxLog1 = 1.5", "MaxLog2 = 9223372036854775808", "MaxLog3 = 1\nMaxLog3 = 2"} {
		if _, err := load("[Miner]\n" + invalid + "\n"); err == nil {
			t.Errorf("accepted invalid input %s", invalid)
		}
	}
}
