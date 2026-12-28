// Copyright 2026 The go-ethereum Authors
// This file is part of go-ethereum.
//
// go-ethereum is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// go-ethereum is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with go-ethereum. If not, see <http://www.gnu.org/licenses/>.

package main

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/eth/ethconfig"
	"github.com/stretchr/testify/require"
)

func TestDumpConfigCredentials(t *testing.T) {
	cfg := gethConfig{Eth: ethconfig.Defaults}
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(`[Node]
ExternalSigner = "/var/run/clef.ipc"
JWTSecret = "jwt-file"
[Eth]
RollupSequencerHTTP = "http://sequencer:8545/rpc"
RollupHistoricalRPC = "https://example.org"
[Ethstats]
URL = "node:private-st@ts@example.org"
[Metrics]
InfluxDBEndpoint = "https://example.org/metrics"
InfluxDBPassword = "private-password"
InfluxDBToken = "private-token"
`), 0600))
	require.NoError(t, loadConfig(path, &cfg))
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	cfg.Eth.Miner.ParallelTxDAGSenderPriv = key

	out, err := marshalDumpConfig(cfg)
	require.NoError(t, err)
	require.NotContains(t, string(out), "private-")
	require.NotContains(t, string(out), "ParallelTxDAGSenderPriv")
	require.NoError(t, os.WriteFile(path, out, 0600))
	var restored gethConfig
	require.NoError(t, loadConfig(path, &restored))
	require.Equal(t, "jwt-file", restored.Node.JWTSecret)
	require.Equal(t, "/var/run/clef.ipc", restored.Node.ExternalSigner)
	require.Equal(t, "http://sequencer:8545/rpc", restored.Eth.RollupSequencerHTTP)
	require.Equal(t, "https://example.org", restored.Eth.RollupHistoricalRPC)
	require.Equal(t, "https://example.org/metrics", restored.Metrics.InfluxDBEndpoint)
	require.Equal(t, "node:@example.org", restored.Ethstats.URL)
	require.Equal(t, "node:private-st@ts@example.org", cfg.Ethstats.URL)
	require.Equal(t, "/var/run/clef.ipc", cfg.Node.ExternalSigner)
	require.Equal(t, "private-token", cfg.Metrics.InfluxDBToken)
	require.Same(t, key, cfg.Eth.Miner.ParallelTxDAGSenderPriv)
}

func TestDumpConfigPermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dump.toml")
	for i := 0; i < 2; i++ {
		if i == 1 {
			require.NoError(t, os.Chmod(path, 0644))
		}
		require.NoError(t, writeDumpConfig(path, []byte("export")))
		info, err := os.Stat(path)
		require.NoError(t, err)
		if runtime.GOOS != "windows" {
			require.Equal(t, os.FileMode(0600), info.Mode().Perm())
		}
	}
}
