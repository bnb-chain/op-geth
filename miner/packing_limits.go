package miner

import (
	"context"
	"errors"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/log"
)

// PackingLimits controls optional sequencer selection only. Pointers distinguish
// omitted fields (unlimited) from explicit zeroes, including in partial configs.
type PackingLimits struct {
	MaxCreate       *int64 `toml:",omitempty"`
	MaxCreate2      *int64 `toml:",omitempty"`
	MaxTotalCreates *int64 `toml:",omitempty"`
	MaxLog0         *int64 `toml:",omitempty"`
	MaxLog1         *int64 `toml:",omitempty"`
	MaxLog2         *int64 `toml:",omitempty"`
	MaxLog3         *int64 `toml:",omitempty"`
	MaxLog4         *int64 `toml:",omitempty"`
	MaxTotalLogs    *int64 `toml:",omitempty"`
	MaxLogDataSize  *int64 `toml:",omitempty"`

	RemoveExceededTx    *bool   `toml:",omitempty"`
	ExceededTxCacheTTL  *string `toml:",omitempty"`
	ExceededTxCacheSize *int    `toml:",omitempty"`
}

var (
	errPackingCreates = errors.New("contract creation limit exceeded")
	errPackingLogs    = errors.New("log count limit exceeded")
	errPackingData    = errors.New("log data limit exceeded")
)

// The policy is immutable. Each transaction consumes a private copy of its
// budgets, shared across call frames and never reset on an internal revert.
type packingPolicy struct {
	remove bool
	budget packingBudget
}

type packingBudget struct {
	creates      [2]int64
	totalCreates int64
	logs         [5]int64
	totalLogs    int64
	logData      int64
}

func newPackingPolicy(c *PackingLimits) *packingPolicy {
	if c == nil {
		return nil
	}
	value := func(n *int64) int64 {
		if n == nil || *n < 0 {
			return -1
		}
		return *n
	}
	b := packingBudget{
		creates:      [2]int64{value(c.MaxCreate), value(c.MaxCreate2)},
		totalCreates: value(c.MaxTotalCreates),
		logs:         [5]int64{value(c.MaxLog0), value(c.MaxLog1), value(c.MaxLog2), value(c.MaxLog3), value(c.MaxLog4)},
		totalLogs:    value(c.MaxTotalLogs),
		logData:      value(c.MaxLogDataSize),
	}
	metered := b.totalCreates >= 0 || b.totalLogs >= 0 || b.logData >= 0
	for _, n := range b.creates {
		metered = metered || n >= 0
	}
	for _, n := range b.logs {
		metered = metered || n >= 0
	}
	if !metered {
		return nil
	}
	remove := c.RemoveExceededTx == nil || *c.RemoveExceededTx
	return &packingPolicy{remove: remove, budget: b}
}

// NewAdmission constructs local pool policy only for nodes explicitly
// configured with limits. The existing node txpool cap still applies.
func (c *PackingLimits) NewAdmission() (*txpool.PackingAdmission, error) {
	p := newPackingPolicy(c)
	if p == nil || !p.remove {
		return nil, nil
	}
	ttl, capacity, err := c.cacheSettings()
	if err != nil {
		return nil, err
	}
	return txpool.NewPackingAdmission(ttl, capacity), nil
}

func (c *PackingLimits) cacheSettings() (time.Duration, int, error) {
	ttl, capacity := 5*time.Minute, 100000
	if c.ExceededTxCacheTTL != nil {
		var err error
		ttl, err = time.ParseDuration(*c.ExceededTxCacheTTL)
		if err != nil {
			return 0, 0, err
		}
	}
	if c.ExceededTxCacheSize != nil {
		capacity = *c.ExceededTxCacheSize
	}
	if ttl < 0 || capacity < 0 {
		return 0, 0, errors.New("negative transaction rejection cache TTL or capacity")
	}
	return ttl, capacity, nil
}

func (p *packingPolicy) logSettings(c *Config) {
	var ttl time.Duration
	var capacity int
	if p.remove {
		// NewAdmission already validated these settings during startup.
		ttl, capacity, _ = c.PackingLimits.cacheSettings()
	}
	b := p.budget
	log.Info("Transaction packing limits enabled", "txGasLimit", c.TxGasLimit,
		"maxCreate", b.creates[0], "maxCreate2", b.creates[1], "maxTotalCreates", b.totalCreates,
		"maxLog0", b.logs[0], "maxLog1", b.logs[1], "maxLog2", b.logs[2], "maxLog3", b.logs[3], "maxLog4", b.logs[4],
		"maxTotalLogs", b.totalLogs, "maxLogDataSize", b.logData, "removeExceededTx", p.remove,
		"cacheTTL", ttl.String(), "cacheSize", capacity)
}

// Consume only after comparing as uint64. Unlimited counters never change.
func consumePackingBudget(left *int64, amount uint64) bool {
	if *left < 0 {
		return true
	}
	if amount > uint64(*left) {
		return false
	}
	*left -= int64(amount)
	return true
}

func (b *packingBudget) check(op vm.OpCode, size uint64) error {
	switch op {
	case vm.CREATE, vm.CREATE2:
		i := 0
		if op == vm.CREATE2 {
			i = 1
		}
		if !consumePackingBudget(&b.creates[i], 1) || !consumePackingBudget(&b.totalCreates, 1) {
			return errPackingCreates
		}
	case vm.LOG0, vm.LOG1, vm.LOG2, vm.LOG3, vm.LOG4:
		if !consumePackingBudget(&b.logs[op-vm.LOG0], 1) || !consumePackingBudget(&b.totalLogs, 1) {
			return errPackingLogs
		}
		if !consumePackingBudget(&b.logData, size) {
			return errPackingData
		}
	}
	return nil
}

func isPackingRejection(err error) bool {
	switch err {
	case errPackingCreates, errPackingLogs, errPackingData:
		return true
	}
	return false
}

// packingRejections contains no state references. A losing candidate can be
// discarded without changing the shared pool or its rejection cache.
type packingRejections struct {
	pool    *txpool.TxPool
	reasons map[common.Hash]error
}

func (r *packingRejections) apply(block *types.Block) {
	for _, tx := range block.Transactions() {
		delete(r.reasons, tx.Hash())
	}
	if len(r.reasons) == 0 {
		return
	}
	start := time.Now()
	var creates, logs, logData int
	for hash, err := range r.reasons {
		switch err {
		case errPackingCreates:
			creates++
		case errPackingLogs:
			logs++
		case errPackingData:
			logData++
		}
		r.pool.RejectPackingTx(hash, err)
	}
	log.Info("Applied packing rejections", "number", block.NumberU64(), "rejected", len(r.reasons),
		"creates", creates, "logs", logs, "logData", logData, "elapsed", common.PrettyDuration(time.Since(start)))
}

// Keep speculative rejections local until the winning payload is resolved.
func (w *worker) recordPackingRejection(env *environment, tx *types.Transaction, from common.Address, err error) {
	hash := tx.Hash()
	if env.packing != nil && env.packing.remove {
		if env.rejections == nil {
			env.rejections = &packingRejections{pool: w.eth.TxPool(), reasons: make(map[common.Hash]error)}
		}
		env.rejections.reasons[hash] = err
	}
	if log.Root().Enabled(context.Background(), log.LevelDebug) {
		log.Debug("Sequencer skipped transaction", "hash", hash, "sender", from, "nonce", tx.Nonce(), "gas", tx.Gas(), "err", err)
	}
}

// applyCandidate runs only during metered selection. Each transaction gets a
// private budget. ApplyTransactionWithLimits exempts deposit and system calls.
func (w *worker) applyCandidate(env *environment, tx *types.Transaction) (*types.Receipt, error) {
	budget := env.packing.budget
	return core.ApplyTransactionWithLimits(w.chainConfig, w.chain, &env.coinbase, env.gasPool, env.state, env.header, tx, &env.header.GasUsed, *w.chain.GetVMConfig(), budget.check)
}
