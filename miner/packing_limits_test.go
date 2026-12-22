package miner

import (
	"errors"
	"math"
	"math/big"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"

	"github.com/ethereum/go-ethereum/beacon/engine"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/ethash"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/txpool/legacypool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/params"
)

func packingN(n int64) *int64 { return &n }

func TestPackingDisabled(t *testing.T) {
	for _, c := range []*PackingLimits{nil, {}, {
		MaxCreate: packingN(-2), MaxLog0: packingN(math.MinInt64),
		MaxTotalLogs: packingN(-1), MaxLogDataSize: packingN(-42),
	}} {
		if newPackingPolicy(c) != nil {
			t.Fatal("disabled limits must bypass instrumentation")
		}
	}
}

func TestPackingIndividualLimits(t *testing.T) {
	for _, tc := range []struct {
		op vm.OpCode
		c  PackingLimits
	}{
		{vm.LOG0, PackingLimits{MaxLog0: packingN(1)}},
		{vm.LOG1, PackingLimits{MaxLog1: packingN(1)}},
		{vm.LOG2, PackingLimits{MaxLog2: packingN(1)}},
		{vm.LOG3, PackingLimits{MaxLog3: packingN(1)}},
		{vm.LOG4, PackingLimits{MaxLog4: packingN(1)}},
		{vm.CREATE, PackingLimits{MaxCreate: packingN(1)}},
		{vm.CREATE2, PackingLimits{MaxCreate2: packingN(1)}},
	} {
		p := newPackingPolicy(&tc.c)
		for range 2 {
			b := p.budget
			if b.check(tc.op, 0) != nil || !isPackingRejection(b.check(tc.op, 0)) {
				t.Fatalf("wrong inclusive or per-tx limit for %v", tc.op)
			}
		}
	}
}

func TestPackingSharedBudgets(t *testing.T) {
	p := newPackingPolicy(&PackingLimits{
		MaxTotalCreates: packingN(2), MaxTotalLogs: packingN(5), MaxLogDataSize: packingN(65536),
	})
	b := p.budget
	if b.check(vm.CREATE2, 0) != nil || b.check(vm.CREATE, 0) != nil || b.check(vm.CREATE2, 0) != errPackingCreates {
		t.Fatal("mixed creates")
	}
	for op := vm.LOG0; op <= vm.LOG4; op++ {
		if b.check(op, 0) != nil {
			t.Fatal("log rejected at or below limit")
		}
	}
	if b.check(vm.LOG1, 0) != errPackingLogs {
		t.Fatal("mixed logs")
	}
	b = p.budget
	if b.check(vm.LOG4, 65535) != nil || b.check(vm.LOG0, 1) != nil || b.check(vm.LOG2, 1) != errPackingData {
		t.Fatal("cumulative data limit")
	}
	b = p.budget
	if b.check(vm.LOG3, math.MaxUint64) != errPackingData {
		t.Fatal("size wrapped")
	}
}

func packingWorker(t *testing.T) (*worker, *environment) {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	b := newTestWorkerBackend(t, params.TestChainConfig, ethash.NewFaker(), db, 0, nil)
	t.Cleanup(func() {
		b.txPool.Close()
		b.chain.Stop()
		db.Close()
	})
	st, err := b.chain.State()
	if err != nil {
		t.Fatal(err)
	}
	header := &types.Header{
		Number: big.NewInt(1), Difficulty: big.NewInt(1), GasLimit: 10000000,
		Time: 1, BaseFee: big.NewInt(params.InitialBaseFee),
	}
	return &worker{chainConfig: params.TestChainConfig, chain: b.chain, eth: b}, &environment{
		header: header, state: st, gasPool: new(core.GasPool).AddGas(header.GasLimit),
		signer: types.MakeSigner(params.TestChainConfig, header.Number, header.Time),
	}
}

func packingTx(env *environment, nonce uint64) *types.Transaction {
	return types.MustSignNewTx(testBankKey, env.signer, &types.LegacyTx{
		Nonce: nonce, To: &testUserAddress, GasPrice: big.NewInt(params.InitialBaseFee), Gas: 1000000,
	})
}

// The child emits a log, then reverts. The parent ignores the CALL result.
// Both opcodes must still count even though the child has no receipt log.
func TestPackingRollbackAndReplay(t *testing.T) {
	w, env := packingWorker(t)
	child := common.HexToAddress("0x1234")
	env.state.SetCode(child, common.FromHex("0x60016000a060006000fd"))
	// SSTORE(0,1), LOG0(0,1), CALL(child), POP, STOP.
	env.state.SetCode(testUserAddress, common.FromHex("0x600160005560016000a060006000600060006000611234620186a0f15000"))
	env.state.Finalise(true)
	replay := env.state.Copy()
	mv := env.state.ResetMVStates(0, []common.Address{env.coinbase}).EnableAsyncGen()
	defer mv.Stop()
	tx := packingTx(env, 0)
	before := env.state.GetBalance(testBankAddress).ToBig()
	for _, limits := range []*PackingLimits{
		{MaxLog0: packingN(0)}, {MaxTotalLogs: packingN(1)}, {MaxLogDataSize: packingN(1)},
	} {
		env.packing = newPackingPolicy(limits)
		env.state.SetTxContext(tx.Hash(), 0)
		if _, err := w.commitTransaction(env, tx); !isPackingRejection(err) {
			t.Fatalf("expected policy rejection, got %v", err)
		}
		if env.header.GasUsed != 0 || env.gasPool.Gas() != env.header.GasLimit || len(env.txs) != 0 ||
			len(env.receipts) != 0 || len(env.state.Logs()) != 0 || env.state.GetNonce(testBankAddress) != 0 ||
			env.state.GetBalance(testBankAddress).ToBig().Cmp(before) != 0 ||
			env.state.GetState(testUserAddress, common.Hash{}) != (common.Hash{}) {
			t.Fatal("rejected candidate leaked state")
		}
	}
	env.packing = newPackingPolicy(&PackingLimits{MaxTotalLogs: packingN(2), MaxLogDataSize: packingN(2)})
	gp := new(core.GasPool).AddGas(env.header.GasLimit)
	var used uint64
	for i := 0; i < 2; i++ {
		tx := packingTx(env, uint64(i))
		env.state.SetTxContext(tx.Hash(), i)
		replay.SetTxContext(tx.Hash(), i)
		want, err := core.ApplyTransaction(w.chainConfig, w.chain, &env.coinbase, gp, replay, env.header, tx, &used, *w.chain.GetVMConfig())
		if err != nil {
			t.Fatal(err)
		}
		logs, err := w.commitTransaction(env, tx)
		if err != nil || len(logs) != 1 || logs[0].Index != uint(i) || !reflect.DeepEqual(want, env.receipts[i]) {
			t.Fatalf("accepted transaction %d diverged from normal execution: %v", i, err)
		}
	}
	if _, err := env.state.ResolveTxDAG(2); err != nil {
		t.Fatal(err)
	}
	if env.gasPool.Gas() != gp.Gas() || env.header.GasUsed != used ||
		env.state.IntermediateRoot(true) != replay.IntermediateRoot(true) {
		t.Fatal("receipt gas or post-state diverged")
	}
}

func TestPackingExecutedOpcodes(t *testing.T) {
	w, base := packingWorker(t)
	for _, tc := range []struct {
		name   string
		code   string
		limits PackingLimits
		want   error
	}{
		{"log0", "60006000a0", PackingLimits{MaxLog0: packingN(0)}, errPackingLogs},
		{"log1", "600060006000a1", PackingLimits{MaxLog1: packingN(0)}, errPackingLogs},
		{"log2", "6000600060006000a2", PackingLimits{MaxLog2: packingN(0)}, errPackingLogs},
		{"log3", "60006000600060006000a3", PackingLimits{MaxLog3: packingN(0)}, errPackingLogs},
		{"log4", "600060006000600060006000a4", PackingLimits{MaxLog4: packingN(0)}, errPackingLogs},
		{"no data", "600060006000a1", PackingLimits{MaxLogDataSize: packingN(0)}, nil},
		{"one byte", "60016000a0", PackingLimits{MaxLogDataSize: packingN(0)}, errPackingData},
		{"64KiB", "620100006000a0", PackingLimits{MaxLogDataSize: packingN(65536)}, nil},
		{"64KiB plus one", "620100016000a0", PackingLimits{MaxLogDataSize: packingN(65536)}, errPackingData},
		{"create", "600060006000f0", PackingLimits{MaxCreate: packingN(0)}, errPackingCreates},
		{"create2", "6000600060006000f5", PackingLimits{MaxCreate2: packingN(0)}, errPackingCreates},
		{"mixed", "600060006000f0506000600060006000f5", PackingLimits{MaxTotalCreates: packingN(1)}, errPackingCreates},
		{"unrelated", "600060006000f0", PackingLimits{MaxCreate2: packingN(0)}, nil},
		{"push data", "62a0f0f500", PackingLimits{MaxTotalLogs: packingN(0), MaxTotalCreates: packingN(0)}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := base.copy()
			defer env.discard()
			env.packing = newPackingPolicy(&tc.limits)
			env.state.SetCode(testUserAddress, common.FromHex(tc.code))
			env.state.Finalise(true)
			tx := packingTx(env, 0)
			env.state.SetTxContext(tx.Hash(), 0)
			_, err := w.commitTransaction(env, tx)
			if err != tc.want {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if err == nil && env.receipts[0].Status != types.ReceiptStatusSuccessful {
				t.Fatal("allowed transaction failed")
			}
			if err != nil && (env.state.GetNonce(testUserAddress) != 0 || len(env.txs) != 0) {
				t.Fatal("rejected creation changed state")
			}
		})
	}
}

func TestPackingForced(t *testing.T) {
	w, env := packingWorker(t)
	env.state.SetCode(testUserAddress, common.FromHex("60006000a0"))
	env.state.Finalise(true)
	tx := packingTx(env, 0)
	w.packing = newPackingPolicy(&PackingLimits{MaxLog0: packingN(0)})
	// Forced attributes and the generated DAG transaction run outside the
	// optional selection window, even on a worker with configured limits.
	env.packing = nil
	env.state.SetTxContext(tx.Hash(), 0)
	if logs, err := w.commitTransaction(env, tx); err != nil || len(logs) != 1 {
		t.Fatalf("mandatory inclusion was filtered: %v", err)
	}
}

func TestPackingSelection(t *testing.T) {
	w, env := packingWorker(t)
	env.state.SetBalance(testUserAddress, uint256.MustFromBig(testBankFunds))
	over := types.MustSignNewTx(testBankKey, env.signer, &types.LegacyTx{
		GasPrice: big.NewInt(params.InitialBaseFee), Gas: 1000000, Data: common.FromHex("60006000a000"),
	})
	env.state.Finalise(true)
	policy := newPackingPolicy(&PackingLimits{MaxLog0: packingN(0), RemoveExceededTx: new(bool)})
	other := types.MustSignNewTx(testUserKey, env.signer, &types.LegacyTx{
		To: &testBankAddress, GasPrice: big.NewInt(params.InitialBaseFee), Gas: 21000,
	})
	lazy := func(tx *types.Transaction) *txpool.LazyTransaction {
		return &txpool.LazyTransaction{
			Hash: tx.Hash(), Tx: tx, Gas: tx.Gas(),
			GasFeeCap: uint256.MustFromBig(tx.GasFeeCap()), GasTipCap: uint256.MustFromBig(tx.GasTipCap()),
		}
	}
	pending := map[common.Address][]*txpool.LazyTransaction{
		testBankAddress: {lazy(over), lazy(packingTx(env, 1))},
		testUserAddress: {lazy(other)},
	}
	plain := newTransactionsByPriceAndNonce(env.signer, pending, env.header.BaseFee)
	blobs := newTransactionsByPriceAndNonce(env.signer, nil, env.header.BaseFee)
	if err := w.commitTransactions(env, plain, blobs, nil, policy); err != nil {
		t.Fatal(err)
	}
	if env.tcount != 1 || len(env.txs) != 1 || env.txs[0].Hash() != other.Hash() ||
		env.state.GetNonce(testBankAddress) != 0 || env.header.GasUsed != 21000 {
		t.Fatal("filter did not isolate the skipped sender")
	}
}

func TestPackingDepositExempt(t *testing.T) {
	w, env := packingWorker(t)
	env.packing = newPackingPolicy(&PackingLimits{MaxTotalLogs: packingN(0)})
	env.state.SetCode(testUserAddress, common.FromHex("60006000a0"))
	env.state.Finalise(true)
	tx := types.NewTx(&types.DepositTx{From: testBankAddress, To: &testUserAddress, Gas: 100000, Value: new(big.Int)})
	env.state.SetTxContext(tx.Hash(), 0)
	if logs, err := w.commitTransaction(env, tx); err != nil || len(logs) != 1 {
		t.Fatalf("deposit was filtered: %v", err)
	}
}

// Reject the exact same signed transaction first, then replay without limits.
// This catches leaks into shared opcode tables, the worker or subsequent EVMs.
func TestPackingDisabledReplay(t *testing.T) {
	for _, config := range []*params.ChainConfig{params.OPBNBMainNetConfig, params.OPBNBTestNetConfig} {
		t.Run(config.ChainID.String(), func(t *testing.T) {
			testPackingReplay(t, config)
		})
	}
}

func testPackingReplay(t *testing.T, config *params.ChainConfig) {
	w, base := packingWorker(t)
	// Synthetic post-Fjord block, with the actual network rules and signer.
	w.chainConfig = config
	base.header.Number = big.NewInt(200000000)
	base.header.Difficulty = new(big.Int)
	base.header.Time = 1790000000
	base.signer = types.MakeSigner(config, base.header.Number, base.header.Time)
	for _, tc := range []struct {
		name string
		code string
	}{
		{"success", "600160005560016000a0600060006000f05000"},
		{"revert", "600160005560016000a060006000fd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := base.copy()
			defer env.discard()
			env.state.SetCode(testUserAddress, common.FromHex(tc.code))
			env.state.Finalise(true)
			replay := env.state.Copy()
			tx := packingTx(env, 0)
			env.state.SetTxContext(tx.Hash(), 0)
			replay.SetTxContext(tx.Hash(), 0)
			gp := new(core.GasPool).AddGas(env.header.GasLimit)
			var used uint64
			want, err := core.ApplyTransaction(w.chainConfig, w.chain, &env.coinbase, gp, replay, env.header, tx, &used, *w.chain.GetVMConfig())
			if err != nil {
				t.Fatal(err)
			}
			env.packing = newPackingPolicy(&PackingLimits{MaxTotalLogs: packingN(0)})
			if _, err := w.applyTransaction(env, tx); err != errPackingLogs {
				t.Fatalf("expected log rejection, got %v", err)
			}
			root := replay.IntermediateRoot(true)
			for _, limits := range []*PackingLimits{
				nil, {}, {MaxTotalLogs: packingN(-1)},
				{MaxTotalLogs: packingN(1)},
			} {
				candidate := env.copy()
				candidate.packing = newPackingPolicy(limits)
				candidate.state.SetTxContext(tx.Hash(), 0)
				got, err := w.applyTransaction(candidate, tx)
				if err != nil || !reflect.DeepEqual(got, want) || candidate.gasPool.Gas() != gp.Gas() ||
					candidate.header.GasUsed != used || candidate.state.IntermediateRoot(true) != root {
					t.Fatalf("replay mismatch for %+v: receipt=%+v want=%+v err=%v", limits, got, want, err)
				}
				candidate.discard()
			}
		})
	}
}

// Compare the original miner call sequence to the disabled and metered paths.
// Use the same signed transaction and exclude fixture setup from the timings.
func BenchmarkPackingExecution(b *testing.B) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	base, err := state.New(types.EmptyRootHash, state.NewDatabase(db), nil)
	if err != nil {
		b.Fatal(err)
	}
	base.SetBalance(testBankAddress, uint256.MustFromBig(testBankFunds))
	base.SetCode(testUserAddress, common.FromHex("60016000a060006000600060006000a3"))
	base.Finalise(true)
	w := &worker{chainConfig: params.TestChainConfig, chain: new(core.BlockChain)}
	header := &types.Header{
		Number: big.NewInt(1), Difficulty: big.NewInt(1), GasLimit: 10000000,
		Time: 1, BaseFee: big.NewInt(params.InitialBaseFee),
	}
	env := &environment{header: header, signer: types.MakeSigner(w.chainConfig, header.Number, header.Time)}
	tx := packingTx(env, 0)
	for _, mode := range []string{"direct", "disabled", "metered"} {
		b.Run(mode, func(b *testing.B) {
			env.packing = nil
			if mode == "metered" {
				env.packing = newPackingPolicy(&PackingLimits{MaxTotalLogs: packingN(256)})
			}
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				env.state = base.Copy()
				env.state.SetTxContext(tx.Hash(), 0)
				env.gasPool = new(core.GasPool).AddGas(header.GasLimit)
				header.GasUsed = 0
				b.StartTimer()
				var receipt *types.Receipt
				var err error
				if mode == "direct" {
					env.state.Snapshot()
					receipt, err = core.ApplyTransaction(w.chainConfig, w.chain, &env.coinbase, env.gasPool, env.state, header, tx, &header.GasUsed, *w.chain.GetVMConfig())
				} else {
					receipt, err = w.applyTransaction(env, tx)
				}
				if err != nil || len(receipt.Logs) != 2 {
					b.Fatalf("unexpected result: %v, %v", receipt, err)
				}
			}
		})
	}
}

// Use an actual legacy pool so removal must update the miner's pending cache,
// the next nonce and the queue, without deleting a replacement.
func TestPackingCommitScope(t *testing.T) {
	w, env := packingWorker(t)
	w.config = &Config{}
	w.packing = newPackingPolicy(&PackingLimits{MaxLog0: packingN(0)})
	env.state.SetCode(testUserAddress, common.FromHex("60006000a0"))
	env.state.Finalise(true)
	tx := packingTx(env, 0)
	pool := w.eth.TxPool()
	if err := pool.Add([]*types.Transaction{tx}, true, true)[0]; err != nil {
		t.Fatal(err)
	}

	// A pending snapshot must execute the transaction even on a configured worker.
	pending := env.copy()
	defer pending.discard()
	if err := w.fillTransactions(nil, pending, nil); err != nil {
		t.Fatal(err)
	}
	if len(pending.receipts) != 1 || len(pending.receipts[0].Logs) != 1 || !pool.Has(tx.Hash()) {
		t.Fatal("pending block filtered or evicted the transaction")
	}

	// Incremental pending updates call commitTransactions directly with no policy.
	update := env.copy()
	defer update.discard()
	update.packing = w.packing
	plain := newTransactionsByPriceAndNonce(update.signer, pool.Pending(txpool.PendingFilter{}), update.header.BaseFee)
	blobs := newTransactionsByPriceAndNonce(update.signer, nil, update.header.BaseFee)
	if err := w.commitTransactions(update, plain, blobs, nil, nil); err != nil {
		t.Fatal(err)
	}
	if update.packing != w.packing || len(update.receipts) != 1 || len(update.receipts[0].Logs) != 1 || !pool.Has(tx.Hash()) {
		t.Fatal("pending update failed to bypass and restore the previous policy")
	}

	var interrupt atomic.Int32
	interrupt.Store(commitInterruptTimeout)
	if err := w.commitTransactions(env, plain, blobs, &interrupt, w.packing); err != errBlockInterruptedByTimeout || env.packing != nil {
		t.Fatalf("interrupted selection failed to restore policy: %v", err)
	}

	if err := w.fillTransactions(nil, env, w.packing); err != nil {
		t.Fatal(err)
	}
	if env.packing != nil || len(env.receipts) != 0 || env.header.GasUsed != 0 {
		t.Fatal("plain selection leaked the policy or committed a rejected transaction")
	}
	// The same transaction remains valid for bundle execution after selection.
	env.state.SetTxContext(tx.Hash(), 0)
	if logs, err := w.commitBundleTransaction(env, tx, true); err != nil || len(logs) != 1 {
		t.Fatalf("ordinary transaction policy leaked into bundle execution: %v", err)
	}
}

func TestPackingPoolEviction(t *testing.T) {
	w, env := packingWorker(t)
	limits := &PackingLimits{MaxLog0: packingN(0)}
	admission, err := limits.NewAdmission()
	if err != nil {
		t.Fatal(err)
	}
	b := w.eth.(*testWorkerBackend)
	legacy := legacypool.New(testTxPoolConfig, b.chain)
	legacy.SetMaxTxGas(1000000)
	pool, err := txpool.NewWithPackingAdmission(testTxPoolConfig.PriceLimit, b.chain, []txpool.SubPool{legacy}, admission)
	if err != nil {
		t.Fatal(err)
	}
	b.txPool.Close()
	b.txPool = pool
	policy := newPackingPolicy(limits)
	env.state.SetCode(testUserAddress, common.FromHex("600160005560006000a0"))
	env.state.Finalise(true)
	makeTx := func(gas uint64) *types.Transaction {
		return types.MustSignNewTx(testBankKey, env.signer, &types.LegacyTx{
			To: &testUserAddress, GasPrice: big.NewInt(params.InitialBaseFee), Gas: gas,
		})
	}
	first, next := packingTx(env, 0), packingTx(env, 1)
	large := makeTx(1000001)
	errs := pool.Add([]*types.Transaction{first, large, next}, true, true)
	if errs[0] != nil || !errors.Is(errs[1], core.ErrTxGasLimitTooHigh) || errs[2] != nil || pool.Has(large.Hash()) {
		t.Fatalf("mixed admission: %v", errs)
	}
	pending := pool.Pending(txpool.PendingFilter{})
	if len(pending[testBankAddress]) != 2 {
		t.Fatalf("missing pending transactions: %v", pending)
	}
	plain := newTransactionsByPriceAndNonce(env.signer, pending, env.header.BaseFee)
	blobs := newTransactionsByPriceAndNonce(env.signer, nil, env.header.BaseFee)
	if err := w.commitTransactions(env, plain, blobs, nil, policy); err != nil {
		t.Fatal(err)
	}
	if env.rejections == nil || !pool.Has(first.Hash()) || admission.CheckTx(first) != nil {
		t.Fatal("speculative execution changed the shared pool or rejection cache")
	}
	// The ordinary candidate loses to a higher-fee MEV update. The winning
	// environment must neither inherit nor apply the losing candidate's rejection.
	winner := env.copy()
	defer winner.discard()
	if winner.rejections != nil {
		t.Fatal("candidate copy inherited rejections")
	}
	empty := types.NewBlockWithHeader(env.header)
	included := empty.WithBody([]*types.Transaction{first}, nil)
	loser := &newPayloadResult{env: env, block: empty, fees: big.NewInt(1)}
	best := &newPayloadResult{env: winner, block: included, fees: big.NewInt(2)}
	payload := newPayload(nil, engine.PayloadID{})
	payload.update(loser, 0)
	payload.update(best, 0)
	payload.update(loser, 0)
	payload.Resolve()
	if !pool.Has(first.Hash()) || admission.CheckTx(first) != nil {
		t.Fatal("losing candidate evicted or cached an included transaction")
	}

	// An interrupted update must not replace the selected rejection set.
	selected := newPayload(nil, engine.PayloadID{})
	selected.update(loser, 0)
	selected.update(&newPayloadResult{err: errInterruptedUpdate}, 0)
	if !pool.Has(first.Hash()) || admission.CheckTx(first) != nil {
		t.Fatal("unresolved payload changed the pool")
	}
	selected.Resolve()
	if selected.rejections != nil {
		t.Fatal("resolved payload retained pending evictions")
	}
	if pool.Has(first.Hash()) || !pool.Has(next.Hash()) || pool.Nonce(testBankAddress) != 0 ||
		pool.Status(next.Hash()) != txpool.TxStatusQueued || len(pool.Pending(txpool.PendingFilter{})) != 0 {
		t.Fatal("eviction did not preserve the nonce gap")
	}
	if env.header.GasUsed != 0 || env.state.GetNonce(testBankAddress) != 0 || len(env.receipts) != 0 {
		t.Fatal("rejected tx affected block state")
	}
	for _, local := range []bool{true, false} {
		if err := pool.Add([]*types.Transaction{first}, local, true)[0]; !errors.Is(err, errPackingLogs) {
			t.Fatalf("cached rejection lost its cause: %v", err)
		}
	}
	// Rebuild from the same parent after resolution. Re-executing the rejected
	// transaction would populate a fresh rejection set even if gas rolled back.
	w.config = &Config{TxGasLimit: 1000000}
	retry := env.copy()
	defer retry.discard()
	if err := w.fillTransactions(nil, retry, policy); err != nil {
		t.Fatal(err)
	}
	if retry.rejections != nil || len(retry.txs) != 0 || retry.header.GasUsed != 0 {
		t.Fatal("payload rebuild retried an evicted transaction")
	}
	// Another sequencer may legally include the cached transaction and one
	// above our admission cap. The ordinary block processor must execute both.
	aboveCap := types.MustSignNewTx(testBankKey, env.signer, &types.LegacyTx{
		Nonce: 1, To: &testUserAddress, GasPrice: big.NewInt(params.InitialBaseFee), Gas: 1000001,
	})
	block := types.NewBlockWithHeader(env.header).WithBody([]*types.Transaction{first, aboveCap}, nil)
	importState := env.state.Copy()
	receipts, logs, _, err := b.chain.Processor().Process(block, importState, *b.chain.GetVMConfig())
	if err != nil || len(receipts) != 2 || len(logs) != 2 || importState.GetNonce(testBankAddress) != 2 {
		t.Fatalf("local policy leaked into block processing: %v", err)
	}
	replacement := makeTx(999999)
	if err := pool.Add([]*types.Transaction{replacement}, true, true)[0]; err != nil {
		t.Fatal(err)
	}
	selected.Resolve()
	if selected.rejections != nil {
		t.Fatal("repeat resolution restored consumed rejections")
	}
	// An older parallel packing attempt may finish after replacement.
	pool.RejectPackingTx(first.Hash(), errPackingLogs)
	if !pool.Has(replacement.Hash()) || pool.Nonce(testBankAddress) != 2 || pool.Status(next.Hash()) != txpool.TxStatusPending {
		t.Fatal("replacement or subsequent nonce lost")
	}
}

func TestPackingRejectionCache(t *testing.T) {
	w, env := packingWorker(t)
	first, second := packingTx(env, 0), packingTx(env, 1)
	for _, tc := range []struct {
		ttl  time.Duration
		size int
	}{
		{time.Minute, 1}, {0, 1}, {time.Minute, 0}, {time.Nanosecond, 1},
	} {
		a := txpool.NewPackingAdmission(tc.ttl, tc.size)
		pool, err := txpool.NewWithPackingAdmission(1, w.chain, nil, a)
		if err != nil {
			t.Fatal(err)
		}
		pool.RejectPackingTx(first.Hash(), errPackingLogs)
		if tc.ttl == time.Nanosecond {
			time.Sleep(time.Millisecond)
		}
		wantHit := tc.size > 0 && tc.ttl == time.Minute
		if errors.Is(a.CheckTx(first), errPackingLogs) != wantHit {
			t.Errorf("unexpected cache hit for %+v", tc)
		}
		pool.RejectPackingTx(second.Hash(), errPackingCreates)
		if a.CheckTx(first) != nil {
			t.Error("cache exceeded capacity")
		}
		pool.Close()
	}
	no := false
	for _, c := range []*PackingLimits{nil, {}, {MaxLog0: packingN(-1)}, {MaxLog0: packingN(0), RemoveExceededTx: &no}} {
		if a, err := c.NewAdmission(); err != nil || a != nil {
			t.Fatalf("unexpected admission filter: %v %v", a, err)
		}
	}
	for _, ttl := range []string{"-1s", "5minutes"} {
		if _, err := (&PackingLimits{MaxLog0: packingN(0), ExceededTxCacheTTL: &ttl}).NewAdmission(); err == nil {
			t.Fatal("accepted invalid cache duration")
		}
	}
}
