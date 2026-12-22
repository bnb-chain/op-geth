package core

import (
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/params"
)

// ApplyTransactionWithLimits executes an optional candidate once. Its guard
// cannot be installed via chain config, block import or a shared VM config.
// As for ApplyTransaction, the caller owns the state and gas pool rollback.
func ApplyTransactionWithLimits(config *params.ChainConfig, bc ChainContext, author *common.Address, gp *GasPool, statedb *state.StateDB, header *types.Header, tx *types.Transaction, usedGas *uint64, cfg vm.Config, check func(vm.OpCode, uint64) error) (*types.Receipt, error) {
	if check == nil || tx.IsDepositTx() || tx.IsSystemTx() {
		return ApplyTransaction(config, bc, author, gp, statedb, header, tx, usedGas, cfg)
	}
	msg, err := TransactionToMessage(tx, types.MakeSigner(config, header.Number, header.Time), header.BaseFee)
	if err != nil {
		return nil, err
	}
	context := NewEVMBlockContext(header, bc, author, config, statedb)
	evm := vm.NewEVM(context, NewEVMTxContext(msg), statedb, config, cfg)
	rejection := evm.GuardOpcodeLimits(check)
	statedb.StartTxRecorder(false)
	defer statedb.StopTxRecorder()

	result, err := ApplyMessage(evm, msg, gp)
	// A rejected child call is not necessarily an EVM failure in its parent.
	// Never finalise it, produce a failed receipt or charge block gas.
	if rejected := rejection(); rejected != nil {
		err = rejected
	}
	if err != nil {
		if mv := statedb.MVStates(); mv != nil {
			mv.DiscardTxRecording(statedb.TxIndex())
		}
		return nil, err
	}
	return finishTransaction(msg, config, statedb, header.Number, header.Hash(), tx, usedGas, evm, result, tx.Nonce()), nil
}
