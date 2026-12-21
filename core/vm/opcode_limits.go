package vm

// Keep the fork tables as they were at package initialization. The opcode
// optimizer installs super-instructions in shared tables at runtime, so copying
// a live shared table while another interpreter starts would race with it.
// The operations themselves are read-only. ExtraEips already uses a private table.
var packingTables = func() map[*JumpTable]JumpTable {
	tables := make(map[*JumpTable]JumpTable)
	for _, table := range []*JumpTable{
		&frontierInstructionSet, &homesteadInstructionSet, &tangerineWhistleInstructionSet,
		&spuriousDragonInstructionSet, &byzantiumInstructionSet, &constantinopleInstructionSet,
		&istanbulInstructionSet, &berlinInstructionSet, &londonInstructionSet,
		&mergeInstructionSet, &shanghaiInstructionSet, &cancunInstructionSet,
	} {
		tables[table] = *table
	}
	return tables
}()

// GuardOpcodeLimits instruments a fresh single-use candidate EVM. Only this
// interpreter receives the seven wrappers. The ordinary interpreter, including
// its opcode handlers, has no policy fields, callbacks or additional branches.
func (evm *EVM) GuardOpcodeLimits(check func(OpCode, uint64) error) func() error {
	table, shared := packingTables[evm.interpreter.table]
	if !shared {
		// Copy even private tables so a new fork can never be modified in place.
		table = *evm.interpreter.table
	} else if evm.Config.EnableOpcodeOptimizations {
		createOptimizedOpcodeTable(&table)
	}
	var rejected error
	for _, op := range [...]OpCode{CREATE, CREATE2, LOG0, LOG1, LOG2, LOG3, LOG4} {
		entry := *table[op]
		if !entry.HasCost() { // CREATE2 before Constantinople
			continue
		}
		run := entry.execute
		entry.execute = func(pc *uint64, in *EVMInterpreter, scope *ScopeContext) ([]byte, error) {
			if rejected == nil {
				var size uint64
				if op >= LOG0 && op <= LOG4 {
					// The interpreter has already checked stack depth and gas.
					size = scope.Stack.Back(1).Uint64()
				}
				if rejected = check(op, size); rejected != nil {
					evm.Cancel()
				}
			}
			if rejected != nil {
				return nil, rejected
			}
			return run(pc, in, scope)
		}
		table[op] = &entry
	}
	evm.interpreter.table = &table
	// An outer frame can catch a child failure. Rejection must survive it.
	return func() error { return rejected }
}
