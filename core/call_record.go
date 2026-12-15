// Copyright 2026 The go-ethereum Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

package core

import (
	"bytes"
	"slices"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/stateless"
	"github.com/ethereum/go-ethereum/core/tracing"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/types/bal"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/params"
	"github.com/holiman/uint256"
)

// Bound the recording while it is being built, including if execution later
// fails. Charge conservatively for a map entry or an operation and its spare
// capacity. Log payloads and the log structs are charged separately.
const (
	maxCallEffectsBytes = 256 << 10
	callItemBytes       = 256
)

type callSlot struct {
	addr common.Address
	key  common.Hash
}

type callAccount struct {
	exists   bool
	nonce    uint64
	balance  uint256.Int
	codeHash common.Hash
}

func readCallAccount(db tracing.StateDB, addr common.Address) callAccount {
	if !db.Exist(addr) {
		return callAccount{}
	}
	return callAccount{true, db.GetNonce(addr), *db.GetBalance(addr), db.GetCodeHash(addr)}
}

// callEffects owns all its data, including log topics and payloads. No mutable
// state from the speculative execution can be retained by the cache.
type callEffects struct {
	accounts map[common.Address]callAccount
	slots    map[callSlot]common.Hash

	// EIP-2929 warmth can be queried before an actual state access. In
	// particular, a different block beneficiary may be warm under EIP-3651.
	// These checks alone must not generate EIP-7928 state accesses.
	warmAddrs map[common.Address]bool
	warmSlots map[callSlot]bool

	ops   []callOp
	bytes uint64
}

type callOpKind byte

const (
	callStore callOpKind = iota
	callAddZero
	callSubZero
	callWarmAddr
	callWarmSlot
	callAddRefund
	callSubRefund
	callLog
)

// Only successful calls without a reverted frame are recorded. This lets us
// replay the operations in order without keeping any journal snapshots.
type callOp struct {
	kind   callOpKind
	reason tracing.BalanceChangeReason
	addr   common.Address
	key    common.Hash
	value  common.Hash
	refund uint64
	log    *types.Log
}

func (c *callEffects) size() uint64 { return c.bytes }

// matches must be called at the same point as newCallRecord, after preparing
// the transaction, buying gas and incrementing the sender's nonce. The normal
// transaction prelude does not write storage, so at this point the current
// slot value also determines the original value used for SSTORE metering.
func (c *callEffects) matches(db *state.StateDB, root common.Hash) bool {
	if db.GetRefund() != 0 || db.Witness() != nil {
		return false
	}
	for addr, warm := range c.warmAddrs {
		if db.AddressInAccessList(addr) != warm {
			return false
		}
	}
	for slot, warm := range c.warmSlots {
		if _, ok := db.SlotInAccessList(slot.addr, slot.key); ok != warm {
			return false
		}
	}
	// A failed probe can access slots the real execution never touches.
	// Suppress BAL recording until the entire read set has been verified.
	view := state.NewTracerView(db)
	for addr, want := range c.accounts {
		if readCallAccount(view, addr) != want {
			return false
		}
	}
	for slot, want := range c.slots {
		// Speculation always starts directly on the parent without a
		// predicted prefix. On a plain sequential view an untouched slot
		// is therefore already verified. Read any uncertain value in full.
		if !db.StorageUnchanged(root, slot.addr, slot.key) && view.GetState(slot.addr, slot.key) != want {
			return false
		}
	}
	return db.Error() == nil
}

func (c *callEffects) replay(db *state.StateDB, amsterdam bool) {
	if amsterdam {
		// Restore the actual reads, including read-only accounts, no-op
		// stores and slots whose writes eventually cancel one another.
		for addr := range c.accounts {
			db.Touch(addr)
		}
		for slot := range c.slots {
			db.GetState(slot.addr, slot.key)
		}
	}
	for _, op := range c.ops {
		switch op.kind {
		case callStore:
			db.SetState(op.addr, op.key, op.value)
		case callAddZero:
			db.AddBalance(op.addr, common.U2560, op.reason)
		case callSubZero:
			db.SubBalance(op.addr, common.U2560, op.reason)
		case callWarmAddr:
			db.AddAddressToAccessList(op.addr)
		case callWarmSlot:
			db.AddSlotToAccessList(op.addr, op.key)
		case callAddRefund:
			db.AddRefund(op.refund)
		case callSubRefund:
			db.SubRefund(op.refund)
		case callLog:
			db.AddLog(copyCallLog(op.log))
		}
	}
}

func copyCallLog(log *types.Log) *types.Log {
	return &types.Log{Address: log.Address, Topics: slices.Clone(log.Topics), Data: bytes.Clone(log.Data)}
}

// callRecord wraps a private StateDB only for the top-level EVM.Call. Implement
// vm.StateDB explicitly so a new method requires a decision about replayability.
type callRecord struct {
	db      *state.StateDB
	view    tracing.StateDB
	effects *callEffects
	invalid bool
}

var _ vm.StateDB = (*callRecord)(nil)

func newCallRecord(db *state.StateDB) *callRecord {
	return &callRecord{
		db:      db,
		view:    state.NewTracerView(db),
		invalid: db.GetRefund() != 0 || db.Witness() != nil,
		effects: &callEffects{
			accounts:  make(map[common.Address]callAccount),
			slots:     make(map[callSlot]common.Hash),
			warmAddrs: make(map[common.Address]bool),
			warmSlots: make(map[callSlot]bool),
			bytes:     512,
		},
	}
}

func (r *callRecord) finish() *callEffects {
	if r.invalid || r.db.Error() != nil {
		return nil
	}
	r.invalid = true // freeze the entry
	return r.effects
}

func (r *callRecord) reserve(n uint64) bool {
	if r.invalid || n > maxCallEffectsBytes-r.effects.bytes {
		r.invalid = true
		return false
	}
	r.effects.bytes += n
	return true
}

func (r *callRecord) append(op callOp) {
	if r.reserve(callItemBytes) {
		r.effects.ops = append(r.effects.ops, op)
	}
}

func (r *callRecord) account(addr common.Address) callAccount {
	acc, ok := r.effects.accounts[addr]
	if !ok && r.reserve(callItemBytes) {
		acc = readCallAccount(r.view, addr)
		r.effects.accounts[addr] = acc
	}
	return acc
}

func (r *callRecord) slot(addr common.Address, key common.Hash) {
	r.account(addr)
	slot := callSlot{addr, key}
	if _, ok := r.effects.slots[slot]; !ok && r.reserve(callItemBytes) {
		r.effects.slots[slot] = r.view.GetState(addr, key)
	}
}

func (r *callRecord) GetBalance(addr common.Address) *uint256.Int {
	r.account(addr)
	return r.db.GetBalance(addr)
}

func (r *callRecord) AddBalance(addr common.Address, amount *uint256.Int, reason tracing.BalanceChangeReason) uint256.Int {
	// Even a zero transfer can touch an empty account or create a new one.
	if !amount.IsZero() || !r.account(addr).exists {
		r.invalid = true
	}
	r.append(callOp{kind: callAddZero, addr: addr, reason: reason})
	return r.db.AddBalance(addr, amount, reason)
}

func (r *callRecord) SubBalance(addr common.Address, amount *uint256.Int, reason tracing.BalanceChangeReason) uint256.Int {
	if !amount.IsZero() || !r.account(addr).exists {
		r.invalid = true
	}
	r.append(callOp{kind: callSubZero, addr: addr, reason: reason})
	return r.db.SubBalance(addr, amount, reason)
}

func (r *callRecord) GetNonce(addr common.Address) uint64 {
	r.account(addr)
	return r.db.GetNonce(addr)
}

func (r *callRecord) GetCodeHash(addr common.Address) common.Hash {
	r.account(addr)
	return r.db.GetCodeHash(addr)
}

func (r *callRecord) GetCode(addr common.Address) []byte {
	r.account(addr)
	code := r.db.GetCode(addr)
	if _, delegated := types.ParseDelegation(code); delegated {
		r.invalid = true
	}
	return code
}

func (r *callRecord) GetCodeSize(addr common.Address) int {
	r.account(addr)
	return r.db.GetCodeSize(addr)
}

func (r *callRecord) Exist(addr common.Address) bool {
	r.account(addr)
	return r.db.Exist(addr)
}

func (r *callRecord) Empty(addr common.Address) bool {
	r.account(addr)
	return r.db.Empty(addr)
}

func (r *callRecord) Touch(addr common.Address) {
	r.account(addr)
	r.db.Touch(addr)
}

func (r *callRecord) GetState(addr common.Address, key common.Hash) common.Hash {
	r.slot(addr, key)
	return r.db.GetState(addr, key)
}

func (r *callRecord) GetStateAndCommittedState(addr common.Address, key common.Hash) (common.Hash, common.Hash) {
	r.slot(addr, key)
	return r.db.GetStateAndCommittedState(addr, key)
}

func (r *callRecord) SetState(addr common.Address, key, value common.Hash) common.Hash {
	r.slot(addr, key)
	if !r.effects.accounts[addr].exists {
		r.invalid = true
	}
	r.append(callOp{kind: callStore, addr: addr, key: key, value: value})
	return r.db.SetState(addr, key, value)
}

func (r *callRecord) AddressInAccessList(addr common.Address) bool {
	warm := r.db.AddressInAccessList(addr)
	if _, ok := r.effects.warmAddrs[addr]; !ok && r.reserve(callItemBytes) {
		r.effects.warmAddrs[addr] = warm
	}
	return warm
}

func (r *callRecord) SlotInAccessList(addr common.Address, key common.Hash) (bool, bool) {
	r.AddressInAccessList(addr)
	addrOK, slotOK := r.db.SlotInAccessList(addr, key)
	slot := callSlot{addr, key}
	if _, ok := r.effects.warmSlots[slot]; !ok && r.reserve(callItemBytes) {
		r.effects.warmSlots[slot] = slotOK
	}
	return addrOK, slotOK
}

func (r *callRecord) AddAddressToAccessList(addr common.Address) {
	if !r.AddressInAccessList(addr) {
		r.append(callOp{kind: callWarmAddr, addr: addr})
	}
	r.db.AddAddressToAccessList(addr)
}

func (r *callRecord) AddSlotToAccessList(addr common.Address, key common.Hash) {
	if _, ok := r.SlotInAccessList(addr, key); !ok {
		r.append(callOp{kind: callWarmSlot, addr: addr, key: key})
	}
	r.db.AddSlotToAccessList(addr, key)
}

func (r *callRecord) AddRefund(n uint64) {
	r.append(callOp{kind: callAddRefund, refund: n})
	r.db.AddRefund(n)
}

func (r *callRecord) SubRefund(n uint64) {
	r.append(callOp{kind: callSubRefund, refund: n})
	r.db.SubRefund(n)
}

func (r *callRecord) GetRefund() uint64 { return r.db.GetRefund() }

func (r *callRecord) AddLog(log *types.Log) {
	if r.reserve(callItemBytes + uint64(len(log.Topics))*common.HashLength + uint64(len(log.Data))) {
		r.append(callOp{kind: callLog, log: copyCallLog(log)})
	}
	r.db.AddLog(log)
}

func (r *callRecord) Snapshot() int { return r.db.Snapshot() }

func (r *callRecord) Witness() *stateless.Witness { return r.db.Witness() }

// The remaining methods are outside the replayable subset. Forward them so
// speculative execution still follows the same state transition as import.
func (r *callRecord) RevertToSnapshot(id int) {
	r.invalid = true
	r.db.RevertToSnapshot(id)
}

func (r *callRecord) CreateAccount(addr common.Address) {
	r.invalid = true
	r.db.CreateAccount(addr)
}

func (r *callRecord) CreateContract(addr common.Address) {
	r.invalid = true
	r.db.CreateContract(addr)
}

func (r *callRecord) SetNonce(addr common.Address, nonce uint64, reason tracing.NonceChangeReason) {
	r.invalid = true
	r.db.SetNonce(addr, nonce, reason)
}

func (r *callRecord) SetCode(addr common.Address, code []byte, reason tracing.CodeChangeReason) []byte {
	r.invalid = true
	return r.db.SetCode(addr, code, reason)
}

func (r *callRecord) SelfDestruct(addr common.Address) {
	r.invalid = true
	r.db.SelfDestruct(addr)
}

func (r *callRecord) HasSelfDestructed(addr common.Address) bool {
	r.invalid = true
	return r.db.HasSelfDestructed(addr)
}

func (r *callRecord) IsNewContract(addr common.Address) bool {
	r.invalid = true
	return r.db.IsNewContract(addr)
}

func (r *callRecord) GetTransientState(addr common.Address, key common.Hash) common.Hash {
	r.invalid = true
	return r.db.GetTransientState(addr, key)
}

func (r *callRecord) SetTransientState(addr common.Address, key, value common.Hash) {
	r.invalid = true
	r.db.SetTransientState(addr, key, value)
}

func (r *callRecord) GetPendingDelegation(addr common.Address) common.Address {
	r.invalid = true
	return r.db.GetPendingDelegation(addr)
}

func (r *callRecord) SetPendingDelegation(addr, target common.Address) {
	r.invalid = true
	r.db.SetPendingDelegation(addr, target)
}

func (r *callRecord) ApplyPendingDelegations() {
	r.invalid = true
	r.db.ApplyPendingDelegations()
}

func (r *callRecord) AddPreimage(hash common.Hash, preimage []byte) {
	r.invalid = true
	r.db.AddPreimage(hash, preimage)
}

func (r *callRecord) Prepare(rules params.Rules, sender, coinbase common.Address, dest *common.Address, precompiles []common.Address, list types.AccessList) {
	r.invalid = true
	r.db.Prepare(rules, sender, coinbase, dest, precompiles, list)
}

func (r *callRecord) Finalise(rules params.Rules) *bal.ConstructionBlockAccessList {
	r.invalid = true
	return r.db.Finalise(rules)
}

func (r *callRecord) SetTxContext(hash common.Hash, index int, accessIndex uint32) {
	r.invalid = true
	r.db.SetTxContext(hash, index, accessIndex)
}
