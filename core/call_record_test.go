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
	"reflect"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/tracing"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/params"
	"github.com/holiman/uint256"
)

var (
	recordRules = params.Rules{IsEIP158: true, IsEIP2929: true, IsShanghai: true, IsAmsterdam: true}
	recordFrom  = common.Address{1}
	recordTo    = common.Address{2}
	recordKey   = common.Hash{3}
)

func callRecordState(t *testing.T, change func(*state.StateDB), coinbase common.Address, index int) *state.StateDB {
	t.Helper()
	db, err := state.New(types.EmptyRootHash, state.NewDatabaseForTesting())
	if err != nil {
		t.Fatal(err)
	}
	db.SetBalance(recordFrom, uint256.NewInt(100), tracing.BalanceChangeUnspecified)
	db.SetCode(recordTo, []byte{0x00}, tracing.CodeChangeUnspecified)
	db.SetState(recordTo, recordKey, common.Hash{7})
	db.Finalise(recordRules)
	if change != nil {
		change(db)
		db.Finalise(recordRules)
	}
	db.SetTxContext(common.Hash{byte(index)}, index, uint32(index+1))
	db.Prepare(recordRules, recordFrom, coinbase, &recordTo, nil, nil)
	return db
}

func TestCallRecordDependencies(t *testing.T) {
	var (
		beneficiary = common.Address{4}
		absent      = common.Address{5}
		warmOnly    = common.Address{6}
	)
	db := callRecordState(t, nil, beneficiary, 0)
	r := newCallRecord(db)
	r.GetBalance(recordFrom)
	r.Exist(absent)
	r.AddAddressToAccessList(warmOnly)
	r.AddressInAccessList(warmOnly)
	r.AddSlotToAccessList(recordTo, recordKey)
	// The first access is a write. Capture the value before this write, even
	// though there isn't an SLOAD and the following read sees a dirty value.
	r.SetState(recordTo, recordKey, common.Hash{9})
	r.GetStateAndCommittedState(recordTo, recordKey)
	entry := r.finish()
	if entry == nil {
		t.Fatal("missing recording")
	}
	for _, tc := range []struct {
		name     string
		change   func(*state.StateDB)
		coinbase common.Address
		hit      bool
	}{
		{"same", nil, beneficiary, true},
		{"other-coinbase", nil, common.Address{9}, true},
		{"coinbase-warmth", nil, warmOnly, false},
		{"other-slot", func(db *state.StateDB) { db.SetState(recordTo, common.Hash{4}, common.Hash{1}) }, beneficiary, true},
		{"same-slot", func(db *state.StateDB) { db.SetState(recordTo, recordKey, common.Hash{9}) }, beneficiary, false},
		{"balance", func(db *state.StateDB) {
			db.SetBalance(recordFrom, uint256.NewInt(5), tracing.BalanceChangeUnspecified)
		}, beneficiary, false},
		{"nonce", func(db *state.StateDB) { db.SetNonce(recordFrom, 10, tracing.NonceChangeUnspecified) }, beneficiary, false},
		{"code", func(db *state.StateDB) { db.SetCode(recordTo, []byte{1}, tracing.CodeChangeUnspecified) }, beneficiary, false},
		{"new-account", func(db *state.StateDB) { db.SetNonce(absent, 1, tracing.NonceChangeUnspecified) }, beneficiary, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := callRecordState(t, tc.change, tc.coinbase, 1)
			if hit := entry.matches(db, types.EmptyRootHash); hit != tc.hit {
				t.Errorf("hit %v, want %v", hit, tc.hit)
			}
			if list := db.Finalise(recordRules); len(list.Accounts) != 0 {
				t.Fatalf("probe polluted BAL: %v", list)
			}
		})
	}
	db = callRecordState(t, nil, beneficiary, 0)
	db.AddSlotToAccessList(recordTo, recordKey)
	if entry.matches(db, types.EmptyRootHash) {
		t.Fatal("hit despite changed slot warmth")
	}
}

func TestCallRecordReplay(t *testing.T) {
	var (
		coinbase = common.Address{4}
		warmOnly = common.Address{5}
		readOnly = common.Address{6}
		readKey  = common.Hash{7}
	)
	execute := func(db vm.StateDB) {
		db.SubBalance(recordFrom, common.U2560, tracing.BalanceChangeTransfer)
		db.AddBalance(recordTo, common.U2560, tracing.BalanceChangeTransfer)
		db.Touch(readOnly)
		db.GetCode(recordTo)
		db.AddAddressToAccessList(warmOnly)
		db.AddSlotToAccessList(recordTo, recordKey)
		db.GetState(recordTo, readKey)
		db.SetState(recordTo, recordKey, common.Hash{})
		db.AddRefund(12)
		db.SetState(recordTo, recordKey, common.Hash{13})
		db.SubRefund(5)
		db.AddLog(&types.Log{Address: recordTo, Topics: []common.Hash{{9}}, Data: []byte{42}})
	}
	spec := callRecordState(t, nil, coinbase, 0)
	r := newCallRecord(spec)
	execute(r)
	entry := r.finish()
	if entry == nil || entry.size() == 0 {
		t.Fatal("missing recording")
	}
	// Neither original nor replayed log buffers can be held by the cache.
	spec.Logs()[0].Data[0] = 0
	spec.Logs()[0].Topics[0] = common.Hash{}
	for _, index := range []int{1, 2} {
		base := callRecordState(t, nil, coinbase, index)
		replay := callRecordState(t, nil, coinbase, index)
		execute(base)
		if !entry.matches(replay, types.EmptyRootHash) {
			t.Fatal("unexpected rejection")
		}
		entry.replay(replay, true)
		if replay.GetRefund() != base.GetRefund() || !replay.AddressInAccessList(warmOnly) {
			t.Fatal("refund or warm address missing")
		}
		if _, warm := replay.SlotInAccessList(recordTo, recordKey); !warm {
			t.Fatal("slot still cold")
		}
		if !reflect.DeepEqual(replay.Logs(), base.Logs()) {
			t.Fatal("logs differ")
		}
		replay.Logs()[0].Data[0] = 0
		replay.Logs()[0].Topics[0] = common.Hash{}
		if !reflect.DeepEqual(replay.Finalise(recordRules), base.Finalise(recordRules)) {
			t.Fatal("BAL differs")
		}
		if replay.IntermediateRoot(recordRules) != base.IntermediateRoot(recordRules) {
			t.Fatal("state roots differ")
		}
	}
}

func TestCallRecordUnsupported(t *testing.T) {
	for name, op := range map[string]func(*callRecord){
		"frame-revert":   func(r *callRecord) { r.RevertToSnapshot(r.Snapshot()) },
		"value-transfer": func(r *callRecord) { r.AddBalance(recordTo, uint256.NewInt(1), tracing.BalanceChangeTransfer) },
		"zero-creation":  func(r *callRecord) { r.AddBalance(common.Address{4}, common.U2560, tracing.BalanceChangeTouchAccount) },
		"code":           func(r *callRecord) { r.SetCode(recordTo, []byte{2}, tracing.CodeChangeUnspecified) },
		"nonce":          func(r *callRecord) { r.SetNonce(recordFrom, 1, tracing.NonceChangeUnspecified) },
		"creation":       func(r *callRecord) { r.CreateAccount(common.Address{4}) },
		"destruction":    func(r *callRecord) { r.SelfDestruct(recordTo) },
		"transient":      func(r *callRecord) { r.SetTransientState(recordTo, recordKey, common.Hash{1}) },
		"delegation":     func(r *callRecord) { r.SetPendingDelegation(recordFrom, recordTo) },
		"oversize":       func(r *callRecord) { r.AddLog(&types.Log{Data: make([]byte, maxCallEffectsBytes)}) },
	} {
		t.Run(name, func(t *testing.T) {
			r := newCallRecord(callRecordState(t, nil, common.Address{}, 0))
			op(r)
			if r.finish() != nil {
				t.Fatal("unsupported operation was recorded")
			}
		})
	}
}
