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
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/beacon"
	"github.com/ethereum/go-ethereum/consensus/ethash"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/core/vm/program"
)

func TestTxPrewarmAbsentAtArrival(t *testing.T) {
	var (
		w      = newTxPrewarmer(nil, false)
		parent = new(types.Header)
		hash   = parent.Hash()
		tx     = types.NewTx(&types.LegacyTx{To: &common.Address{0xaa}})
	)
	w.Reset(parent)
	check := func(arrival time.Time, want prewarmAbsentReason) {
		t.Helper()
		entry, got := w.lookup(hash, tx, arrival)
		if entry != nil || got != want {
			t.Fatalf("entry %v, reason %d, want no entry and reason %d", entry, got, want)
		}
	}

	// A second admission of the same hash preserves the first timestamp.
	w.ObserveTransaction(tx.Hash())
	seen, _ := w.seen.Peek(tx.Hash())
	w.ObserveTransaction(tx.Hash())
	check(seen.Add(-time.Nanosecond), absentUnseen)
	check(seen, absentNotScheduled)

	// A worker that starts during payload decoding was not running on arrival.
	attempt := w.startAttempt(hash, tx.Hash())
	attempt.started = seen.Add(time.Second)
	check(seen, absentNotScheduled)
	check(attempt.started, absentInflight)

	// A failure discovered after arrival cannot change the original diagnosis.
	attempt.finished = attempt.started.Add(time.Second)
	attempt.reason = absentExecutionFailed
	check(attempt.started, absentInflight)
	check(attempt.finished, absentExecutionFailed)

	// The admission survives a head change, the failed attempt does not.
	w.Reset(&types.Header{Time: 1})
	check(attempt.finished, absentNotScheduled)
	w.Reset(parent)
	check(attempt.finished, absentNotScheduled)

	// Without an Engine API timestamp, pause precedes worker cancellation.
	attempt = w.startAttempt(hash, tx.Hash())
	w.pause()
	attempt.finished = w.pausedAt.Add(time.Nanosecond)
	attempt.reason = absentNotScheduled
	check(time.Time{}, absentInflight)
}

func TestTxPrewarmAbsentExecution(t *testing.T) {
	var (
		cfg      = DefaultConfig()
		reverter = common.Address{0xaa}
		caught   = common.Address{0xbb}
		env      = newBALTestEnv(types.GenesisAlloc{
			reverter: {Code: program.New().Push0().Push0().Op(vm.REVERT).Bytes()},
			caught:   {Code: program.New().Call(nil, reverter, 0, 0, 0, 0, 0).Bytes()},
		})
	)
	cfg.TxPrewarm = true
	// A top-level revert fails execution. A caught child revert succeeds
	// but the recorder cannot reproduce its effects.
	bc, block, receipts := prewarmBlock(t, cfg, env.gspec, common.Address{},
		prewarmCall{to: reverter}, prewarmCall{to: caught})
	stats := importPrewarmBlock(t, t.Context(), bc, block, false)
	if stats["absent"] != 2.0 {
		t.Fatalf("expected both calls to be absent: %v", stats)
	}
	for i, key := range []string{"executionFailed", "notCacheable"} {
		reason, _ := stats[key].(map[string]any)
		if reason["txs"] != 1.0 || reason["gas"] != float64(receipts[i].GasUsed) {
			t.Errorf("incorrect %s statistics: %v", key, reason)
		}
	}
}

func TestTxPrewarmDisabledDuringBlock(t *testing.T) {
	var (
		cfg = DefaultConfig()
		to  = common.Address{0xaa}
		env = newBALTestEnv(types.GenesisAlloc{to: {Code: []byte{byte(vm.STOP)}}})
	)
	cfg.TxPrewarmShadow = true
	env.cfg.AmsterdamTime = nil
	bc, block, _ := prewarmBlock(t, cfg, env.gspec, common.Address{},
		prewarmCall{to: to}, prewarmCall{to: to})

	// A bad prediction disables the cache before the second lookup. The
	// second call has a cached entry but was skipped, never absent.
	entry := bc.TxPrewarmer().get(block.ParentHash(), block.Transactions()[0].Hash())
	if entry == nil {
		t.Fatal("missing candidate")
	}
	entry.ret = []byte{1}
	stats := importPrewarmBlock(t, t.Context(), bc, block, false)
	if stats["diverged"] != 1.0 || stats["skipped"] != 1.0 || stats["absent"] != 0.0 {
		t.Fatalf("incorrect statistics with cache disabled: %v", stats)
	}
}

func TestTxPrewarmAbsentNonce(t *testing.T) {
	for _, name := range []string{"sequential", "parallel"} {
		t.Run(name, func(t *testing.T) {
			var (
				cfg    = DefaultConfig()
				to     = common.Address{0xaa}
				env    = newBALTestEnv(types.GenesisAlloc{to: {Code: []byte{byte(vm.STOP)}}})
				engine = beacon.New(ethash.NewFaker())
			)
			cfg.TxPrewarm = true
			env.gspec.Difficulty = common.Big0
			if name == "sequential" {
				env.cfg.AmsterdamTime = nil
			}
			_, blocks, _ := GenerateChainWithGenesis(env.gspec, engine, 1, func(_ int, b *BlockGen) {
				for i := range 5 {
					tx := &types.DynamicFeeTx{
						ChainID:   env.cfg.ChainID,
						To:        &to,
						Nonce:     uint64(i),
						Gas:       100_000,
						GasFeeCap: newGwei(10),
						GasTipCap: newGwei(1),
					}
					if i == 3 {
						tx.Value = common.Big1
					}
					b.AddTx(types.MustSignNewTx(env.key, env.signer, tx))
				}
			})
			bc, err := NewBlockChain(rawdb.NewMemoryDatabase(), env.gspec, engine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(bc.Stop)
			var (
				w      = bc.TxPrewarmer()
				parent = bc.CurrentBlock()
				txs    = blocks[0].Transactions()
			)
			w.Reset(parent)
			// The first two calls never reached a worker. Only the first
			// could execute on the parent. The third fails its nonce check.
			for _, tx := range txs[:4] {
				w.ObserveTransaction(tx.Hash())
			}
			w.Prewarm(t.Context(), parent, txs[2])

			// A value transfer and an unseen transaction take precedence over
			// the nonce dependency on the same sender.
			stats := importPrewarmBlock(t, WithPrepareStart(t.Context(), time.Now()), bc, blocks[0], false)
			if stats["absent"] != 5.0 {
				t.Fatalf("incorrect absent total: %v", stats)
			}
			for key, count := range map[string]float64{
				"notScheduled": 1,
				"nonceBlocked": 2,
				"unsupported":  1,
				"unseen":       1,
			} {
				reason, _ := stats[key].(map[string]any)
				if reason["txs"] != count {
					t.Errorf("incorrect %s statistics: %v", key, reason)
				}
			}
		})
	}
}
