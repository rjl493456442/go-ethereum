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
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/beacon"
	"github.com/ethereum/go-ethereum/consensus/ethash"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/core/tracing"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/core/vm/program"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/params"
)

type prewarmCall struct {
	to   common.Address
	slot byte
}

// prewarmBlock generates a reference block without caching, then pre-executes
// each transaction independently on the same parent in a fresh chain.
func prewarmBlock(t testing.TB, cfg *BlockChainConfig, genesis *Genesis, coinbase common.Address, calls ...prewarmCall) (*BlockChain, *types.Block, types.Receipts) {
	t.Helper()
	genesis.Difficulty = common.Big0
	var txs types.Transactions
	for i, call := range calls {
		key, err := crypto.ToECDSA(common.Hash{31: byte(i + 1)}.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		genesis.Alloc[crypto.PubkeyToAddress(key.PublicKey)] = types.Account{Balance: newGwei(1_000_000_000)}
		txs = append(txs, types.MustSignNewTx(key, types.LatestSigner(genesis.Config), &types.DynamicFeeTx{
			ChainID:   genesis.Config.ChainID,
			To:        &call.to,
			Gas:       500_000,
			GasFeeCap: newGwei(10),
			GasTipCap: newGwei(1),
			Data:      common.Hash{31: call.slot}.Bytes(),
		}))
	}
	engine := beacon.New(ethash.NewFaker())
	_, blocks, receipts := GenerateChainWithGenesis(genesis, engine, 1, func(_ int, b *BlockGen) {
		b.SetCoinbase(coinbase)
		for _, tx := range txs {
			b.AddTx(tx)
		}
	})
	bc, err := NewBlockChain(rawdb.NewMemoryDatabase(), genesis, engine, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(bc.Stop)
	if w := bc.TxPrewarmer(); w != nil {
		parent := bc.CurrentBlock()
		w.Reset(parent)
		for _, tx := range txs {
			w.Prewarm(t.Context(), parent, tx)
		}
	}
	return bc, blocks[0], receipts[0]
}

// processPrewarmBlock checks state, receipts, gas, requests and the rebuilt BAL
// against the uncached block. Always start at the parent, even in benchmarks.
func processPrewarmBlock(t testing.TB, bc *BlockChain, block *types.Block, cfg vm.Config) types.Receipts {
	t.Helper()
	db, err := bc.State()
	if err != nil {
		t.Fatal(err)
	}
	proc := NewStateProcessor(bc)
	if w := bc.TxPrewarmer(); w != nil {
		proc.prewarmer = newPayloadPrewarm(w, len(block.Transactions()))
	}
	res, err := proc.Process(t.Context(), block, db, nil, nil, cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := bc.Validator().ValidateState(block, db, res, false, nil); err != nil {
		t.Fatal(err)
	}
	return res.Receipts
}

func TestTxPrewarm(t *testing.T) {
	var (
		coinbase  = common.Address{0xc0}
		warm      = common.Address{0xaa}
		toggle    = common.Address{0xbb}
		clock     = common.Address{0xcc}
		recipient = common.Address{0xdd}
	)
	// Toggle the selected slot, read a shared slot and log the caller. Clearing
	// slot 1 exercises refunds. Setting slot 2 exercises Amsterdam state gas.
	code := program.New().Push(3).Op(vm.SLOAD, vm.POP).
		Push0().Op(vm.CALLDATALOAD, vm.DUP1, vm.SLOAD, vm.ISZERO, vm.SWAP1, vm.SSTORE).
		Op(vm.CALLER).Push0().Push0().Op(vm.LOG1).Bytes()

	for _, tt := range []struct {
		name                          string
		amsterdam, sequential, shadow bool
	}{
		{"osaka", false, false, false},
		{"amsterdam", true, false, false},
		{"amsterdam-sequential", true, true, false},
		{"shadow", false, false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.TxPrewarm, cfg.TxPrewarmShadow = !tt.shadow, tt.shadow
			env := newBALTestEnv(types.GenesisAlloc{
				warm:      {Code: program.New().Push(coinbase).Op(vm.BALANCE, vm.POP).Bytes()},
				toggle:    {Code: code, Storage: map[common.Hash]common.Hash{{31: 1}: {31: 1}}},
				clock:     {Code: program.New().Op(vm.TIMESTAMP).Push0().Op(vm.SSTORE).Bytes()},
				recipient: {Code: program.New().Op(vm.COINBASE).Push0().Op(vm.SSTORE).Bytes()},
			})
			if !tt.amsterdam {
				env.cfg.AmsterdamTime = nil
			}
			bc, block, want := prewarmBlock(t, cfg, env.gspec, coinbase,
				prewarmCall{warm, 0},                         // balance unchanged but warm due to EIP-3651
				prewarmCall{toggle, 1},                       // hit
				prewarmCall{toggle, 2},                       // hit despite earlier writes to this contract
				prewarmCall{toggle, 1},                       // slot 1 changed
				prewarmCall{clock, 0},                        // GenerateChain advances by 10s, prediction is 12s
				prewarmCall{recipient, 0},                    // actual coinbase differs
				prewarmCall{params.HistoryStorageAddress, 0}, // pre-block EIP-2935 write
			)
			got := processPrewarmBlock(t, bc, block, vm.Config{DisableParallelExecution: tt.sequential})
			for i := range want {
				if want[i].Status != types.ReceiptStatusSuccessful || !reflect.DeepEqual(got[i], want[i]) {
					t.Fatalf("tx %d: receipt mismatch, got %+v, want %+v", i, got[i], want[i])
				}
			}
			w := bc.TxPrewarmer()
			hits, shadow := uint64(2), uint64(0)
			if tt.shadow {
				hits, shadow = 0, 2
			}
			if w.hits.Load() != hits || w.shadowHits.Load() != shadow || w.misses.Load() != 5 {
				t.Fatalf("hits/shadow/misses = %d/%d/%d, want %d/%d/5", w.hits.Load(), w.shadowHits.Load(), w.misses.Load(), hits, shadow)
			}
		})
	}
}

// Exercise context observations and rollback below the top frame. A proxy
// reads the implementation code but stores into the proxy's own account.
func TestTxPrewarmNested(t *testing.T) {
	cfg := DefaultConfig()
	cfg.TxPrewarm = true
	var (
		proxy    = common.Address{0x81}
		impl     = common.Address{0x82}
		clock    = common.Address{0x83}
		timed    = common.Address{0x84}
		reverter = common.Address{0x85}
		caught   = common.Address{0x86}
	)
	env := newBALTestEnv(types.GenesisAlloc{
		proxy:    {Code: program.New().DelegateCall(nil, impl, 0, 0, 0, 0).Bytes()},
		impl:     {Code: program.New().Push0().Op(vm.BLOCKHASH).Push0().Op(vm.SSTORE).Bytes()},
		clock:    {Code: program.New().Op(vm.TIMESTAMP).Push0().Op(vm.SSTORE).Bytes()},
		timed:    {Code: program.New().DelegateCall(nil, clock, 0, 0, 0, 0).Bytes()},
		reverter: {Code: program.New().Sstore(1, 42).Push0().Push0().Op(vm.REVERT).Bytes()},
		caught:   {Code: program.New().Call(nil, reverter, 0, 0, 0, 0, 0).Bytes()},
	})
	bc, block, _ := prewarmBlock(t, cfg, env.gspec, common.Address{},
		prewarmCall{proxy, 0}, prewarmCall{timed, 0}, prewarmCall{caught, 0})
	w := bc.TxPrewarmer()
	if w.get(block.ParentHash(), block.Transactions()[2].Hash()) != nil {
		t.Fatal("recorded a call with a reverted child")
	}
	processPrewarmBlock(t, bc, block, vm.Config{})
	if w.hits.Load() != 1 || w.misses.Load() != 1 {
		t.Fatalf("expected proxy hit and timestamp miss, got %d/%d", w.hits.Load(), w.misses.Load())
	}
}

// Only the synchronous import log may write to the test buffer.
type prewarmStatsHandler struct{ slog.Handler }

func (h prewarmStatsHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Message != "Transaction prewarm statistics" {
		return nil
	}
	return h.Handler.Handle(ctx, r)
}

// capturePrewarmStats returns the single statistics record, or nil if absent.
// Keep callers sequential because they temporarily replace the root logger.
func capturePrewarmStats(t *testing.T, run func()) map[string]any {
	t.Helper()
	var buf bytes.Buffer
	defer slog.SetDefault(slog.Default())
	defer log.SetDefault(log.Root())
	log.SetDefault(log.NewLogger(prewarmStatsHandler{log.JSONHandler(&buf)}))

	run()
	if buf.Len() == 0 {
		return nil
	}
	var stats map[string]any
	if err := json.Unmarshal(buf.Bytes(), &stats); err != nil {
		t.Fatalf("expected a single statistics record: %v\n%s", err, buf.Bytes())
	}
	t.Log(buf.String())
	return stats
}

func importPrewarmBlock(t *testing.T, ctx context.Context, bc *BlockChain, block *types.Block, witness bool) map[string]any {
	t.Helper()
	return capturePrewarmStats(t, func() {
		got, err := bc.InsertBlockWithoutSetHead(ctx, block, witness)
		if err != nil {
			t.Fatal(err)
		}
		if (got != nil) != witness {
			t.Fatalf("got witness %t, want %t", got != nil, witness)
		}
	})
}

func TestTxPrewarmWeights(t *testing.T) {
	// Empty blocks have a defined zero coverage for all three weights.
	if prewarmPercent(0, 0) != 0 {
		t.Fatal("nonzero coverage for an empty block")
	}

	// Use different distributions for count, receipt gas and execution time.
	// Neither validation nor replay adds to the execution time denominator.
	var (
		p        = newPayloadPrewarm(nil, 3)
		receipts = types.Receipts{{GasUsed: 60_000}, {GasUsed: 30_000}, {GasUsed: 30_000}}
	)
	p.txs[0] = txPrewarm{
		entry:      new(prewarmedCall),
		outcome:    prewarmHit,
		execution:  8 * time.Millisecond,
		validation: time.Millisecond,
		replay:     time.Millisecond,
	}
	p.txs[1] = txPrewarm{
		entry:      new(prewarmedCall),
		outcome:    prewarmStateChanged,
		execution:  time.Millisecond,
		validation: time.Millisecond,
	}
	p.txs[2] = txPrewarm{
		outcome:   prewarmNoEntry,
		execution: time.Millisecond,
	}
	s := p.summary(receipts)
	if prewarmPercent(s.hits, len(p.txs)) != 33.33 || prewarmPercent(s.hitGas, s.totalGas) != 50 || prewarmPercent(s.hitTime, s.totalTime) != 80 {
		t.Fatalf("incorrect reuse weights: %+v", s)
	}
	if s.validation != 2*time.Millisecond || s.replay != time.Millisecond {
		t.Fatalf("incorrect overheads: %+v", s)
	}
}

func TestTxPrewarmAbsentStatistics(t *testing.T) {
	// Each reason has distinct gas and time weights. Repeat the unseen
	// transaction and include one late transaction only in the denominators.
	var (
		keys = [...]string{
			absentUnseen:          "unseen",
			absentUnsupported:     "unsupported",
			absentNonceBlocked:    "nonceBlocked",
			absentNotScheduled:    "notScheduled",
			absentInflight:        "inflight",
			absentExecutionFailed: "executionFailed",
			absentNotCacheable:    "notCacheable",
		}
		p        = newPayloadPrewarm(new(TxPrewarmer), 9)
		receipts = make(types.Receipts, len(p.txs))
		block    = types.NewBlockWithHeader(&types.Header{Number: common.Big1})
	)
	for i := range keys {
		p.txs[i] = txPrewarm{
			outcome:      prewarmNoEntry,
			absentReason: prewarmAbsentReason(i),
			execution:    time.Duration(7-i) * time.Millisecond,
		}
		receipts[i] = &types.Receipt{GasUsed: uint64(i+1) * 1000}
	}
	p.txs[7], receipts[7] = p.txs[0], receipts[0]
	p.txs[8] = txPrewarm{
		outcome:   prewarmTooLate,
		execution: 15 * time.Millisecond,
	}
	receipts[8] = &types.Receipt{GasUsed: 11_000}

	// The full block totals 9 transactions, 40,000 gas and 50 ms.
	stats := capturePrewarmStats(t, func() { p.report(block, receipts) })
	if stats["absent"] != 8.0 || stats["late"] != 1.0 {
		t.Fatalf("unexpected absent or late counts: %v", stats)
	}
	for i, key := range keys {
		n := 1
		if key == "unseen" {
			n = 2
		}
		want := map[string]any{
			"txs":     float64(n),
			"txPct":   float64(n) * 11.11,
			"gas":     float64(n*(i+1)) * 1000,
			"gasPct":  float64(n*(i+1)) * 2.5,
			"timeNs":  float64(n*(7-i)) * 1e6,
			"timePct": float64(n*(7-i)) * 2,
		}
		if !reflect.DeepEqual(stats[key], want) {
			t.Errorf("%s = %v, want %v", key, stats[key], want)
		}
	}

	// Both text formats use compact labels and abbreviate empty reasons.
	var (
		buf    bytes.Buffer
		unseen = p.summary(receipts).reasons[absentUnseen]
	)
	for _, h := range []slog.Handler{log.NewTerminalHandler(&buf, false), log.LogfmtHandler(&buf)} {
		buf.Reset()
		log.NewLogger(h).Info("test", "unseen", unseen, "inflight", prewarmAbsentStats{})
		if !strings.Contains(buf.String(), "unseen=2tx(22.22%)/2000gas(5.00%)/14ms(28.00%) inflight=0") {
			t.Errorf("unexpected text statistics: %s", buf.Bytes())
		}
	}

	// Zero gas and time denominators must yield finite zero percentages.
	p = newPayloadPrewarm(nil, 1)
	p.txs[0].outcome = prewarmNoEntry
	zero := p.summary(types.Receipts{{}}).reasons[absentUnseen]
	if zero.TxPct != 100 || zero.GasPct != 0 || zero.TimePct != 0 {
		t.Errorf("incorrect zero weights: %v", zero)
	}
}

func TestTxPrewarmStatistics(t *testing.T) {
	for _, name := range []string{"sequential", "parallel", "shadow", "disabled"} {
		t.Run(name, func(t *testing.T) {
			var (
				cfg   = DefaultConfig()
				store = common.Address{0xaa}
				clock = common.Address{0xbb}
				mode  = "replay"
			)
			cfg.TxPrewarm = name == "sequential" || name == "parallel"
			cfg.TxPrewarmShadow = name == "shadow"
			if cfg.TxPrewarmShadow {
				mode = "shadow"
			}
			env := newBALTestEnv(types.GenesisAlloc{
				store: {Code: program.New().Sstore(1, 42).Bytes()},
				clock: {Code: program.New().Op(vm.TIMESTAMP, vm.POP).Bytes()},
			})
			if name == "sequential" {
				env.cfg.AmsterdamTime = nil
			}
			// Exercise each outcome once.
			bc, block, receipts := prewarmBlock(t, cfg, env.gspec, common.Address{},
				prewarmCall{to: store},                // hit
				prewarmCall{to: store},                // state miss on the same slot
				prewarmCall{to: clock},                // timestamp mismatch
				prewarmCall{to: common.Address{0xcc}}, // no contract code
				prewarmCall{to: store},                // late
			)
			arrival := time.Now()
			if w := bc.TxPrewarmer(); w != nil {
				entry := w.get(block.ParentHash(), block.Transactions()[4].Hash())
				if entry == nil {
					t.Fatal("missing candidate for late lookup")
				}
				entry.ready = arrival.Add(time.Second)
			}
			stats := importPrewarmBlock(t, WithPrepareStart(t.Context(), arrival), bc, block, false)
			// A disabled cache should emit no statistics.
			if name == "disabled" {
				if stats != nil {
					t.Fatalf("unexpected statistics: %v", stats)
				}
				return
			}
			if stats == nil {
				t.Fatal("missing prewarm statistics")
			}

			// The only absent transaction targets an account with no code.
			unsupported, _ := stats["unsupported"].(map[string]any)
			if unsupported["txs"] != 1.0 || unsupported["gas"] != float64(receipts[3].GasUsed) {
				t.Errorf("incorrect unsupported call statistics: %v", stats["unsupported"])
			}

			// Replay and shadow count the same hits and use receipt gas.
			var total uint64
			for _, receipt := range receipts {
				total += receipt.GasUsed
			}
			hit := receipts[0].GasUsed
			for key, want := range map[string]any{
				"lvl":           "info",
				"mode":          mode,
				"number":        float64(block.NumberU64()),
				"hash":          block.Hash().Hex(),
				"txs":           5.0,
				"cached":        3.0,
				"hits":          1.0,
				"absent":        1.0,
				"late":          1.0,
				"contextMiss":   1.0,
				"stateMiss":     1.0,
				"hitGas":        float64(hit),
				"totalGas":      float64(total),
				"hitRate":       20.0,
				"timeEstimated": cfg.TxPrewarm,
			} {
				if stats[key] != want {
					t.Errorf("%s = %v, want %v", key, stats[key], want)
				}
			}
			if rate, ok := stats["gasHitRate"].(float64); !ok || math.Abs(rate-100*float64(hit)/float64(total)) > 0.01 {
				t.Errorf("invalid gasHitRate: %v", stats["gasHitRate"])
			}
			if rate, ok := stats["timeHitRate"].(float64); !ok || rate < 0 || rate > 100 {
				t.Errorf("invalid timeHitRate: %v", stats["timeHitRate"])
			}
			if stats["validation"] == nil || stats["replay"] == nil {
				t.Errorf("missing timings: %v", stats)
			}
		})
	}
}

// TestTxPrewarmImport exercises the same import path as newPayload. Witness
// collection must see native execution even with a matching entry.
func TestTxPrewarmImport(t *testing.T) {
	for _, tt := range []struct {
		name    string
		witness bool
		late    bool
		hits    uint64
	}{
		{"payload", false, false, 1},
		{"witness", true, false, 0},
		{"late", false, true, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.TxPrewarm = true
			addr := common.Address{0xaa}
			env := newBALTestEnv(types.GenesisAlloc{addr: {Code: program.New().Sstore(1, 42).Bytes()}})
			arrival := time.Now()
			bc, block, _ := prewarmBlock(t, cfg, env.gspec, common.Address{}, prewarmCall{addr, 0})
			if !tt.late {
				arrival = time.Now()
			}
			stats := importPrewarmBlock(t, WithPrepareStart(t.Context(), arrival), bc, block, tt.witness)
			if tt.witness && stats != nil {
				t.Fatalf("unexpected witness statistics: %v", stats)
			}
			if got := bc.TxPrewarmer().hits.Load(); got != tt.hits {
				t.Fatalf("got %d hits, want %d", got, tt.hits)
			}
		})
	}
}

// A bad prediction must not cause a valid payload to be marked invalid. In
// parallel mode the rebuilt BAL catches the mismatch, in serial mode the root does.
func TestTxPrewarmRetry(t *testing.T) {
	for _, amsterdam := range []bool{false, true} {
		cfg := DefaultConfig()
		cfg.TxPrewarm = true
		addr := common.Address{0xaa}
		env := newBALTestEnv(types.GenesisAlloc{addr: {Code: program.New().Sstore(1, 42).Bytes()}})
		if !amsterdam {
			env.cfg.AmsterdamTime = nil
		}
		bc, block, _ := prewarmBlock(t, cfg, env.gspec, common.Address{}, prewarmCall{addr, 0})
		w := bc.TxPrewarmer()
		entry := w.get(block.ParentHash(), block.Transactions()[0].Hash())
		if entry == nil {
			t.Fatal("no candidate")
		}
		// Inject an incorrect write before starting any import workers.
		for i, op := range entry.effects.ops {
			if op.kind == callStore {
				entry.effects.ops[i].value = common.Hash{31: 99}
			}
		}
		if stats := importPrewarmBlock(t, t.Context(), bc, block, false); stats != nil {
			t.Fatalf("unexpected retry statistics: %v", stats)
		}
		if w.hits.Load() != 1 || w.Busy() || !w.disabled.Load() || rawdb.ReadBadBlock(bc.db, block.Hash()) != nil {
			t.Fatal("retry skipped, still busy or reported a bad block")
		}
	}
}

// A genuinely invalid payload must still be rejected after the native retry.
// A competing valid payload on the same parent can reuse the same entry.
func TestTxPrewarmInvalidPayload(t *testing.T) {
	cfg := DefaultConfig()
	cfg.TxPrewarm = true
	addr := common.Address{0xaa}
	env := newBALTestEnv(types.GenesisAlloc{addr: {Code: program.New().Sstore(1, 42).Bytes()}})
	bc, block, _ := prewarmBlock(t, cfg, env.gspec, common.Address{}, prewarmCall{addr, 0})
	w := bc.TxPrewarmer()
	header := block.Header()
	header.ReceiptHash = common.Hash{1}
	bad := block.WithSeal(header)
	if _, err := bc.InsertBlockWithoutSetHead(t.Context(), bad, false); err == nil || !strings.Contains(err.Error(), "invalid receipt root") {
		t.Fatalf("wrong error for invalid payload: %v", err)
	}
	if rawdb.ReadBadBlock(bc.db, bad.Hash()) == nil || w.disabled.Load() || w.hits.Load() != 1 {
		t.Fatal("bad payload was not reported or disabled a correct prediction")
	}
	if _, err := bc.InsertBlockWithoutSetHead(t.Context(), block, false); err != nil || w.hits.Load() != 2 {
		t.Fatalf("failed to reuse the entry on a competing payload: %v", err)
	}
}

func TestTxPrewarmIsolation(t *testing.T) {
	cfg := DefaultConfig()
	cfg.TxPrewarm = true
	addr := common.Address{0xaa}
	env := newBALTestEnv(types.GenesisAlloc{addr: {Code: program.New().Sstore(1, 42).Bytes()}})
	bc, block, _ := prewarmBlock(t, cfg, env.gspec, common.Address{}, prewarmCall{addr, 0})
	w, parent, tx := bc.TxPrewarmer(), bc.CurrentBlock(), block.Transactions()[0]
	for _, vmcfg := range []vm.Config{{Tracer: &tracing.Hooks{}}, {EnablePreimageRecording: true}, {NoBaseFee: true}} {
		processPrewarmBlock(t, bc, block, vmcfg)
	}
	if w.hits.Load() != 0 || w.get(parent.Hash(), tx.Hash()) == nil {
		t.Fatal("nonstandard VM config must bypass a populated cache")
	}
	w.Reset(block.Header())
	w.Prewarm(t.Context(), parent, tx)
	if w.get(parent.Hash(), tx.Hash()) != nil || w.get(block.Hash(), tx.Hash()) != nil {
		t.Fatal("old work survived a head change")
	}
	w.Reset(parent)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w.Prewarm(ctx, parent, tx)
	w.pause()
	w.Prewarm(t.Context(), parent, tx)
	w.busy.Store(false)
	if w.get(parent.Hash(), tx.Hash()) != nil {
		t.Fatal("cancelled or paused work published a candidate")
	}
}

// BenchmarkTxPrewarm measures processing and validation on an in-memory
// chain. Exclude background recording time and vary the dominant CALL cost.
func BenchmarkTxPrewarm(b *testing.B) {
	addr := common.Address{0xaa}
	compute, storage := program.New(), program.New()
	for range 512 {
		compute.Push(32).Push0().Op(vm.KECCAK256).Push0().Op(vm.MSTORE)
	}
	compute.Push0().Op(vm.MLOAD).Push0().Op(vm.SSTORE)
	for i := range 64 {
		storage.Push(i).Op(vm.SLOAD, vm.POP)
	}
	for _, tt := range []struct {
		name string
		code []byte
		hit  bool
	}{
		{"compute", compute.Bytes(), true},
		{"storage", storage.Bytes(), true},
		{"context-miss", program.New().Op(vm.TIMESTAMP).Push0().Op(vm.SSTORE).Bytes(), false},
	} {
		for _, mode := range []string{"uncached", "cached"} {
			b.Run(tt.name+"/"+mode, func(b *testing.B) {
				env := newBALTestEnv(types.GenesisAlloc{addr: {Code: tt.code}})
				env.cfg.AmsterdamTime = nil
				cfg := DefaultConfig()
				cfg.TxPrewarm = mode == "cached"
				bc, block, _ := prewarmBlock(b, cfg, env.gspec, common.Address{}, prewarmCall{addr, 0})
				b.ReportAllocs()
				for b.Loop() {
					processPrewarmBlock(b, bc, block, vm.Config{})
				}
				if w := bc.TxPrewarmer(); w != nil {
					if (tt.hit && w.hits.Load() != uint64(b.N)) || (!tt.hit && w.misses.Load() != uint64(b.N)) {
						b.Fatal("unexpected cache hit rate")
					}
				}
			})
		}
	}
}
