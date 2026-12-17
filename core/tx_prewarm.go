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
	"errors"
	"math/big"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/lru"
	"github.com/ethereum/go-ethereum/consensus/misc/eip1559"
	"github.com/ethereum/go-ethereum/consensus/misc/eip4844"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/tracing"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/metrics"
	"github.com/ethereum/go-ethereum/params"
	"github.com/holiman/uint256"
)

const (
	prewarmCacheBytes = 64 << 20
	prewarmMaxReturn  = 64 << 10
)

var (
	prewarmRecorded       = metrics.NewRegisteredMeter("chain/prewarm/recorded", nil)
	prewarmAbsent         = metrics.NewRegisteredMeter("chain/prewarm/absent", nil)
	prewarmLate           = metrics.NewRegisteredMeter("chain/prewarm/late", nil)
	prewarmContextMiss    = metrics.NewRegisteredMeter("chain/prewarm/contextmiss", nil)
	prewarmStateMiss      = metrics.NewRegisteredMeter("chain/prewarm/statemiss", nil)
	prewarmReplayed       = metrics.NewRegisteredMeter("chain/prewarm/replayed", nil)
	prewarmShadowHit      = metrics.NewRegisteredMeter("chain/prewarm/shadow/hit", nil)
	prewarmDiverged       = metrics.NewRegisteredMeter("chain/prewarm/diverged", nil)
	prewarmBackgroundTime = metrics.NewRegisteredTimer("chain/prewarm/background", nil)
	prewarmSeenLead       = metrics.NewRegisteredTimer("chain/prewarm/shadow/seenlead", nil)
	prewarmReadyLead      = metrics.NewRegisteredTimer("chain/prewarm/shadow/readylead", nil)
	prewarmValidationTime = metrics.NewRegisteredTimer("chain/prewarm/validation", nil)
	prewarmReplayTime     = metrics.NewRegisteredTimer("chain/prewarm/replay", nil)
	prewarmShadowTime     = metrics.NewRegisteredTimer("chain/prewarm/shadow/execution", nil)

	errRetryWithoutPrewarm = errors.New("retry payload without transaction cache")
)

// TxPrewarmer owns one generation of immutable CALL results. A worker may
// publish only while its generation is current. No import waits for a worker.
type TxPrewarmer struct {
	chain       *BlockChain
	shadow      bool
	busy        atomic.Bool
	disabled    atomic.Bool // Fail closed on a confirmed prediction mismatch
	probeFailed atomic.Bool // A speculative read set a database error during import

	mu      sync.RWMutex
	parent  common.Hash
	entries map[common.Hash]*prewarmedCall
	size    uint64
	active  map[*vm.EVM]struct{}

	seen     lru.BasicLRU[common.Hash, time.Time] // Local admissions across heads
	attempts map[common.Hash]*prewarmAttempt      // Only for the current parent
	pausedAt time.Time

	hits, misses, shadowHits atomic.Uint64
}

func newTxPrewarmer(chain *BlockChain, shadow bool) *TxPrewarmer {
	return &TxPrewarmer{
		chain:  chain,
		shadow: shadow,
		active: make(map[*vm.EVM]struct{}),
		seen:   lru.NewBasicLRU[common.Hash, time.Time](prewarmSeenLimit),
	}
}

// TxPrewarmer returns the local pending transaction cache, or nil if disabled.
func (bc *BlockChain) TxPrewarmer() *TxPrewarmer { return bc.prewarmer }

// Reset retires all work on the previous canonical head.
func (w *TxPrewarmer) Reset(parent *types.Header) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for evm := range w.active {
		evm.Cancel()
	}
	w.parent = parent.Hash()
	w.entries = make(map[common.Hash]*prewarmedCall)
	w.attempts = make(map[common.Hash]*prewarmAttempt)
	w.size = 0
}

// Busy reports whether a payload import is in progress.
func (w *TxPrewarmer) Busy() bool { return w.busy.Load() }

// pause runs under the chain write lock. In-flight work cannot publish a
// partial result, even if the interpreter returns success after cancellation.
func (w *TxPrewarmer) pause() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pausedAt = time.Now()
	w.busy.Store(true)
	w.probeFailed.Store(false)
	for evm := range w.active {
		evm.Cancel()
	}
}

// TxPrewarmCandidate cheaply filters out transfers, creation, blobs and
// authorization lists before scheduling. State-dependent checks run later.
func TxPrewarmCandidate(tx *types.Transaction) bool {
	return tx.Type() <= types.DynamicFeeTxType && tx.To() != nil && tx.Value().Sign() == 0
}

func prewarmSupported(cfg vm.Config) bool {
	return cfg.Tracer == nil && !cfg.NoBaseFee && !cfg.EnablePreimageRecording && len(cfg.ExtraEips) == 0
}

// Prewarm executes one transaction on a fresh view of the parent. The next
// slot and its beneficiary are guesses, never inputs trusted by the importer.
func (w *TxPrewarmer) Prewarm(ctx context.Context, parent *types.Header, tx *types.Transaction) {
	if ctx.Err() != nil || w.disabled.Load() {
		return
	}
	var (
		parentHash = parent.Hash()
		hash       = tx.Hash()
	)
	attempt := w.startAttempt(parentHash, hash)
	if attempt == nil {
		return
	}

	if reason := w.prewarm(ctx, parent, parentHash, tx); reason != prewarmPublished {
		w.mu.Lock()
		attempt.finished = time.Now()
		attempt.reason = reason
		w.mu.Unlock()
	}
}

// prewarm returns prewarmPublished or the reason the transaction was not cached.
func (w *TxPrewarmer) prewarm(ctx context.Context, parent *types.Header, parentHash common.Hash, tx *types.Transaction) prewarmAbsentReason {
	if !TxPrewarmCandidate(tx) || parent.BaseFee == nil || !prewarmSupported(w.chain.cfg.VmConfig) {
		return absentUnsupported
	}
	defer prewarmBackgroundTime.UpdateSince(time.Now())
	var (
		config = w.chain.Config()
		hash   = tx.Hash()
	)
	header := &types.Header{
		ParentHash: parentHash,
		Number:     new(big.Int).Add(parent.Number, common.Big1),
		Difficulty: new(big.Int),
		Time:       parent.Time + 12,
		GasLimit:   parent.GasLimit,
		BaseFee:    eip1559.CalcBaseFee(config, parent),
	}
	if !config.IsShanghai(header.Number, header.Time) {
		return absentUnsupported
	}
	if config.IsCancun(header.Number, header.Time) {
		excess := eip4844.CalcExcessBlobGas(config, parent, header.Time)
		header.ExcessBlobGas = &excess
	}
	if parent.SlotNumber != nil {
		slot := *parent.SlotNumber + 1
		header.SlotNumber = &slot
	}
	msg, err := TransactionToMessage(tx, types.MakeSigner(config, header.Number, header.Time), header.BaseFee)
	if err != nil {
		return absentExecutionFailed
	}
	db, err := w.chain.StateAtForkBoundary(parent, header)
	if err != nil {
		return absentExecutionFailed
	}
	nonce := db.GetNonce(msg.From)
	if db.Error() != nil {
		return absentExecutionFailed
	}
	if nonce != msg.Nonce {
		return absentNonceBlocked
	}
	unsupported := db.GetCodeSize(msg.From) != 0 || db.GetCodeSize(*msg.To) == 0
	if db.Error() != nil {
		return absentExecutionFailed
	}
	if unsupported {
		return absentUnsupported
	}
	block := NewEVMBlockContext(header, w.chain, &header.Coinbase)
	entry := &prewarmedCall{
		owner: w, hash: hash, root: parent.Root, sender: msg.From, number: header.Number.Uint64(),
		baseFee: block.BaseFee, blobFee: block.BlobBaseFee, gasPrice: *msg.GasPrice,
		time: block.Time, slot: block.SlotNum, gasLimit: block.GasLimit,
		stateCost: block.CostPerStateByte,
	}
	evm := vm.NewEVM(block, db, config, vm.Config{Tracer: entry.hooks()})
	defer evm.Release()
	entry.rules = evm.GetRules()
	w.mu.Lock()
	if w.Busy() || w.parent != parentHash || ctx.Err() != nil {
		w.mu.Unlock()
		return absentNotScheduled
	}
	w.active[evm] = struct{}{}
	w.mu.Unlock()
	stop := context.AfterFunc(ctx, evm.Cancel)
	defer stop()

	msg.prewarm = &txPrewarm{entry: entry}
	db.SetTxContext(hash, 0, 1)
	result, err := ApplyMessage(evm, msg, NewGasPool(header.GasLimit))
	if err == nil && !result.Failed() && !evm.Cancelled() {
		db.Finalise(entry.rules)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.active, evm)
	if evm.Cancelled() || ctx.Err() != nil || w.parent != parentHash || w.Busy() || w.disabled.Load() || w.entries[hash] != nil {
		return absentNotScheduled
	}
	if err != nil || result.Failed() || db.Error() != nil {
		return absentExecutionFailed
	}
	if entry.invalid || entry.effects == nil {
		return absentNotCacheable
	}
	// Charge for the entry itself and the bounded set of BLOCKHASH queries.
	size := 1024 + entry.effects.size() + uint64(len(entry.ret)) + 96*uint64(len(entry.hashes))
	if size > prewarmCacheBytes-w.size {
		return absentNotCacheable
	}
	entry.seen, entry.ready = tx.Time(), time.Now()
	entry.execution = msg.prewarm.execution
	w.entries[hash] = entry
	delete(w.attempts, hash)
	w.size += size
	prewarmRecorded.Mark(1)
	return prewarmPublished
}

func (p *payloadPrewarm) lookup(ctx context.Context, index int, parent common.Hash, tx *types.Transaction, sender common.Address, evm *vm.EVM, db *state.StateDB) *txPrewarm {
	result := &p.txs[index]
	if !prewarmSupported(evm.Config) || db.Witness() != nil {
		return result
	}
	arrival, ok := prepareStart(ctx)
	entry, reason := p.cache.lookup(parent, tx, arrival)
	if entry == nil {
		// A shadow mismatch can disable lookup partway through a block.
		if p.cache.disabled.Load() {
			return result
		}
		if reason == absentNotScheduled && db.NonceChanged(sender) {
			reason = absentNonceBlocked
		}
		result.outcome = prewarmNoEntry
		result.absentReason = reason
		prewarmAbsent.Mark(1)
		return result
	}
	// The Engine API timestamps the request before decoding it. Exclude
	// predictions that only finished while the payload was being prepared.
	if ok {
		if entry.ready.After(arrival) {
			result.outcome = prewarmTooLate
			prewarmLate.Mark(1)
			return result
		}
		if p.cache.shadow {
			prewarmReadyLead.Update(arrival.Sub(entry.ready))
			if !entry.seen.IsZero() && !entry.seen.After(arrival) {
				prewarmSeenLead.Update(arrival.Sub(entry.seen))
			}
		}
	}
	result.entry = entry
	return result
}

func (w *TxPrewarmer) get(parent, hash common.Hash) *prewarmedCall {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.getLocked(parent, hash)
}

func (w *TxPrewarmer) getLocked(parent, hash common.Hash) *prewarmedCall {
	if w.parent != parent || w.disabled.Load() {
		return nil
	}
	return w.entries[hash]
}

// prewarmedCall holds only the top frame. Nonce, gas purchase, authorization,
// settlement and receipt construction are always run by the real transition.
type prewarmedCall struct {
	owner       *TxPrewarmer
	hash        common.Hash
	root        common.Hash
	sender      common.Address
	rules       params.Rules
	invalid     bool
	seen, ready time.Time
	execution   time.Duration // Recorded CALL time, used to estimate replay coverage

	number    uint64
	time      uint64
	slot      uint64
	gasLimit  uint64
	stateCost uint64
	baseFee   *big.Int
	blobFee   *big.Int
	gasPrice  uint256.Int
	observed  [256]bool
	hashes    map[uint64]common.Hash

	in, out vm.GasBudget
	effects *callEffects
	ret     []byte
}

// Only the speculative interpreter needs hooks. Record observations across all
// frames, including calls which return without reading any persistent state.
func (c *prewarmedCall) hooks() *tracing.Hooks {
	return &tracing.Hooks{
		OnOpcode: func(_ uint64, op byte, _, _ uint64, _ tracing.OpContext, _ []byte, _ int, _ error) {
			c.observed[op] = true
			switch vm.OpCode(op) {
			case vm.CREATE, vm.CREATE2, vm.SELFDESTRUCT, vm.SETSELFDELEGATE:
				c.invalid = true
			}
		},
		OnBlockHashRead: func(n uint64, hash common.Hash) {
			if hash == (common.Hash{}) {
				c.invalid = true
				return
			}
			if c.hashes == nil {
				c.hashes = make(map[uint64]common.Hash)
			}
			c.hashes[n] = hash
		},
		OnEnter: func(_ int, _ byte, _, to common.Address, _ []byte, _ uint64, _ *big.Int) {
			// EIP-8151 makes ecrecover stateful.
			if c.rules.IsBogota && to == (common.Address{19: 1}) {
				c.invalid = true
			}
		},
		OnExit: func(_ int, _ []byte, _ uint64, err error, reverted bool) {
			if err != nil || reverted {
				c.invalid = true
			}
		},
	}
}

func (c *prewarmedCall) matchesContext(st *stateTransition, gas vm.GasBudget) bool {
	b := &st.evm.Context
	if c.sender != st.msg.From || c.rules != st.evm.GetRules() || c.in != gas ||
		b.Random == nil || !b.BlockNumber.IsUint64() || c.number != b.BlockNumber.Uint64() ||
		b.BaseFee == nil || c.baseFee.Cmp(b.BaseFee) != 0 || c.gasPrice != *st.msg.GasPrice ||
		c.stateCost != b.CostPerStateByte || (c.blobFee == nil) != (b.BlobBaseFee == nil) ||
		(c.blobFee != nil && c.blobFee.Cmp(b.BlobBaseFee) != 0) {
		return false
	}
	// The unknown beneficiary and randomness were zero in the predicted header.
	if (c.observed[vm.COINBASE] && b.Coinbase != (common.Address{})) ||
		(c.observed[vm.PREVRANDAO] && *b.Random != (common.Hash{})) ||
		(c.observed[vm.TIMESTAMP] && c.time != b.Time) ||
		(c.observed[vm.GASLIMIT] && c.gasLimit != b.GasLimit) ||
		(c.observed[vm.SLOTNUM] && c.slot != b.SlotNum) {
		return false
	}
	for n, hash := range c.hashes {
		if b.GetHash(n) != hash {
			return false
		}
	}
	return true
}

func (tx *txPrewarm) recordCall(st *stateTransition, db *state.StateDB, gas vm.GasBudget, value *uint256.Int) ([]byte, vm.GasBudget, *callEffects, error) {
	record := newCallRecord(db)
	st.evm.StateDB = record
	ret, out, err := tx.nativeCall(st, gas, value)
	st.evm.StateDB = db
	return ret, out, record.finish(), err
}

func (tx *txPrewarm) nativeCall(st *stateTransition, gas vm.GasBudget, value *uint256.Int) ([]byte, vm.GasBudget, error) {
	start := time.Now()
	ret, out, err := st.evm.Call(st.msg.From, st.to(), st.msg.Data, gas, value)
	tx.execution = time.Since(start)
	return ret, out, err
}

func (tx *txPrewarm) call(st *stateTransition, gas vm.GasBudget, value *uint256.Int) ([]byte, vm.GasBudget, error) {
	c := tx.entry
	if c == nil {
		return tx.nativeCall(st, gas, value)
	}
	db, ok := st.state.(*state.StateDB)
	if !ok {
		return tx.nativeCall(st, gas, value)
	}
	if c.effects == nil {
		// Only a private, unpublished candidate enters recording mode.
		ret, out, effects, err := tx.recordCall(st, db, gas, value)
		if err == nil && len(ret) <= prewarmMaxReturn {
			c.in, c.out, c.ret = gas, out, bytes.Clone(ret)
			c.effects = effects
		}
		return ret, out, err
	}
	var (
		start = time.Now()
		valid = c.matchesContext(st, gas)
	)
	if !valid {
		tx.outcome = prewarmContextChanged
		prewarmContextMiss.Mark(1)
	} else if !c.effects.matches(db, c.root) {
		// The probe may have touched a key the native call never reads.
		// A StateDB error is sticky, even if the probe was a miss.
		if db.Error() != nil {
			c.owner.probeFailed.Store(true)
		}
		tx.outcome = prewarmStateChanged
		prewarmStateMiss.Mark(1)
		valid = false
	}
	tx.validation = time.Since(start)
	prewarmValidationTime.Update(tx.validation)
	if !valid {
		c.owner.misses.Add(1)
		return tx.nativeCall(st, gas, value)
	}

	start = time.Now()
	if c.owner.shadow {
		// Always use the native result. Compare the entire ordered set of
		// operations in addition to the gas budget and return bytes.
		ret, out, effects, err := tx.recordCall(st, db, gas, value)
		prewarmShadowTime.UpdateSince(start)
		if err != nil || out != c.out || !bytes.Equal(ret, c.ret) || !reflect.DeepEqual(effects, c.effects) {
			tx.outcome = prewarmMismatch
			prewarmDiverged.Mark(1)
			c.owner.disabled.Store(true)
			log.Error("Pending transaction prediction diverged, disabling cache", "tx", c.hash)
		} else {
			tx.outcome = prewarmHit
			c.owner.shadowHits.Add(1)
			prewarmShadowHit.Mark(1)
		}
		return ret, out, err
	}
	c.effects.replay(db, c.rules.IsAmsterdam)
	ret := bytes.Clone(c.ret)
	tx.replay = time.Since(start)
	tx.execution = c.execution
	tx.outcome = prewarmHit
	prewarmReplayTime.Update(tx.replay)
	c.owner.hits.Add(1)
	prewarmReplayed.Mark(1)
	return ret, c.out, nil
}
