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

package eth

import (
	"cmp"
	"context"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/misc/eip1559"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/params"
	"github.com/holiman/uint256"
)

const (
	prewarmInterval = 200 * time.Millisecond
	prewarmMaxTxs   = 512
)

type prewarmCandidate struct {
	from common.Address
	tx   *types.Transaction
}

type txPrewarmer interface {
	Reset(parent *types.Header)
	Busy() bool
	Prewarm(ctx context.Context, parent *types.Header, tx *types.Transaction)
}

// prewarmRound accounts for all work dispatched on one parent, including
// unsuccessful calls. Allow one replacement per sender and cap total gas even
// on chains with unusually large blocks.
type prewarmRound struct {
	gasLeft uint64
	sent    map[common.Address][]common.Hash
	count   int
}

func (r *prewarmRound) candidates(pending map[common.Address][]*txpool.LazyTransaction, baseFee *uint256.Int) []prewarmCandidate {
	var candidates []prewarmCandidate
	for addr, list := range pending {
		// Pending is nonce-ordered. Only the first transaction can execute
		// directly on the parent without guessing a prefix.
		head := list[0]
		if len(r.sent[addr]) >= 2 || slices.Contains(r.sent[addr], head.Hash) || head.Gas > r.gasLeft {
			continue
		}
		if tx := head.Resolve(); tx != nil && core.TxPrewarmCandidate(tx) {
			candidates = append(candidates, prewarmCandidate{addr, tx})
		}
	}
	slices.SortFunc(candidates, func(a, b prewarmCandidate) int {
		if c := b.tx.EffectiveGasTipCmp(a.tx, baseFee); c != 0 {
			return c
		}
		return cmp.Compare(b.tx.Gas(), a.tx.Gas())
	})
	return candidates[:min(len(candidates), prewarmMaxTxs-r.count)]
}

func (r *prewarmRound) dispatched(c prewarmCandidate) {
	r.gasLeft -= c.tx.Gas()
	r.sent[c.from] = append(r.sent[c.from], c.tx.Hash())
	r.count++
}

// startTxPrewarm coalesces pool announcements into periodic snapshots. Keep
// consuming events while all workers are busy so neither the pool nor the
// canonical head publisher has to wait for speculative execution.
func (s *Ethereum) startTxPrewarm(warmer txPrewarmer) func() {
	heads := make(chan core.ChainHeadEvent, 10)
	txs := make(chan core.NewTxsEvent, 128)
	headSub := s.blockchain.SubscribeChainHeadEvent(heads)
	txSub := s.txPool.SubscribeTransactions(txs, true)
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		defer headSub.Unsubscribe()
		defer txSub.Unsubscribe()
		ticker := time.NewTicker(prewarmInterval)
		defer ticker.Stop()
		workers := make(chan struct{}, min(2, max(1, runtime.GOMAXPROCS(0)/4)))
		var (
			parent *types.Header
			work   context.Context
			cancel context.CancelFunc
			round  prewarmRound
			queue  []prewarmCandidate
			scans  int
		)
		reset := func() {
			head := s.blockchain.CurrentBlock()
			if parent != nil && parent.Hash() == head.Hash() {
				return
			}
			if cancel != nil {
				cancel()
			}
			parent = head
			work, cancel = context.WithCancel(ctx)
			warmer.Reset(parent)
			round = prewarmRound{
				gasLeft: 4 * min(parent.GasLimit, 4*params.MaxTxGas),
				sent:    make(map[common.Address][]common.Hash),
			}
			queue = nil
			// The pool resets asynchronously. Revisit the head once even
			// if a mined transaction exposed a new nonce without an event.
			scans = 2
		}
		reset()
		defer func() { cancel() }()
		for {
			var dispatch chan struct{}
			for len(queue) > 0 && queue[0].tx.Gas() > round.gasLeft {
				queue = queue[1:]
			}
			if len(queue) > 0 && s.Synced() && !warmer.Busy() {
				dispatch = workers
			}
			select {
			case <-ctx.Done():
				return
			case <-heads:
				reset()
			case <-txs:
				scans = max(scans, 1)
			case <-ticker.C:
				if scans == 0 || !s.Synced() || warmer.Busy() || parent.BaseFee == nil {
					continue
				}
				if round.count == prewarmMaxTxs || round.gasLeft < params.TxGas {
					continue
				}
				baseFee, overflow := uint256.FromBig(eip1559.CalcBaseFee(s.blockchain.Config(), parent))
				if overflow {
					continue
				}
				filter := txpool.PendingFilter{MinTip: new(uint256.Int), BaseFee: baseFee, GasLimitCap: params.MaxTxGas}
				pending, _ := s.txPool.Pending(filter)
				queue = round.candidates(pending, baseFee)
				scans--
			case dispatch <- struct{}{}:
				task, head, candidate := work, parent, queue[0]
				queue = queue[1:]
				round.dispatched(candidate)
				wg.Go(func() {
					defer func() { <-workers }()
					warmer.Prewarm(task, head, candidate.tx)
				})
			}
		}
	})
	return func() {
		stop()
		wg.Wait()
	}
}
