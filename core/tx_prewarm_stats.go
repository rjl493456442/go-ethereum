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
	"math"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
)

type prewarmOutcome uint8

const (
	prewarmSkipped prewarmOutcome = iota // Bypassed or halted before entering the frame
	prewarmNoEntry
	prewarmTooLate
	prewarmContextChanged
	prewarmStateChanged
	prewarmMismatch
	prewarmHit
)

// Each worker owns the slot at its transaction index. Only the importer reads
// the completed slots, after the processor has joined all workers.
type payloadPrewarm struct {
	cache *TxPrewarmer
	txs   []txPrewarm
}

func newPayloadPrewarm(cache *TxPrewarmer, count int) *payloadPrewarm {
	return &payloadPrewarm{
		cache: cache,
		txs:   make([]txPrewarm, count),
	}
}

// txPrewarm keeps per-execution observations separate from the shared entry.
// A nil entry still needs timing so misses contribute to the denominator.
type txPrewarm struct {
	entry      *prewarmedCall
	outcome    prewarmOutcome
	execution  time.Duration
	validation time.Duration
	replay     time.Duration
}

type prewarmSummary struct {
	cached, hits, absent, late       int
	contextMiss, stateMiss, diverged int
	skipped                          int
	hitGas, totalGas                 uint64
	hitTime, totalTime               time.Duration
	validation, replay               time.Duration
}

func (p *payloadPrewarm) summary(receipts types.Receipts) prewarmSummary {
	var s prewarmSummary
	for i := range p.txs {
		var (
			tx  = &p.txs[i]
			gas = receipts[i].GasUsed
		)
		// Amsterdam's block gas limit uses two dimensions. Weight each
		// transaction by its receipt gas on both sides of the fraction.
		s.totalGas += gas
		s.totalTime += tx.execution
		s.validation += tx.validation
		s.replay += tx.replay
		if tx.entry != nil {
			s.cached++
		}
		switch tx.outcome {
		case prewarmHit:
			s.hits++
			s.hitGas += gas
			s.hitTime += tx.execution
		case prewarmNoEntry:
			s.absent++
		case prewarmTooLate:
			s.late++
		case prewarmContextChanged:
			s.contextMiss++
		case prewarmStateChanged:
			s.stateMiss++
		case prewarmMismatch:
			s.diverged++
		case prewarmSkipped:
			s.skipped++
		}
	}
	return s
}

func prewarmPercent[T int | uint64 | time.Duration](hit, total T) float64 {
	if total == 0 {
		return 0
	}
	return math.Round(10000*float64(hit)/float64(total)) / 100
}

// Times sum top-level CALL and CREATE durations across workers. A replayed
// frame uses its speculative duration, including tracing and recording costs.
// These weights measure coverage, not elapsed time saved on the critical path.
func (p *payloadPrewarm) report(block *types.Block, receipts types.Receipts) {
	var (
		s    = p.summary(receipts)
		mode = "replay"
	)
	if p.cache.shadow {
		mode = "shadow"
	}
	log.Info("Transaction prewarm statistics",
		"number", block.NumberU64(), "hash", block.Hash(), "mode", mode,
		"txs", len(p.txs), "cached", s.cached, "hits", s.hits,
		"absent", s.absent, "late", s.late, "contextMiss", s.contextMiss, "stateMiss", s.stateMiss,
		"skipped", s.skipped, "diverged", s.diverged,
		"hitRate", prewarmPercent(s.hits, len(p.txs)),
		"gasHitRate", prewarmPercent(s.hitGas, s.totalGas),
		"timeHitRate", prewarmPercent(s.hitTime, s.totalTime), "timeEstimated", !p.cache.shadow,
		"hitGas", s.hitGas, "totalGas", s.totalGas,
		"hitTime", common.PrettyDuration(s.hitTime), "totalTime", common.PrettyDuration(s.totalTime),
		"validation", common.PrettyDuration(s.validation), "replay", common.PrettyDuration(s.replay))
}
