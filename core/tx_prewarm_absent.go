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
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

const prewarmSeenLimit = 32 * 1024

type prewarmAbsentReason uint8

const (
	absentUnseen prewarmAbsentReason = iota
	absentUnsupported
	absentNonceBlocked
	absentNotScheduled
	absentInflight
	absentExecutionFailed
	absentNotCacheable
	absentReasonCount

	prewarmPublished = absentReasonCount // Successful attempts have no absent bucket
)

// An attempt belongs to one parent. Workers finishing after Reset only update
// their detached attempt, never the next generation's record for the same hash.
type prewarmAttempt struct {
	started  time.Time
	finished time.Time
	reason   prewarmAbsentReason
}

// ObserveTransaction records the first local pool admission of a hash. Keep
// recent admissions across head changes, replacements and reorgs.
func (w *TxPrewarmer) ObserveTransaction(hash common.Hash) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.observe(hash)
}

func (w *TxPrewarmer) observe(hash common.Hash) {
	if _, ok := w.seen.Get(hash); !ok {
		w.seen.Add(hash, time.Now())
	}
}

func (w *TxPrewarmer) startAttempt(parent, hash common.Hash) *prewarmAttempt {
	w.mu.Lock()
	defer w.mu.Unlock()

	// A pending candidate may have outlived the bounded admission history.
	w.observe(hash)
	if w.Busy() || parent != w.parent || w.entries[hash] != nil || w.size >= prewarmCacheBytes {
		return nil
	}
	attempt := &prewarmAttempt{started: time.Now()}
	w.attempts[hash] = attempt
	return attempt
}

// lookup classifies a missing entry at payload arrival, before import cancels
// active workers. Completed entries retain the separate late check.
func (w *TxPrewarmer) lookup(parent common.Hash, tx *types.Transaction, arrival time.Time) (*prewarmedCall, prewarmAbsentReason) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	hash := tx.Hash()
	if entry := w.getLocked(parent, hash); entry != nil {
		return entry, prewarmPublished
	}
	if arrival.IsZero() {
		if w.Busy() {
			arrival = w.pausedAt
		} else {
			arrival = time.Now()
		}
	}
	if parent == w.parent {
		if a := w.attempts[hash]; a != nil && !a.started.After(arrival) {
			if a.finished.IsZero() || a.finished.After(arrival) {
				return nil, absentInflight
			}
			return nil, a.reason
		}
	}
	if seen, ok := w.seen.Peek(hash); !ok || seen.After(arrival) {
		return nil, absentUnseen
	}
	if !TxPrewarmCandidate(tx) {
		return nil, absentUnsupported
	}
	return nil, absentNotScheduled
}
