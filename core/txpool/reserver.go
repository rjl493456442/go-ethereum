// Copyright 2025 The go-ethereum Authors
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

package txpool

import (
	"fmt"
	"slices"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/metrics"
)

var (
	// reservationsGaugeName is the prefix of a per-subpool address reservation
	// metric.
	//
	// This is mostly a sanity metric to ensure there's no bug that would make
	// some subpool hog all the reservations due to mis-accounting.
	reservationsGaugeName = "txpool/reservations"
)

// Reservation describes the account effects of one transaction. Subpools
// derive these facts under their own lock before attempting admission.
type Reservation struct {
	Sender      common.Address
	Authorities []common.Address // Unique pending authorizations, independent of sender ownership
	Delegated   bool             // Sender has an on-chain delegation
	NonceGap    bool             // Nonce differs from the sender's current state nonce
	Replacing   bool             // Replaces a transaction at the same sender and nonce
}

// NewReservation combines the sender's state at the subpool's head with the
// transaction's authorities (nil if none) and same-nonce replacement status.
func NewReservation(statedb *state.StateDB, sender common.Address, nonce uint64, authorities []common.Address, replacing bool) Reservation {
	_, delegated := SenderStatus(statedb, sender)
	return Reservation{
		Sender:      sender,
		Authorities: authorities,
		Delegated:   delegated,
		NonceGap:    nonce != statedb.GetNonce(sender),
		Replacing:   replacing,
	}
}

// IsSelfAuthorization reports whether the sender signed an authorization
// included in this transaction.
func (tx Reservation) IsSelfAuthorization() bool {
	return slices.Contains(tx.Authorities, tx.Sender)
}

// Reserver coordinates admission across subpools without acquiring their locks.
type Reserver interface {
	// Reserve checks and records the sender and all authorities atomically.
	// On failure the caller must leave the transaction out of the pool.
	Reserve(tx Reservation) error

	// Release undoes a successful reservation on rejection or removal.
	// Replacements release the old transaction once the new one succeeds.
	Release(sender common.Address, authorities []common.Address)
}

type senderReservation struct {
	owner int // Subpool ID
	count int // Transactions held by the owner
}

// ReservationTracker keeps exclusive sender ownership separate from shared
// authorization references. An authority need not have a sender reservation.
type ReservationTracker struct {
	lock        sync.Mutex
	senders     map[common.Address]senderReservation
	authorities map[common.Address]int
}

// NewReservationTracker initializes the account reservation tracker.
func NewReservationTracker() *ReservationTracker {
	return &ReservationTracker{
		senders:     make(map[common.Address]senderReservation),
		authorities: make(map[common.Address]int),
	}
}

// NewHandle binds reservations to a single subpool.
func (r *ReservationTracker) NewHandle(id int) *ReservationHandle {
	return &ReservationHandle{
		tracker: r,
		id:      id,
	}
}

// ReservationHandle identifies the subpool making a reservation.
type ReservationHandle struct {
	tracker *ReservationTracker
	id      int
}

// Reserve implements Reserver.
func (h *ReservationHandle) Reserve(tx Reservation) error {
	r := h.tracker
	r.lock.Lock()
	defer r.lock.Unlock()

	// Only senders are exclusive. An authority may send in any one subpool.
	sender := r.senders[tx.Sender]
	if sender.count > 0 && sender.owner != h.id {
		return ErrAlreadyReserved
	}

	// A call to delegated code can drain the sender's balance and invalidate
	// multiple transactions at once. Limit the sender to one in-flight
	// transaction in each of the following cases.
	//
	//  1. The sender already has an EIP-7702 delegation at the current head.
	//  2. A transaction in any subpool already carries an authorization
	//     signed by the sender.
	//  3. This transaction carries the sender's own authorization.
	if tx.Delegated || r.authorities[tx.Sender] > 0 || tx.IsSelfAuthorization() {
		// A same-nonce replacement preserves the count. It is only safe
		// when the transaction being replaced is the sender's only one.
		if sender.count > 1 || (sender.count == 1 && !tx.Replacing) {
			return ErrInflightTxLimitReached
		}
		// A future nonce would occupy the only slot and prevent the
		// sender from filling the gap.
		if tx.NonceGap {
			return ErrOutOfOrderTxFromDelegated
		}
	}

	// If an authority already has more than one transaction as a sender in
	// any subpool, reject the incoming authorization transaction and leave
	// the existing transactions intact.
	for _, addr := range tx.Authorities {
		if r.senders[addr].count > 1 {
			return ErrAuthorityReserved
		}
	}

	// Keep the old reservation until a replacement succeeds. Either the old
	// or new transaction will be released before the subpool unlocks.
	if sender.count == 0 {
		sender.owner = h.id
		h.updateGauge(1)
	}
	sender.count++
	r.senders[tx.Sender] = sender
	for _, addr := range tx.Authorities {
		r.authorities[addr]++
	}
	return nil
}

// Release implements Reserver.
func (h *ReservationHandle) Release(addr common.Address, authorities []common.Address) {
	r := h.tracker
	r.lock.Lock()
	defer r.lock.Unlock()

	sender := r.senders[addr]
	if sender.count == 0 || sender.owner != h.id {
		log.Error("Subpool released an unowned sender", "address", addr, "pool", h.id)
		return
	}
	sender.count--
	if sender.count == 0 {
		delete(r.senders, addr)
		h.updateGauge(-1)
	} else {
		r.senders[addr] = sender
	}
	for _, auth := range authorities {
		switch r.authorities[auth] {
		case 0:
			log.Error("Subpool released an untracked authority", "address", auth, "pool", h.id)
		case 1:
			delete(r.authorities, auth)
		default:
			r.authorities[auth]--
		}
	}
}

func (h *ReservationHandle) updateGauge(delta int64) {
	if metrics.Enabled() {
		name := fmt.Sprintf("%s/%d", reservationsGaugeName, h.id)
		metrics.GetOrRegisterGauge(name, nil).Inc(delta)
	}
}
