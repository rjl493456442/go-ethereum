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
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/types/bal"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/core/vm/program"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/params"
)

func TestEIP8565TransactionAndSystemCall(t *testing.T) {
	key, err := crypto.HexToECDSA(authKeyA)
	if err != nil {
		t.Fatal(err)
	}
	var (
		digest    = crypto.Keccak256Hash([]byte("EIP-8565"))
		account   = crypto.PubkeyToAddress(key.PublicKey)
		delegate  = common.HexToAddress("0xc0de")
		ecRecover = common.HexToAddress("0x01")
	)
	sig, err := crypto.Sign(digest[:], key)
	if err != nil {
		t.Fatal(err)
	}
	input := make([]byte, 128)
	copy(input, digest[:])
	input[63] = sig[64] + 27
	copy(input[64:], sig[:64])

	var (
		vouchKey     = crypto.Keccak256Hash(input)
		recoveryCode = program.New().Mstore(input, 0).
				StaticCall(nil, ecRecover, 0, len(input), 0, 32).
				Op(vm.POP, vm.RETURNDATASIZE, vm.PUSH0, vm.RETURN).Bytes()
		delegateCode = program.New().Push(1).Push(vouchKey).Op(vm.VOUCH).Append(recoveryCode).Bytes()
		sdb          = mkState(senderAlloc(types.GenesisAlloc{
			account:                       {Code: types.AddressToEIP7851Delegation(delegate)},
			delegate:                      {Code: delegateCode},
			params.WithdrawalQueueAddress: {Code: recoveryCode},
		}))
		cfg = bogotaConfig()
		ctx = vm.BlockContext{
			CanTransfer:      CanTransfer,
			Transfer:         Transfer,
			BlockNumber:      common.Big0,
			Difficulty:       common.Big0,
			BaseFee:          common.Big0,
			BlobBaseFee:      common.Big0,
			Random:           &common.Hash{},
			GasLimit:         60_000_000,
			CostPerStateByte: params.CostPerStateByte,
		}
		evm = vm.NewEVM(ctx, sdb, cfg, vm.Config{})
		gp  = NewGasPool(ctx.GasLimit)
	)
	defer evm.Release()

	apply := func(nonce uint64, to common.Address, data, want []byte) {
		t.Helper()
		msg, err := TransactionToMessage(callTx(nonce, to, 0, 100_000, data), types.LatestSigner(cfg), ctx.BaseFee)
		if err != nil {
			t.Fatal(err)
		}
		res, err := ApplyMessage(evm, msg, gp)
		if err != nil {
			t.Fatalf("transaction %d: %v", nonce, err)
		}
		if res.Err != nil {
			t.Fatalf("transaction %d execution: %v", nonce, res.Err)
		}
		if !bytes.Equal(res.ReturnData, want) {
			t.Fatalf("transaction %d output %x, want %x", nonce, res.ReturnData, want)
		}
	}

	// Delegated code vouches for the account in the same transaction.
	want := common.LeftPadBytes(account.Bytes(), 32)
	apply(0, account, nil, want)

	// A new transaction starts with no vouches, even when using ApplyMessage
	// directly on the same state before finalizing it.
	apply(1, ecRecover, input, nil)

	// System calls also start with no vouches.
	apply(2, account, nil, want)
	var requests [][]byte
	if err := ProcessWithdrawalQueue(&requests, evm.GetRules(), evm, 4, bal.NewConstructionBlockAccessList()); err != nil {
		t.Fatal(err)
	}
	if len(requests) != 0 {
		t.Fatalf("system call returned requests %x from a previous transaction's vouch", requests)
	}
}
