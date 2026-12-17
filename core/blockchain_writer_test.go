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
	"errors"
	"math/big"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/beacon"
	"github.com/ethereum/go-ethereum/consensus/ethash"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/internal/syncx"
	"github.com/ethereum/go-ethereum/params"
)

// deferredWriteTestDB pauses the target block's batch before it reaches disk.
type deferredWriteTestDB struct {
	ethdb.Database
	bodyKey []byte
	started chan struct{}
	release chan struct{}
}

func newDeferredWriteTestDB(block *types.Block) *deferredWriteTestDB {
	db := &deferredWriteTestDB{
		Database: rawdb.NewMemoryDatabase(),
		started:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	// Let rawdb derive the body key without writing the batch.
	batch := ethdb.HookedBatch{
		Batch: db.Database.NewBatch(),
		OnPut: func(key, _ []byte) {
			db.bodyKey = bytes.Clone(key)
		},
	}
	defer batch.Close()
	rawdb.WriteBodyRLP(batch, block.Hash(), block.NumberU64(), nil)
	return db
}

func (db *deferredWriteTestDB) NewBatch() ethdb.Batch {
	return ethdb.HookedBatch{
		Batch: db.Database.NewBatch(),
		OnPut: func(key, _ []byte) {
			if bytes.Equal(key, db.bodyKey) {
				close(db.started)
				<-db.release
			}
		},
	}
}

func TestDeferredBlockWrite(t *testing.T) {
	// The shared sender cacher outlives the test, so start it outside the bubble.
	SenderCacher()

	// Path-based storage with the Merkle Patricia trie.
	t.Run("mpt", func(t *testing.T) {
		testDeferredBlockWrite(t, params.MergedTestChainConfig, DefaultConfig().WithStateScheme(rawdb.PathScheme))
	})

	// Activate the binary trie at genesis to exercise the same handoff.
	t.Run("pbt", func(t *testing.T) {
		config := *params.MergedTestChainConfig
		config.PBTTime = new(uint64)
		testDeferredBlockWrite(t, &config, DefaultConfig().WithStateScheme(rawdb.PathScheme))
	})

	// The hash scheme runs trie GC in the writer.
	t.Run("hash", func(t *testing.T) {
		testDeferredBlockWrite(t, params.MergedTestChainConfig, DefaultConfig().WithStateScheme(rawdb.HashScheme))
	})

	// Archive writes also flush the trie before signaling completion.
	t.Run("hash archive", func(t *testing.T) {
		cfg := DefaultConfig().WithStateScheme(rawdb.HashScheme).WithArchive(true)
		testDeferredBlockWrite(t, params.MergedTestChainConfig, cfg)
	})
}

func testDeferredBlockWrite(t *testing.T, config *params.ChainConfig, blockchainConfig *BlockChainConfig) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		var (
			engine = beacon.New(ethash.NewFaker())
			gspec  = &Genesis{
				Config:  config,
				Alloc:   senderAlloc(SystemContractAllocs()),
				BaseFee: big.NewInt(params.InitialBaseFee),
			}
		)
		generated, blocks, _ := GenerateChainWithGenesis(gspec, engine, 1, func(_ int, gen *BlockGen) {
			tx := types.MustSignNewTx(senderKey, gen.Signer(), &types.LegacyTx{
				To:       &common.Address{1},
				Value:    big.NewInt(1),
				Gas:      params.TxGas,
				GasPrice: gen.BaseFee(),
			})
			gen.AddTx(tx)
		})
		defer generated.Close()

		var (
			block   = blocks[0]
			hash    = block.Hash()
			db      = newDeferredWriteTestDB(block)
			release = sync.OnceFunc(func() { close(db.release) })
		)
		defer db.Close()
		chain, err := NewBlockChain(db, gspec, engine, blockchainConfig)
		if err != nil {
			t.Fatal(err)
		}
		defer chain.Stop()
		defer release() // Unblock the writer before stopping the chain on failure.

		if scheme := chain.triedb.Scheme(); scheme != blockchainConfig.StateScheme {
			t.Fatalf("state scheme is %q, want %q", scheme, blockchainConfig.StateScheme)
		}

		// Payload insertion returns while the block batch is still blocked.
		imported := make(chan error, 1)
		go func() { imported <- chain.InsertBlockWithoutSetHeadDeferred(t.Context(), block) }()
		synctest.Wait()
		select {
		case err := <-imported:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("payload insertion waited for the block batch")
		}
		select {
		case <-db.started:
		default:
			t.Fatal("background writer did not reach the block batch")
		}
		if chain.GetBlockByHash(hash) != nil {
			t.Fatal("block is visible before its batch is written")
		}

		// Only the block being written and its canonicalization need to wait.
		var (
			written   = make(chan error, 1)
			canonical = make(chan error, 1)
			events    = make(chan ChainHeadEvent, 1)
		)
		sub := chain.SubscribeChainHeadEvent(events)
		defer sub.Unsubscribe()
		go func() { written <- chain.WaitBlockWrite(t.Context(), hash) }()
		go func() {
			_, err := chain.SetCanonical(block)
			canonical <- err
		}()
		synctest.Wait()
		if len(written) != 0 {
			t.Fatal("WaitBlockWrite returned before the block was written")
		}
		if len(canonical) != 0 {
			t.Fatal("SetCanonical returned before the block was written")
		}
		if err := chain.WaitBlockWrite(t.Context(), block.ParentHash()); err != nil {
			t.Fatalf("unrelated block wait failed: %v", err)
		}
		if chain.CurrentBlock().Hash() != block.ParentHash() {
			t.Fatal("canonical head moved before the block batch was written")
		}

		// Waiters see the completed block and state as soon as the write finishes.
		release()
		if err := <-written; err != nil {
			t.Fatalf("waiting for block write failed: %v", err)
		}
		if !chain.HasBlockAndState(hash, block.NumberU64()) {
			t.Fatal("missing block or state after WaitBlockWrite")
		}
		if blockchainConfig.ArchiveMode && !rawdb.HasLegacyTrieNode(db, block.Root()) {
			t.Fatal("archive trie root not flushed when the write completed")
		}

		// SetCanonical persists the head and sends its event before returning.
		if err := <-canonical; err != nil {
			t.Fatalf("canonicalization failed: %v", err)
		}
		if head := rawdb.ReadHeadBlockHash(db); head != hash {
			t.Fatalf("head on disk is %x, want %x", head, hash)
		}
		select {
		case event := <-events:
			if event.Header.Hash() != hash {
				t.Fatalf("unexpected head event: %x", event.Header.Hash())
			}
		default:
			t.Fatal("canonicalization returned before sending the head event")
		}

		// Re-importing a known canonical block leaves no write for the caller.
		chain.chainmu.MustLock()
		defer chain.chainmu.Unlock()
		result, err := chain.insertChain(t.Context(), types.Blocks{block}, insertOptions{deferWrite: true})
		if err != nil {
			t.Fatal(err)
		}
		if result.write != nil {
			t.Fatal("unexpected deferred write for a known block")
		}
		if result.index != 1 {
			t.Fatalf("iterator index after skipping the known block is %d, want 1", result.index)
		}
	})
}

func TestDeferredBlockWriteTrieGC(t *testing.T) {
	// Fill the in-memory window so the next hash-based write can flush a trie.
	engine := ethash.NewFaker()
	db, genesis, chain, err := newCanonical(engine, state.TriesInMemory, true, rawdb.HashScheme)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	defer chain.Stop()

	parent := chain.GetBlockByNumber(state.TriesInMemory)
	blocks, _ := GenerateChain(genesis.Config, parent, engine, db, 1, nil)
	chain.SetTrieFlushInterval(0)
	if err := chain.InsertBlockWithoutSetHeadDeferred(t.Context(), blocks[0]); err != nil {
		t.Fatal(err)
	}
	if err := chain.WaitBlockWrite(t.Context(), blocks[0].Hash()); err != nil {
		t.Fatal(err)
	}

	// The flush resets the old counter. This block starts the next interval.
	if chain.lastWrite != 1 {
		t.Fatalf("flushed block %d, want 1", chain.lastWrite)
	}
	if chain.gcproc == 0 {
		t.Fatal("current block processing time lost during trie flush")
	}
}

func TestDeferredBlockWriteFailure(t *testing.T) {
	chain := &BlockChain{
		cfg:     DefaultConfig(),
		chainmu: syncx.NewClosableMutex(),
	}
	var (
		block   = types.NewBlockWithHeader(&types.Header{Number: big.NewInt(1)})
		other   = types.NewBlockWithHeader(&types.Header{Number: big.NewInt(2)})
		pending = newPendingBlockWrite(block)
		cause   = errors.New("state commit failed")
	)
	chain.chainmu.MustLock()
	chain.pendingWrite.Store(pending)
	chain.finishBlockWrite(func() error { return cause }, pending)

	// A retry of the failed block receives the original error.
	if err := chain.InsertBlockWithoutSetHeadDeferred(t.Context(), block); !errors.Is(err, cause) {
		t.Fatalf("retry error is %v, want %v", err, cause)
	}

	// A different block reports that its import was blocked.
	err := chain.InsertBlockWithoutSetHeadDeferred(t.Context(), other)
	if !errors.Is(err, ErrDeferredBlockWrite) {
		t.Fatalf("import error is %v, want %v", err, ErrDeferredBlockWrite)
	}
	if errors.Is(err, cause) {
		t.Fatalf("import error contains the previous block's commit error: %v", err)
	}
	if !strings.Contains(err.Error(), block.Hash().Hex()) || !strings.Contains(err.Error(), other.Hash().Hex()) {
		t.Fatalf("import error should identify both blocks: %v", err)
	}
}
