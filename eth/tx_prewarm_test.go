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
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/beacon"
	"github.com/ethereum/go-ethereum/consensus/ethash"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/txpool/legacypool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm/program"
	"github.com/ethereum/go-ethereum/metrics"
	"github.com/ethereum/go-ethereum/params"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
)

func TestTxPrewarmCandidates(t *testing.T) {
	makeCall := func(nonce uint64, price int64) *txpool.LazyTransaction {
		tx := types.NewTransaction(nonce, common.Address{1}, common.Big0, 100000, big.NewInt(price), []byte{1})
		return &txpool.LazyTransaction{Hash: tx.Hash(), Tx: tx, Gas: tx.Gas()}
	}
	var (
		a, b    = common.Address{1}, common.Address{2}
		base    = uint256.NewInt(10)
		pending = map[common.Address][]*txpool.LazyTransaction{
			a: {makeCall(0, 12), makeCall(1, 100)},
			b: {makeCall(0, 15)},
		}
		round = prewarmRound{gasLeft: 350000, sent: make(map[common.Address][]common.Hash)}
	)
	queue := round.candidates(pending, base)
	if len(queue) != 2 || queue[0].from != b || queue[1].tx != pending[a][0].Tx {
		t.Fatalf("unexpected priority or sender nonce: %v", queue)
	}
	round.dispatched(queue[0])
	if got := round.candidates(pending, base); len(got) != 1 || got[0].from != a {
		t.Fatalf("duplicate submission: %v", got)
	}
	pending[b][0] = makeCall(0, 25)
	queue = round.candidates(pending, base)
	if len(queue) != 2 || queue[0].tx != pending[b][0].Tx {
		t.Fatalf("missing replacement: %v", queue)
	}
	round.dispatched(queue[0])
	pending[b][0] = makeCall(0, 50)
	if got := round.candidates(pending, base); len(got) != 1 || got[0].from != a {
		t.Fatalf("per-sender limit ignored: %v", got)
	}
	round.dispatched(queue[1])
	pending[a][0] = makeCall(0, 24)
	if got := round.candidates(pending, base); len(got) != 0 {
		t.Fatalf("gas budget exceeded: %v", got)
	}
}

// Hold pre-executions open until the scheduler cancels them.
type blockingPrewarmer struct {
	started chan context.Context
}

func (*blockingPrewarmer) Reset(*types.Header) {}
func (*blockingPrewarmer) Busy() bool          { return false }
func (w *blockingPrewarmer) Prewarm(ctx context.Context, parent *types.Header, tx *types.Transaction) {
	select {
	case w.started <- ctx:
	case <-ctx.Done():
	}
	<-ctx.Done()
}

func newTxPrewarmBackend(t *testing.T) (*Ethereum, *core.Genesis, *types.Transaction) {
	t.Helper()
	contract := common.Address{1}
	genesis := core.DeveloperGenesisBlock(30_000_000, &testAddr)
	genesis.Alloc[contract] = types.Account{Code: program.New().Sstore(0, 42).Bytes()}
	options := core.DefaultConfig()
	options.TxPrewarm = true
	chain, err := core.NewBlockChain(rawdb.NewMemoryDatabase(), genesis, beacon.New(ethash.NewFaker()), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(chain.Stop)
	cfg := legacypool.DefaultConfig
	cfg.Journal = ""
	pool, err := txpool.New(cfg.PriceLimit, chain, []txpool.SubPool{legacypool.New(cfg, chain)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	eth := &Ethereum{blockchain: chain, txPool: pool, handler: new(handler)}
	eth.handler.synced.Store(true)
	tx := types.MustSignNewTx(testKey, types.LatestSigner(genesis.Config), &types.LegacyTx{
		To: &contract, Gas: 500_000, GasPrice: big.NewInt(params.GWei), Data: []byte{1},
	})
	return eth, genesis, tx
}

func TestTxPrewarmLifecycle(t *testing.T) {
	eth, genesis, tx := newTxPrewarmBackend(t)
	if err := eth.txPool.Add([]*types.Transaction{tx}, true)[0]; err != nil {
		t.Fatal(err)
	}
	warmer := &blockingPrewarmer{started: make(chan context.Context)}
	stop := eth.startTxPrewarm(warmer)
	defer stop()
	started := func() context.Context {
		t.Helper()
		select {
		case ctx := <-warmer.started:
			return ctx
		case <-time.After(5 * time.Second):
			t.Fatal("pre-execution did not start")
			return nil
		}
	}
	first := started()
	_, blocks, _ := core.GenerateChainWithGenesis(genesis, eth.blockchain.Engine(), 1, nil)
	if _, err := eth.blockchain.InsertChain(blocks); err != nil {
		t.Fatal(err)
	}
	second := started()
	if first.Err() == nil || second.Err() != nil {
		t.Fatal("head change did not supersede old work")
	}
	stop()
	if second.Err() == nil {
		t.Fatal("shutdown did not cancel outstanding work")
	}
}

// Exercise both sides of the cache through the real pool and payload importer.
func TestTxPrewarmPayload(t *testing.T) {
	eth, genesis, tx := newTxPrewarmBackend(t)
	chain := eth.blockchain
	_, blocks, receipts := core.GenerateChainWithGenesis(genesis, chain.Engine(), 1, func(_ int, b *core.BlockGen) {
		b.AddTx(tx)
	})
	require.Equal(t, types.ReceiptStatusSuccessful, receipts[0][0].Status)
	block := blocks[0]
	recorded := metrics.Get("chain/prewarm/recorded").(*metrics.Meter)
	replayed := metrics.Get("chain/prewarm/replayed").(*metrics.Meter)
	before, hits := recorded.Snapshot().Count(), replayed.Snapshot().Count()

	stop := eth.startTxPrewarm(chain.TxPrewarmer())
	defer stop()
	require.NoError(t, eth.txPool.Add([]*types.Transaction{tx}, true)[0])
	require.Eventually(t, func() bool {
		return recorded.Snapshot().Count() == before+1
	}, 5*time.Second, 10*time.Millisecond)

	_, err := chain.InsertBlockWithoutSetHead(t.Context(), block, false)
	require.NoError(t, err)
	require.Equal(t, hits+1, replayed.Snapshot().Count())
	require.True(t, chain.HasBlockAndState(block.Hash(), block.NumberU64()))
	require.Equal(t, block.ParentHash(), chain.CurrentBlock().Hash())
	state, err := chain.StateAt(block.Root(), block.Number(), block.Time())
	require.NoError(t, err)
	require.Equal(t, common.Hash{31: 42}, state.GetState(*tx.To(), common.Hash{}))
	require.NoError(t, state.Error())
}
