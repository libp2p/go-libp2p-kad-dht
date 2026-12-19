package dht

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p-kad-dht/netsize"
	"github.com/libp2p/go-libp2p-kad-dht/qpeerset"
	"github.com/libp2p/go-libp2p/core/peer"
	ks "github.com/whyrusleeping/go-keyspace"
)

func randInt(n, except int) int {
	for {
		r := rand.IntN(n)
		if r != except {
			return r
		}
	}
}

func TestOptimisticProvide(t *testing.T) {
	// Order of events:
	// 1. setup DHTs
	// 2. connect each DHT with three others (but not to itself)
	// 3. select random DHT to be the privileged one (performs the optimistic provide)
	// 4. initialize network size estimator of privileged DHT
	// 5. perform provides
	// 6. let all other DHTs perform the lookup for all provided CIDs

	ctx := t.Context()

	dhtCount := 21
	nInitialConnections := 3

	dhts := setupDHTS(t, ctx, dhtCount, EnableOptimisticProvide())
	defer func() {
		for i := range dhtCount {
			dhts[i].Close()
			defer dhts[i].host.Close()
		}
	}()

	// connect each DHT with three random others
	for i, dht := range dhts {
		for range nInitialConnections {
			r := randInt(dhtCount, i)
			connect(t, ctx, dhts[r], dht)
		}
	}

	// bootstrap to ensure routing tables are well-populated
	// This is necessary because with a sparse random topology, lookups may
	// not converge to the closest peers without proper routing table entries.
	bootstrap(t, ctx, dhts)

	// select privileged DHT that will perform the provide operation
	privIdx := rand.IntN(dhtCount)
	privDHT := dhts[privIdx]

	peerIDs := make([]peer.ID, dhtCount-1)
	for i := range dhtCount {
		if i == privIdx {
			continue
		}

		if i > privIdx {
			peerIDs[i-1] = dhts[i].self
		} else {
			peerIDs[i] = dhts[i].self
		}
	}
	nse := netsize.NewEstimator(privDHT.self, privDHT.routingTable, privDHT.bucketSize)

	for i := range dhtCount - 1 {
		err := nse.Track(string(testCaseCids[i].Bytes()), peerIDs)
		if err != nil {
			t.Fatal(err)
		}
	}
	privDHT.nsEstimator = nse

	for _, k := range testCaseCids {
		logger.Debugf("announcing provider for %s", k)
		if err := privDHT.optimisticProvide(ctx, k.Hash()); err != nil {
			t.Fatal(err)
		}
	}

	for _, c := range testCaseCids {
		n := randInt(dhtCount, privIdx)

		// Generous timeout: the happy path returns as soon as the provider is
		// found, so this only adds slack for slow/loaded CI runners. A too-tight
		// deadline surfaces as either "nil provider" (closed channel) or "Did
		// not get a provider back" depending on which select case wins the race.
		ctxT, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		provchan := dhts[n].FindProvidersAsync(ctxT, c, 1)

		select {
		case prov := <-provchan:
			if prov.ID == "" {
				t.Fatal("Got back nil provider")
			}
			if prov.ID != privDHT.self {
				t.Fatal("Got back wrong provider")
			}
		case <-ctxT.Done():
			t.Fatal("Did not get a provider back.")
		}
	}
}

// TestWaitForRPCsWithoutRPCs checks that an optimistic provide whose lookup
// found no peer to store the record with returns instead of waiting for
// ADD_PROVIDER RPCs that were never sent.
func TestWaitForRPCsWithoutRPCs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := &optimisticState{
			doneChan:        make(chan struct{}, 1),
			peerStates:      map[peer.ID]addProviderRPCState{},
			returnThreshold: 3,
		}
		state.waitForRPCs()
	})
}

func TestStopFnDoesNotStopWithTooFewPeers(t *testing.T) {
	const (
		key        = "target-key"
		bucketSize = 20
	)
		ksKey := ks.XORKeySpace.Key([]byte(key))

	t.Run("single peer", func(t *testing.T) {
		qps := qpeerset.NewQueryPeerset(key)
		qps.TryAdd(peer.ID("peer-0"), "")
		os := &optimisticState{
			dht:                 &IpfsDHT{bucketSize: bucketSize},
			ksKey:               ksKey,
			peerStates:          map[peer.ID]addProviderRPCState{},
			individualThreshold: -1,
			setThreshold:        0.06,
		}
		if os.stopFn(qps) {
			t.Fatal("stopFn prematurely stopped lookup with only 1 peer in peerset (bucketSize=20)")
		}
	})

	t.Run("bucketSize-1 peers", func(t *testing.T) {
		qps := qpeerset.NewQueryPeerset(key)
		for i := range bucketSize - 1 {
			qps.TryAdd(peer.ID(fmt.Sprintf("peer-%d", i)), "")
		}
		os := &optimisticState{
			dht:                 &IpfsDHT{bucketSize: bucketSize},
			ksKey:               ksKey,
			peerStates:          map[peer.ID]addProviderRPCState{},
			individualThreshold: -1,
			setThreshold:        2.0,
		}
		if os.stopFn(qps) {
			t.Fatal("stopFn prematurely stopped lookup with bucketSize-1 peers in peerset")
		}
	})

	t.Run("bucketSize close peers", func(t *testing.T) {
		qps := qpeerset.NewQueryPeerset(key)
		for i := range bucketSize {
			qps.TryAdd(peer.ID(fmt.Sprintf("peer-%d", i)), "")
		}
		os := &optimisticState{
			dht:                 &IpfsDHT{bucketSize: bucketSize},
			ksKey:               ksKey,
			peerStates:          map[peer.ID]addProviderRPCState{},
			individualThreshold: -1,
			setThreshold:        2.0,
		}
		if !os.stopFn(qps) {
			t.Fatal("stopFn did not stop lookup with bucketSize close peers in peerset")
		}
	})
}
