package dual

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	ds "github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p-kad-dht/internal"
	dhtcfg "github.com/libp2p/go-libp2p-kad-dht/internal/config"
	"github.com/libp2p/go-libp2p-kad-dht/internal/net"
	test "github.com/libp2p/go-libp2p-kad-dht/internal/testing"
	pb "github.com/libp2p/go-libp2p-kad-dht/pb"
	kb "github.com/libp2p/go-libp2p-kbucket"
	record "github.com/libp2p/go-libp2p-record"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	peerstore "github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
	peertest "github.com/libp2p/go-libp2p/core/test"
	bhost "github.com/libp2p/go-libp2p/p2p/host/basic"
	swarmt "github.com/libp2p/go-libp2p/p2p/net/swarm/testing"
	"github.com/multiformats/go-multiaddr"
	"github.com/stretchr/testify/require"
)

var wancid, lancid cid.Cid

func init() {
	wancid = cid.NewCidV1(cid.DagCBOR, internal.Hash([]byte("wan cid -- value")))
	lancid = cid.NewCidV1(cid.DagCBOR, internal.Hash([]byte("lan cid -- value")))
}

type blankValidator struct{}

func (blankValidator) Validate(_ string, _ []byte) error        { return nil }
func (blankValidator) Select(_ string, _ [][]byte) (int, error) { return 0, nil }

type customRtHelper struct {
	allow peer.ID
}

func MkFilterForPeer() (func(_ any, p peer.ID) bool, *customRtHelper) {
	helper := customRtHelper{}

	type hasHost interface {
		Host() host.Host
	}

	f := func(dht any, p peer.ID) bool {
		d := dht.(hasHost)
		conns := d.Host().Network().ConnsToPeer(p)

		for _, c := range conns {
			if c.RemotePeer() == helper.allow {
				return true
			}
		}
		return false
	}
	return f, &helper
}

func setupDHTWithFilters(ctx context.Context, t *testing.T, options ...dht.Option) (*DHT, []*customRtHelper) {
	h, err := bhost.NewHost(swarmt.GenSwarm(t, swarmt.OptDisableReuseport), new(bhost.HostOpts))
	require.NoError(t, err)
	h.Start()
	t.Cleanup(func() { h.Close() })

	wanFilter, wanRef := MkFilterForPeer()
	wanOpts := []dht.Option{
		dht.NamespacedValidator("v", blankValidator{}),
		dht.ProtocolPrefix("/test"),
		dht.DisableAutoRefresh(),
		dht.RoutingTableFilter(wanFilter),
	}
	wan, err := dht.New(h, wanOpts...)
	require.NoError(t, err)

	lanFilter, lanRef := MkFilterForPeer()
	lanOpts := []dht.Option{
		dht.NamespacedValidator("v", blankValidator{}),
		dht.ProtocolPrefix("/test"),
		dht.ProtocolExtension(LanExtension),
		dht.DisableAutoRefresh(),
		dht.RoutingTableFilter(lanFilter),
		dht.Mode(dht.ModeServer),
	}
	lan, err := dht.New(h, lanOpts...)
	require.NoError(t, err)

	impl := DHT{wan, lan}
	return &impl, []*customRtHelper{wanRef, lanRef}
}

func setupDHT(ctx context.Context, t *testing.T, options ...dht.Option) *DHT {
	t.Helper()

	host, err := bhost.NewHost(swarmt.GenSwarm(t, swarmt.OptDisableReuseport), new(bhost.HostOpts))
	require.NoError(t, err)
	host.Start()
	t.Cleanup(func() { host.Close() })

	baseOpts := []dht.Option{
		dht.NamespacedValidator("v", blankValidator{}),
		dht.ProtocolPrefix("/test"),
		dht.DisableAutoRefresh(),
	}

	d, err := New(
		host,
		append([]Option{DHTOption(baseOpts...)}, DHTOption(options...))...,
	)
	require.NoError(t, err)

	return d
}

// New starts the WAN DHT before it builds the LAN one, and a failed New
// returns no handle to Close the WAN with.
func TestNewErrorPathClosesWAN(t *testing.T) {
	host, err := bhost.NewHost(swarmt.GenSwarm(t, swarmt.OptDisableReuseport), new(bhost.HostOpts))
	require.NoError(t, err)
	host.Start()
	t.Cleanup(func() { host.Close() })

	baseOpts := []dht.Option{
		dht.NamespacedValidator("v", blankValidator{}),
		dht.ProtocolPrefix("/test"),
		dht.DisableAutoRefresh(),
	}
	failLAN := func(*dhtcfg.Config) error { return errors.New("lan boom") }

	baseline := runtime.NumGoroutine()

	const failures = 10
	for range failures {
		_, err := New(host, DHTOption(baseOpts...), LanDHTOption(failLAN))
		require.ErrorContains(t, err, "lan boom")
	}

	// New closes the WAN synchronously on the error path (wan.Close blocks
	// until its goroutines are joined), so a clean run returns to the pre-loop
	// count no matter how many times New failed. A stranded WAN, by contrast,
	// leaks a fixed set of goroutines per failure, growing the count by roughly
	// failures times a single DHT's footprint. runtime.NumGoroutine is
	// process-wide, so Eventually lets unrelated goroutines settle and slack
	// absorbs scheduler churn; slack stays well under one DHT's worth of
	// goroutines so even a single stranded WAN trips the assertion.
	const slack = 5
	require.Eventuallyf(t, func() bool {
		return runtime.NumGoroutine() <= baseline+slack
	}, 10*time.Second, 50*time.Millisecond,
		"New stranded the WAN DHT: %d goroutines before, %d after %d failures",
		baseline, runtime.NumGoroutine(), failures)
}

func connect(ctx context.Context, t *testing.T, a, b *dht.IpfsDHT) {
	t.Helper()
	bid := b.PeerID()
	baddr := b.Host().Peerstore().Addrs(bid)
	if len(baddr) == 0 {
		t.Fatal("no addresses for connection.")
	}
	a.Host().Peerstore().AddAddrs(bid, baddr, peerstore.AddressTTL)
	if err := a.Host().Connect(ctx, peer.AddrInfo{ID: bid}); err != nil {
		t.Fatal(err)
	}
	wait(ctx, t, a, b)
}

func wait(ctx context.Context, t *testing.T, a, b *dht.IpfsDHT) {
	t.Helper()
	for a.RoutingTable().Find(b.PeerID()) == "" {
		// fmt.Fprintf(os.Stderr, "%v\n", a.RoutingTable().GetPeerInfos())
		select {
		case <-ctx.Done():
			t.Fatal("error while waiting for b to be included in a's routing table:", ctx.Err())
		case <-time.After(time.Millisecond * 5):
		}
	}
}

func setupTier(ctx context.Context, t *testing.T) (*DHT, *dht.IpfsDHT, *dht.IpfsDHT) {
	t.Helper()
	baseOpts := []dht.Option{
		dht.NamespacedValidator("v", blankValidator{}),
		dht.ProtocolPrefix("/test"),
		dht.DisableAutoRefresh(),
	}

	d, hlprs := setupDHTWithFilters(ctx, t)

	whost, err := bhost.NewHost(swarmt.GenSwarm(t, swarmt.OptDisableReuseport), new(bhost.HostOpts))
	require.NoError(t, err)
	whost.Start()
	t.Cleanup(func() { whost.Close() })

	wan, err := dht.New(
		whost,
		append(baseOpts, dht.Mode(dht.ModeServer))...,
	)
	if err != nil {
		t.Fatal(err)
	}
	hlprs[0].allow = wan.PeerID()
	connect(ctx, t, d.WAN, wan)

	lhost, err := bhost.NewHost(swarmt.GenSwarm(t, swarmt.OptDisableReuseport), new(bhost.HostOpts))
	require.NoError(t, err)
	lhost.Start()
	t.Cleanup(func() { lhost.Close() })

	lan, err := dht.New(
		lhost,
		append(baseOpts, dht.Mode(dht.ModeServer), dht.ProtocolExtension("/lan"))...,
	)
	if err != nil {
		t.Fatal(err)
	}
	hlprs[1].allow = lan.PeerID()
	connect(ctx, t, d.LAN, lan)
	connect(ctx, t, lan, d.LAN)

	return d, wan, lan
}

func TestDualModes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	d := setupDHT(ctx, t)
	defer d.Close()

	if d.WAN.Mode() != dht.ModeAuto {
		t.Fatal("wrong default mode for wan")
	} else if d.LAN.Mode() != dht.ModeServer {
		t.Fatal("wrong default mode for lan")
	}

	d2 := setupDHT(ctx, t, dht.Mode(dht.ModeClient))
	defer d2.Close()
	if d2.WAN.Mode() != dht.ModeClient ||
		d2.LAN.Mode() != dht.ModeClient {
		t.Fatal("wrong client mode operation")
	}
}

func TestFindProviderAsync(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	d, wan, lan := setupTier(ctx, t)
	defer d.Close()
	defer wan.Close()
	defer lan.Close()

	time.Sleep(5 * time.Millisecond)

	if err := wan.Provide(ctx, wancid, false); err != nil {
		t.Fatal("error while providing to wan:", err)
	}

	if err := lan.Provide(ctx, lancid, true); err != nil {
		t.Fatal("error while providing to lan:", err)
	}

	wpc := d.FindProvidersAsync(ctx, wancid, 1)
	select {
	case p := <-wpc:
		if p.ID != wan.PeerID() {
			t.Fatal("wrong wan provider")
		}
	case <-ctx.Done():
		t.Fatal("find provider timeout.")
	}

	lpc := d.FindProvidersAsync(ctx, lancid, 1)
	select {
	case p := <-lpc:
		if p.ID != lan.PeerID() {
			t.Fatal("wrong lan provider")
		}
	case <-ctx.Done():
		t.Fatal("find provider timeout.")
	}
}

func TestValueGetSet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	d, wan, lan := setupTier(ctx, t)
	defer d.Close()
	defer wan.Close()
	defer lan.Close()

	time.Sleep(5 * time.Millisecond)

	err := d.PutValue(ctx, "/v/hello", []byte("valid"))
	if err != nil {
		t.Fatal(err)
	}
	val, err := wan.GetValue(ctx, "/v/hello")
	if err != nil {
		t.Fatal(err)
	}
	if string(val) != "valid" {
		t.Fatal("failed to get expected string.")
	}

	_, err = lan.GetValue(ctx, "/v/hello")
	if err == nil {
		t.Fatal(err)
	}
}

func TestSearchValue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	d, wan, lan := setupTier(ctx, t)
	defer d.Close()
	defer wan.Close()
	defer lan.Close()

	d.WAN.Validator.(record.NamespacedValidator)["v"] = test.TestValidator{}
	d.LAN.Validator.(record.NamespacedValidator)["v"] = test.TestValidator{}

	err := wan.PutValue(ctx, "/v/hello", []byte("valid"))
	// it is expected that we get an ErrLookupFailure here, because wan doesn't
	// have any peers in its routing table (d.WAN is a client). this operation
	// still puts the record in wan local datastore, which is what we want.
	if err != kb.ErrLookupFailure {
		t.Error("error putting value to wan DHT:", err)
	}

	valCh, err := d.SearchValue(ctx, "/v/hello", dht.Quorum(0))
	if err != nil {
		t.Fatal(err)
	}

	select {
	case v := <-valCh:
		if string(v) != "valid" {
			t.Errorf("expected 'valid', got '%s'", string(v))
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	select {
	case _, ok := <-valCh:
		if ok {
			t.Errorf("chan should close")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	err = lan.PutValue(ctx, "/v/hello", []byte("newer"))
	if err != nil {
		t.Error("error putting value to lan DHT:", err)
	}

	maxAttempts := 5
	success := false
	// if value not propagated yet, try again to avoid flakiness
	for range maxAttempts {
		valCh, err = d.SearchValue(ctx, "/v/hello", dht.Quorum(0))
		if err != nil {
			t.Fatal(err)
		}

		var lastVal []byte
		vals := make([]string, 0)
		for c := range valCh {
			lastVal = c
			vals = append(vals, string(c))
		}
		if string(lastVal) == "newer" {
			success = true
			break
		}

		t.Log(vals)
		t.Log("incorrect best search value", string(lastVal))
		time.Sleep(5 * time.Millisecond)
	}
	if !success {
		t.Fatal("fatal: incorrect best search value", maxAttempts, "times")
	}
}

func TestGetPublicKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	d, wan, lan := setupTier(ctx, t)
	defer d.Close()
	defer wan.Close()
	defer lan.Close()

	time.Sleep(5 * time.Millisecond)

	pk, err := d.GetPublicKey(ctx, wan.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	id, err := peer.IDFromPublicKey(pk)
	if err != nil {
		t.Fatal(err)
	}
	if id != wan.PeerID() {
		t.Fatal("incorrect PK")
	}

	pk, err = d.GetPublicKey(ctx, lan.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	id, err = peer.IDFromPublicKey(pk)
	if err != nil {
		t.Fatal(err)
	}
	if id != lan.PeerID() {
		t.Fatal("incorrect PK")
	}
}

func TestFindPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	d, wan, lan := setupTier(ctx, t)
	defer d.Close()
	defer wan.Close()
	defer lan.Close()

	time.Sleep(5 * time.Millisecond)

	p, err := d.FindPeer(ctx, lan.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	assertUniqueMultiaddrs(t, p.Addrs)
	p, err = d.FindPeer(ctx, wan.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	assertUniqueMultiaddrs(t, p.Addrs)
}

func assertUniqueMultiaddrs(t *testing.T, addrs []multiaddr.Multiaddr) {
	set := make(map[string]bool)
	for _, addr := range addrs {
		if set[string(addr.Bytes())] {
			t.Errorf("duplicate address %s", addr)
		}
		set[string(addr.Bytes())] = true
	}
}

// getRecorder records the keys read from a datastore.
type getRecorder struct {
	ds.Batching
	mu   sync.Mutex
	keys []string
}

func (r *getRecorder) Get(ctx context.Context, key ds.Key) ([]byte, error) {
	r.mu.Lock()
	r.keys = append(r.keys, key.String())
	r.mu.Unlock()
	return r.Batching.Get(ctx, key)
}

func (r *getRecorder) read(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.keys, key)
}

// TestOnlyWANPersistsRoutingTable checks that, with the same options for both
// halves, only the WAN DHT loads a routing table snapshot. It skips setupDHT,
// whose ProtocolPrefix would drop the LAN extension and give both halves the
// same snapshot key.
func TestOnlyWANPersistsRoutingTable(t *testing.T) {
	h, err := bhost.NewHost(swarmt.GenSwarm(t, swarmt.OptDisableReuseport), new(bhost.HostOpts))
	require.NoError(t, err)
	h.Start()
	t.Cleanup(func() { h.Close() })

	dstore := &getRecorder{Batching: dssync.MutexWrap(ds.NewMapDatastore())}
	dead := peer.AddrInfo{
		ID:    peertest.RandPeerIDFatal(t),
		Addrs: []multiaddr.Multiaddr{multiaddr.StringCast("/ip4/127.0.0.1/tcp/1")},
	}
	d, err := New(h, DHTOption(dht.Datastore(dstore), dht.BootstrapPeers(dead), dht.DisableAutoRefresh()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = d.Close() })

	require.True(t, dstore.read("/kad-dht/routing-table/ipfs/kad/1.0.0"), "the WAN DHT loads its snapshot")
	require.False(t, dstore.read("/kad-dht/routing-table/ipfs/lan/kad/1.0.0"), "the LAN DHT loads a snapshot")
}

func newLoopbackHost(t *testing.T) host.Host {
	t.Helper()
	h, err := bhost.NewHost(swarmt.GenSwarm(t, swarmt.OptDisableReuseport), new(bhost.HostOpts))
	require.NoError(t, err)
	h.Start()
	t.Cleanup(func() { h.Close() })
	return h
}

func newMessenger(t *testing.T, h host.Host, proto protocol.ID) *pb.ProtocolMessenger {
	t.Helper()
	m, err := pb.NewProtocolMessenger(net.NewMessageSenderImpl(h, []protocol.ID{proto}))
	require.NoError(t, err)
	return m
}

// The LAN DHT answers only the peers its routing table filter accepts, so that
// others don't learn who is on the local network.
func TestLANAnswersOnlyLocalPeers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// all hosts are on loopback, so the filter decides who counts as local
	filter, local := MkFilterForPeer()
	d, err := New(newLoopbackHost(t), DHTOption(dht.DisableAutoRefresh()), LanDHTOption(dht.RoutingTableFilter(filter)))
	require.NoError(t, err)
	defer d.Close()

	neighbour, err := dht.New(newLoopbackHost(t), dht.DisableAutoRefresh(), dht.Mode(dht.ModeServer), dht.ProtocolExtension(LanExtension))
	require.NoError(t, err)
	defer neighbour.Close()
	local.allow = neighbour.PeerID()
	connect(ctx, t, d.LAN, neighbour)

	outsider := newLoopbackHost(t)
	self := d.LAN.PeerID()
	require.NoError(t, outsider.Connect(ctx, peer.AddrInfo{ID: self, Addrs: d.LAN.Host().Addrs()}))

	const lanProtocol = "/ipfs/lan/kad/1.0.0"
	fromNeighbour := newMessenger(t, neighbour.Host(), lanProtocol)
	fromOutsider := newMessenger(t, outsider, lanProtocol)
	requests := map[string]func(*pb.ProtocolMessenger) error{
		"FIND_NODE": func(m *pb.ProtocolMessenger) error {
			_, err := m.GetClosestPeers(ctx, self, peer.ID(lancid.Hash()))
			return err
		},
		"GET_PROVIDERS": func(m *pb.ProtocolMessenger) error {
			_, _, err := m.GetProviders(ctx, self, lancid.Hash())
			return err
		},
		"GET_VALUE": func(m *pb.ProtocolMessenger) error {
			_, _, err := m.GetValue(ctx, self, "/v/hello")
			return err
		},
	}
	for name, request := range requests {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, request(fromNeighbour))
			require.Error(t, request(fromOutsider))
			require.NoError(t, ctx.Err(), "stream was not reset")
		})
	}
}

// A ProtocolPrefix given to both DHTs drops LanExtension, so both serve the
// same protocol and the LAN DHT must not turn away the peers of the WAN DHT.
func TestSharedProtocolAnswersEveryone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	filter, _ := MkFilterForPeer()
	d, err := New(newLoopbackHost(t),
		DHTOption(dht.ProtocolPrefix("/test"), dht.DisableAutoRefresh()),
		LanDHTOption(dht.RoutingTableFilter(filter)),
	)
	require.NoError(t, err)
	defer d.Close()

	outsider := newLoopbackHost(t)
	self := d.LAN.PeerID()
	require.NoError(t, outsider.Connect(ctx, peer.AddrInfo{ID: self, Addrs: d.LAN.Host().Addrs()}))
	require.NoError(t, newMessenger(t, outsider, "/test/kad/1.0.0").Ping(ctx, self))
}
