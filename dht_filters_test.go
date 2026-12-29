package dht

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	dhtcfg "github.com/libp2p/go-libp2p-kad-dht/internal/config"
	dhtnet "github.com/libp2p/go-libp2p-kad-dht/internal/net"
	pb "github.com/libp2p/go-libp2p-kad-dht/pb"
	ic "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	mocknet "github.com/libp2p/go-libp2p/p2p/net/mock"
	netroute "github.com/libp2p/go-netroute"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
	"github.com/stretchr/testify/require"
)

func TestIsRelay(t *testing.T) {
	a, _ := ma.NewMultiaddr("/ip4/127.0.0.1/tcp/5002/p2p/QmdPU7PfRyKehdrP5A3WqmjyD6bhVpU1mLGKppa2FjGDjZ/p2p-circuit/p2p/QmVT6GYwjeeAF5TR485Yc58S3xRF5EFsZ5YAF4VcP3URHt")
	if !isRelayAddr(a) {
		t.Fatalf("thought %s was not a relay", a)
	}
	a, _ = ma.NewMultiaddr("/p2p-circuit/p2p/QmVT6GYwjeeAF5TR485Yc58S3xRF5EFsZ5YAF4VcP3URHt")
	if !isRelayAddr(a) {
		t.Fatalf("thought %s was not a relay", a)
	}
	a, _ = ma.NewMultiaddr("/ip4/127.0.0.1/tcp/5002/p2p/QmdPU7PfRyKehdrP5A3WqmjyD6bhVpU1mLGKppa2FjGDjZ")
	if isRelayAddr(a) {
		t.Fatalf("thought %s was a relay", a)
	}
}

type mockConn struct {
	local  peer.AddrInfo
	remote peer.AddrInfo

	isClosed atomic.Bool
}

var _ network.Conn = (*mockConn)(nil)

func (m *mockConn) ID() string { return "0" }
func (m *mockConn) Close() error {
	m.isClosed.Store(true)
	return nil
}
func (m *mockConn) NewStream(context.Context) (network.Stream, error) { return nil, nil }
func (m *mockConn) GetStreams() []network.Stream                      { return []network.Stream{} }
func (m *mockConn) Stat() network.ConnStats {
	return network.ConnStats{Stats: network.Stats{Direction: network.DirOutbound}}
}
func (m *mockConn) Scope() network.ConnScope                   { return &network.NullScope{} }
func (m *mockConn) LocalMultiaddr() ma.Multiaddr               { return m.local.Addrs[0] }
func (m *mockConn) RemoteMultiaddr() ma.Multiaddr              { return m.remote.Addrs[0] }
func (m *mockConn) LocalPeer() peer.ID                         { return m.local.ID }
func (m *mockConn) LocalPrivateKey() ic.PrivKey                { return nil }
func (m *mockConn) RemotePeer() peer.ID                        { return m.remote.ID }
func (m *mockConn) RemotePublicKey() ic.PubKey                 { return nil }
func (m *mockConn) ConnState() network.ConnectionState         { return network.ConnectionState{} }
func (m *mockConn) IsClosed() bool                             { return m.isClosed.Load() }
func (m *mockConn) As(any) bool                                { return false }
func (m *mockConn) CloseWithError(network.ConnErrorCode) error { return m.Close() }

// fakeRouter routes every destination through gateway; a nil gateway means
// the destination is on a directly attached link.
type fakeRouter struct {
	gateway net.IP
}

func (r *fakeRouter) Route(net.IP) (*net.Interface, net.IP, net.IP, error) {
	return &net.Interface{Name: "fake0"}, r.gateway, nil, nil
}

func (r *fakeRouter) RouteWithSrc(_ net.HardwareAddr, _, dst net.IP) (*net.Interface, net.IP, net.IP, error) {
	return r.Route(dst)
}

// fakeHost is a host.Host that only answers Addrs.
type fakeHost struct {
	host.Host
}

func (fakeHost) Addrs() []ma.Multiaddr { return nil }

type fakeHasHost struct{}

func (fakeHasHost) Host() host.Host { return fakeHost{} }

// stubNewRouter makes privRTFilter use newRouterFunc for the rest of the test.
func stubNewRouter(t *testing.T, newRouterFunc func() (netroute.Router, error)) {
	t.Helper()
	original := newRouter
	newRouter = newRouterFunc
	t.Cleanup(func() { newRouter = original })
}

func connFrom(t *testing.T, ip string) network.Conn {
	t.Helper()
	addr, err := manet.FromIP(net.ParseIP(ip))
	require.NoError(t, err)
	return &mockConn{remote: peer.AddrInfo{Addrs: []ma.Multiaddr{addr}}}
}

func TestPrivRTFilter(t *testing.T) {
	withGateway := func() (netroute.Router, error) {
		return &fakeRouter{gateway: net.ParseIP("192.168.1.1")}, nil
	}
	onLink := func() (netroute.Router, error) { return &fakeRouter{}, nil }
	noRouter := func() (netroute.Router, error) { return nil, errors.New("no routing table") }

	tests := []struct {
		name      string
		newRouter func() (netroute.Router, error)
		remoteIP  string
		want      bool
	}{
		{"private peer", withGateway, "192.168.1.2", true},
		{"public peer behind a gateway", withGateway, "8.8.8.8", false},
		{"public peer on a direct link", onLink, "2001:db8::2", true},
		{"public peer without routing table", noRouter, "8.8.8.8", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stubNewRouter(t, tt.newRouter)
			got := privRTFilter(fakeHasHost{}, []network.Conn{connFrom(t, tt.remoteIP)})
			require.Equal(t, tt.want, got)
		})
	}
}

// With FilterInbound, a DHT answers the peers its routing table filter accepts
// and resets the streams of all others.
func TestFilterInbound(t *testing.T) {
	tests := []struct {
		name     string
		self     string
		remote   string
		onLink   bool
		off      bool
		answered bool
	}{
		{name: "private address", self: "/ip4/192.168.1.10", remote: "/ip4/192.168.1.20", answered: true},
		{name: "same public IP", self: "/ip4/8.8.4.4", remote: "/ip4/8.8.4.4", answered: true},
		{name: "same IPv6 network", self: "/ip6/2001:4860::1", remote: "/ip6/2001:4860::200:ff:fe00:1", answered: true},
		{name: "no gateway", self: "/ip4/192.168.1.10", remote: "/ip6/2001:db8::2", onLink: true, answered: true},
		{name: "public address", self: "/ip4/192.168.1.10", remote: "/ip4/8.8.8.8", answered: false},
		{name: "public address, FilterInbound off", self: "/ip4/192.168.1.10", remote: "/ip4/8.8.8.8", off: true, answered: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := &fakeRouter{gateway: net.ParseIP("192.168.1.1")}
			if tt.onLink {
				router.gateway = nil
			}
			stubNewRouter(t, func() (netroute.Router, error) { return router, nil })

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			mn := mocknet.New()
			defer mn.Close()
			self := addMockHost(t, mn, tt.self+"/tcp/4001")
			remote := addMockHost(t, mn, tt.remote+"/tcp/4002")
			require.NoError(t, mn.LinkAll())

			d, err := New(self,
				Mode(ModeServer),
				ProtocolExtension("/lan"),
				DisableAutoRefresh(),
				RoutingTableFilter(PrivateRoutingTableFilter),
				func(c *dhtcfg.Config) error { c.RoutingTable.FilterInbound = !tt.off; return nil },
			)
			require.NoError(t, err)
			defer d.Close()
			_, err = mn.ConnectPeers(remote.ID(), self.ID())
			require.NoError(t, err)

			messenger, err := pb.NewProtocolMessenger(dhtnet.NewMessageSenderImpl(remote, []protocol.ID{"/ipfs/lan/kad/1.0.0"}))
			require.NoError(t, err)
			err = messenger.Ping(ctx, self.ID())
			if tt.answered {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.NotErrorIs(t, err, context.DeadlineExceeded, "stream was not reset")
			}
		})
	}
}

func addMockHost(t *testing.T, mn mocknet.Mocknet, addr string) host.Host {
	t.Helper()
	priv, _, err := ic.GenerateEd25519Key(nil)
	require.NoError(t, err)
	h, err := mn.AddPeer(priv, ma.StringCast(addr))
	require.NoError(t, err)
	return h
}
