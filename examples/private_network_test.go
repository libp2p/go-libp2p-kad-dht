package examples_test

import (
	"context"
	"fmt"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// This example runs a private DHT: three nodes on this machine that form a
// network of their own, separate from the public IPFS DHT swarm (Amino).
//
// ProtocolPrefix gives the network its own protocol IDs, so its nodes never
// answer or query Amino nodes. BootstrapPeers replaces Amino's bootstrap list,
// so the nodes never dial the public network either.
func Example_privateNetwork() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	// Every node in the network must use the same prefix. The DHT then speaks
	// /myapp/kad/1.0.0 and not the default /ipfs/kad/1.0.0.
	const prefix = "/myapp"

	var bootstrapper peer.AddrInfo
	hosts := make([]host.Host, 3)
	nodes := make([]*dht.IpfsDHT, 3)
	for i := range nodes {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			panic(err)
		}
		defer h.Close()

		// The first node is the bootstrapper and has no peers to start from.
		// The other nodes join the network through it.
		var bootstrapPeers []peer.AddrInfo
		if i == 0 {
			bootstrapper = peer.AddrInfo{ID: h.ID(), Addrs: h.Addrs()}
		} else {
			bootstrapPeers = []peer.AddrInfo{bootstrapper}
		}

		d, err := dht.New(h,
			dht.ProtocolPrefix(prefix),
			dht.BootstrapPeers(bootstrapPeers...),
			// By default, a node serves the DHT only once AutoNAT confirms
			// that other nodes can dial it, which never happens on a loopback
			// address. A private network whose nodes are known to be reachable
			// can run them as servers.
			dht.Mode(dht.ModeServer),
		)
		if err != nil {
			panic(err)
		}
		defer d.Close()
		hosts[i], nodes[i] = h, d

		// Wait until the bootstrapper knows this node before starting the next
		// one, which learns about it from the bootstrapper.
		for nodes[0].RoutingTable().Size() < i {
			select {
			case <-ctx.Done():
				panic("node did not join in time")
			case <-time.After(10 * time.Millisecond):
			}
		}
	}

	// Joining is asynchronous: wait until every node has the other two in its
	// routing table.
	for _, d := range nodes {
		for d.RoutingTable().Size() < len(nodes)-1 {
			select {
			case <-ctx.Done():
				panic("routing tables did not fill in time")
			case <-time.After(10 * time.Millisecond):
			}
		}
	}

	// The last node learned about the second one from the bootstrapper, and
	// can now look up its addresses.
	target := hosts[1].ID()
	info, err := nodes[2].FindPeer(ctx, target)
	if err != nil {
		panic(err)
	}
	fmt.Println("found the second node:", info.ID == target)

	// Output:
	// found the second node: true
}
