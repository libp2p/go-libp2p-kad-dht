package examples_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/peer"
)

// versionedValidator accepts values of the form "<version>:<text>" and, when
// peers return different values for a key, selects the highest version.
type versionedValidator struct{}

// Validate is called on every value before a node stores it, sends it, or
// returns it from a lookup.
//
// The first argument is the record's key, unused here: any node can write any
// greeting. To let only a key's owner write to it, derive the key from a
// public key and check the value's signature against it, as IPNS does.
func (versionedValidator) Validate(_ string, value []byte) error {
	_, err := parseVersion(value)
	return err
}

// Select returns the index of the best value. The DHT returns that value from
// GetValue and sends it to the peers that answered with an older one.
func (versionedValidator) Select(_ string, values [][]byte) (int, error) {
	best, bestVersion := -1, -1
	for i, value := range values {
		version, err := parseVersion(value)
		if err != nil {
			continue
		}
		if version > bestVersion {
			best, bestVersion = i, version
		}
	}
	if best < 0 {
		return 0, errors.New("no valid value")
	}
	return best, nil
}

func parseVersion(value []byte) (int, error) {
	prefix, _, found := strings.Cut(string(value), ":")
	if !found {
		return 0, errors.New("value has no version")
	}
	version, err := strconv.Atoi(prefix)
	if err != nil {
		return 0, err
	}
	if version < 0 {
		return 0, errors.New("version is negative")
	}
	return version, nil
}

// This example stores application records in a private DHT. Records whose key
// starts with /greeting/ are checked by versionedValidator.
//
// The public IPFS DHT (Amino) accepts only public key and IPNS records, so a
// network with its own record types needs its own ProtocolPrefix.
func Example_customValidator() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	var bootstrapper peer.AddrInfo
	nodes := make([]*dht.IpfsDHT, 3)
	for i := range nodes {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			panic(err)
		}
		defer h.Close()

		var bootstrapPeers []peer.AddrInfo
		if i == 0 {
			bootstrapper = peer.AddrInfo{ID: h.ID(), Addrs: h.Addrs()}
		} else {
			bootstrapPeers = []peer.AddrInfo{bootstrapper}
		}

		d, err := dht.New(h,
			dht.ProtocolPrefix("/myapp"),
			dht.BootstrapPeers(bootstrapPeers...),
			dht.Mode(dht.ModeServer), // loopback nodes are never confirmed reachable
			// Every node in the network must register the same validator for
			// the namespace, or it rejects the namespace's records.
			dht.NamespacedValidator("greeting", versionedValidator{}),
		)
		if err != nil {
			panic(err)
		}
		defer d.Close()
		nodes[i] = d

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

	// Wait until every node has the other two in its routing table.
	for _, d := range nodes {
		for d.RoutingTable().Size() < len(nodes)-1 {
			select {
			case <-ctx.Done():
				panic("routing tables did not fill in time")
			case <-time.After(10 * time.Millisecond):
			}
		}
	}

	const key = "/greeting/alice"
	if err := nodes[0].PutValue(ctx, key, []byte("1:hello")); err != nil {
		panic(err)
	}
	value, err := nodes[2].GetValue(ctx, key)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(value))

	// The validator rejects the value before anything is sent.
	err = nodes[0].PutValue(ctx, key, []byte("hello"))
	fmt.Println("invalid value rejected:", err != nil)

	// A newer version replaces the old one.
	if err := nodes[1].PutValue(ctx, key, []byte("2:hello again")); err != nil {
		panic(err)
	}
	value, err = nodes[2].GetValue(ctx, key)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(value))

	// An older version cannot replace a newer one. The first node received
	// version 2 from the previous put, and Select prefers it.
	err = nodes[0].PutValue(ctx, key, []byte("1:hello"))
	fmt.Println("older version rejected:", err != nil)

	// Output:
	// 1:hello
	// invalid value rejected: true
	// 2:hello again
	// older version rejected: true
}
