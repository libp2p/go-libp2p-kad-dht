// Package examples shows how to use go-libp2p-kad-dht through runnable
// examples. It has no API of its own.
//
// Each example is a self-contained Example function in this directory. The
// examples run as part of go test, which checks their output, so they stay in
// step with the code.
//
// The examples run small private networks on the local machine, under their
// own protocol prefix. They never join the public IPFS DHT (Amino).
package examples
