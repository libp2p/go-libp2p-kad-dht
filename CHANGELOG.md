# Changelog

All notable changes to this project will be documented in this file.

Note:

- The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).
- This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
- How to add an entry is described in [Contributing](README.md#contributing).
- Earlier releases are described in [GitHub Releases](https://github.com/libp2p/go-libp2p-kad-dht/releases).

## Legend

The following emojis are used to highlight certain changes:

- 🛠 - BREAKING CHANGE. Action is required if you use this functionality.
- ✨ - Noteworthy change to be aware of.

## [Unreleased]

### Added

### Changed

### Removed

### Fixed

- `dual`: the LAN DHT no longer answers peers outside the local network. It now applies its routing table filter (`PrivateRoutingTableFilter` by default) to inbound streams as well, and resets the streams of peers that the filter rejects. If you set your own filter with `LanDHTOption(dht.RoutingTableFilter(...))`, it now also decides who gets an answer. A LAN DHT created with `dht.New`, or whose protocol does not end in `/lan/kad/1.0.0`, answers everyone as before. [#PRNUM](https://github.com/libp2p/go-libp2p-kad-dht/pull/PRNUM)
- `dual`: right after startup, the LAN DHT no longer refuses a peer reachable without a gateway, such as an IPv6 peer on the same link. `PrivateRoutingTableFilter` skipped its local-route check on its first call, because its router cache was still empty. The cache is gone: since `go-netroute` v0.4.0, creating a router is free and each lookup asks the OS directly. This also drops the direct dependency on `github.com/google/gopacket`. [#1317](https://github.com/libp2p/go-libp2p-kad-dht/pull/1317)
- `Provide` with `EnableOptimisticProvide` no longer ends its lookup early when it knows fewer than `bucketSize` reachable peers, for example with a nearly empty routing table. It used to store the provider record with only those few peers, often not the closest ones to the key, and still return success. [#1323](https://github.com/libp2p/go-libp2p-kad-dht/pull/1323)

## [v0.43.1]

### Changed

- upgrade to `go-libp2p` [v0.52.0](https://github.com/libp2p/go-libp2p/releases/tag/v0.52.0) (from v0.50.0), which brings `quic-go` v0.64.1 and releases connections that close before they are accepted. The exported API is unchanged, and Go 1.26 remains the minimum version. [#1311](https://github.com/libp2p/go-libp2p-kad-dht/pull/1311)

### Fixed

- `GetValue` and `SearchValue` with a quorum no longer leave their lookup running once the quorum is reached. Queries still in flight stayed blocked until the caller's context ended, and kept the lookup's goroutines alive with them; with a context that has no deadline, they never exited. [#1309](https://github.com/libp2p/go-libp2p-kad-dht/pull/1309)
- `Provide` with `EnableOptimisticProvide` now returns when the lookup finds no peer to send `ADD_PROVIDER` to, for example because every routing table peer is unreachable. It used to block forever, whatever its context. [#1309](https://github.com/libp2p/go-libp2p-kad-dht/pull/1309)
- `rtrefresh`: a refresh that stops at a common prefix length with no peers now signals completion, so the DHT leaves its bootstrap phase. [#1310](https://github.com/libp2p/go-libp2p-kad-dht/pull/1310)
