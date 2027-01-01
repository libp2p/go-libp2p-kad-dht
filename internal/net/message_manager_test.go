package net

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-msgio"

	bhost "github.com/libp2p/go-libp2p/p2p/host/basic"
	swarmt "github.com/libp2p/go-libp2p/p2p/net/swarm/testing"

	"github.com/stretchr/testify/require"

	pb "github.com/libp2p/go-libp2p-kad-dht/pb"
)

func TestInvalidMessageSenderTracking(t *testing.T) {
	ctx := t.Context()

	foo := peer.ID("asdasd")

	h, err := bhost.NewHost(swarmt.GenSwarm(t, swarmt.OptDisableReuseport), new(bhost.HostOpts))
	require.NoError(t, err)
	h.Start()
	defer h.Close()

	msgSender := NewMessageSenderImpl(h, []protocol.ID{"/test/kad/1.0.0"}).(*messageSenderImpl)

	_, err = msgSender.messageSenderForPeer(ctx, foo)
	require.Error(t, err, "should have failed to find message sender")

	msgSender.smlk.Lock()
	mscnt := len(msgSender.strmap)
	msgSender.smlk.Unlock()

	if mscnt > 0 {
		t.Fatal("should have no message senders in map")
	}
}

// TestSendRequestRejectsTooManyPeerEntries checks that a response carrying more
// peer entries than its frame can hold is rejected rather than decoded.
func TestSendRequestRejectsTooManyPeerEntries(t *testing.T) {
	const protoID = protocol.ID("/test/kad/1.0.0")
	newHost := func() *bhost.BasicHost {
		h, err := bhost.NewHost(swarmt.GenSwarm(t, swarmt.OptDisableReuseport), new(bhost.HostOpts))
		require.NoError(t, err)
		h.Start()
		t.Cleanup(func() { _ = h.Close() })
		return h
	}
	server, client := newHost(), newHost()

	emptyPeers := append([]byte{0x08, 0x04}, bytes.Repeat([]byte{0x42, 0x00}, 50_000)...)
	server.SetStreamHandler(protoID, func(s network.Stream) {
		defer func() { _ = s.Close() }()
		r := msgio.NewVarintReaderSize(s, network.MessageSizeMax)
		w := msgio.NewVarintWriter(s)
		for {
			msg, err := r.ReadMsg()
			if err != nil {
				return
			}
			r.ReleaseMsg(msg)
			if w.WriteMsg(emptyPeers) != nil {
				return
			}
		}
	})

	ctx := t.Context()
	require.NoError(t, client.Connect(ctx, peer.AddrInfo{ID: server.ID(), Addrs: server.Addrs()}))

	sender := NewMessageSenderImpl(client, []protocol.ID{protoID})
	_, err := sender.SendRequest(ctx, server.ID(), pb.NewMessage(pb.Message_FIND_NODE, []byte("key"), 0))
	require.ErrorIs(t, err, pb.ErrTooManyPeerEntries)
}

// The first stream has no reader. Later streams drain normally.
type writeTestHost struct {
	host.Host
	streams int
}

func (h *writeTestHost) NewStream(context.Context, peer.ID, ...protocol.ID) (network.Stream, error) {
	h.streams++
	client, server := net.Pipe()
	if h.streams == 1 {
		// Unblock a broken implementation so the test fails instead of hanging.
		time.AfterFunc(time.Minute, func() { server.Close() })
	} else {
		go func() {
			defer server.Close()
			_, _ = io.Copy(io.Discard, server)
		}()
	}
	return &writeTestStream{conn: client}, nil
}

type writeTestStream struct {
	network.Stream
	conn net.Conn
}

func (s *writeTestStream) Read(p []byte) (int, error)  { return s.conn.Read(p) }
func (s *writeTestStream) Write(p []byte) (int, error) { return s.conn.Write(p) }
func (s *writeTestStream) Reset() error                { return s.conn.Close() }

func TestInterruptedWrite(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		request bool
		want    error
		elapsed time.Duration
	}{
		{"message deadline", time.Second, false, context.DeadlineExceeded, time.Second},
		{"longer request deadline", 20 * time.Second, true, context.DeadlineExceeded, 20 * time.Second},
		{"message canceled", 0, false, context.Canceled, time.Second},
		{"request canceled", 30 * time.Second, true, context.Canceled, time.Second},
		{"no deadline", 0, false, context.DeadlineExceeded, 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := new(writeTestHost)
				sender := NewMessageSenderImpl(h, nil).(*messageSenderImpl)
				ms, err := sender.messageSenderForPeer(t.Context(), "peer")
				require.NoError(t, err)
				defer ms.invalidate()
				msg := pb.NewMessage(pb.Message_FIND_NODE, []byte("key"), 0)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.timeout > 0 {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, tc.timeout)
					defer stop()
				}
				if tc.want == context.Canceled {
					time.AfterFunc(time.Second, cancel)
				}

				start := time.Now()
				if tc.request {
					_, err = ms.SendRequest(ctx, msg)
				} else {
					err = ms.SendMessage(ctx, msg)
				}
				require.ErrorIs(t, err, tc.want)
				require.Equal(t, tc.elapsed, time.Since(start))
				require.Equal(t, 1, h.streams, "interrupted write retried")

				// Canceling a completed send must not reset its replacement stream.
				next, finish := context.WithCancel(t.Context())
				err = ms.SendMessage(next, msg)
				finish()
				require.NoError(t, err)
				synctest.Wait()
				require.NoError(t, ms.SendMessage(t.Context(), msg))
				require.Equal(t, 2, h.streams, "the next send should open a fresh, reusable stream")
			})
		})
	}
}
