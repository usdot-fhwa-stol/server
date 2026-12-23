// Tests for the V2X-MB changes described in V2X_MB_CHANGES.md.

package mqtt

import (
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"github.com/usdot-fhwa-stol/server/v2/hooks/storage"
	"github.com/usdot-fhwa-stol/server/v2/listeners"
	"github.com/usdot-fhwa-stol/server/v2/packets"
)

// selectHook adds subscribers to every publish and replaces the retained
// messages selected for a subscription.
type selectHook struct {
	HookBase
	addClient string
	retained  func(sub packets.Subscription, pks []packets.Packet) []packets.Packet
	calls     int
}

func (h *selectHook) ID() string { return "select-hook" }

func (h *selectHook) Provides(b byte) bool {
	return b == OnSelectSubscribers || b == OnSelectRetained
}

func (h *selectHook) OnSelectSubscribers(subs *Subscribers, pk packets.Packet) *Subscribers {
	h.calls++
	if h.addClient != "" {
		subs.Subscriptions[h.addClient] = packets.Subscription{Filter: "added/by/hook"}
	}
	return subs
}

func (h *selectHook) OnSelectRetained(cl *Client, sub packets.Subscription, pks []packets.Packet) []packets.Packet {
	if h.retained == nil {
		return pks
	}
	return h.retained(sub, pks)
}

func TestHooksOnSelectRetained(t *testing.T) {
	h := new(Hooks)
	require.NoError(t, h.Add(new(modifiedHookBase), nil))
	pks := []packets.Packet{{TopicName: "a/b/c"}}
	require.Equal(t, pks, h.OnSelectRetained(new(Client), packets.Subscription{Filter: "a/b/c"}, pks))
}

// requireReceived reads the expected bytes, then closes the connection and checks
// that nothing follows them.
func requireReceived(t *testing.T, r, w net.Conn, want []byte) {
	t.Helper()
	require.NoError(t, r.SetReadDeadline(time.Now().Add(5*time.Second)))
	buf := make([]byte, len(want))
	_, err := io.ReadFull(r, buf)
	require.NoError(t, err)
	require.Equal(t, want, buf)
	_ = w.Close()
	rest, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Empty(t, rest)
}

func TestPublishToSubscribersCallsSelectHookWithoutSharedSubscriptions(t *testing.T) {
	s := newServer()
	hook := &selectHook{addClient: "cl2"}
	require.NoError(t, s.AddHook(hook, nil))

	cl, r1, w1 := newTestClient()
	cl.ID = "cl1"
	cl2, r2, w2 := newTestClient()
	cl2.ID = "cl2" // not subscribed: the hook adds it
	s.Clients.Add(cl)
	s.Clients.Add(cl2)
	require.True(t, s.Topics.Subscribe(cl.ID, packets.Subscription{Filter: "a/b/c"}))

	s.publishToSubscribers(*packets.TPacketData[packets.Publish].Get(packets.TPublishBasic).Packet)

	want := packets.TPacketData[packets.Publish].Get(packets.TPublishBasic).RawBytes
	requireReceived(t, r1, w1, want)
	requireReceived(t, r2, w2, want)
	require.Equal(t, 1, hook.calls)
}

func TestPublishRetainedToClientAddsMessagesFromHook(t *testing.T) {
	s := newServer()
	require.Equal(t, int64(1), s.Topics.RetainMessage(*packets.TPacketData[packets.Publish].Get(packets.TPublishRetainMqtt5).Packet))
	// The subscription doesn't match a/b/c; the hook adds its retained message.
	require.NoError(t, s.AddHook(&selectHook{retained: func(sub packets.Subscription, pks []packets.Packet) []packets.Packet {
		require.Equal(t, "d/e", sub.Filter)
		require.Empty(t, pks)
		return append(pks, s.Topics.Messages("a/b/c")...)
	}}, nil))

	cl, r, w := newTestClient()
	s.Clients.Add(cl)
	s.publishRetainedToClient(cl, packets.Subscription{Filter: "d/e"}, false)
	requireReceived(t, r, w, packets.TPacketData[packets.Publish].Get(packets.TPublishRetain).RawBytes)
}

func TestPublishRetainedToClientDropsMessagesRemovedByHook(t *testing.T) {
	s := newServer()
	require.Equal(t, int64(1), s.Topics.RetainMessage(*packets.TPacketData[packets.Publish].Get(packets.TPublishRetainMqtt5).Packet))
	require.NoError(t, s.AddHook(&selectHook{retained: func(sub packets.Subscription, pks []packets.Packet) []packets.Packet {
		require.Len(t, pks, 1)
		return nil
	}}, nil))

	conn, _ := net.Pipe()
	cl := s.NewClient(conn, "test", "car", false) // without a write loop, so a queued message would stay visible
	s.publishRetainedToClient(cl, packets.Subscription{Filter: "a/b/c"}, false)
	require.Empty(t, cl.State.outbound)
}

func TestRetainedMessagesReadWhileRetaining(t *testing.T) {
	// Run with -race: scanning retained messages must not race with
	// RetainMessage changing a particle's retained path.
	x := NewTopicsIndex()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 500; i++ {
			payload := []byte("x")
			if i%2 == 1 {
				payload = nil
			}
			x.RetainMessage(packets.Packet{TopicName: "a/b/c", Payload: payload, FixedHeader: packets.FixedHeader{Retain: true}})
		}
	}()
	for i := 0; i < 500; i++ {
		_ = x.Messages("a/+/c")
		_ = x.Messages("a/b/+")
	}
	<-done
}

type permissionHook struct {
	AllowHook
	allowed bool
}

func (h *permissionHook) OnACLCheck(*Client, string, bool) bool { return h.allowed }

func TestWillPermissionRecheckedAtDelivery(t *testing.T) {
	s := New(&Options{Logger: logger})
	defer s.Close()
	acl := &permissionHook{}
	require.NoError(t, s.AddHook(acl, nil))
	cl := s.NewClient(nil, "test", "car", false)
	s.Clients.Add(cl)
	cl.Properties.Will = Will{Flag: 1, TopicName: "status", Payload: []byte("offline"), Retain: true}
	s.sendLWT(cl)
	require.Zero(t, s.Topics.Retained.Len())

	acl.allowed = true
	cl.Properties.Will.Flag = 1
	cl.Properties.Will.WillDelayInterval = 1
	s.sendLWT(cl)
	require.Equal(t, 1, s.loop.willDelayed.Len())
	acl.allowed = false
	s.sendDelayedLWT(time.Now().Unix() + 2)
	require.Zero(t, s.loop.willDelayed.Len())
	require.Zero(t, s.Topics.Retained.Len())
}

func TestDelayedRetainedWillAtSessionExpiry(t *testing.T) {
	s := newServer()
	defer s.Close()
	cl := s.NewClient(nil, "test", "car", false)
	s.Clients.Add(cl)
	cl.Properties.ProtocolVersion = 5
	cl.Properties.Props = packets.Properties{SessionExpiryInterval: 10, SessionExpiryIntervalFlag: true}
	cl.Properties.Will = Will{Flag: 1, TopicName: "status", Payload: []byte("offline"), Retain: true, WillDelayInterval: 10}
	s.sendLWT(cl)
	cl.Stop(nil)
	due := cl.StopTime() + 10
	s.clearExpiredClients(due)
	require.Zero(t, s.Clients.Len())
	require.Zero(t, s.loop.willDelayed.Len())
	pk, ok := s.Topics.Retained.Get("status")
	require.True(t, ok)
	require.Equal(t, due, pk.Created)
	require.Zero(t, pk.Expiry)
}

func TestReplayDropsRevokedPublish(t *testing.T) {
	s := New(&Options{Logger: logger})
	defer s.Close()
	require.NoError(t, s.AddHook(new(DenyHook), nil))
	cl := s.NewClient(nil, "test", "car", false)
	pk := *packets.TPacketData[packets.Publish].Get(packets.TPublishQos1).Packet
	cl.State.Inflight.Set(pk)
	s.Info.Inflight = 1
	require.NoError(t, cl.ResendInflightMessages(true))
	require.Zero(t, cl.State.Inflight.Len())
	require.Zero(t, s.Info.Inflight)
}

func TestRestoreOnlyGrantedSubscriptionsForExistingSessions(t *testing.T) {
	s := newServer()
	defer s.Close()
	cl := s.NewClient(nil, "test", "car", false)
	s.Clients.Add(cl)
	s.loadSubscriptions([]storage.Subscription{
		{Client: cl.ID, Filter: "granted", Qos: 1},
		{Client: cl.ID, Filter: "denied", Qos: packets.ErrNotAuthorized.Code},
		{Client: "gone", Filter: "orphan"},
	})
	require.Empty(t, s.Topics.Subscribers("orphan").Subscriptions)
	require.Empty(t, s.Topics.Subscribers("denied").Subscriptions)
	require.Equal(t, 1, cl.State.Subscriptions.Len())
	require.Contains(t, s.Topics.Subscribers("granted").Subscriptions, cl.ID)
}

func TestRestoreSessionExpiryFromStoredInterval(t *testing.T) {
	s := newServer()
	defer s.Close()
	disconnected := time.Now().Unix() - 20
	s.loadClients([]storage.Client{{
		ID: "car", ProtocolVersion: 5, Disconnected: disconnected,
		Properties: storage.ClientProperties{SessionExpiryInterval: 30},
	}})
	cl, ok := s.Clients.Get("car")
	require.True(t, ok)
	require.Equal(t, disconnected, cl.StopTime())
	s.clearExpiredClients(disconnected + 30)
	require.Zero(t, s.Clients.Len())
}

func TestRestoreRetainedExpiry(t *testing.T) {
	s := newServer()
	defer s.Close()
	now := time.Now().Unix()
	msg := storage.Message{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true},
		TopicName:   "tim", Payload: []byte("work zone"), Created: now - 10,
		Properties: storage.MessageProperties{MessageExpiryInterval: 60},
	}
	s.loadRetained([]storage.Message{msg})
	pk, ok := s.Topics.Retained.Get(msg.TopicName)
	require.True(t, ok)
	require.Equal(t, now+50, pk.Expiry)
	s.clearExpiredRetainedMessages(now + 50)
	require.Empty(t, s.Topics.Messages(msg.TopicName))

	msg.Created = now - 61
	s.loadRetained([]storage.Message{msg})
	require.Empty(t, s.Topics.Messages(msg.TopicName))
}

type dropHook struct {
	HookBase
	dropped uint16
}

func (h *dropHook) ID() string                                { return "drop-hook" }
func (h *dropHook) Provides(b byte) bool                      { return b == OnQosDropped }
func (h *dropHook) OnQosDropped(_ *Client, pk packets.Packet) { h.dropped = pk.PacketID }

func TestFullOutboundQueueRollsBackInflight(t *testing.T) {
	s := newServer()
	defer s.Close()
	h := new(dropHook)
	require.NoError(t, s.AddHook(h, nil))
	r, w := net.Pipe()
	defer r.Close()
	defer w.Close()
	cl := s.NewClient(r, "test", "car", false)
	cl.State.outbound = make(chan *packets.Packet)
	cl.State.Inflight.ResetSendQuota(1)
	pk := *packets.TPacketData[packets.Publish].Get(packets.TPublishQos1).Packet
	out, err := s.publishToClient(cl, packets.Subscription{Qos: 1}, pk)
	require.ErrorIs(t, err, packets.ErrPendingClientWritesExceeded)
	require.Zero(t, cl.State.Inflight.Len())
	require.Zero(t, s.Info.Inflight)
	require.Equal(t, out.PacketID, h.dropped)
	require.Equal(t, int32(1), cl.State.Inflight.sendQuota)
}

func TestRetainedReplacementSurvivesConcurrentExpiry(t *testing.T) {
	s := newServer()
	defer s.Close()
	cl := s.NewClient(nil, "test", "car", false)
	pk := packets.Packet{TopicName: "retained", Payload: []byte("old"), Created: 1, FixedHeader: packets.FixedHeader{Retain: true}}
	s.retainMessage(cl, pk)
	checked, resume, done := make(chan struct{}), make(chan struct{}), make(chan bool)
	go func() {
		done <- s.DeleteRetained("retained", func(current packets.Packet) bool {
			close(checked)
			<-resume
			return current.Created == 1
		})
	}()
	<-checked
	replaced := make(chan struct{})
	go func() {
		pk.Created = 2
		pk.Payload = []byte("new")
		s.retainMessage(cl, pk)
		close(replaced)
	}()
	close(resume)
	require.True(t, <-done)
	<-replaced
	current, ok := s.Topics.Retained.Get(pk.TopicName)
	require.True(t, ok)
	require.Equal(t, []byte("new"), current.Payload)
	require.False(t, s.DeleteRetained(pk.TopicName, func(p packets.Packet) bool { return p.Created == 1 }))
}

// testPeer is the remote end of a client connection. It reuses Client to encode
// and decode packets, and reads only when a test asks it to.
type testPeer struct {
	*Client
	t    *testing.T
	done chan error // the result of EstablishConnection
}

// newPeerServer returns a server which closes after the test's peers have closed.
func newPeerServer(t *testing.T) *Server {
	s := newServer()
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func dialPeer(t *testing.T, s *Server, version byte) *testPeer {
	local, remote := net.Pipe()
	p := &testPeer{Client: New(&Options{Logger: logger}).NewClient(remote, "peer", "peer", false), t: t, done: make(chan error, 1)}
	p.Properties.ProtocolVersion = version
	t.Cleanup(func() { p.Stop(nil) })
	go func() { p.done <- s.EstablishConnection("test", local) }()
	return p
}

func connectPacket(id string, change func(*packets.Packet)) packets.Packet {
	pk := packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Connect},
		Connect:     packets.ConnectParams{ProtocolName: []byte("MQTT"), ClientIdentifier: id},
	}
	if change != nil {
		change(&pk)
	}
	return pk
}

// connectPeer attaches a client with this ID and returns its remote end.
func connectPeer(t *testing.T, s *Server, version byte, id string, change func(*packets.Packet)) *testPeer {
	p := dialPeer(t, s, version)
	p.send(connectPacket(id, change))
	ack := p.read()
	require.Equal(t, packets.Connack, ack.FixedHeader.Type)
	require.Zero(t, ack.ReasonCode)
	return p
}

func (p *testPeer) send(pk packets.Packet) {
	require.NoError(p.t, p.Net.Conn.SetWriteDeadline(time.Now().Add(5*time.Second)))
	require.NoError(p.t, p.WritePacket(pk))
}

func (p *testPeer) read() packets.Packet {
	require.NoError(p.t, p.Net.Conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	fh := new(packets.FixedHeader)
	require.NoError(p.t, p.ReadFixedHeader(fh))
	pk, err := p.ReadPacket(fh)
	require.NoError(p.t, err)
	return pk
}

// drain reads until the server closes the connection.
func (p *testPeer) drain() { _, _ = io.Copy(io.Discard, p.Net.bconn) }

func (p *testPeer) ping() {
	p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
	require.Equal(p.t, packets.Pingresp, p.read().FixedHeader.Type)
}

func (p *testPeer) puback(id uint16) {
	p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: id})
}

func within(t *testing.T, limit time.Duration, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(limit):
		require.FailNow(t, what+" did not finish in time")
	}
}

func waitErr(t *testing.T, done chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the connection did not end")
		return nil
	}
}

// sessionHook records the session callbacks of each connection.
type sessionHook struct {
	HookBase
	sync.Mutex
	established []*Client
	ended       map[*Client]int
	causes      []error
	wills       int
	expired     int
}

func addSessionHook(t *testing.T, s *Server) *sessionHook {
	h := &sessionHook{ended: map[*Client]int{}}
	require.NoError(t, s.AddHook(h, nil))
	return h
}

func (h *sessionHook) ID() string { return "session-hook" }

func (h *sessionHook) Provides(b byte) bool {
	return b == OnSessionEstablish || b == OnDisconnect || b == OnWillSent || b == OnClientExpired
}

func (h *sessionHook) OnSessionEstablish(cl *Client, _ packets.Packet) {
	h.Lock()
	defer h.Unlock()
	h.established = append(h.established, cl)
}

func (h *sessionHook) OnDisconnect(cl *Client, err error, _ bool) {
	h.Lock()
	defer h.Unlock()
	h.ended[cl]++
	h.causes = append(h.causes, err)
}

func (h *sessionHook) OnWillSent(*Client, packets.Packet) {
	h.Lock()
	defer h.Unlock()
	h.wills++
}

func (h *sessionHook) OnClientExpired(*Client) {
	h.Lock()
	defer h.Unlock()
	h.expired++
}

func (h *sessionHook) willsSent() int {
	h.Lock()
	defer h.Unlock()
	return h.wills
}

// requireEndedOnce checks that every connection which reached OnSessionEstablish
// got exactly one OnDisconnect.
func (h *sessionHook) requireEndedOnce(t *testing.T, connections int) {
	t.Helper()
	h.Lock()
	defer h.Unlock()
	require.Len(t, h.established, connections)
	require.Len(t, h.ended, connections)
	for _, cl := range h.established {
		require.Equal(t, 1, h.ended[cl])
	}
}

func withWill(clean bool, delay, expiry uint32) func(*packets.Packet) {
	return func(pk *packets.Packet) {
		pk.Connect.Clean = clean
		pk.Connect.WillFlag = true
		pk.Connect.WillTopic = "status"
		pk.Connect.WillPayload = []byte("offline")
		pk.Connect.WillProperties.WillDelayInterval = delay
		pk.Properties.SessionExpiryInterval = expiry
		pk.Properties.SessionExpiryIntervalFlag = expiry > 0
	}
}

// stallPeer subscribes a client that then stops reading, and waits until the
// server is blocked while writing to it.
func stallPeer(t *testing.T, s *Server, id string, qos byte) *Client {
	connectPeer(t, s, 5, id, nil)
	cl, ok := s.Clients.Get(id)
	require.True(t, ok)
	s.Topics.Subscribe(id, packets.Subscription{Filter: "stall/" + id, Qos: qos})
	s.publishToSubscribers(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: qos}, TopicName: "stall/" + id})
	require.Eventually(t, func() bool {
		if cl.TryLock() {
			cl.Unlock()
			return false
		}
		return true
	}, 5*time.Second, time.Millisecond)
	return cl
}

func TestStalledClientDoesNotBlockItsSessionStripe(t *testing.T) {
	s := newPeerServer(t)
	stalled := stallPeer(t, s, "car", 0)

	other := ""
	for i := 0; other == ""; i++ {
		if id := "truck" + strconv.Itoa(i); s.sessionLock(id) == s.sessionLock("car") {
			other = id
		}
	}
	within(t, 4*time.Second, "takeover", func() { connectPeer(t, s, 5, "car", nil) })
	within(t, 4*time.Second, "unrelated connect", func() { connectPeer(t, s, 5, other, nil) })
	within(t, 4*time.Second, "expiry sweep", func() { s.clearExpiredClients(time.Now().Unix()) })
	require.True(t, stalled.Closed())
	require.ErrorIs(t, stalled.StopCause(), packets.ErrSessionTakenOver)
}

func TestStalledSubscriberDoesNotBlockPublishers(t *testing.T) {
	s := newPeerServer(t)
	stallPeer(t, s, "car", 1)
	within(t, time.Second/2, "publish", func() {
		s.publishToSubscribers(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, TopicName: "stall/car"})
	})
}

func TestGetByListenerWhileClientsLeave(t *testing.T) {
	clients := NewClients()
	done := make(chan error, 2)
	repeat := func(fn func()) {
		for i := 0; i < 200_000; i++ {
			fn()
		}
		done <- nil
	}
	go repeat(func() { clients.GetByListener("tcp") })
	go repeat(func() { clients.Delete("car") })
	require.NoError(t, waitErr(t, done))
	require.NoError(t, waitErr(t, done))
}

func TestCloseWithStalledClients(t *testing.T) {
	s := newServer()
	require.NoError(t, s.AddListener(listeners.NewMockListener("test", "")))
	require.NoError(t, s.Serve())
	for i := 0; i < 5; i++ {
		stallPeer(t, s, "car"+strconv.Itoa(i), 0)
	}
	within(t, 3*time.Second, "Close", func() { _ = s.Close() })
}

func TestPassiveDisconnectKeepsConnectionUsable(t *testing.T) {
	s := newPeerServer(t)
	s.Options.Capabilities.Compatibilities.PassiveClientDisconnect = true
	p := connectPeer(t, s, 5, "car", nil)
	cl, _ := s.Clients.Get("car")
	go func() { _ = s.DisconnectClient(cl, packets.ErrAdministrativeAction) }()
	require.Equal(t, packets.Disconnect, p.read().FixedHeader.Type)
	time.Sleep(disconnectTimeout + 100*time.Millisecond)
	require.False(t, cl.Closed())
	p.ping()
}

func TestDisconnectIsFlushedWithQueuedMessages(t *testing.T) {
	s := newPeerServer(t)
	local, remote := net.Pipe()
	defer remote.Close()
	cl := s.NewClient(local, "test", "car", false) // without a write loop, so the queue stays full
	cl.State.outbound <- &packets.Packet{}
	go func() { _ = s.DisconnectClient(cl, packets.CodeDisconnect) }()
	buf, err := io.ReadAll(remote)
	require.NoError(t, err)
	require.Equal(t, packets.TPacketData[packets.Disconnect].Get(packets.TDisconnect).RawBytes, buf)
}

// deadlineConn records deadlines and shortens them for tests.
type deadlineConn struct {
	net.Conn
	sync.Mutex
	limit time.Duration
	set   []time.Duration // zero means cleared
}

func (c *deadlineConn) SetDeadline(at time.Time) error {
	c.Lock()
	defer c.Unlock()
	if at.IsZero() {
		c.set = append(c.set, 0)
		return c.Conn.SetDeadline(at)
	}
	c.set = append(c.set, time.Until(at))
	return c.Conn.SetDeadline(time.Now().Add(c.limit))
}

func TestConnectDeadline(t *testing.T) {
	s := newPeerServer(t)

	local, remote := net.Pipe()
	defer remote.Close()
	silent := &deadlineConn{Conn: local, limit: 10 * time.Millisecond}
	done := make(chan error, 1)
	go func() { done <- s.EstablishConnection("test", silent) }()
	require.ErrorIs(t, waitErr(t, done), os.ErrDeadlineExceeded)
	require.Len(t, silent.set, 1)
	require.InDelta(t, connectTimeout, silent.set[0], float64(time.Second))

	// Keepalive 0 means no deadline once the client has connected.
	local, remote = net.Pipe()
	conn := &deadlineConn{Conn: local, limit: time.Minute}
	go func() { done <- s.EstablishConnection("test", conn) }()
	p := &testPeer{Client: s.NewClient(remote, "peer", "peer", false), t: t}
	defer p.Stop(nil)
	p.send(connectPacket("car", func(pk *packets.Packet) { pk.Connect.Clean = true }))
	require.Equal(t, packets.Connack, p.read().FixedHeader.Type)
	p.ping()
	conn.Lock()
	defer conn.Unlock()
	require.Zero(t, conn.set[len(conn.set)-1])
}

func TestRefusalKeepsConnectDeadline(t *testing.T) {
	refusing := newPeerServer(t)
	require.NoError(t, refusing.AddHook(&refuseHook{connect: packets.ErrServerBusy}, nil))
	for _, s := range []*Server{refusing, New(&Options{Logger: logger})} { // the second has no hook which accepts clients
		local, remote := net.Pipe()
		conn := &deadlineConn{Conn: local, limit: 50 * time.Millisecond}
		done := make(chan error, 1)
		go func() { done <- s.EstablishConnection("test", conn) }()
		p := &testPeer{Client: s.NewClient(remote, "peer", "peer", false), t: t}
		p.send(connectPacket("car", nil)) // keepalive 0, and never reads the CONNACK
		require.Error(t, waitErr(t, done))
		require.NotContains(t, conn.set, time.Duration(0))
		p.Stop(nil)
	}
}

// slowHook takes longer than the connect deadline and then refuses the client.
type slowHook struct{ HookBase }

func (*slowHook) ID() string           { return "slow" }
func (*slowHook) Provides(b byte) bool { return b == OnConnect }
func (*slowHook) OnConnect(*Client, packets.Packet) error {
	time.Sleep(150 * time.Millisecond)
	return packets.ErrServerBusy
}

func TestRefusalAfterSlowHookIsSent(t *testing.T) {
	s := newPeerServer(t)
	require.NoError(t, s.AddHook(&slowHook{}, nil))
	local, remote := net.Pipe()
	go func() { _ = s.EstablishConnection("test", &deadlineConn{Conn: local, limit: 100 * time.Millisecond}) }()
	p := &testPeer{Client: s.NewClient(remote, "peer", "peer", false), t: t}
	defer p.Stop(nil)
	p.Properties.ProtocolVersion = 5
	p.send(connectPacket("car", nil))
	require.Equal(t, packets.ErrServerBusy.Code, p.read().ReasonCode)
}

func TestCloseEndsConnectionsWithoutConnect(t *testing.T) {
	dialTCP := func(address string) (net.Conn, error) { return net.Dial("tcp", address) }
	netListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	probe, err := net.Listen("tcp", "127.0.0.1:0") // the websocket listener doesn't report the port it gets
	require.NoError(t, err)
	freeAddress := probe.Addr().String()
	require.NoError(t, probe.Close())
	noCertificate := &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		return nil, errTestHook // the test never starts a handshake
	}}
	dir, err := os.MkdirTemp("", "mqtt") // t.TempDir can exceed the socket path limit
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	tt := map[string]struct {
		listener listeners.Listener
		dial     func(address string) (net.Conn, error)
	}{
		"tcp": {listeners.NewTCP(listeners.Config{ID: "l", Address: "127.0.0.1:0"}), dialTCP},
		"tls": {listeners.NewTCP(listeners.Config{ID: "l", Address: "127.0.0.1:0", TLSConfig: noCertificate}), dialTCP},
		"net": {listeners.NewNet("l", netListener), dialTCP},
		"unix": {listeners.NewUnixSock(listeners.Config{ID: "l", Address: filepath.Join(dir, "s")}), func(address string) (net.Conn, error) {
			return net.Dial("unix", address)
		}},
		"ws": {listeners.NewWebsocket(listeners.Config{ID: "l", Address: freeAddress}), func(address string) (net.Conn, error) {
			c, _, err := websocket.DefaultDialer.Dial("ws://"+address, nil)
			if err != nil {
				return nil, err
			}
			return c.UnderlyingConn(), nil
		}},
	}
	for name, tx := range tt {
		t.Run(name, func(t *testing.T) {
			s := newServer()
			require.NoError(t, s.AddListener(tx.listener))
			require.NoError(t, s.Serve())
			var conn net.Conn
			require.Eventually(t, func() bool {
				c, err := tx.dial(tx.listener.Address())
				conn = c
				return err == nil
			}, 5*time.Second, 10*time.Millisecond)
			defer conn.Close()
			require.Eventually(t, func() bool {
				s.connectingLock.Lock()
				defer s.connectingLock.Unlock()
				return len(s.connecting) == 1
			}, 5*time.Second, time.Millisecond)
			within(t, 3*time.Second, "Close", func() { _ = s.Close() })
			require.ErrorIs(t, s.EstablishConnection("l", conn), packets.ErrServerShuttingDown)
		})
	}
}

func TestWillOnTakeover(t *testing.T) {
	tt := []struct {
		name     string
		version  byte
		clean    bool   // of the new connection
		delay    uint32 // of the old connection
		expiry   uint32
		offline  bool // the old connection is lost before the new one opens
		expected int
	}{
		{name: "v3 resumed", version: 4, expected: 1},
		{name: "v3 clean", version: 4, clean: true, expected: 1},
		{name: "v5 resumed", version: 5, expiry: 30, expected: 1},
		{name: "v5 clean", version: 5, clean: true, expiry: 30, expected: 1},
		{name: "v5 delayed, resumed", version: 5, delay: 10, expiry: 30},
		{name: "v5 delayed, clean", version: 5, clean: true, delay: 10, expiry: 30, expected: 1},
		{name: "v5 delayed, no session expiry", version: 5, delay: 10, expected: 1},
		{name: "v5 delayed, offline, resumed", version: 5, delay: 10, expiry: 30, offline: true},
		{name: "v5 delayed, offline, clean", version: 5, clean: true, delay: 10, expiry: 30, offline: true, expected: 1},
	}
	for _, tx := range tt {
		t.Run(tx.name, func(t *testing.T) {
			s := newPeerServer(t)
			h := addSessionHook(t, s)
			watcher := connectPeer(t, s, 4, "watcher", nil)
			s.Topics.Subscribe("watcher", packets.Subscription{Filter: "status"})

			first := connectPeer(t, s, tx.version, "car", withWill(false, tx.delay, tx.expiry))
			if tx.offline {
				first.Stop(nil)
				waitErr(t, first.done)
				require.Zero(t, h.willsSent())
			} else {
				go first.drain()
			}
			connectPeer(t, s, tx.version, "car", func(pk *packets.Packet) { pk.Connect.Clean = tx.clean })
			if !tx.offline {
				waitErr(t, first.done)
			}
			s.sendDelayedLWT(time.Now().Unix() + 60)
			require.Equal(t, tx.expected, h.willsSent())
			if tx.expected > 0 {
				require.Equal(t, "offline", string(watcher.read().Payload))
			}
			h.Lock()
			defer h.Unlock()
			require.Equal(t, 1, h.ended[h.established[1]])
		})
	}
}

func TestWillAfterDisconnect(t *testing.T) {
	s := newPeerServer(t)
	h := addSessionHook(t, s)
	p := connectPeer(t, s, 5, "car", withWill(false, 0, 30))
	go p.drain()
	cl, _ := s.Clients.Get("car")
	_ = s.DisconnectClient(cl, packets.ErrNotAuthorized)
	waitErr(t, p.done)
	require.Equal(t, 1, h.willsSent())

	p = connectPeer(t, s, 5, "car", withWill(false, 0, 30))
	p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Disconnect}})
	require.NoError(t, waitErr(t, p.done))
	require.Equal(t, 1, h.willsSent())
	require.NoError(t, h.causes[1])
	h.requireEndedOnce(t, 2)
}

func TestDiscardSession(t *testing.T) {
	for _, disconnectFirst := range []bool{true, false} {
		s := newPeerServer(t)
		h := addSessionHook(t, s)
		const connections = 100
		for i := 0; i < connections; i++ { // the reader and the discard race for the session lock
			p := connectPeer(t, s, 5, "car", withWill(false, 0, 30))
			go p.drain()
			cl, _ := s.Clients.Get("car")
			if disconnectFirst {
				_ = s.DisconnectClient(cl, packets.ErrAdministrativeAction)
			}
			s.DiscardSession(cl)
			waitErr(t, p.done)
			require.True(t, cl.Closed())
			require.Zero(t, s.Clients.Len())
		}
		require.Zero(t, h.willsSent())
		require.Equal(t, connections, h.expired)
		h.requireEndedOnce(t, connections)

		// A late discard must not touch the connection that replaced the client.
		p := connectPeer(t, s, 5, "car", nil)
		s.DiscardSession(h.established[0])
		p.ping()
		require.Equal(t, 1, s.Clients.Len())
	}
}

func TestOnDisconnectWhenReplacedBeforeEstablished(t *testing.T) {
	s := newPeerServer(t)
	h := addSessionHook(t, s)
	first := dialPeer(t, s, 5)
	first.send(connectPacket("car", nil)) // never reads its CONNACK
	require.Eventually(t, func() bool { return s.Clients.Len() == 1 }, 5*time.Second, time.Millisecond)
	second := connectPeer(t, s, 5, "car", nil)
	waitErr(t, first.done)
	second.Stop(nil)
	waitErr(t, second.done)
	h.requireEndedOnce(t, 2)
}

func TestOnDisconnectAfterFailedConnack(t *testing.T) {
	s := newPeerServer(t)
	h := addSessionHook(t, s)
	p := dialPeer(t, s, 4)
	p.send(connectPacket("car", func(pk *packets.Packet) { pk.Connect.Clean = true }))
	p.Stop(nil)
	require.Error(t, waitErr(t, p.done))
	h.requireEndedOnce(t, 1)
	require.Zero(t, s.Clients.Len())
}

func TestConcurrentTakeovers(t *testing.T) {
	s := newPeerServer(t)
	h := addSessionHook(t, s)
	const connections = 50
	peers := make([]*testPeer, connections)
	for i := range peers {
		peers[i] = dialPeer(t, s, 5)
		go func(p *testPeer) {
			if p.WritePacket(connectPacket("car", withWill(false, 0, 30))) == nil {
				p.drain()
			}
		}(peers[i])
	}
	require.Eventually(t, func() bool {
		h.Lock()
		defer h.Unlock()
		return len(h.ended) == connections-1
	}, 10*time.Second, time.Millisecond)
	require.Equal(t, 1, s.Clients.Len())
	cl, _ := s.Clients.Get("car")
	require.False(t, cl.Closed())
	require.Equal(t, connections-1, h.willsSent())
	cl.Stop(nil)
	for _, p := range peers {
		waitErr(t, p.done)
	}
	h.requireEndedOnce(t, connections)
}

func publishQos1(s *Server, topic string) {
	s.publishToSubscribers(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, TopicName: topic})
}

// connectOneAtATime connects a client that accepts one unacknowledged message.
func connectOneAtATime(t *testing.T, s *Server) (*testPeer, *Client) {
	s.Options.Capabilities.ReceiveMaximum = 10
	p := connectPeer(t, s, 5, "car", func(pk *packets.Packet) {
		pk.Properties.ReceiveMaximum = 1
		pk.Properties.SessionExpiryInterval = 30
		pk.Properties.SessionExpiryIntervalFlag = true
	})
	cl, ok := s.Clients.Get("car")
	require.True(t, ok)
	return p, cl
}

func TestDelayedPublishKeepsSendQuota(t *testing.T) {
	s := newPeerServer(t)
	p, cl := connectOneAtATime(t, s)
	s.Topics.Subscribe("car", packets.Subscription{Filter: "#", Qos: 1})
	const messages = 4
	for i := 0; i < messages; i++ {
		publishQos1(s, "m")
	}
	for i := 0; i < messages; i++ {
		pk := p.read()
		require.Equal(t, packets.Publish, pk.FixedHeader.Type)
		require.Equal(t, messages-i, cl.State.Inflight.Len()) // stays inflight until acknowledged
		p.puback(pk.PacketID)
	}
	p.ping()
	require.Zero(t, cl.State.Inflight.Len())
	require.Zero(t, atomic.LoadInt64(&s.Info.Inflight))
	require.Equal(t, int32(1), atomic.LoadInt32(&cl.State.Inflight.sendQuota))

	publishQos1(s, "last")
	require.Equal(t, "last", p.read().TopicName)
}

func TestReconnectKeepsReceiveMaximum(t *testing.T) {
	s := newPeerServer(t)
	p, cl := connectOneAtATime(t, s)
	sub := packets.Subscription{Filter: "#", Qos: 1}
	s.Topics.Subscribe("car", sub)
	cl.State.Subscriptions.Add(sub.Filter, sub)
	publishQos1(s, "sent")
	first := p.read()
	publishQos1(s, "waiting")
	p.Stop(nil)
	waitErr(t, p.done)

	p, cl = connectOneAtATime(t, s)
	resent := p.read()
	require.Equal(t, first.PacketID, resent.PacketID)
	require.True(t, resent.FixedHeader.Dup)
	p.ping() // nothing else arrives before the acknowledgement
	p.puback(resent.PacketID)
	waiting := p.read()
	require.Equal(t, "waiting", waiting.TopicName)
	require.False(t, waiting.FixedHeader.Dup)
	p.puback(waiting.PacketID)
	p.ping()
	require.Zero(t, cl.State.Inflight.Len())
}

func TestDroppedPublishRestoresOnlyItsOwnSendQuota(t *testing.T) {
	s := New(&Options{Logger: logger})
	defer s.Close()
	require.NoError(t, s.AddHook(new(DenyHook), nil))
	cl := s.NewClient(nil, "test", "car", false)
	inflight := cl.State.Inflight
	pk := packets.Packet{ProtocolVersion: 5, FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2}, PacketID: 1}
	inflight.ResetSendQuota(2)
	inflight.DecreaseSendQuota()

	pk.Expiry = -1 // still waiting for quota
	inflight.Set(pk)
	require.False(t, cl.canReplay(pk))
	require.Equal(t, int32(1), inflight.sendQuota)

	pk.Expiry = 1 // sent
	inflight.Set(pk)
	require.False(t, cl.canReplay(pk))
	require.Equal(t, int32(2), inflight.sendQuota)

	inflight.DecreaseSendQuota()
	inflight.Set(pk)
	require.Len(t, cl.ClearExpiredInflights(2, 0), 1)
	require.Equal(t, int32(2), inflight.sendQuota)

	inflight.DecreaseSendQuota()
	inflight.Set(pk)
	require.NoError(t, s.processPubrec(cl, packets.Packet{PacketID: 1, ReasonCode: packets.ErrNotAuthorized.Code}))
	require.Equal(t, int32(2), inflight.sendQuota)
}

// refuseHook refuses connections, publishes, or writes to one topic.
type refuseHook struct {
	HookBase
	connect, publish error
	denied           atomic.Value
}

func (h *refuseHook) ID() string { return "refuse-hook" }

func (h *refuseHook) Provides(b byte) bool {
	return b == OnConnect || b == OnPublish || b == OnConnectAuthenticate || b == OnACLCheck
}

func (h *refuseHook) OnConnect(*Client, packets.Packet) error { return h.connect }

func (h *refuseHook) OnConnectAuthenticate(*Client, packets.Packet) bool { return true }

func (h *refuseHook) OnACLCheck(_ *Client, topic string, write bool) bool {
	return !write || h.denied.Load() != topic
}

func (h *refuseHook) OnPublish(_ *Client, pk packets.Packet) (packets.Packet, error) {
	return pk, h.publish
}

func TestRefusedPublishIsNotDelivered(t *testing.T) {
	for _, refusal := range []error{packets.ErrNotAuthorized, fmt.Errorf("policy: %w", packets.ErrNotAuthorized)} {
		for _, version := range []byte{4, 5} {
			for qos := byte(0); qos <= 2; qos++ {
				t.Run(fmt.Sprintf("%v v%d qos %d", refusal, version, qos), func(t *testing.T) {
					s := newPeerServer(t)
					s.Options.Capabilities.ReceiveMaximum = 10
					require.NoError(t, s.AddHook(&refuseHook{publish: refusal}, nil))
					watcher := connectPeer(t, s, 5, "watcher", nil)
					s.Topics.Subscribe("watcher", packets.Subscription{Filter: "refused"})
					p := connectPeer(t, s, version, "car", nil)
					pk := packets.Packet{
						FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: qos, Retain: true},
						TopicName:   "refused",
						Payload:     []byte("x"),
					}
					if qos > 0 {
						pk.PacketID = 7
					}
					p.send(pk)

					if qos > 0 {
						ack := p.read()
						require.Equal(t, map[byte]byte{1: packets.Puback, 2: packets.Pubrec}[qos], ack.FixedHeader.Type)
						require.Equal(t, map[byte]byte{4: 0, 5: packets.ErrNotAuthorized.Code}[version], ack.ReasonCode)
					}
					if qos == 2 && version == 4 {
						p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrel, Qos: 1}, PacketID: 7})
						require.Equal(t, packets.Pubcomp, p.read().FixedHeader.Type)
					}
					p.ping() // the connection stays open
					watcher.ping()
					require.Empty(t, s.Topics.Messages("refused"))
					require.Zero(t, atomic.LoadInt64(&s.Info.Inflight))
				})
			}
		}
	}
}

func TestTopicAliasIsResolvedBeforeAuthorization(t *testing.T) {
	s := New(&Options{Logger: logger})
	t.Cleanup(func() { _ = s.Close() })
	hook := new(refuseHook)
	require.NoError(t, s.AddHook(hook, nil))
	p := connectPeer(t, s, 5, "car", nil)
	publish := func(topic, payload string) byte {
		p.send(packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
			PacketID:    1,
			TopicName:   topic,
			Payload:     []byte(payload),
			Properties:  packets.Properties{TopicAlias: 1, TopicAliasFlag: true},
		})
		return p.read().ReasonCode
	}
	retained := func(topic string) string {
		pk, _ := s.Topics.Retained.Get(topic)
		return string(pk.Payload)
	}

	require.Less(t, publish("open", "1"), packets.ErrUnspecifiedError.Code)
	require.Less(t, publish("", "2"), packets.ErrUnspecifiedError.Code)
	require.Equal(t, "2", retained("open"))

	hook.denied.Store("open")
	require.Equal(t, packets.ErrNotAuthorized.Code, publish("", "3"))
	require.Equal(t, "2", retained("open"))

	// A refused publish still moves the alias, or the next one would reach the old topic.
	hook.denied.Store("secret")
	require.Equal(t, packets.ErrNotAuthorized.Code, publish("secret", "4"))
	require.Equal(t, packets.ErrNotAuthorized.Code, publish("", "5"))
	require.Equal(t, "2", retained("open"))
	hook.denied.Store("")
	require.Less(t, publish("", "6"), packets.ErrUnspecifiedError.Code)
	require.Equal(t, "6", retained("secret"))
}

func TestInvalidTopicAliasDisconnects(t *testing.T) {
	tt := []struct {
		name     string
		topic    string
		alias    uint16
		expected packets.Code
	}{
		{"unknown", "", 1, packets.ErrProtocolViolationNoTopic},
		{"above the maximum", "open", 6, packets.ErrTopicAliasInvalid},
		{"zero", "open", 0, packets.ErrTopicAliasInvalid},
	}
	for _, tx := range tt {
		t.Run(tx.name, func(t *testing.T) {
			s := newPeerServer(t)
			s.Options.Capabilities.TopicAliasMaximum = 5
			cl := s.NewClient(nil, "test", "car", false)
			cl.Properties.ProtocolVersion = 5
			err := s.receivePacket(cl, packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Publish},
				TopicName:   tx.topic,
				Properties:  packets.Properties{TopicAlias: tx.alias, TopicAliasFlag: true},
			})
			require.Equal(t, tx.expected, err)
			require.Equal(t, tx.expected, cl.StopCause())
		})
	}
}

func TestOnConnectErrorSendsConnack(t *testing.T) {
	const none = 0xFF
	tt := []struct {
		err    error
		v3, v5 byte
	}{
		{packets.ErrTopicNameInvalid, 5, 0x90},
		{fmt.Errorf("will: %w", packets.ErrTopicNameInvalid), 5, 0x90},
		{packets.ErrServerUnavailable, 3, 0x88},
		{packets.ErrServerBusy, 3, 0x89},
		{packets.ErrClientIdentifierNotValid, 2, 0x85},
		{packets.Err3NotAuthorized, 5, none},
		{packets.CodeSuccess, none, none},
		{errTestHook, none, none},
	}
	for _, tx := range tt {
		for version, expected := range map[byte]byte{4: tx.v3, 5: tx.v5} {
			t.Run(fmt.Sprintf("%v v%d", tx.err, version), func(t *testing.T) {
				s := newPeerServer(t)
				require.NoError(t, s.AddHook(&refuseHook{connect: tx.err}, nil))
				p := dialPeer(t, s, version)
				p.send(connectPacket("car", nil))
				if expected != none {
					ack := p.read()
					require.Equal(t, packets.Connack, ack.FixedHeader.Type)
					require.Equal(t, expected, ack.ReasonCode)
				}
				rest, err := io.ReadAll(p.Net.bconn)
				require.NoError(t, err)
				require.Empty(t, rest)
				require.ErrorIs(t, waitErr(t, p.done), tx.err)
			})
		}
	}
}

func TestSessionExpiryInDisconnectIsLimited(t *testing.T) {
	for requested, expected := range map[uint32]uint32{40: 40, 4294967295: 60} {
		s := newPeerServer(t)
		s.Options.Capabilities.MaximumSessionExpiryInterval = 60
		cl := s.NewClient(nil, "test", "car", false)
		cl.Properties.ProtocolVersion = 5
		cl.Properties.Props.SessionExpiryInterval = 30
		require.NoError(t, s.processDisconnect(cl, packets.Packet{
			Properties: packets.Properties{SessionExpiryInterval: requested, SessionExpiryIntervalFlag: true},
		}))
		require.Equal(t, expected, cl.Properties.Props.SessionExpiryInterval)
	}
}

func (p *testPeer) publishQos2(id uint16) packets.Packet {
	p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2}, PacketID: id, TopicName: "up"})
	return p.read()
}

func (p *testPeer) pubrel(id uint16) packets.Packet {
	p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrel, Qos: 1}, PacketID: id})
	return p.read()
}

func TestOnlyOutboundMessagesRestoreSendQuota(t *testing.T) {
	s := newPeerServer(t)
	p, _ := connectOneAtATime(t, s)
	s.Topics.Subscribe("car", packets.Subscription{Filter: "down", Qos: 1})
	publishQos1(s, "down")
	first := p.read()
	publishQos1(s, "down")

	require.Equal(t, packets.Pubrec, p.publishQos2(100).FixedHeader.Type)
	require.Equal(t, packets.Pubcomp, p.pubrel(100).FixedHeader.Type)
	p.ping() // the second message still waits
	p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubcomp}, PacketID: 200})
	p.ping()

	p.puback(first.PacketID)
	require.Equal(t, packets.Publish, p.read().FixedHeader.Type)
}

// qosHook records which inflight messages a storage hook would hold.
type qosHook struct {
	HookBase
	sync.Mutex
	publishing func(packets.Packet)
	stored     map[uint16]string
}

func (h *qosHook) ID() string { return "qos-hook" }

func (h *qosHook) Provides(b byte) bool {
	return b == OnQosPublish || b == OnQosComplete || b == OnQosDropped
}

func (h *qosHook) OnQosPublish(_ *Client, pk packets.Packet, _ int64, _ int) {
	if h.publishing != nil {
		h.publishing(pk)
	}
	h.Lock()
	defer h.Unlock()
	h.stored[pk.PacketID] = pk.TopicName
}

func (h *qosHook) OnQosComplete(_ *Client, pk packets.Packet) {
	h.Lock()
	defer h.Unlock()
	delete(h.stored, pk.PacketID)
}

func (h *qosHook) OnQosDropped(cl *Client, pk packets.Packet) { h.OnQosComplete(cl, pk) }

func (h *qosHook) topic(id uint16) string {
	h.Lock()
	defer h.Unlock()
	return h.stored[id]
}

func TestAcknowledgementWhileNextPublishIsStored(t *testing.T) {
	s := newPeerServer(t)
	h := &qosHook{stored: map[uint16]string{}}
	require.NoError(t, s.AddHook(h, nil))
	p, _ := connectOneAtATime(t, s)
	s.Topics.Subscribe("car", packets.Subscription{Filter: "#", Qos: 1})
	publishQos1(s, "first")
	first := p.read()
	h.publishing = func(packets.Packet) {
		p.puback(first.PacketID)
		p.ping()
		time.Sleep(20 * time.Millisecond) // until the server is done with the ping as well
	}
	publishQos1(s, "second")
	require.Equal(t, "second", p.read().TopicName)
}

// A client can guess the next packet ID and acknowledge a publish before it is sent.
func TestPubrecBeforePublishIsSent(t *testing.T) {
	s := newPeerServer(t)
	h := &qosHook{stored: map[uint16]string{}}
	require.NoError(t, s.AddHook(h, nil))
	p, cl := connectOneAtATime(t, s)
	s.Topics.Subscribe("car", packets.Subscription{Filter: "#", Qos: 2})
	publishQos1(s, "first")
	first := p.read()
	h.publishing = func(pk packets.Packet) {
		p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrec}, PacketID: pk.PacketID})
		require.Equal(t, packets.Pubrel, p.read().FixedHeader.Type)
	}
	s.publishToSubscribers(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2}, TopicName: "second"})
	h.publishing = nil
	_, waiting := cl.State.Inflight.NextImmediate()
	require.False(t, waiting)

	p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubcomp}, PacketID: first.PacketID + 1})
	p.ping()
	require.False(t, cl.State.Inflight.hasSendQuota()) // the first message still uses the only quota
	p.puback(first.PacketID)
	p.ping()
	publishQos1(s, "third")
	require.Equal(t, "third", p.read().TopicName)
}

func TestReceivedMessagesKeepReceiveQuota(t *testing.T) {
	s := newPeerServer(t)
	s.Options.Capabilities.ReceiveMaximum = 1
	p := connectPeer(t, s, 5, "car", nil)
	s.Topics.Subscribe("car", packets.Subscription{Filter: "down", Qos: 2})
	s.publishToSubscribers(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2}, TopicName: "down"})
	p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrec}, PacketID: p.read().PacketID})
	require.Equal(t, packets.Pubrel, p.read().FixedHeader.Type)
	require.Zero(t, p.publishQos2(1).ReasonCode) // before the PUBCOMP
}

func TestPubrelKeepsOutboundMessage(t *testing.T) {
	for _, reason := range []byte{0, packets.ErrPacketIdentifierNotFound.Code} {
		s := newPeerServer(t)
		p, cl := connectOneAtATime(t, s)
		s.Topics.Subscribe("car", packets.Subscription{Filter: "down", Qos: 2})
		s.publishToSubscribers(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2}, TopicName: "down"})
		id := p.read().PacketID

		p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrel, Qos: 1}, PacketID: id, ReasonCode: reason})
		ack := p.read()
		require.Equal(t, packets.Pubcomp, ack.FixedHeader.Type)
		require.Equal(t, packets.ErrPacketIdentifierNotFound.Code, ack.ReasonCode)
		pk, ok := cl.State.Inflight.Get(id)
		require.True(t, ok)
		require.Equal(t, "down", pk.TopicName)
	}
}

func TestDelayedPublishesKeepTheirOrder(t *testing.T) {
	s := newPeerServer(t)
	p, cl := connectOneAtATime(t, s)
	sub := packets.Subscription{Filter: "#", Qos: 1}
	s.Topics.Subscribe("car", sub)
	cl.State.Subscriptions.Add(sub.Filter, sub)
	atomic.StoreUint32(&cl.State.packetID, 65530) // the packet IDs wrap around
	now := time.Now().Unix()
	published := 0
	publish := func(n int) {
		for ; n > 0; n-- {
			// A retained message can be older than the ones queued before it.
			s.publishToSubscribers(packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
				TopicName:   strconv.Itoa(published),
				Created:     now - int64(published%3),
			})
			published++
		}
	}
	received := 0
	receive := func(n int, dup bool) {
		for ; n > 0; n-- {
			pk := p.read()
			require.Equal(t, strconv.Itoa(received), pk.TopicName)
			require.Equal(t, dup, pk.FixedHeader.Dup)
			dup = false
			p.puback(pk.PacketID)
			received++
		}
	}

	publish(20)
	receive(8, false)
	require.Equal(t, "8", p.read().TopicName) // not acknowledged, so it is sent again
	p.Stop(nil)
	waitErr(t, p.done)
	publish(5)
	p, _ = connectOneAtATime(t, s)
	publish(5)
	receive(22, true)
	p.ping()
}

func TestDelayedPublishesKeepTheirOrderUnderLoad(t *testing.T) {
	s := newPeerServer(t)
	s.Options.Capabilities.MaximumClientWritesPending = 4
	p := connectPeer(t, s, 5, "car", func(pk *packets.Packet) { pk.Properties.ReceiveMaximum = 3 })
	s.Topics.Subscribe("car", packets.Subscription{Filter: "#", Qos: 1})
	const messages = 2000
	go func() {
		for i := 0; i < messages; i++ {
			publishQos1(s, strconv.Itoa(i))
		}
	}()
	for i := 0; i < messages; i++ {
		pk := p.read()
		require.Equal(t, strconv.Itoa(i), pk.TopicName)
		p.puback(pk.PacketID)
	}
	p.ping()
	require.Zero(t, atomic.LoadInt64(&s.Info.Inflight))
}

func TestExpiredMessageReleasesDelayedPublish(t *testing.T) {
	s := newPeerServer(t)
	p, cl := connectOneAtATime(t, s)
	s.Topics.Subscribe("car", packets.Subscription{Filter: "#", Qos: 1})
	now := time.Now().Unix()
	s.publishToSubscribers(packets.Packet{
		ProtocolVersion: 5, FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, TopicName: "expires", Expiry: now + 10,
	})
	require.Equal(t, "expires", p.read().TopicName)
	publishQos1(s, "waiting")
	require.Len(t, cl.ClearExpiredInflights(now+11, 0), 1)
	require.Equal(t, "waiting", p.read().TopicName)
}

func TestRestoredMessagesKeepTheirOrder(t *testing.T) {
	s := newServer()
	defer s.Close()
	cl := s.NewClient(nil, "test", "car", false)
	s.Clients.Add(cl)
	var stored []storage.Message
	for _, id := range []uint16{3, 65535, 1, 65534, 2} {
		stored = append(stored, storage.Message{Client: cl.ID, PacketID: id, FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}})
	}
	stored = append(stored, storage.Message{Client: cl.ID, PacketID: 30000, FixedHeader: packets.FixedHeader{Type: packets.Pubrec}})
	s.loadInflight(stored)

	var ids []uint16
	for _, pk := range cl.State.Inflight.GetAll(false) {
		if pk.FixedHeader.Type == packets.Publish {
			ids = append(ids, pk.PacketID)
		}
	}
	require.Equal(t, []uint16{65534, 65535, 1, 2, 3}, ids)
	require.Equal(t, 6, cl.State.Inflight.Len())
	next, err := cl.NextPacketID()
	require.NoError(t, err)
	require.Equal(t, uint32(4), next)
}

func TestClientCanReuseThePacketIDOfAnOutboundMessage(t *testing.T) {
	for _, qos := range []byte{1, 2} {
		t.Run(fmt.Sprintf("qos %d", qos), func(t *testing.T) {
			s := newPeerServer(t)
			h := &qosHook{stored: map[uint16]string{}}
			require.NoError(t, s.AddHook(h, nil))
			watcher := connectPeer(t, s, 5, "watcher", nil)
			s.Topics.Subscribe("watcher", packets.Subscription{Filter: "up"})
			p, cl := connectOneAtATime(t, s)
			s.Topics.Subscribe("car", packets.Subscription{Filter: "down", Qos: 1})
			publishQos1(s, "down")
			id := p.read().PacketID

			p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: id,
				Filters: packets.Subscriptions{{Filter: "other", Qos: 1}}})
			require.Equal(t, []byte{1}, p.read().ReasonCodes)
			p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Unsubscribe, Qos: 1}, PacketID: id,
				Filters: packets.Subscriptions{{Filter: "other"}}})
			require.Equal(t, []byte{0}, p.read().ReasonCodes)

			if qos == 1 {
				p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, PacketID: id, TopicName: "up"})
				require.Equal(t, packets.Puback, p.read().FixedHeader.Type)
			} else {
				require.Zero(t, p.publishQos2(id).ReasonCode)
				require.Zero(t, p.publishQos2(id).ReasonCode) // acknowledged, but not published twice
				p.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, PacketID: id, TopicName: "up"})
				ack := p.read()
				require.Equal(t, packets.Puback, ack.FixedHeader.Type)
				require.Equal(t, packets.ErrPacketIdentifierInUse.Code, ack.ReasonCode)

				p.Stop(nil) // the resumed session still knows both
				waitErr(t, p.done)
				p, cl = connectOneAtATime(t, s)
				require.Equal(t, "down", p.read().TopicName)
				require.Zero(t, p.publishQos2(id).ReasonCode)
				ack = p.pubrel(id)
				require.Equal(t, packets.Pubcomp, ack.FixedHeader.Type)
				require.Zero(t, ack.ReasonCode)
				require.Equal(t, packets.ErrPacketIdentifierNotFound.Code, p.pubrel(id).ReasonCode)
			}
			require.Equal(t, "up", watcher.read().TopicName)
			watcher.ping()

			pk, ok := cl.State.Inflight.Get(id)
			require.True(t, ok)
			require.Equal(t, "down", pk.TopicName)
			require.Equal(t, "down", h.topic(id))
			p.puback(id)
			p.ping()
			require.Zero(t, cl.State.Inflight.Len())
			require.Empty(t, h.topic(id))
			require.Equal(t, int32(1), atomic.LoadInt32(&cl.State.Inflight.sendQuota))
		})
	}
}

func TestInflightKeepsBothMessagesWithOnePacketID(t *testing.T) {
	i := NewInflights()
	require.True(t, i.Set(packets.Packet{PacketID: 7, FixedHeader: packets.FixedHeader{Type: packets.Pubrec}}))
	require.False(t, i.Set(packets.Packet{PacketID: 7, FixedHeader: packets.FixedHeader{Type: packets.Publish}}))
	require.True(t, i.awaitsPubrel(7))
	require.False(t, i.deleteInbound(7)) // only the publish has an entry
	require.False(t, i.awaitsPubrel(7))
	require.True(t, i.deleteOutbound(7))
}

// connectHook holds connections in OnConnect until enough of them have arrived.
type connectHook struct {
	AllowHook
	arrived sync.WaitGroup
	refuse  atomic.Bool
}

func (h *connectHook) Provides(b byte) bool { return b == OnConnect || h.AllowHook.Provides(b) }

func (h *connectHook) OnConnect(*Client, packets.Packet) error {
	h.arrived.Done()
	h.arrived.Wait()
	return nil
}

func (h *connectHook) OnConnectAuthenticate(*Client, packets.Packet) bool { return !h.refuse.Load() }

func TestMaximumClientsWithSimultaneousConnects(t *testing.T) {
	s := New(&Options{Logger: logger})
	t.Cleanup(func() { _ = s.Close() })
	s.Options.Capabilities.MaximumClients = 3
	h := new(connectHook)
	require.NoError(t, s.AddHook(h, nil))
	connect := func(ids ...string) (accepted int, peers []*testPeer) {
		h.arrived.Add(len(ids))
		for _, id := range ids {
			p := dialPeer(t, s, 5)
			p.send(connectPacket(id, nil))
			peers = append(peers, p)
		}
		for _, p := range peers {
			if code := p.read().ReasonCode; code == 0 {
				accepted++
			} else {
				require.Contains(t, []byte{packets.ErrServerBusy.Code, packets.ErrBadUsernameOrPassword.Code}, code)
				require.Error(t, waitErr(t, p.done))
			}
		}
		return accepted, peers
	}
	connected := func() int64 { return atomic.LoadInt64(&s.Info.ClientsConnected) }

	h.refuse.Store(true)
	accepted, _ := connect("a", "b", "c", "d", "e")
	require.Zero(t, accepted)
	require.Zero(t, connected())

	h.refuse.Store(false)
	accepted, peers := connect("a", "b", "c", "d", "e", "f", "g", "h", "i")
	require.Equal(t, 3, accepted)
	require.Equal(t, int64(3), connected())
	for _, p := range peers {
		p.Stop(nil)
	}
	require.Eventually(t, func() bool { return connected() == 0 }, 5*time.Second, time.Millisecond)

	// A client that replaces its own connection doesn't need a free place.
	_, peers = connect("a")
	go peers[0].drain()
	_, _ = connect("b")
	h.arrived.Add(2)
	again, other := dialPeer(t, s, 5), dialPeer(t, s, 5)
	mu := s.sessionLock("a")
	mu.Lock() // let the other client take the last free place first
	again.send(connectPacket("a", nil))
	other.send(connectPacket("c", nil))
	otherCode := other.read().ReasonCode
	mu.Unlock()
	require.Zero(t, otherCode)
	require.Zero(t, again.read().ReasonCode)
	require.Eventually(t, func() bool { return connected() == 3 }, 5*time.Second, time.Millisecond)
}

func keepSession(pk *packets.Packet) {
	pk.Properties.SessionExpiryInterval = 60
	pk.Properties.SessionExpiryIntervalFlag = true
}

// A publisher can look up the old connection just before the session moves to a new one.
func TestPublishToReplacedConnectionReachesTheNewOne(t *testing.T) {
	s := newPeerServer(t)
	for _, waiting := range []bool{false, true} {
		id := fmt.Sprintf("resumed-%v", waiting)
		first := connectPeer(t, s, 5, id, keepSession)
		old, _ := s.Clients.Get(id)
		s.Topics.Subscribe(id, packets.Subscription{Filter: id, Qos: 1})
		if waiting {
			publishQos1(s, id)
			require.False(t, first.read().FixedHeader.Dup)
		}
		go first.drain()
		second := connectPeer(t, s, 5, id, keepSession)
		if waiting { // sent before the late message
			pk := second.read()
			require.True(t, pk.FixedHeader.Dup)
			second.puback(pk.PacketID)
		}

		_, err := s.publishToClient(old, packets.Subscription{Filter: id, Qos: 1},
			packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, TopicName: id, Payload: []byte("late")})
		require.NoError(t, err)
		pk := second.read()
		require.Equal(t, []byte("late"), pk.Payload)
		require.False(t, pk.FixedHeader.Dup)
		second.puback(pk.PacketID)
		second.ping()
		require.Zero(t, atomic.LoadInt64(&s.Info.Inflight))
	}
}

func TestPublishDuringResumeFollowsConnack(t *testing.T) {
	s := newPeerServer(t)
	first := connectPeer(t, s, 5, "resumed", keepSession)
	old, _ := s.Clients.Get("resumed")
	s.Topics.Subscribe("resumed", packets.Subscription{Filter: "resumed", Qos: 1})
	go first.drain()

	second := dialPeer(t, s, 5)
	second.send(connectPacket("resumed", keepSession))
	require.Eventually(t, func() bool {
		cl, _ := s.Clients.Get("resumed")
		return cl != old
	}, 5*time.Second, time.Millisecond)
	publishQos1(s, "resumed") // the CONNACK is not read yet

	require.Equal(t, packets.Connack, second.read().FixedHeader.Type)
	pk := second.read()
	require.Equal(t, packets.Publish, pk.FixedHeader.Type)
	require.False(t, pk.FixedHeader.Dup)
	second.puback(pk.PacketID)
	second.ping() // it is not sent twice
}

func TestNoMessageIsLostWhileResuming(t *testing.T) {
	const messages, publishers = 3000, 4
	s := newPeerServer(t)
	peer := connectPeer(t, s, 5, "resumed", keepSession)
	s.Topics.Subscribe("resumed", packets.Subscription{Filter: "resumed", Qos: 1})

	var wg sync.WaitGroup
	for p := 0; p < publishers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for n := 0; n < messages/publishers; n++ {
				s.publishToSubscribers(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
					TopicName: "resumed", Payload: []byte(fmt.Sprintf("%d/%d", p, n))})
				time.Sleep(20 * time.Microsecond)
			}
		}(p)
	}
	published := make(chan struct{})
	go func() { wg.Wait(); close(published) }()

	got := map[string]bool{}
	receive := func(limit int, wait time.Duration) {
		for ; limit > 0 && len(got) < messages; limit-- {
			_ = peer.Net.Conn.SetReadDeadline(time.Now().Add(wait))
			fh := new(packets.FixedHeader)
			if peer.ReadFixedHeader(fh) != nil {
				return // nothing more to read
			}
			pk, err := peer.ReadPacket(fh)
			require.NoError(t, err)
			got[string(pk.Payload)] = true
			peer.puback(pk.PacketID)
		}
	}
	for done := false; !done; {
		select {
		case <-published:
			done = true
		default:
		}
		go peer.drain()
		peer = connectPeer(t, s, 5, "resumed", keepSession)
		receive(20, 50*time.Millisecond)
	}
	receive(2*messages, 2*time.Second)
	require.Equal(t, messages, len(got))
	require.Eventually(t, func() bool { return atomic.LoadInt64(&s.Info.Inflight) == 0 }, 5*time.Second, time.Millisecond)
}

func TestExpiryAfterFailedResume(t *testing.T) {
	s := newPeerServer(t)
	first := connectPeer(t, s, 5, "resumed", keepSession)
	s.Topics.Subscribe("resumed", packets.Subscription{Filter: "resumed", Qos: 1})
	first.Stop(nil)
	waitErr(t, first.done)
	second := dialPeer(t, s, 5)
	second.send(connectPacket("resumed", keepSession))
	second.Stop(nil) // before the CONNACK
	waitErr(t, second.done)

	now := time.Now().Unix()
	s.publishToSubscribers(packets.Packet{ProtocolVersion: 5, FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
		TopicName: "resumed", Created: now, Properties: packets.Properties{MessageExpiryInterval: 1}})
	cl, _ := s.Clients.Get("resumed")
	require.Equal(t, 1, cl.State.Inflight.Len())
	require.Empty(t, cl.ClearExpiredInflights(now, 0))
	require.Len(t, cl.ClearExpiredInflights(now+10, 0), 1)
}

// The old connection may still process a publish from the client after the session moved.
// Its acknowledgement must not replace a stored message to the client with the same id.
func TestAcknowledgementAfterSessionMoved(t *testing.T) {
	s := newServer()
	defer s.Close()
	old, next := s.NewClient(nil, "test", "resumed", false), s.NewClient(nil, "test", "resumed", false)
	old.State.Inflight.Set(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, PacketID: 1})
	old.moveInflights(next)
	require.False(t, old.State.Inflight.Set(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrec}, PacketID: 1}))
	require.Zero(t, old.State.Inflight.Len())
	require.Equal(t, 1, next.State.Inflight.Len())
}

// A publisher on the old connection stores its message after the new connection completed it.
func TestCompletedMessageStaysOutOfTheStore(t *testing.T) {
	s := newPeerServer(t)
	h := &qosHook{stored: map[uint16]string{}}
	require.NoError(t, s.AddHook(h, nil))
	first := connectPeer(t, s, 5, "resumed", keepSession)
	s.Topics.Subscribe("resumed", packets.Subscription{Filter: "resumed", Qos: 1})

	storing, release, published := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	h.publishing = func(packets.Packet) {
		block := false
		once.Do(func() { block = true })
		if block {
			close(storing)
			<-release
		}
	}
	go func() { publishQos1(s, "resumed"); close(published) }()
	<-storing
	go first.drain()
	second := connectPeer(t, s, 5, "resumed", keepSession)
	id := second.read().PacketID
	second.puback(id)
	second.ping()
	close(release)
	<-published
	require.Empty(t, h.topic(id))
	require.Zero(t, atomic.LoadInt64(&s.Info.Inflight))
}

// A connection is still resending when a clean start ends its session, and the new
// session uses the same packet id.
func TestEndedSessionLeavesTheStoreToTheNewOne(t *testing.T) {
	for _, publish := range []bool{false, true} {
		t.Run(fmt.Sprintf("new message %t", publish), func(t *testing.T) {
			s := newPeerServer(t)
			h := &qosHook{stored: map[uint16]string{}}
			require.NoError(t, s.AddHook(h, nil))
			first := connectPeer(t, s, 5, "resumed", keepSession)
			s.Topics.Subscribe("resumed", packets.Subscription{Filter: "old", Qos: 1})
			first.Stop(nil)
			waitErr(t, first.done)
			publishQos1(s, "old")
			publishQos1(s, "old")

			storing, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			h.publishing = func(packets.Packet) {
				block := false
				once.Do(func() { block = true })
				if block {
					close(storing)
					<-release
				}
			}
			second := connectPeer(t, s, 5, "resumed", keepSession)
			<-storing
			go second.drain()
			third := connectPeer(t, s, 5, "resumed", func(pk *packets.Packet) { keepSession(pk); pk.Connect.Clean = true })
			want := map[uint16]string{}
			if publish {
				s.Topics.Subscribe("resumed", packets.Subscription{Filter: "new", Qos: 1})
				publishQos1(s, "new")
				want[third.read().PacketID] = "new"
			}
			close(release)
			waitErr(t, second.done)
			h.Lock()
			defer h.Unlock()
			require.Equal(t, want, h.stored)
		})
	}
}

func TestPublishToEndedSessionIsRefused(t *testing.T) {
	s := newPeerServer(t)
	first := connectPeer(t, s, 5, "resumed", keepSession)
	old, _ := s.Clients.Get("resumed")
	go first.drain()
	connectPeer(t, s, 5, "resumed", func(pk *packets.Packet) { pk.Connect.Clean = true })
	_, err := s.publishToClient(old, packets.Subscription{Filter: "a", Qos: 1},
		packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, TopicName: "a"})
	require.ErrorIs(t, err, packets.CodeDisconnect)
	require.Zero(t, atomic.LoadInt64(&s.Info.Inflight))
}

func TestPublishToDisconnectedCleanSessionIsRefused(t *testing.T) {
	s := newPeerServer(t)
	h := &qosHook{stored: map[uint16]string{}}
	require.NoError(t, s.AddHook(h, nil))
	first := connectPeer(t, s, 5, "resumed", nil) // the session ends with the connection
	old, _ := s.Clients.Get("resumed")
	first.Stop(nil)
	waitErr(t, first.done)
	_, err := s.publishToClient(old, packets.Subscription{Filter: "a", Qos: 1},
		packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, TopicName: "a"})
	require.ErrorIs(t, err, packets.CodeDisconnect)
	require.Zero(t, atomic.LoadInt64(&s.Info.Inflight))
	require.Empty(t, h.stored)
}

// A publisher stores its message after the session ended and the next one took the packet id.
func TestLateStoreAfterSessionExpired(t *testing.T) {
	s := newPeerServer(t)
	h := &qosHook{stored: map[uint16]string{}}
	require.NoError(t, s.AddHook(h, nil))
	first := connectPeer(t, s, 5, "resumed", nil)
	s.Topics.Subscribe("resumed", packets.Subscription{Filter: "old", Qos: 1})
	storing, release, published := make(chan struct{}), make(chan struct{}), make(chan struct{})
	h.publishing = func(pk packets.Packet) {
		if pk.TopicName == "old" {
			close(storing)
			<-release
		}
	}
	go func() { publishQos1(s, "old"); close(published) }()
	<-storing
	first.Stop(nil)
	waitErr(t, first.done)
	second := connectPeer(t, s, 5, "resumed", keepSession)
	s.Topics.Subscribe("resumed", packets.Subscription{Filter: "new", Qos: 1})
	publishQos1(s, "new")
	id := second.read().PacketID
	close(release)
	<-published
	require.Equal(t, "new", h.topic(id))
}

func TestAcknowledgementOfExpiredMessage(t *testing.T) {
	inflight := NewInflights()
	require.False(t, inflight.replace(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrel}, PacketID: 1}))
	require.Zero(t, inflight.Len())
	inflight.Set(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2}, PacketID: 1})
	require.False(t, inflight.replace(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubcomp}, PacketID: 1}))
	require.True(t, inflight.replace(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrel}, PacketID: 1}))
}

func TestMaximumExpiryOnResume(t *testing.T) {
	now := time.Now().Unix()
	pk := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, Created: now - 50, Expiry: -1}
	require.False(t, inflightExpired(pk, now, 0))
	require.True(t, inflightExpired(pk, now, 10))
	pk.Properties.MessageExpiryInterval = 100
	require.False(t, inflightExpired(pk, now, 0))
	require.True(t, inflightExpired(pk, now, 10))
}

func TestExpiredMessageIsNotSentOnResume(t *testing.T) {
	for _, restored := range []bool{false, true} {
		t.Run(fmt.Sprintf("restored %t", restored), func(t *testing.T) {
			s := newPeerServer(t)
			h := &qosHook{stored: map[uint16]string{}}
			require.NoError(t, s.AddHook(h, nil))
			first := connectPeer(t, s, 5, "resumed", keepSession)
			s.Topics.Subscribe("resumed", packets.Subscription{Filter: "#", Qos: 1})
			first.Stop(nil)
			waitErr(t, first.done)
			cl, _ := s.Clients.Get("resumed")

			publish := func(topic string, expiry uint32) {
				pk := packets.Packet{ProtocolVersion: 5, FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, TopicName: topic,
					Created: time.Now().Unix() - 3, Properties: packets.Properties{MessageExpiryInterval: expiry}}
				if !restored {
					s.publishToSubscribers(pk)
					return
				}
				pk.ProtocolVersion = 0 // the stores keep neither this nor Expiry
				pk.PacketID = uint16(cl.State.Inflight.Len() + 1)
				cl.restoreInflights([]packets.Packet{pk})
				atomic.AddInt64(&s.Info.Inflight, 1)
				h.stored[pk.PacketID] = topic
			}
			publish("expired", 1)
			publish("valid", 60)

			second := connectPeer(t, s, 5, "resumed", keepSession)
			pk := second.read()
			require.Equal(t, "valid", pk.TopicName)
			second.puback(pk.PacketID)
			second.ping()
			require.Zero(t, atomic.LoadInt64(&s.Info.Inflight))
			h.Lock()
			defer h.Unlock()
			require.Empty(t, h.stored)
		})
	}
}
