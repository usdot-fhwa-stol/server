// Tests for the V2X-MB changes described in V2X_MB_CHANGES.md.

package mqtt

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/usdot-fhwa-stol/server/v2/hooks/storage"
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
