// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2023 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package mqtt

import (
	"maps"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/usdot-fhwa-stol/server/v2/packets"
)

// inflightVersions numbers the inflight packets of all clients, so that a number is never
// used twice, not even for the same packet id in a later session. See currentInflight.
var inflightVersions atomic.Uint64

// Inflight is a map of InflightMessage keyed on packet id.
//
// The client and the server number their messages independently, so both can use the
// same packet id at once. The message to the client then keeps the entry, and only
// the id of the client's QoS 2 publish is remembered in received.
type Inflight struct {
	sync.RWMutex
	internal            map[uint16]packets.Packet // internal contains the inflight packets
	order               map[uint16]uint64         // the position of each inflight packet in the order they were added
	waiting             []uint16                  // ids of the publishes waiting for send quota, oldest first; their expiry is negative
	received            map[uint16]struct{}       // ids of inbound QoS 2 publishes which share their id with an outbound message
	resuming            bool                      // publishes wait until the resumed session has resent its messages
	next                *Client                   // the connection that took over the messages, if any
	ended               bool                      // the session has ended, and takes no more messages
	receiveQuota        int32                     // remaining inbound qos quota for flow control
	sendQuota           int32                     // remaining outbound qos quota for flow control
	maximumReceiveQuota int32                     // maximum allowed receive quota
	maximumSendQuota    int32                     // maximum allowed send quota
}

// NewInflights returns a new instance of an Inflight packets map.
func NewInflights() *Inflight {
	return &Inflight{
		internal: map[uint16]packets.Packet{},
		order:    map[uint16]uint64{},
		received: map[uint16]struct{}{},
	}
}

// isOutbound reports whether an inflight packet belongs to a message to the client.
func isOutbound(pk packets.Packet) bool {
	return pk.FixedHeader.Type == packets.Publish || pk.FixedHeader.Type == packets.Pubrel
}

// isInbound reports whether an inflight packet acknowledges a publish from the client.
func isInbound(pk packets.Packet) bool {
	return pk.FixedHeader.Type == packets.Puback || pk.FixedHeader.Type == packets.Pubrec || pk.FixedHeader.Type == packets.Pubcomp
}

// Set adds or updates an inflight packet by packet id. It returns true if the packet
// is a new entry. An acknowledgement never replaces a message to the client, and
// nothing is added once another connection has taken over or the session has ended.
func (i *Inflight) Set(m packets.Packet) bool {
	i.Lock()
	defer i.Unlock()
	if i.next != nil || i.ended {
		return false
	}
	return i.set(m)
}

// replace puts an acknowledgement in place of the message or acknowledgement it answers.
// It returns false if that is no longer inflight, for example because it just expired.
func (i *Inflight) replace(m packets.Packet) bool {
	i.Lock()
	defer i.Unlock()
	have, ok := i.internal[m.PacketID]
	if !ok || isOutbound(have) != isOutbound(m) {
		return false
	}
	if have.Expiry < 0 { // acknowledged before it took quota, which its PUBCOMP will restore
		atomic.AddInt32(&i.sendQuota, -1)
	}
	i.set(m)
	return true
}

// set is Set for callers which hold the lock.
func (i *Inflight) set(m packets.Packet) bool {
	have, ok := i.internal[m.PacketID]
	if isInbound(m) {
		if _, shared := i.received[m.PacketID]; shared || isOutbound(have) {
			if m.FixedHeader.Type == packets.Pubrec {
				i.received[m.PacketID] = struct{}{}
			}
			return false
		}
	} else if isOutbound(m) && have.FixedHeader.Type == packets.Pubrec {
		i.received[m.PacketID] = struct{}{} // the client took the id after NextPacketID found it free
	}

	if !ok || have.FixedHeader.Type != m.FixedHeader.Type { // PUBRELs follow the order of their PUBRECs [MQTT-4.6.0-4]
		i.order[m.PacketID] = inflightVersions.Add(1)
	}
	if have.Expiry < 0 && m.Expiry >= 0 {
		i.stopWaiting(m.PacketID)
	} else if have.Expiry >= 0 && m.Expiry < 0 {
		i.waiting = append(i.waiting, m.PacketID)
	}
	i.internal[m.PacketID] = m
	return !ok
}

// reserve adds a publish before it is ready to be sent. Until then it holds no send
// quota, and nothing else sends it. If another connection has taken over the messages,
// reserve adds nothing and returns that connection. It fails if the session has ended.
func (i *Inflight) reserve(m packets.Packet) (isNew bool, next *Client, err error) {
	i.Lock()
	defer i.Unlock()
	if i.ended {
		return false, nil, packets.CodeDisconnect
	}
	if i.next != nil {
		return false, i.next, nil
	}
	m.Expiry = -1
	isNew = i.set(m)
	i.stopWaiting(m.PacketID)
	return isNew, nil, nil
}

func (i *Inflight) stopWaiting(id uint16) {
	if n := slices.Index(i.waiting, id); n >= 0 {
		i.waiting = slices.Delete(i.waiting, n, n+1)
	}
}

// Get returns an inflight packet by packet id.
func (i *Inflight) Get(id uint16) (packets.Packet, bool) {
	i.RLock()
	defer i.RUnlock()

	if m, ok := i.internal[id]; ok {
		return m, true
	}

	return packets.Packet{}, false
}

// Len returns the size of the inflight messages map.
func (i *Inflight) Len() int {
	i.RLock()
	defer i.RUnlock()
	return len(i.internal)
}

// Clone returns a new instance of Inflight with the same message data.
// This is used when transferring inflights from a taken-over session.
func (i *Inflight) Clone() *Inflight {
	c := NewInflights()
	i.RLock()
	defer i.RUnlock()
	c.internal = maps.Clone(i.internal)
	c.order = maps.Clone(i.order)
	c.waiting = slices.Clone(i.waiting)
	c.received = maps.Clone(i.received)
	return c
}

// GetAll returns all the inflight messages in the order they were added.
func (i *Inflight) GetAll(immediate bool) []packets.Packet {
	i.RLock()
	defer i.RUnlock()

	m := []packets.Packet{}
	for _, v := range i.internal {
		if !immediate || (immediate && v.Expiry < 0) {
			m = append(m, v)
		}
	}

	sort.Slice(m, func(a, b int) bool {
		return i.order[m[a].PacketID] < i.order[m[b].PacketID]
	})

	return m
}

// NextImmediate returns the next inflight packet which is indicated to be sent immediately.
// This typically occurs when the quota has been exhausted, and we need to wait until new quota
// is free to continue sending.
func (i *Inflight) NextImmediate() (packets.Packet, bool) {
	i.RLock()
	defer i.RUnlock()

	if len(i.waiting) > 0 {
		return i.internal[i.waiting[0]], true
	}

	return packets.Packet{}, false
}

// Delete removes an in-flight message from the map. Returns true if the message existed.
func (i *Inflight) Delete(id uint16) bool {
	i.Lock()
	defer i.Unlock()
	return i.delete(id)
}

// delete is Delete for callers which hold the lock.
func (i *Inflight) delete(id uint16) bool {
	pk, ok := i.internal[id]
	if pk.Expiry < 0 {
		i.stopWaiting(id)
	}
	delete(i.internal, id)
	delete(i.order, id)

	return ok
}

// deleteOutbound removes a message to the client and restores the send quota, unless
// the message was still waiting for it. It returns false if there is no such message.
func (i *Inflight) deleteOutbound(id uint16) bool {
	i.Lock()
	defer i.Unlock()

	pk, ok := i.internal[id]
	if !ok || isInbound(pk) {
		return false
	}
	i.delete(id)
	if pk.Expiry >= 0 {
		i.IncreaseSendQuota()
	}
	return true
}

// deleteInbound forgets a publish from the client. It returns true if the publish had
// its own entry, and false if there is none or it shared its id with an outbound message.
func (i *Inflight) deleteInbound(id uint16) bool {
	i.Lock()
	defer i.Unlock()

	if _, ok := i.received[id]; ok {
		delete(i.received, id)
		return false
	}
	return !isOutbound(i.internal[id]) && i.delete(id)
}

// hasInbound reports whether there is an unfinished publish from the client with this id.
func (i *Inflight) hasInbound(id uint16) bool {
	i.RLock()
	defer i.RUnlock()

	_, shared := i.received[id]
	pk, ok := i.internal[id]
	return shared || (ok && !isOutbound(pk))
}

// awaitsPubrel reports whether the client's packet id is in use by a QoS 2 publish.
func (i *Inflight) awaitsPubrel(id uint16) bool {
	i.RLock()
	defer i.RUnlock()

	_, shared := i.received[id]
	return shared || i.internal[id].FixedHeader.Type == packets.Pubrec
}

// TakeRecieveQuota reduces the receive quota by 1.
func (i *Inflight) DecreaseReceiveQuota() {
	if atomic.LoadInt32(&i.receiveQuota) > 0 {
		atomic.AddInt32(&i.receiveQuota, -1)
	}
}

// TakeRecieveQuota increases the receive quota by 1.
func (i *Inflight) IncreaseReceiveQuota() {
	if atomic.LoadInt32(&i.receiveQuota) < atomic.LoadInt32(&i.maximumReceiveQuota) {
		atomic.AddInt32(&i.receiveQuota, 1)
	}
}

// ResetReceiveQuota resets the receive quota to the maximum allowed value.
func (i *Inflight) ResetReceiveQuota(n int32) {
	atomic.StoreInt32(&i.receiveQuota, n)
	atomic.StoreInt32(&i.maximumReceiveQuota, n)
}

// DecreaseSendQuota reduces the send quota by 1.
func (i *Inflight) DecreaseSendQuota() {
	if atomic.LoadInt32(&i.sendQuota) > 0 {
		atomic.AddInt32(&i.sendQuota, -1)
	}
}

// IncreaseSendQuota increases the send quota by 1.
func (i *Inflight) IncreaseSendQuota() {
	if atomic.LoadInt32(&i.sendQuota) < atomic.LoadInt32(&i.maximumSendQuota) {
		atomic.AddInt32(&i.sendQuota, 1)
	}
}

// hasSendQuota reports whether takeSendQuota would succeed.
func (i *Inflight) hasSendQuota() bool {
	return atomic.LoadInt32(&i.sendQuota) > 0 || atomic.LoadInt32(&i.maximumSendQuota) == 0
}

// takeSendQuota takes one send quota. It returns false if the client set a
// Receive Maximum and all of it is in use.
func (i *Inflight) takeSendQuota() bool {
	for {
		n := atomic.LoadInt32(&i.sendQuota)
		if n <= 0 {
			return atomic.LoadInt32(&i.maximumSendQuota) == 0
		}
		if atomic.CompareAndSwapInt32(&i.sendQuota, n, n-1) {
			return true
		}
	}
}

// reserveSendQuota counts inherited messages against the send quota of the new
// connection. Every inherited publish waits for quota, so that they are resent in
// their original order and before newer ones.
func (i *Inflight) reserveSendQuota() {
	pks := i.GetAll(false)
	i.Lock()
	defer i.Unlock()

	i.waiting = nil
	for _, pk := range pks {
		switch pk.FixedHeader.Type {
		case packets.Pubrel:
			i.takeSendQuota()
		case packets.Publish:
			if pk.Expiry >= 0 {
				pk.Expiry = -1
				pk.FixedHeader.Dup = true // it may have been sent before [MQTT-3.3.1-1]
				i.internal[pk.PacketID] = pk
			}
			i.waiting = append(i.waiting, pk.PacketID)
		}
	}
}

// ResetSendQuota resets the send quota to the maximum allowed value.
func (i *Inflight) ResetSendQuota(n int32) {
	atomic.StoreInt32(&i.sendQuota, n)
	atomic.StoreInt32(&i.maximumSendQuota, n)
}
