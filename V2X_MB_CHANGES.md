# V2X-MB changes to Mochi MQTT

This fork is based on [Mochi MQTT v2.7.9](https://github.com/mochi-mqtt/server/tree/5b7f94bde4072edf6db62b69345f9454cae4936f)
and retains the upstream [MIT license](LICENSE.md).

The V2X-MB broker in [v2x-app-api](https://github.com/usdot-fhwa-stol/v2x-app-api)
imports this fork as `github.com/usdot-fhwa-stol/server/v2`. When upgrading Mochi,
check each change below against upstream and drop any patch that upstream now covers.

## Patches

Tests are in [`patches_test.go`](patches_test.go) and the broker tests. Run `go test .` in this directory as well as `go test ./...` in the broker module.

### 1. Call `OnSelectSubscribers` for every publish

`server.go`, `publishToSubscribers`: upstream calls the hook only when the topic has
shared subscriptions, although its comment says hooks may add or remove subscribers.
The patch calls it for every publish; selecting and merging shared subscribers is
unchanged. Delivery still goes through `publishToClient`, so QoS, inflight limits,
No Local, message expiry and the per-delivery ACL check apply to added subscribers.

Used by `internal/regional` to deliver wide-area publishes (shorter geohash prefixes)
to subscribers of deeper cells inside the area.

### 2. New hook `OnSelectRetained`

`hooks.go` and `server.go`, `publishRetainedToClient`:

```go
OnSelectRetained(cl *Client, sub packets.Subscription, pks []packets.Packet) []packets.Packet
```

Called with the retained messages that match a new subscription, after the
retain-handling rules and before anything is sent. Hooks may add messages or remove
them. The constant is added at the end of the hook list so existing values keep
their numbers; `HookBase` returns the messages unchanged.

Used by `internal/regional` to send retained wide-area messages to new cell
subscriptions, and to skip ones the session has already received.

### 3. Read a particle's retained path under its lock

`topics.go`, `scanMessages`: `RetainMessage` sets and clears a particle's
`retainPath` while holding the particle's lock, but `scanMessages` (used for the
retained messages sent on subscribe) read it without any lock. A subscribe racing a
retained publish on the same topic was a data race (`go test -race` reports it). The
patch reads the field through a small `retained()` method that takes the lock.

### 4. Session ownership and delivery permissions

The server serializes authentication and session attachment for each client ID.
The broker checks ownership during login. Session discard runs storage cleanup and
cannot delete a newer connection. It also closes the connection if it is still open.
The Pebble hook ignores late disconnects from replaced clients. Will delivery checks
publish permissions, including after a delay. Inflight and quota-delayed publishes
keep their full topic and pass a fresh read check before replay. The replay tests
install explicit ACL hooks.

`OnDisconnect` runs exactly once for each connection that reached
`OnSessionEstablish`, including one that is discarded, replaced before it is
established, or fails while its CONNACK is written. The Will is settled at the same
time, under the session lock:

- A normal DISCONNECT from the client cancels it. So does `DiscardSession`, and any
  disconnect with the reason `ErrAdministrativeAction`.
- Every other end of the connection publishes it, including a disconnect by the
  server and a takeover by a new connection with the same client ID.
- A delayed Will is cancelled if the new connection resumes the session. If the new
  connection starts clean, the old session ends and the Will is published at once.

### 5. Retained writes and delivery

Retained writes and conditional deletion share a lock through storage callbacks.
The broker uses this to check a deadline before deleting a message. The server
calls `OnRetainPublished` only after enqueueing a retained message, including
live delivery. This lets the regional branch track delivery per connection.

### 6. Refused publishes and connections

A publish that `OnPublish` refuses with a `packets.Code`, wrapped or not, is never
retained or delivered. MQTT 5 clients get the reason in PUBACK for QoS 1 and in
PUBREC for QoS 2. MQTT 3 has no reason codes, so those clients get a normal
acknowledgement. QoS 0 publishes are dropped. An error without a `packets.Code` is
only logged, as in upstream.

If `OnConnect` returns a `packets.Code` of 0x80 or higher, the client gets a CONNACK
with that code before the connection closes. MQTT 3 clients get the matching return
code, or 5 (not authorized) if there is none. Upstream closes without a reply.

### 7. Restore sessions and retained deadlines

Pebble saves granted subscriptions, the session expiry flag and the disconnect
time. Restore skips rejected filters, and filters and inflight messages without a
session, and deletes them from the store. Otherwise a later session with the same
client ID would get them at the next restart. Older records
without a disconnect time start their offline timer at restore. The server
recounts restored subscriptions, inflight packets and retained messages before
expiring sessions. Retained messages keep their original publish time and use
the shorter of the MQTT expiry interval and the configured limit.

### 8. Delivery and disconnect handling

If a full outbound queue drops a QoS publish, the server restores the send quota,
decrements the inflight count and notifies storage. Natural session expiry sends
a pending Will under the session lock. The Will delay ends at publication, when
the retained lifetime begins. The publish denial test waits for disconnect
processing to finish before checking the client state.

The session expiry interval in an MQTT 5 DISCONNECT is limited to
`MaximumSessionExpiryInterval`, like the one in CONNECT.

### 9. Stalled and silent connections

`DisconnectClient` closes the connection if the DISCONNECT packet can't be written
within 1 second. Closing also releases a write that is already blocked. The packet is
flushed even when other messages are queued. `Close` disconnects the clients of a
listener in parallel. Packet IDs have their own lock, so publishing to a client whose
connection is blocked doesn't block the publisher.

A new connection has 10 seconds to send CONNECT, including the TLS handshake. Once
the client is accepted, the keepalive deadline applies instead, or none if the
keepalive is 0. Writing a refusal can also take at most 10 seconds. `Close` also ends
connections that have not finished connecting and refuses new ones. It no longer hangs
if a client disconnects at the same moment. Upstream could deadlock on its client list.

### 10. Topic aliases

An inbound topic alias is resolved before the topic and ACL checks, so a publish that
carries only an alias is authorized against its real topic. The alias is stored even
if the publish is refused. The client doesn't know about a refusal at QoS 0 and may
send only the alias next, which would otherwise mean an unknown alias or the previous
topic. An unknown alias is a protocol error and disconnects the client.

### 11. Send quota

A publish held back by the client's Receive Maximum stays inflight after it is sent,
until the client acknowledges it. Upstream forgot it at once and never restored the
quota, so delivery stopped. Quota is restored only for messages to the client that
took it, also when the client refuses one in PUBREC or it expires. A PUBREL or an
unknown PUBCOMP restores none. A client that sends PUBREC before it gets the message
can't gain quota either. Messages to the client no longer use the quota for
messages from the client.

Waiting publishes are sent in the order they were queued, and a new publish waits
behind them. The server takes the quota and queues or holds back a publish in one
step, so an acknowledgement can't fall in between. Waiting publishes go through the
client's write queue and use at most half of it, so they never block the server and
leave space for new messages.

After a reconnect, resent messages come first and count against the Receive Maximum,
and the rest wait. The packet ID sequence continues, because the stores keep no order:
after a restart, the order is derived from the packet IDs. `OnQosPublish` runs before
the message is sent or held back.

### 12. Packet IDs of the client and the server

The client and the server choose their packet IDs independently, so both can use one
at the same time. Upstream mixed them up: a publish or PUBREL from the client could
delete an unacknowledged message to the client, and SUBSCRIBE and UNSUBSCRIBE were
refused with 0x91. They are now refused only if the client itself uses the ID for a
QoS 2 publish.

A repeated QoS 2 publish gets a normal PUBREC and is not delivered again. Upstream
answered 0x91, which ends the exchange at the client, so its PUBREL never came.

If a QoS 2 publish from the client shares its ID with a message to the client, the
store keeps only the message to the client. If the server restarts before the PUBREL
and the client sends the publish again, it is delivered twice.

### 13. Client limit

The check against `MaximumClients` and the increment of `ClientsConnected` are one
step, right before `OnConnectAuthenticate`. Upstream checked much earlier, so clients
that connected at the same time could exceed the limit. `ClientsConnected` therefore
includes a client while it is authenticated. As in upstream, a client that connects
when the limit is already reached is refused even if it would replace its own
connection. If the limit is reached only while it connects, it is accepted.

### 14. Session resume

When a client resumes its session, its inflight messages move to the new connection in
one step. A publisher that still uses the old connection either adds its message before
the move, or is sent to the new connection. Upstream copied the messages and then
cleared the old ones, so a QoS 1 or 2 message published in between was lost.

New QoS 1 and 2 publishes wait until the CONNACK is sent and the older messages are
resent. Otherwise they could arrive before the CONNACK, or twice. The messages stay in
the store during the move, and `Info.Inflight` still counts them.

A waiting message that has expired, or is older than `MaximumMessageExpiryInterval`, is dropped instead of sent, also after a restart.
Upstream sent it with a remaining lifetime of one second if the client came back before
the next expiry sweep.

### 15. Stored messages

Whoever changes an inflight message also calls the storage hook, and these calls can
finish in any order. A slow publisher or an old connection could put a completed message
back in the store, and a restart then delivered it again. After each call, the server now
checks whether the message has changed since, and corrects the store. It holds no lock
during the call, so a slow store doesn't block other messages. A storage hook can
therefore get `OnQosPublish` or `OnQosComplete` more than once for the same message.

`OnQosPublish` gets the message as it is inflight, so `Expiry` is -1 while it waits.

Once a session has ended, late publishers can't add messages to it any more. An
acknowledgement that arrives while its message expires no longer creates a new entry.
`Client.ClearInflights` ends the session in this sense. Don't call it for a client that
stays connected, because later QoS 1 and 2 publishes to that client are refused.

The Bolt and Redis hooks don't store packet IDs, as in upstream, so inflight messages
are restored correctly only from Pebble and Badger.
