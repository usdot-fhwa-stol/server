# Mochi MQTT (patched copy)

This directory is a copy of [Mochi MQTT](https://github.com/mochi-mqtt/server)
`v2.7.9` (commit `5b7f94bde4072edf6db62b69345f9454cae4936f`), released under the MIT
license in [`LICENSE.md`](LICENSE.md). `mqtt-broker/go.mod` points the module at it
with a `replace` directive.

Left out of the copy: `examples/`, `cmd/`, the upstream `.github/`, `Dockerfile`,
`config.yaml` and the translated READMEs. Everything else is unchanged except for the
patches below. Each patch is kept small so it can be offered upstream; once upstream
has an equivalent, drop the copy and the `replace` line.

## Patches

Tests are in [`patches_test.go`](patches_test.go) and the broker tests. Run `go test .` in this directory as well as `go test ./...` in the broker module.

### 1. Call `OnSelectSubscribers` for every publish

`server.go`, `publishToSubscribers`: upstream calls the hook only when the topic has
shared subscriptions, although its comment says hooks may add or remove subscribers.
The patch calls it for every publish; selecting and merging shared subscribers is
unchanged. Delivery still goes through `publishToClient`, so QoS, inflight limits,
No Local, message expiry and the per-delivery ACL check apply to added subscribers.

Used by `internal/regional` to deliver ETX-style wide-area publishes (geohash levels
filled with `-`) to subscribers of the cells inside the area.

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
The broker checks ownership during login. Session discard runs storage cleanup
and cannot delete a newer connection. The Pebble hook ignores late disconnects
from replaced clients. Will delivery checks publish permissions, including after
a delay. Inflight and quota-delayed publishes keep their full topic and pass a
fresh read check before replay. The replay tests install explicit ACL hooks.

### 5. Retained writes and delivery

Retained writes and conditional deletion share a lock through storage callbacks.
The broker uses this to check a deadline before deleting a message. The server
calls `OnRetainPublished` only after enqueueing a retained message, including
live delivery. This lets the regional branch track delivery per connection.

### 6. MQTT 5 rejection acknowledgements

A publish hook rejecting a QoS 2 message returns its reason in PUBREC.
QoS 1 continues to use PUBACK.

### 7. Restore sessions and retained deadlines

Pebble saves granted subscriptions, the session expiry flag and the disconnect
time. Restore skips rejected filters and filters without a session. Older records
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
