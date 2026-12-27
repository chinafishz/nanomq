# SQLite-backed MQTT 5 broker outbound QoS recovery candidate

This is a follow-up to the shared-body reference-lifetime fix. It targets MQTT 5
broker outbound deliveries on TCP, TLS and WebSocket with SQLite enabled. It
does not claim end-to-end exactly-once business effects, arbitrary MQTT session
state recovery, or conformance of the inbound/bridge client implementation.

## Reproduction and changes

An isolated loopback trace with Receive Maximum 16 and PUBCOMP deliberately
withheld for 21 seconds showed another PUBLISH with the same Packet Identifier,
after PUBREC/PUBREL, on the **same TCP connection**. The client then got a second
callback. MQTT 5.0 §4.3.3 and §4.4 prohibit restarting a completed PUBLISH phase
and unsolicited live-connection replay.

- Append-only queue entries reserve no packet ID until selected. A selected
  wire packet is persisted before socket transmission. A packet ID cannot
  replace another still-pending mapping; allocation skips occupied IDs and
  wraps without using zero.
- Persist queued/PUBLISH/PUBREL phases per session, exact emitted wire template
  and the active marker for the current connection. Live timers and completion
  callbacks only claim inactive entries. A resumed PUBLISH uses the original ID
  and DUP; a resumed PUBREL uses the original ID and valid fixed header.
- Only an exact terminal ACK releases one credit and retires the corresponding
  mapping. PUBREC transitions phase before PUBREL; shared body GC remains
  reference-aware. A negative PUBREC terminates the matching PUBLISH.
- An explicit queue cap rejects an append at capacity instead of evicting a
  durable delivery. MQTT3 legacy eviction cannot delete MQTT5 durable rows.
  Broker SQLite commits use FULL synchronous mode. Unsent expired rows can
  retire; pending protocol handshakes remain recoverable and PUBLISH expiry
  values do not increase. Wire templates occupy additional storage.
- On an old schema, nonempty legacy queues are refused because their prior
  handshake phase cannot safely be inferred. Drain before migration; preserve
  an offline backup. Never overwrite a live legacy DB with a new test DB.

## Reproducible local tests

Both probes use only simulated MQTT clients on loopback. Install Paho MQTT
2.1.0 in a disposable virtual environment. Set BINARY to the actual compiled
executable. Use a new, empty output directory for each run.

```sh
python3 tests/qos2_phase_window_probe.py --binary "$BINARY" --events 100 --hold-window --restart --retry-interval 10 --out hold-tcp
python3 tests/qos2_phase_window_probe.py --binary "$BINARY" --events 100 --hold-window --restart --retry-interval 10 --transport tls --out hold-tls
python3 tests/qos2_phase_window_probe.py --binary "$BINARY" --events 100 --hold-window --restart --retry-interval 10 --transport ws --out hold-ws
python3 tests/qos2_phase_window_probe.py --binary "$BINARY" --events 1000 --burst --restart --out burst
python3 tests/qos2_phase_window_probe.py --binary "$BINARY" --events 100 --both-offline --restart --out offline
python3 tests/qos2_phase_resume_probe.py --binary "$BINARY" --phase before-pubrec --restart --crash --out pre
python3 tests/qos2_phase_resume_probe.py --binary "$BINARY" --phase after-pubrec --restart --crash --out post
```

The candidate passed 34 native QoS database tests and all 13 local standalone
static-binary scenarios: single message; bursts of 100 and 1,000; both readers
offline; 21-second blocked PUBCOMP on TCP/TLS/WS; before/after PUBREC on same
broker reconnect, orderly broker restart and broker SIGKILL/restart. All
received events in the window fixtures were unique and the SQLite row/body
counts reconciled after independent acknowledgments. Test scope is bounded;
the existing application still requires its own persistent event/command
identity, durable commit acknowledgement, archive/reconciliation and hardware
feedback. Production integration, disk-full upstream acknowledgement semantics,
host power loss, actual K3s network and cross-broker validation are not proven.
