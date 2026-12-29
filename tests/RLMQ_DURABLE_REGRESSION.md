# Durable routed PUBLISH regression
Scope: MQTT 5 + SQLite broker, TCP/TLS/WebSocket. A routed QoS 1/2 PUBLISH with a matching subscription is synchronously stored as the exact outgoing wire (placeholder packet ID) before the protocol returns from routing. Transport claim owns allocation, credit and QoS phases; only one durable row per routed session, using the highest eligible QoS and all matching subscription identifiers. Cached/preset routing uses existing durable paths. Control packets and effective QoS 0 keep the legacy path. A missing or exceeded storage limit remains an error; this patch does not turn source PUBCOMP into a distributed durable transaction.

## Reproduce
Requires Python 3 and paho-mqtt==2.1.0, opens only loopback listeners. Compile with SQLite, TLS, WebSocket support. Use a new result dir each time. The pre-fix and fixed builds can run the same probe; keep both results, do not replace a failed run.

```bash
python3 tests/rlmq_overlap_probe.py --broker build/nanomq/nanomq --root /tmp/rlmq-test-1 --mode overlap --reuse-receiver --transport tcp --disconnect graceful --close-at 1
python3 tests/rlmq_overlap_probe.py --broker build/nanomq/nanomq --root /tmp/rlmq-test-2 --mode overlap --reuse-receiver --transport tls --disconnect abrupt --close-at 2
python3 tests/rlmq_overlap_probe.py --broker build/nanomq/nanomq --root /tmp/rlmq-test-3 --mode fully-offline --reuse-receiver --transport ws --window 16
python3 tests/rlmq_routed_semantics_probe.py --broker build/nanomq/nanomq --root /tmp/rlmq-semantics
```

The 100-message/90-second gate includes source PUBCOMP, exact unique native delivery, raw callback duplicates, empty final SQLite and no archive replay. Reuse the same subscriber object to preserve in-flight MQTT5 QoS2 state; abrupt mode shuts down the underlying transport TCP socket through a duplicated FD and verifies that the old loop stopped. TLS uses a fresh local certificate and strict client verification. No stress scenario should be scored when its disconnect fixture fails.

Run three close-at values (1,2,3) for both graceful and abrupt transport cuts for each transport; fully offline controls use window 16 and 65535. In addition run existing held-window, shared-reference 1000-message, and before/after-PUBREC phase restart/crash tests. Routed semantics probe covers overlapping subscription IDs, no-local, QoS0, QoS1 downgrade, MQTT3.1.1 source conversion, retained subscription, retain-as-published and final cleanup. These native tests do not substitute for upstream Broker/Kubernetes integration.
