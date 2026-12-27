# Shared broker SQLite body regression (candidate)
Base: NanoMQ 0.25.7 (c3ac92edd0f33fa3525403d84181d1abffd26059);
NanoNNG submodule pinned to the fork's reference-cleanup commit. No default branch is changed.

## Build (native)
Clone this fork's fix branch, initialize its exact submodules. With a C toolchain,
CMake, Make/Ninja, and Mbed TLS development libraries installed, configure (CMake 4.x may require `-DCMAKE_POLICY_VERSION_MINIMUM=3.5`):
```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DNNG_ENABLE_SQLITE=ON -DNNG_ENABLE_TLS=ON -DNNG_ENABLE_QUIC=OFF -DNNG_TESTS=ON
cmake --build build -j4 --target nanomq mqtt_qos_db_test
```
Run the NNG QoS DB suite from a new empty temporary directory (the existing
upstream suite uses shared test file names and assumes a fresh working directory).
The new db_shared_qos_ack case uses its own database and verifies ACK-targeted
retirement, restart/rebind, duplicate ACK, packet replacement, session expiry
and protection against deleting referenced blobs.
For the Docker image, the existing official Dockerfile-slim can be used from
the checked-out tree, with a new immutable tag; Docker is a separate acceptance
gate. Do not replace production images before complete acceptance.

## Real loopback probe
Install paho-mqtt==2.1.0 in a disposable environment. Use fresh output paths;
the script binds an ephemeral loopback TCP, TLS or WebSocket port only, disables command IPC,
starts and stops its own broker, and never accesses a remote broker.
```sh
python tests/qos-reference-regression/probe.py --binary "$PWD/build/nanomq/nanomq" --out /tmp/qos-ref-single --events 1
python tests/qos-reference-regression/probe.py --binary "$PWD/build/nanomq/nanomq" --out /tmp/qos-ref-restart --events 100 --burst --restart
python tests/qos-reference-regression/probe.py --binary "$PWD/build/nanomq/nanomq" --out /tmp/qos-ref-both --events 100 --both-offline --restart
python tests/qos-reference-regression/probe.py --binary "$PWD/build/nanomq/nanomq" --out /tmp/qos-ref-stress --events 1000 --burst --restart
```
TLS and WebSocket exercises (TLS generates a disposable certificate with IP SAN;
client trust is explicit, no verification bypass):
```sh
python tests/qos-reference-regression/probe.py --transport tls --binary "$PWD/build/nanomq/nanomq" --out /tmp/qos-ref-tls --events 1 --restart
python tests/qos-reference-regression/probe.py --transport ws --binary "$PWD/build/nanomq/nanomq" --out /tmp/qos-ref-ws --events 1 --restart
```
The window is 16 and QoS is 2; SQLite and batch_resend are enabled. Default retry
interval is 10s; use `--retry-interval 1` for an explicit diagnostic comparison.
The script reports unique native delivery, reference integrity, and duplicates
separately. Its strict exit status requires all three. No archive/replay
compensation is used. A failed run leaves its fixture DB and report for inspection.

## Scope and known limitations
The fix prevents the ACK or deletion of one session's mapping from removing a
body still referenced by another. Creation/replacement of a mapping and its body
are one transaction serialized on the shared connection. No old missing body
can be reconstructed from a dangling index. Existing database backup and
migration rehearsal are required before deployment. QoS2 does not substitute
for application idempotency, and the pre-existing send-quota/retransmission phase,
packet-id exhaustion, bounded queue capacity, and source/consumer durability must
be verified separately. A 1000-event stress probe with 1s retry observed complete
unique delivery but duplicate application callbacks; this candidate is not a
claim of end-to-end exactly-once or full bidirectional acceptance.

### Forced window saturation
```sh
python tests/qos-reference-regression/probe.py --binary "$PWD/build/nanomq/nanomq" --out /tmp/qos-ref-held --events 100 --hold-window --restart
```
The online consumer deliberately delays PUBCOMP while its 16 slots are full for
two retry intervals, then acknowledges and the other consumer reconnects.
In one repeated run of the patched broker, both consumed all 100 unique events
and no missing body references remained, but the online client received 16
duplicate callbacks with the same packet IDs. The strict duplicate gate fails.
This demonstrates that reference cleanup is a separable fix, not a complete
QoS2 protocol/retransmission correction. The diagnostic waits for final receipts
and ACK processing before reconciling unique events.
