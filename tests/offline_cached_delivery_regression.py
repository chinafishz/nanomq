#!/usr/bin/env python3
"""Isolated native NanoMQ regression; never connects to an external broker.

Requires paho-mqtt==2.1.0. Run against a compiled NanoMQ executable:
  python3 offline_cached_delivery_regression.py --broker /path/nanomq
The default matrix runs four fresh broker processes and databases sequentially.
It does not replace the full EMQX/K3s protocol and offline-recovery acceptance.
"""
import argparse
import json
from pathlib import Path
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

COUNT, SECONDS = 100, 90
EXPECTED = {f"{i:03d}" for i in range(COUNT)}


def run_case(binary, output, mode, rx):
    root = Path(tempfile.mkdtemp(prefix=f"{mode}-{rx}-", dir=output))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    (root / "db").mkdir()
    config = root / "nanomq.conf"
    config.write_text(f'''system {{ enable_ipc_internal = false }}
mqtt {{ max_packet_size = 1MB
 max_mqueue_len = 65535
 retry_interval = 10s
 batch_resend = true
}}
auth {{ allow_anonymous = true }}
sqlite {{ disk_cache_size = 1500000
 mounted_file_path = "{root}/db/"
 flush_mem_threshold = 1
}}
listeners.tcp {{ enable = true
 bind = "127.0.0.1:{port}"
}}
listeners.ssl {{ enable = false }}
preset.session.1 {{
 clientid = "receiver"
 topic = [{{qos = 2, remote_topic = "isolated-regression/#"}}]
}}
log {{ to = [console], level = warn }}
''')
    clients = []
    report = {"mode": mode, "receive_max": rx, "count": COUNT,
              "deadline_seconds": SECONDS, "offline_samples": [], "pass": False}
    log = (root / "broker.log").open("w")
    process = subprocess.Popen([str(binary), "start", "--conf", str(config)],
                               cwd=root, stdout=log, stderr=subprocess.STDOUT)

    def snapshot():
        with sqlite3.connect(f"file:{root}/db/nano_qos_db.db?mode=ro",
                             uri=True, timeout=2) as db:
            return {
                "rows": db.execute("SELECT count(*) FROM t_main").fetchone()[0],
                "bodies": db.execute("SELECT count(*) FROM t_msg").fetchone()[0],
                "groups": db.execute("SELECT stage,active,count(*) FROM t_main GROUP BY stage,active").fetchall(),
            }

    def connect(cid, clean, subscribe=False, receive=rx, timeout=5):
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=cid,
                        protocol=mqtt.MQTTv5, reconnect_on_failure=False)
        clients.append(c)
        connected, subscribed = threading.Event(), threading.Event()
        result = {"connack": False, "suback": False}
        messages = []
        def on_connect(_c, _u, flags, reason, _p):
            result["connack"] = not reason.is_failure
            result["session_present"] = bool(flags.session_present)
            connected.set()
        def on_subscribe(_c, _u, _mid, reasons, _p):
            result["suback"] = len(reasons) == 1 and not reasons[0].is_failure
            subscribed.set()
        c.on_connect = on_connect
        c.on_subscribe = on_subscribe
        c.on_message = lambda _c, _u, m: messages.append(m.payload.decode("ascii"))
        props = Properties(PacketTypes.CONNECT)
        props.SessionExpiryInterval = 604800
        props.ReceiveMaximum = receive
        c.connect("127.0.0.1", port, keepalive=60, clean_start=clean, properties=props)
        c.loop_start()
        connected.wait(timeout)
        if subscribe and result["connack"]:
            c.subscribe("isolated-regression/#", qos=2)
            subscribed.wait(timeout)
        return c, result, messages

    try:
        # Probe the socket without publishing; each case starts from a new disk.
        startup = time.monotonic() + 10
        while time.monotonic() < startup:
            if process.poll() is not None:
                raise RuntimeError("broker exited during startup")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=.2):
                    break
            except OSError:
                time.sleep(.1)
        else:
            raise RuntimeError("listener did not start")
        old, warm, _ = connect("receiver", False, True)
        report["warm"] = warm
        if not warm["connack"] or not warm["suback"]:
            raise RuntimeError("warm persistent subscription failed")
        if mode == "graceful":
            old.disconnect()
            old.loop_stop()
        else:
            old.loop_stop()
            old._sock_close()  # Paho pinned 2.1.0; deliberately no DISCONNECT
        time.sleep(.5)
        source, pub_conn, _ = connect("source", True, receive=16)
        if not pub_conn["connack"]:
            raise RuntimeError("publisher connect failed")
        start = time.monotonic()
        deadline = start + SECONDS
        infos = [source.publish("isolated-regression/event", f"{i:03d}", qos=2)
                 for i in range(COUNT)]
        for _ in range(3):
            time.sleep(2)
            report["offline_samples"].append(snapshot())
        _, reader, messages = connect("receiver", False, True, timeout=10)
        _, independent, _ = connect("independent", True)
        report.update(reader=reader, independent=independent)
        quiet_since = None
        while time.monotonic() < deadline:
            if set(messages) == EXPECTED and len(messages) > COUNT:
                break # baseline failure: duplicate callback already proved
            if (set(messages) == EXPECTED and len(messages) == COUNT
                    and snapshot()["rows"] == 0 and all(i.is_published() for i in infos)):
                quiet_since = quiet_since or time.monotonic()
                if time.monotonic() - quiet_since >= 3:
                    break
            else:
                quiet_since = None
            time.sleep(.25)
        report.update(source_confirmed=sum(i.is_published() for i in infos),
                      received_unique=len(set(messages)), duplicates=len(messages)-len(set(messages)),
                      missing=sorted(EXPECTED-set(messages)), unexpected=sorted(set(messages)-EXPECTED),
                      final_db=snapshot(), elapsed_seconds=round(time.monotonic()-start,3))
        report["pass"] = (
            report["source_confirmed"] == COUNT and reader["connack"] and reader["suback"]
            and independent["connack"] and not report["missing"] and not report["unexpected"]
            and report["duplicates"] == 0 and report["final_db"]["rows"] == 0
            and report["final_db"]["bodies"] == 0
            and report["offline_samples"][-1]["rows"] == COUNT
            and report["offline_samples"][-1]["bodies"] == COUNT
            and report["offline_samples"][-1]["groups"] == [(0, 0, COUNT)]
            and report["elapsed_seconds"] <= SECONDS and quiet_since is not None)
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        for c in clients:
            try:
                c.disconnect()
                c.loop_stop()
            except Exception:
                pass
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        log.close()
        (root / "report.json").write_text(json.dumps(report, indent=2))
        print(json.dumps(report), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--disconnect", choices=["graceful", "abrupt"])
    parser.add_argument("--receive-max", type=int, choices=[16, 65535])
    args = parser.parse_args()
    binary = args.broker.resolve(strict=True)
    output = (args.out or Path(tempfile.mkdtemp(prefix="nanomq-offline-regression-"))).resolve()
    output.mkdir(parents=True, exist_ok=True)
    results = [run_case(binary, output, mode, rx)
               for mode in ([args.disconnect] if args.disconnect else ["graceful", "abrupt"])
               for rx in ([args.receive_max] if args.receive_max else [16, 65535])]
    (output / "summary.json").write_text(json.dumps(results, indent=2))
    print(f"Reports: {output}")
    return 0 if all(r["pass"] for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
