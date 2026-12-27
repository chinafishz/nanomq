#!/usr/bin/env python3
"""Exercise shared broker references with an online and preset offline MQTT5 reader.
Loopback-only fixture; no production configuration, network or data."""
import argparse, json, sqlite3, socket, subprocess, tempfile, time, threading, pathlib, os
import paho.mqtt.client as mqtt
from paho.mqtt.properties import Properties
from paho.mqtt.packettypes import PacketTypes

def eventually(fn, timeout=20):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        if fn(): return True
        time.sleep(.01)
    return False
def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1',0));return s.getsockname()[1]
def wait_port(port):
    try:
        with socket.create_connection(('127.0.0.1',port), .2):return True
    except OSError:return False
def counts(root):
    for path in root.glob('*.db'):
        try:
            with sqlite3.connect('file:'+str(path)+'?mode=ro',uri=True, timeout=1) as db:
                if db.execute("select count(*) from sqlite_master where name='t_main'").fetchone()[0]:
                    rows=db.execute("SELECT coalesce(p.client_id,'?'),count(*),sum(case when m.id is null and t.m_id>0 then 1 else 0 end) from t_main t left join t_pipe_client p on p.id=t.p_id left join t_msg m on m.id=t.m_id group by p.client_id order by p.client_id").fetchall()
                    return {'rows':rows,'bodies':db.execute('select count(*) from t_msg').fetchone()[0],'dangling':db.execute('select count(*) from t_main t left join t_msg m on t.m_id=m.id where t.m_id>0 and m.id is null').fetchone()[0]}
        except sqlite3.Error:pass
    return None
def client(cid, port, sub=False, manual=False, transport="tcp", cert=None):
    c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,cid,protocol=mqtt.MQTTv5,manual_ack=manual,transport="websockets" if transport=="ws" else "tcp")
    if transport=="ws": c.ws_set_options(path="/mqtt")
    if transport=="tls": c.tls_set(ca_certs=str(cert))
    connected,subscribed=threading.Event(),threading.Event()
    c.on_log=lambda c,u,level,line: print(f'{time.monotonic():.6f} {cid} {line}',flush=True) if cid=='online-A' else None
    messages=[]
    def on_connect(c,u,flags,reason,props):
        if reason.is_failure:return
        connected.set()
        if sub:c.subscribe('fixture/shared',qos=2)
    c.on_connect=on_connect
    c.on_subscribe=lambda *a:subscribed.set()
    def recv(c,u,m):
        messages.append((int(m.payload),m.mid,m.qos))
        if cid=='online-A': print(f'{time.monotonic():.6f} {cid} CALLBACK event={int(m.payload)} mid={m.mid}',flush=True)
    c.on_message=recv
    props=Properties(PacketTypes.CONNECT);props.SessionExpiryInterval=3600;props.ReceiveMaximum=16
    c.connect('127.0.0.1',port,keepalive=60,clean_start=False,properties=props)
    c.loop_start()
    if not connected.wait(10) or (sub and not subscribed.wait(10)):raise RuntimeError('connect/subscribe failed: '+cid)
    return c,messages
def stop_client(c):
    c.disconnect();c.loop_stop()
def main():
    ap=argparse.ArgumentParser();ap.add_argument('--binary',required=True);ap.add_argument('--events',type=int,default=1);ap.add_argument('--restart',action='store_true');ap.add_argument("--transport",choices=["tcp","ws","tls"],default="tcp");ap.add_argument("--retry-interval",type=int,default=10,choices=range(1,61),metavar="SECONDS");ap.add_argument("--burst",action="store_true");ap.add_argument("--hold-window",action="store_true");ap.add_argument("--delivery-timeout",type=int,default=180);ap.add_argument("--both-offline",action="store_true");ap.add_argument("--out",required=True);args=ap.parse_args()
    root=pathlib.Path(args.out).resolve();root.mkdir(parents=True,exist_ok=False);port=free_port()
    conf=root/'nanomq.conf'
    cert=root/'cert.pem'
    if args.transport=='tls':
        subprocess.run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-days','1','-keyout',str(root/'key.pem'),'-out',str(cert),'-subj','/CN=localhost','-addext','subjectAltName=IP:127.0.0.1'],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        (root/'key.pem').chmod(0o600)
        listen=f'listeners.ssl {{ bind = "127.0.0.1:{port}"\n certfile = "{cert}"\n keyfile = "{root}/key.pem"\n verify_peer = false }}'
    elif args.transport=='ws': listen=f'listeners.ws {{ bind = "127.0.0.1:{port}/mqtt" }}'
    else:listen=f'listeners.tcp {{ bind = "127.0.0.1:{port}" }}'
    conf.write_text(f"""system {{ enable_ipc_internal = false }}
mqtt {{
 max_packet_size = 1MB
 max_mqueue_len = 65535
 retry_interval = {args.retry_interval}s
 batch_resend = true
}}
{listen}
auth {{ allow_anonymous = true }}
sqlite {{
 disk_cache_size = 1500000
 mounted_file_path = "{root}/"
 flush_mem_threshold = 1
}}
preset.session.1 {{
 clientid = "offline-B"
 topic = [{{ qos = 2, remote_topic = "fixture/shared" }}]
}}
log {{ to = [console], level = warn }}
"""+('preset.session.2 { clientid = "online-A"\n topic = [{ qos = 2, remote_topic = "fixture/shared" }] }\n' if args.both_offline else ''))
    clients=[];proc=None;logs=[]
    def start():
        nonlocal proc
        l=open(root/f'broker-{len(logs)}.log','wb');logs.append(l)
        proc=subprocess.Popen([args.binary,'start','--conf',str(conf)],cwd=root,stdout=l,stderr=subprocess.STDOUT)
        if not eventually(lambda:wait_port(port),12):raise RuntimeError('broker failed to start')
    def stop():
        nonlocal proc
        if proc and proc.poll() is None:
            proc.terminate()
            try:proc.wait(timeout=8)
            except subprocess.TimeoutExpired:proc.kill();proc.wait()
        proc=None
    result={'transport':args.transport,'events':args.events,'restart':args.restart,'burst':args.burst,'hold_window':args.hold_window,'both_offline':args.both_offline,'retry_interval_seconds':args.retry_interval}
    try:
        start()
        if not args.both_offline:
            A, gotA=client('online-A',port,True,manual=True,transport=args.transport,cert=cert);clients.append(A)
        P,_=client('publisher',port,transport=args.transport,cert=cert);clients.append(P)
        pubs=[]
        for i in range(args.events):
            pub=P.publish('fixture/shared',str(i),qos=2)
            if args.both_offline or args.hold_window or (args.burst and i>0):
                pubs.append(pub)
                continue
            pub.wait_for_publish(10)
            if not pub.is_published():raise RuntimeError(f'publisher no ACK {i}')
            if not eventually(lambda:any(e[0]==i for e in gotA),10):raise RuntimeError(f'online A missed {i}')
            event=next(e for e in gotA if e[0]==i)
            if i==0:
                eventually(lambda:counts(root) and len(counts(root)['rows'])>=2,5)
                result['before_first_ack']=counts(root)
            A.ack(event[1],event[2])
            if args.burst and i==0:
                # Remaining window=16 messages are ACKed on callback, with no
                # publish/receive serial barrier.
                def receive(c,u,m):
                    gotA.append((int(m.payload),m.mid,m.qos))
                    c.ack(m.mid,m.qos)
                A.on_message=receive
        for pub in pubs:
            pub.wait_for_publish(30)
            if not pub.is_published():raise RuntimeError('burst publisher missed ACK')
        if args.hold_window:
            eventually(lambda:len(set(e[0] for e in gotA))>=min(args.events,16),10)
            # Do not ACK until two timer intervals elapsed: force full
            # downlink window under real QoS2 traffic.
            time.sleep(2*args.retry_interval+1)
            result['held_window_unique']=len(set(e[0] for e in gotA))
            result['held_window_total_callbacks']=len(gotA)
            result['held_window_db']=counts(root)
            def receive(c,u,m):
                gotA.append((int(m.payload),m.mid,m.qos))
                print(f'{time.monotonic():.6f} online-A CALLBACK event={int(m.payload)} mid={m.mid}',flush=True)
                c.ack(m.mid,m.qos)
            A.on_message=receive
            for mid,qos in sorted(set((e[1],e[2]) for e in gotA)):
                A.ack(mid,qos)
            result['held_window_limit_pass']=result['held_window_unique']==min(args.events,16)
        if not args.both_offline:
            eventually(lambda:len(set(e[0] for e in gotA))==args.events, args.delivery_timeout)
        for c in clients:stop_client(c)
        clients=[]
        if args.both_offline:
            result['before_first_ack']=counts(root)
        if args.restart:stop();start()
        if args.both_offline:
            A,gotA=client('online-A',port,True,transport=args.transport,cert=cert);clients.append(A)
            eventually(lambda:len(set(e[0] for e in gotA))==args.events, args.delivery_timeout)
            stop_client(A);clients=[]
        time.sleep(.5)
        result['after_online_ack']=counts(root)
        result['online_unique']=len(set(e[0] for e in gotA))
        result['online_duplicates']=len(gotA)-result['online_unique']
        B,gotB=client('offline-B',port,True,transport=args.transport,cert=cert);clients.append(B)
        eventually(lambda:len(set(e[0] for e in gotB))==args.events, args.delivery_timeout)
        # Wait for final ACK processing and take counts after a stable
        # final receipt observation, not before the fixed settling delay.
        eventually(lambda:counts(root) and not counts(root)['rows'], min(30,args.delivery_timeout))
        time.sleep(1)
        stop_client(B);clients=[]
        result['offline_unique']=len(set(e[0] for e in gotB))
        result['offline_duplicates']=len(gotB)-result['offline_unique']
        result['missing']=sorted(set(range(args.events))-set(e[0] for e in gotB))
        result['after_offline_ack']=counts(root)
        result['unique_delivery_pass']=result['online_unique']==args.events and not result['missing']
        post_a=result['after_online_ack'];post_b=result['after_offline_ack']
        result['reference_integrity_pass']=bool(post_a and post_b and post_a['dangling']==0 and post_b['dangling']==0 and post_a['bodies']==args.events and post_a['rows']==[('offline-B',args.events,0)] and post_b['rows']==[] and post_b['bodies']==0)
        result['no_duplicates_pass']=result['online_duplicates']==0 and result['offline_duplicates']==0
        def repeated(events):
            seen={}
            for event,pid,qos in events:seen.setdefault(event,[]).append(pid)
            return {event:pids for event,pids in seen.items() if len(pids)>1}
        result['online_repeated_packet_ids']=repeated(gotA)
        result['offline_repeated_packet_ids']=repeated(gotB)
        result['pass']=result['unique_delivery_pass'] and result['reference_integrity_pass'] and result['no_duplicates_pass'] and (not args.hold_window or result['held_window_limit_pass'])
    except Exception as e:
        result['error']=str(e);result['pass']=False
    finally:
        for c in clients:stop_client(c)
        stop()
        for f in logs:f.close()
        result['final_db']=counts(root)
        (root/'report.json').write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2))
    raise SystemExit(0 if result['pass'] else 1)
if __name__=='__main__':main()
