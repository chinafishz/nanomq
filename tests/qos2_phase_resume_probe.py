#!/usr/bin/env python3
"""Loopback MQTT5 packet-level regression. No field MQTT network or configuration."""
import argparse, json, socket, struct, time, pathlib, subprocess, sys, threading
import paho.mqtt.client as mqtt
from paho.mqtt.properties import Properties
from paho.mqtt.packettypes import PacketTypes

def vint(n):
    out=bytearray()
    while True:
        q,n=n%128,n//128;out.append(q|(128 if n else 0))
        if not n:return bytes(out)
def text(s):
    b=s.encode();return struct.pack('!H',len(b))+b
def write(sock,h,b=b''):sock.sendall(bytes([h])+vint(len(b))+b)
def read_exact(sock,n):
    b=b''
    while len(b)<n:
        x=sock.recv(n-len(b))
        if not x:raise EOFError("socket closed")
        b+=x
    return b
def read_packet(sock):
    h=read_exact(sock,1)[0];n=0;m=1
    while True:
        x=read_exact(sock,1)[0];n+=(x&127)*m;m*=128
        if not x&128:break
        if m>128**4:raise ValueError("malformed remaining length")
    return h,read_exact(sock,n)
def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]
def connect(p,cid,loggen,clean=False):
    s=socket.create_connection(('127.0.0.1',p),5);s.settimeout(15)
    props=b'\x11'+struct.pack('!I',3600)+b'\x21\x00\x10'
    write(s,0x10,text('MQTT')+bytes([5,2 if clean else 0])+struct.pack('!H',60)+vint(len(props))+props+text(cid))
    h,b=read_packet(s)
    assert h==0x20 and b[1]==0,(h,b.hex())
    loggen('CONNACK',session_present=bool(b[0]&1))
    return s,bool(b[0]&1)
def subscribe(s):
    write(s,0x82,b'\x00\x09\x00'+text('fixture/shared')+b'\x02')
    h,b=read_packet(s);assert h==0x90 and b[-1]==2,(h,b.hex())
def packet_pid(h,b):
    if h>>4==3:
        length=int.from_bytes(b[:2],'big');return int.from_bytes(b[2+length:4+length],'big')
    return int.from_bytes(b[:2],'big')
def next_msg(s,log,conn):
    h,b=read_packet(s);pid=packet_pid(h,b)
    log('recv',connection=conn,packet=h>>4,dup=bool(h&8),pid=pid,body=b.hex())
    return h,b,pid
def ack(s,log,conn,h,pid):
    write(s,h,struct.pack('!H',pid));log('send',connection=conn,packet=h>>4,pid=pid)
def run(binary,root,phase,restart,crash=False):
    root.mkdir(parents=True,exist_ok=False);p=port();logs=[];events=[];start_time=time.monotonic()
    def log(kind,**data):events.append(dict(t=round(time.monotonic()-start_time,6),kind=kind,**data))
    cfg=root/'broker.conf';cfg.write_text(f'''system {{ enable_ipc_internal = false }}
mqtt {{ retry_interval = 2s
 batch_resend = true
 max_mqueue_len = 65535 }}
listeners.tcp {{ bind = "127.0.0.1:{p}" }}
auth {{ allow_anonymous = true }}
sqlite {{ mounted_file_path = "{root}/"
 disk_cache_size = 1500000
 flush_mem_threshold = 1 }}
log {{ to = [console], level = warn }}
''')
    proc=None;P=None;A=None;report={"phase":phase,"restart":restart,"crash":crash}
    def start():
        nonlocal proc
        f=open(root/f'broker-{len(logs)}.log','wb');logs.append(f);proc=subprocess.Popen([binary,'start','--conf',str(cfg)],cwd=root,stdout=f,stderr=subprocess.STDOUT)
        deadline=time.monotonic()+12
        while time.monotonic()<deadline:
            try:
                with socket.create_connection(('127.0.0.1',p),.3):return
            except OSError:time.sleep(.05)
        raise RuntimeError('broker failed to start')
    def stop():
        nonlocal proc
        if proc and proc.poll() is None:
            proc.terminate()
            try:proc.wait(timeout=5)
            except subprocess.TimeoutExpired:proc.kill();proc.wait()
        proc=None
    def publisher():
        c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,'publisher',protocol=mqtt.MQTTv5);ev=threading.Event()
        c.on_connect=lambda *a:ev.set();c.connect('127.0.0.1',p,keepalive=60);c.loop_start()
        assert ev.wait(10)
        return c
    try:
        start();A,sp=connect(p,'fixture-resume',log,True);assert not sp;subscribe(A)
        P=publisher();pub=P.publish('fixture/shared','event-1',qos=2);pub.wait_for_publish(10);assert pub.is_published()
        h,b,pid=next_msg(A,log,1);assert h==0x34 and pid>0,(h,pid)
        if phase=='after-pubrec':
            ack(A,log,1,0x50,pid);rh,rb,rpid=next_msg(A,log,1);assert rh==0x62 and rpid==pid
        # No broker timer replay on this exact connection, even though ACK withheld.
        A.settimeout(5.5)
        try:
            h,b,pid2=next_msg(A,log,1);raise AssertionError(f'live timer replay: {h:02x} packet {pid2}')
        except socket.timeout:log('same_connection_no_replay')
        A.close();A=None;time.sleep(.3)
        if restart:
            P.disconnect();P.loop_stop();P=None
            if crash:proc.kill();proc.wait();proc=None;log('broker_SIGKILL')
            else:stop()
            start()
        A,sp=connect(p,'fixture-resume',log);assert sp,'persistent session not reported'
        h,b,pid2=next_msg(A,log,2);assert pid2==pid
        if phase=='before-pubrec':
            assert h==0x3c,(h,b.hex());ack(A,log,2,0x50,pid)
            h,b,pid2=next_msg(A,log,2);assert h==0x62 and pid2==pid
        else:assert h==0x62,(h,b.hex())
        ack(A,log,2,0x70,pid)
        A.settimeout(3)
        try:
            h,b,pid2=next_msg(A,log,2);raise AssertionError(f'unexpected post-completion packet: {h:02x} {pid2}')
        except socket.timeout:log('no_post_completion_replay')
        report['pass']=True
    except Exception as e:
        report['pass']=False;report['error']=repr(e)
    finally:
        if A:A.close()
        if P:P.disconnect();P.loop_stop()
        stop()
        for f in logs:f.close()
        report['trace']=events
        (root/'report.json').write_text(json.dumps(report,indent=2))
        print(json.dumps(report,indent=2))
    return report['pass']
if __name__=='__main__':
    a=argparse.ArgumentParser();a.add_argument('--binary',required=True);a.add_argument('--out',required=True);a.add_argument('--phase',choices=['before-pubrec','after-pubrec'],required=True);a.add_argument('--restart',action='store_true');a.add_argument('--crash',action='store_true');v=a.parse_args()
    sys.exit(not run(v.binary,pathlib.Path(v.out).resolve(),v.phase,v.restart,v.crash))
