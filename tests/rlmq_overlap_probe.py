#!/usr/bin/env python3
"""本机127.0.0.1旧会话断开/发布重叠诊断，固定100条和90秒。

操作日期：2026年12月29日。
需求背景：完全离线发布不能覆盖仍有rlmq发送积压时的关闭。
解决方案：相同broker配置比较完全离线与源端第N个确认时断开；仅合成UUID并可配置载荷背压。
入参：--broker Path、--root Path新目录、--mode str、--close-at int、--payload-bytes int、--trace bool。
出参report.json/trace.json；原broker.log和SQLite仅本地保留。关键逻辑：不修复源码，不外连，不补发，不延长90秒。
"""
import argparse
import collections
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import threading
import time
import uuid
import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties


def perform(args):
    # 操作日期：2026年12月29日；入参args:Namespace；出参90秒原生计数/逐UUID证据；关键逻辑：新目录/新端口/新数据库。
    os.umask(0o077);root=args.root;root.mkdir(mode=0o700,parents=True,exist_ok=False);(root/'db').mkdir()
    ids=[str(uuid.uuid4()) for _ in range(100)];allowed=set(ids);(root/'event-plan.json').write_text(json.dumps([{'event_id':v,'sequence':i} for i,v in enumerate(ids)]))
    with socket.socket() as sock:sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
    cert=root/'cert.pem'
    if args.transport=='tls':
        subprocess.run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-days','1','-keyout',str(root/'key.pem'),'-out',str(cert),'-subj','/CN=localhost','-addext','subjectAltName=IP:127.0.0.1'],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        listen=f'listeners.ssl {{ bind="127.0.0.1:{port}"\n certfile="{cert}"\n keyfile="{root}/key.pem"\n verify_peer=false }}'
    elif args.transport=='ws':listen=f'listeners.ws {{ bind="127.0.0.1:{port}/mqtt" }}'
    else:listen=f'listeners.tcp {{ bind="127.0.0.1:{port}" }}'
    config=root/'nanomq.conf';config.write_text(f'''system {{ enable_ipc_internal=false }}
mqtt {{ max_packet_size=1MB
 max_mqueue_len=65535
 retry_interval=10s
 batch_resend=true
}}
auth {{ allow_anonymous=true }}
sqlite {{ disk_cache_size=1500000
 mounted_file_path="{root}/db/"
 flush_mem_threshold=1
}}
{listen}
preset.session.1 {{ clientid="rlmq-receiver"
 topic=[{{qos=2,remote_topic="rlmq-isolated/up/event"}}]
}}
log {{ to=[console],level=warn }}
''')
    env=os.environ.copy();env['HNLZ_RLMQ_TRACE']='1' if args.trace else '0'
    log=(root/'private-broker.log').open('w');process=subprocess.Popen([str(args.broker.resolve()),'start','--conf',str(config)],cwd=root,env=env,stdout=log,stderr=subprocess.STDOUT)
    received=collections.Counter();confirmed=0;trigger=threading.Event();clients=[];errors=[];timeline=[];deadline=None;reports={}
    def stamp(stage):
        # 入参stage:str固定阶段；出参带UTC/单调时钟的控制时间线；关键逻辑：只数字/枚举，不含载荷。
        timeline.append({'stage':stage,'monotonic_ms':int(time.monotonic()*1000),'utc':datetime.now(timezone.utc).isoformat(),'source_confirmed':confirmed,'received_unique':len(received)})
    def make(local):
        # 入参local:bool；出参Paho客户端与连接/订阅Event和元数据；关键逻辑：MQTT5固定会话，不自动重连。
        ready=threading.Event();sub=threading.Event();meta={'connack':False,'suback':False}
        cl=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id='rlmq-receiver' if local else 'rlmq-source',protocol=mqtt.MQTTv5,reconnect_on_failure=False,transport='websockets' if args.transport=='ws' else 'tcp')
        if args.transport=='ws':cl.ws_set_options(path='/mqtt')
        if args.transport=='tls':cl.tls_set(ca_certs=str(cert))
        def connected(c,u,flags,reason,p):
            # 入参Paho连接参数；出参合法握手状态；关键逻辑：源端不订阅，接收器QoS2订阅。
            meta.update(connack=not reason.is_failure,reason=reason.value,session_present=flags.session_present);ready.set()
            if local and not reason.is_failure:c.subscribe('rlmq-isolated/#',qos=2)
        def subscribed(c,u,mid,reasons,p):
            # 入参订阅原因码；出参suback；关键逻辑：拒绝QoS降级。
            meta['suback']=all(r.value==2 for r in reasons);sub.set()
        def message(c,u,msg):
            # 入参仅本轮合成JSON；出参未去重Counter；关键逻辑：重复必须计数，不能按UUID去重掩盖。
            try:
                value=json.loads(msg.payload);eid=value['event_id']
                if eid not in allowed or value.get('rlmq_probe') is not True:errors.append('unexpected_payload');return
                if msg.qos!=2:errors.append('qos_not_2')
                received[eid]+=1
            except Exception:errors.append('payload_parse_error')
        def published(c,u,mid,reason,p):
            # 入参源端PUBCOMP回调；出参确认数量及断开触发Event；关键逻辑：全部100个publish只调用一次。
            nonlocal confirmed
            if reason.is_failure:errors.append('source_rejected')
            else:confirmed+=1
            if confirmed>=args.close_at:trigger.set()
        cl.on_connect=connected;cl.on_subscribe=subscribed;cl.on_message=message
        if not local:cl.on_publish=published
        props=Properties(PacketTypes.CONNECT);props.SessionExpiryInterval=604800;props.ReceiveMaximum=args.window
        cl.connect('127.0.0.1',port,keepalive=60,clean_start=False,properties=props);cl.loop_start();clients.append(cl)
        assert ready.wait(10) and meta['connack'],'connack_not_ready'
        if local:assert sub.wait(10) and meta['suback'],'suback_not_ready'
        return cl,meta
    def snapshot():
        # 入参本轮SQLite路径；出参行数及已知UUID正文存在性；关键逻辑：mode=ro，不输出正文。
        with sqlite3.connect((root/'db/nano_qos_db.db').as_uri()+'?mode=ro',uri=True,timeout=2) as db:
            db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
            result={'references':db.execute('SELECT count(*) FROM t_main').fetchone()[0],'bodies':db.execute('SELECT count(*) FROM t_msg').fetchone()[0]}
            present=set()
            for (data,) in db.execute('SELECT data FROM t_msg'):
                raw=data.encode() if isinstance(data,str) else data
                present.update(e for e in ids if e.encode() in raw[:2048])
            result['known_body_ids']=sorted(present);db.rollback();return result
    def disconnect_old():
        # 入参闭包old客户端与模式；出参控制时间线；关键逻辑：不使用新Client ID替换旧会话，不清队列。
        if args.mode=='overlap':assert trigger.wait(15),'source_trigger_missing'
        stamp('disconnect_intent')
        if args.disconnect=='graceful':old.disconnect()
        else:
            sock=old.socket()
            if sock is None:
                errors.append('abrupt_socket_missing');return
            try:
                raw=sock._socket if args.transport=='ws' else sock
                # Duplicate underlying TCP FD, not SSLSocket/WebSocket wrapper.
                # Wake the Paho network thread with transport EOF instead of
                # racing its TLS read/write state and closing its Python object.
                with socket.socket(fileno=os.dup(raw.fileno())) as abrupt:
                    abrupt.shutdown(socket.SHUT_RDWR)
            except Exception as exc:
                errors.append('abrupt_disconnect_failed:'+type(exc).__name__);return
        old.loop_stop();stamp('old_loop_stopped')
    report={'mode':args.mode,'transport':args.transport,'window':args.window,'disconnect':args.disconnect,'close_at_source_confirmed':args.close_at,'payload_padding_bytes':args.payload_bytes,'trace_enabled':args.trace,'reuse_receiver_object':args.reuse_receiver,'count':100,'deadline_seconds':90,'broker_sha256':hashlib.sha256(args.broker.read_bytes()).hexdigest(),'network_scope':'127.0.0.1 native NanoMQ, not an upstream integration','source_archive_replay_used':False,'pass':False}
    try:
        start=time.monotonic()
        while True:
            assert process.poll() is None,'broker_exited'
            try:
                with socket.create_connection(('127.0.0.1',port),timeout=.2):break
            except OSError:
                assert time.monotonic()-start<10,'listener_not_ready';time.sleep(.1)
        old,reports['warm']=make(True);stamp('warm_subscribed')
        if args.mode=='fully-offline':disconnect_old();time.sleep(1)
        source,reports['source']=make(False)
        start=time.monotonic();deadline=start+90;stamp('publish_start')
        closer=None
        if args.mode=='overlap':closer=threading.Thread(target=disconnect_old,daemon=True);closer.start()
        infos=[source.publish('rlmq-isolated/up/event',json.dumps({'event_id':eid,'sequence':i,'rlmq_probe':True,'pad':'x'*args.payload_bytes}),qos=2) for i,eid in enumerate(ids)]
        for info in infos:
            info.wait_for_publish(timeout=max(.01,deadline-time.monotonic()));assert info.is_published(),'source_pubcomp_timeout'
        stamp('source_all_confirmed')
        if closer:closer.join(timeout=10);assert not closer.is_alive(),'disconnect_did_not_finish';assert any(t['stage']=='old_loop_stopped' for t in timeline),'disconnect_not_observed'
        report['offline_snapshot']=snapshot()
        if args.reuse_receiver:
            # 操作日期：2026年12月29日；需求背景：新Paho对象会遗失客户端未完成QoS2接收状态。
            # 入参原old对象与已有_in_messages（不读取正文）；出参同对象重连，排除客户端丢状态干扰。
            # 关键逻辑：保留原对象内存，仅换合法连接回调，不修改Broker或业务计数。
            reports['warm']=reports['warm'].copy();meta={'connack':False,'suback':False};ready=threading.Event();sub=threading.Event()
            def resumed(c,u,flags,reason,properties):
                meta.update(connack=not reason.is_failure,reason=reason.value,session_present=flags.session_present);ready.set()
                if not reason.is_failure:c.subscribe('rlmq-isolated/#',qos=2)
            def resubscribed(c,u,mid,reasons,properties):
                meta['suback']=all(r.value==2 for r in reasons);sub.set()
            old.on_connect=resumed;old.on_subscribe=resubscribed;old.reconnect();old.loop_start()
            assert ready.wait(10) and meta['connack'] and sub.wait(10) and meta['suback'],'same_object_reconnect_failed'
            reader=old;reports['reader']=meta
        else:reader,reports['reader']=make(True)
        stamp('reader_subscribed')
        quiet=None
        while time.monotonic()<deadline:
            if len(received)==100 and confirmed==100:
                state=snapshot()
                if state['references']==0 and state['bodies']==0:
                    quiet=quiet or time.monotonic()
                    if time.monotonic()-quiet>=3:break
            time.sleep(.1)
        report['elapsed_seconds']=round(time.monotonic()-start,4);report['final_snapshot']=snapshot()
        report['pass']=confirmed==100 and len(received)==100 and sum(received.values())==100 and not errors and report['elapsed_seconds']<=90
    except Exception as exc:report['error']=str(exc)
    finally:
        # 操作日期：2026年12月29日；需求背景：排除测试清理flush；入参当前单调时钟；出参评分结束边界int。
        report['native_gate_monotonic_ms']=int(time.monotonic()*1000)
        report.update(source_pubcomp=confirmed,received_unique=len(received),duplicates=sum(max(n-1,0) for n in received.values()),missing_ids=sorted(allowed-set(received)),errors=errors,connections=reports,timeline=timeline)
        for cl in clients:
            try:cl.disconnect();cl.loop_stop()
            except Exception:pass
        if process.poll() is None:
            process.terminate()
            try:process.wait(timeout=5)
            except subprocess.TimeoutExpired:process.kill();process.wait()
        log.close()
    # 操作日期：2026年12月29日；需求背景：必须逐UUID关联flush与之前持久化，而非整体猜测。
    # 入参专用前缀JSON行；出参trace.json及缺失UUID的阶段序列；关键逻辑：只保留本轮UUID或管道空UUID元数据。
    traces=[]
    for line in (root/'private-broker.log').read_text(errors='replace').splitlines():
        if line.startswith('[HNLZ-RLMQ] '):
            row=json.loads(line[len('[HNLZ-RLMQ] '):])
            if not row['uuid'] or row['uuid'] in allowed:traces.append(row)
    chains={e:[r for r in traces if r['uuid']==e and r['at_ms']<=report['native_gate_monotonic_ms']] for e in report['missing_ids']}
    report['missing_trace_chains']=chains
    report['trace_stage_counts']=dict(collections.Counter(r['stage'] for r in traces))
    matched=[]
    for eid,chain in chains.items():
        flushed=[r for r in chain if r['stage']=='RLMQ_FLUSH_FREE']
        for row in flushed:
            prior=[r for r in chain if r['at_ms']<=row['at_ms']]
            if any(r['stage']=='RLMQ_ENQUEUE' for r in prior) and any(r['stage']=='CLOSE_KEEP_QUEUED' for r in prior) and not any(r['stage'].startswith('PERSIST_') and r['value']==0 for r in prior):matched.append(eid);break
    report['missing_matched_rlmq_unpersisted_flush']=sorted(matched)
    # 操作日期：2026年12月29日；需求背景：实际可能为停放后入队、交接close_pipe释放；入参逐UUID链；出参独立机制集合。
    handoff=[]
    for eid,chain in chains.items():
        stages={r['stage'] for r in chain}
        if {'RLMQ_ENQUEUE_PARKED','CLOSE_PIPE_QUEUED','RLMQ_FLUSH_FREE'}<=stages and not any(r['stage'].startswith('PERSIST_') and r['value']==0 for r in chain):handoff.append(eid)
    report['missing_matched_post_close_handoff_flush']=sorted(handoff)
    (root/'trace.json').write_text(json.dumps(traces,indent=2));(root/'report.json').write_text(json.dumps(report,indent=2))
    # 操作日期：2026年12月29日；入参完整report；出参有界进度，UUID清单保留JSON不刷屏。
    progress={k:v for k,v in report.items() if k not in ('missing_trace_chains','timeline','offline_snapshot','final_snapshot','missing_ids','missing_matched_rlmq_unpersisted_flush','missing_matched_post_close_handoff_flush')}
    progress.update(matched_handoff_count=len(handoff),missing_count=len(report['missing_ids']),matched_flush_count=len(matched))
    print(json.dumps(progress),flush=True)
    return 0 if report['pass'] else 1


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--broker',type=Path,required=True);p.add_argument('--root',type=Path,required=True)
    p.add_argument('--mode',choices=('fully-offline','overlap'),required=True);p.add_argument('--disconnect',choices=('graceful','abrupt'),default='graceful');p.add_argument('--close-at',type=int,default=1);p.add_argument('--payload-bytes',type=int,choices=(0,65536,262144,524288),default=0);p.add_argument('--trace',action='store_true');p.add_argument('--reuse-receiver',action='store_true');p.add_argument('--transport',choices=('tcp','tls','ws'),default='tcp');p.add_argument('--window',type=int,choices=(16,65535),default=16)
    a=p.parse_args();a.root=a.root.resolve();raise SystemExit(perform(a))
