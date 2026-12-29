#!/usr/bin/env python3
"""Native loopback-only regression of the synchronous durable routed encoder."""
import argparse, json, queue, socket, sqlite3, subprocess, threading, time
from pathlib import Path
import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties
from paho.mqtt.subscribeoptions import SubscribeOptions
p=argparse.ArgumentParser();p.add_argument('--broker',type=Path,required=True);p.add_argument('--root',type=Path,required=True);a=p.parse_args()
r=a.root.resolve();r.mkdir(parents=True);(r/'db').mkdir()
with socket.socket() as s:s.bind(('127.0.0.1',0));port=s.getsockname()[1]
(r/'config').write_text(f'''system {{ enable_ipc_internal=false }}
mqtt {{ max_packet_size=1MB
 max_mqueue_len=65535
 retry_interval=10s
 batch_resend=true }}
auth {{ allow_anonymous=true }}
sqlite {{ disk_cache_size=10000
 mounted_file_path="{r}/db/"
 flush_mem_threshold=1 }}
listeners.tcp {{ bind="127.0.0.1:{port}" }}
log {{ to=[console],level=warn }}
''')
log=(r/'broker.log').open('w');b=subprocess.Popen([str(a.broker.resolve()),'start','--conf',str(r/'config')],cwd=r,stdout=log,stderr=subprocess.STDOUT);clients=[];results={}
def connect(cid,proto=mqtt.MQTTv5):
 c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,cid,protocol=proto,reconnect_on_failure=False);clients.append(c)
 ready=threading.Event();acks=queue.Queue();msgs=queue.Queue()
 c.on_connect=lambda c,u,f,reason,props:ready.set() if not reason.is_failure else None
 c.on_subscribe=lambda c,u,mid,reasons,props:acks.put([x.value for x in reasons])
 c.on_message=lambda c,u,m:msgs.put(m)
 props=Properties(PacketTypes.CONNECT);props.SessionExpiryInterval=600;props.ReceiveMaximum=16
 if proto==mqtt.MQTTv5:c.connect('127.0.0.1',port,clean_start=False,properties=props)
 else:c.connect('127.0.0.1',port)
 c.loop_start();assert ready.wait(5);return c,acks,msgs
def sub(c,acks,topic,qos,subid=None,no_local=False,rap=False):
 props=Properties(PacketTypes.SUBSCRIBE)
 if subid:props.SubscriptionIdentifier=subid
 c.subscribe(topic,options=SubscribeOptions(qos=qos,noLocal=no_local,retainAsPublished=rap),properties=props)
 assert acks.get(timeout=5)==[qos]
def pub(c,topic,payload,qos,**kw):
 x=c.publish(topic,payload,qos=qos,**kw);x.wait_for_publish(5);assert x.is_published()
def quiet(q):
 try:m=q.get(timeout=.6);raise AssertionError(f'unexpected callback {m.topic}/{m.payload!r}')
 except queue.Empty:pass
def expect(q,payload,qos,ids=None,retain=None):
 m=q.get(timeout=5);assert m.payload==payload and m.qos==qos,(m.payload,m.qos)
 if ids is not None:assert sorted(m.properties.SubscriptionIdentifier)==sorted(ids)
 if retain is not None:assert m.retain==retain
 return m
try:
 for _ in range(100):
  try:
   with socket.create_connection(('127.0.0.1',port),timeout=.1):break
  except OSError:time.sleep(.1)
 A,aa,aq=connect('A'); B,ba,bq=connect('B'); P,pa,pq=connect('P')
 sub(A,aa,'sem/#',1,10,no_local=True)
 sub(A,aa,'sem/x',2,20,no_local=True)
 sub(B,ba,'sem/x',0,30)
 props=Properties(PacketTypes.PUBLISH);props.UserProperty=[('test-key','test-value')];props.ContentType='application/octet-stream';props.CorrelationData=b'123';props.MessageExpiryInterval=60
 pub(P,'sem/x',b'properties',2,properties=props)
 m=expect(aq,b'properties',2,[10,20]);assert m.properties.UserProperty==[('test-key','test-value')] and m.properties.CorrelationData==b'123' and m.properties.ContentType=='application/octet-stream'
 expect(bq,b'properties',0,[30]);quiet(aq);quiet(bq);results['overlap_max_qos_and_properties']=True
 pub(A,'sem/x',b'own',2);expect(bq,b'own',0,[30]);quiet(aq);results['no_local_and_qos0']=True
 pub(P,'sem/y',b'qos1',2);expect(aq,b'qos1',1,[10]);results['qos_downgrade']=True
 V,va,vq=connect('v311',mqtt.MQTTv311);pub(V,'sem/x',b'v311-source',1);expect(aq,b'v311-source',1,[10,20]);expect(bq,b'v311-source',0,[30]);results['v311_source_conversion']=True
 pub(P,'ret/x',b'retained',1,retain=True);sub(A,aa,'ret/x',1,40);expect(aq,b'retained',1,[40],True);results['retained_on_subscribe']=True
 sub(B,ba,'ret/x',1,50,rap=True);expect(bq,b'retained',1,[50],True);pub(P,'ret/x',b'live-retained',1,retain=True);expect(aq,b'live-retained',1,[40],False);expect(bq,b'live-retained',1,[50],True);results['retain_as_published']=True
 time.sleep(.5)
 with sqlite3.connect(r/'db/nano_qos_db.db') as db:
  counts=[db.execute('select count(*) from '+t).fetchone()[0] for t in('t_main','t_msg')]
 assert counts==[0,0],counts;results['final_references_and_bodies_empty']=True
except Exception as e:results['error']=repr(e)
finally:
 for c in clients:
  try:c.disconnect();c.loop_stop()
  except Exception:pass
 b.terminate()
 try:b.wait(5)
 except subprocess.TimeoutExpired:b.kill();b.wait()
 log.close()
(r/'report.json').write_text(json.dumps(results,indent=2));print(json.dumps(results));raise SystemExit(1 if 'error' in results else 0)
