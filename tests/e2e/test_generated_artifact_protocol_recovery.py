"""Real SSE adapter -> runner -> renderer -> Web download / Telegram upload."""
import asyncio
from contextlib import contextmanager
from datetime import datetime, UTC
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
import shlex
import threading

import pytest
pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker product boundary')


@contextmanager
def model_boundary(decide):
    bodies=[]
    class Server(BaseHTTPRequestHandler):
        protocol_version='HTTP/1.1'
        def do_POST(self):
            body=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            bodies.append(body)
            events=decide(body)
            payload=''.join('data: '+json.dumps(e,ensure_ascii=False)+'\n\n' for e in events).encode()
            self.send_response(200);self.send_header('Content-Type','text/event-stream')
            self.send_header('Content-Length',str(len(payload)));self.end_headers();self.wfile.write(payload)
        def log_message(self,*args):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Server)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:yield 'http://127.0.0.1:'+str(server.server_port),bodies
    finally:server.shutdown();server.server_close();thread.join(2)


@contextmanager
def upload_boundary(messages=None):
    from email.parser import BytesParser
    from email.policy import default
    from urllib.parse import parse_qs
    uploads=[]
    class Server(BaseHTTPRequestHandler):
        def do_POST(self):
            raw=self.rfile.read(int(self.headers.get('Content-Length',0)))
            content_type=self.headers.get('Content-Type','')
            payload={}
            if content_type.startswith('multipart/'):
                message=BytesParser(policy=default).parsebytes(
                    b'Content-Type: '+content_type.encode()+b'\r\nMIME-Version: 1.0\r\n\r\n'+raw)
                for part in message.iter_parts():
                    name=part.get_param('name',header='content-disposition')
                    data=part.get_payload(decode=True)
                    if part.get_filename(): uploads.append(data)
                    else: payload[name]=data.decode()
            elif content_type.startswith('application/json'):payload=json.loads(raw)
            else:payload={k:v[0] for k,v in parse_qs(raw.decode()).items()}
            method=self.path.rsplit('/',1)[-1]
            if messages is not None: messages.append((method,dict(payload)))
            result={'id':700,'is_bot':True,'first_name':'Fixture','username':'fixture_bot'} if method=='getMe' else {
                'message_id':900,'date':1,'chat':{'id':42,'type':'private'},'text':payload.get('text','')}
            if method=='sendDocument':result['document']={'file_id':'file','file_unique_id':'unique','file_name':'guide'}
            if method=='sendPhoto':result['photo']=[{'file_id':'file','file_unique_id':'unique','width':600,'height':800}]
            body=json.dumps({'ok':True,'result':result}).encode()
            self.send_response(200);self.send_header('Content-Type','application/json')
            self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
        def log_message(self,*args):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Server)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:yield 'http://127.0.0.1:'+str(server.server_port)+'/bot',uploads
    finally:server.shutdown();server.server_close();thread.join(2)


def completed(content):
    return [{'type':'response.completed','response':{'status':'completed','output':content}}]


def text(value):
    return completed([{'type':'message','content':[{'type':'output_text','text':value if isinstance(value,str) else json.dumps(value)}]}])


def tool(name,arguments,identity):
    return completed([{'type':'function_call','call_id':identity,'name':name,'arguments':json.dumps(arguments)}])
