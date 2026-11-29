"""ReliableNet local simulator: stdlib-only HTTP server and deterministic ARQ engine."""
from __future__ import annotations
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse
import heapq, json, random, time

@dataclass
class Packet:
    id: int
    seq: int
    payload: str
    checksum: int
    retries: int = 0

def checksum(payload: str) -> int:
    return sum(payload.encode("utf-8")) % 65536

def segment(message: str, size: int) -> list[str]:
    raw = message.encode("utf-8")
    chunks=[]
    for i in range(0, len(raw), size):
        chunks.append(raw[i:i+size].decode("utf-8", errors="ignore"))
    # UTF-8 characters are never split: size means a maximum byte target.
    if raw and not chunks: return [message]
    # Re-chunk by code point so a multibyte character crossing a byte edge is retained.
    out=[]; current=""; used=0
    for char in message:
        n=len(char.encode("utf-8"))
        if current and used+n > size: out.append(current); current=""; used=0
        current+=char; used+=n
    if current: out.append(current)
    return out

def simulate(cfg: dict) -> dict:
    protocol=cfg.get("protocol", "Selective Repeat")
    if protocol not in ("Stop-and-Wait", "Go-Back-N", "Selective Repeat"): raise ValueError("Unknown protocol")
    message=str(cfg.get("message", "Reliable data transfer"))
    size=max(1,min(4096,int(cfg.get("packetSize",8))))
    chunks=segment(message,size)
    if not chunks: chunks=[""]
    n=len(chunks); requested_win=max(1,int(cfg.get("windowSize",4))); win=max(1,min(n,requested_win))
    space=max(2,int(cfg.get("sequenceSpace",16)))
    if protocol=="Go-Back-N" and requested_win>space-1: raise ValueError("Go-Back-N window must be at most sequence space minus one.")
    if protocol=="Selective Repeat" and requested_win>space//2: raise ValueError("Selective Repeat window must be at most half the sequence space.")
    timeout=max(2,int(cfg.get("timeout",12))); delay=max(1,int(cfg.get("delay",3)))
    loss=float(cfg.get("loss",0))/100; ackloss=float(cfg.get("ackLoss",0))/100; corrupt=float(cfg.get("corruption",0))/100
    loss=max(0,min(.95,loss)); ackloss=max(0,min(.95,ackloss)); corrupt=max(0,min(.95,corrupt))
    rng=random.Random(int(cfg.get("seed",42)))
    events=[]; serial=0; now=0; log=[]; tx=[]; delivered={}; ack_sent=0; ack_recv=0; timeouts=0
    base=0; nxt=0; recv_base=0; recvbuf=set(); acked=set(); timer_gen={}; packets=[Packet(i,i%space,ch,checksum(ch)) for i,ch in enumerate(chunks)]
    def emit(t,kind,text,seq=None,details=None):
        log.append({"time":t,"kind":kind,"text":text,"seq":seq,"details":details or {}})
    def push(t,kind,data):
        nonlocal serial
        serial+=1; heapq.heappush(events,(t,serial,kind,data))
    def send(i,t,retrans=False):
        p=packets[i]; p.retries+=int(retrans); tx.append({"packet":i,"time":t,"retransmission":retrans})
        emit(t,"retransmit" if retrans else "send",f"{'Retransmit' if retrans else 'Send'} data packet #{i+1} (seq {p.seq})",p.seq)
        timer_gen[i]=timer_gen.get(i,0)+1; push(t+timeout,"timeout",(i,timer_gen[i]))
        if rng.random()<loss: emit(t+delay,"loss",f"Data packet seq {p.seq} lost in channel",p.seq); return
        isbad=rng.random()<corrupt
        push(t+delay,"data",(i,isbad))
    def fill(t):
        nonlocal nxt
        limit=1 if protocol=="Stop-and-Wait" else win
        while nxt<n and nxt<base+limit:
            send(nxt,t); nxt+=1
    fill(0)
    max_events=100000
    while events and len(log)<max_events and len(delivered)<n:
        t,_,kind,data=heapq.heappop(events); now=t
        if kind=="timeout":
            i,gen=data
            if timer_gen.get(i)!=gen or i in acked: continue
            timeouts+=1; emit(t,"timeout",f"Timeout for seq {packets[i].seq}",packets[i].seq)
            if protocol=="Go-Back-N":
                for j in range(base,nxt):
                    if j not in acked: send(j,t,True)
            else: send(i,t,True)
        elif kind=="data":
            i,isbad=data; p=packets[i]
            if isbad:
                emit(t,"corrupt",f"Packet seq {p.seq} failed checksum validation",p.seq,{"sent":p.checksum,"received":(p.checksum+1)%65536})
                if protocol=="Go-Back-N": ack=recv_base-1
                elif protocol=="Selective Repeat": ack=None
                else: ack=recv_base-1
            else:
                emit(t,"receive",f"Receiver got data seq {p.seq}",p.seq,{"checksum":p.checksum})
                if protocol=="Selective Repeat":
                    if recv_base <= i < recv_base+win:
                        if i not in delivered: recvbuf.add(i)
                        while recv_base in recvbuf:
                            delivered[recv_base]=packets[recv_base].payload; recvbuf.remove(recv_base); emit(t,"deliver",f"Deliver packet #{recv_base+1} to application",packets[recv_base].seq); recv_base+=1
                    ack=i
                else:
                    if i==recv_base:
                        delivered[i]=p.payload; emit(t,"deliver",f"Deliver packet #{i+1} to application",p.seq); recv_base+=1
                    elif i<recv_base: emit(t,"duplicate",f"Discard duplicate seq {p.seq}",p.seq)
                    else: emit(t,"out-of-order",f"Discard out-of-order seq {p.seq}; expecting {packets[recv_base].seq if recv_base<n else 'end'}",p.seq)
                    ack=recv_base-1
            if ack is not None:
                ack_sent+=1
                emit(t,"ack-send",f"Send {'ACK' if protocol=='Selective Repeat' else 'cumulative ACK'} {packets[ack].seq if ack>=0 else 'none'}",packets[ack].seq if ack>=0 else None)
                if rng.random()<ackloss: emit(t+delay,"loss",f"ACK lost on return path",packets[ack].seq if ack>=0 else None)
                else: push(t+delay,"ack",ack)
        elif kind=="ack":
            ack_recv+=1; emit(t,"ack-receive",f"Sender received ACK {packets[data].seq if data>=0 else 'none'}",packets[data].seq if data>=0 else None)
            if data>=0:
                if protocol=="Selective Repeat":
                    if data not in acked: acked.add(data); timer_gen[data]=timer_gen.get(data,0)+1
                    old=base
                    while base in acked: base+=1
                    if base>old: fill(t)
                elif data>=base:
                    for j in range(base,min(data+1,nxt)): acked.add(j); timer_gen[j]=timer_gen.get(j,0)+1
                    base=data+1; fill(t)
    complete=len(delivered)==n
    assembled="".join(delivered[i] for i in sorted(delivered))
    retrans=sum(x["retransmission"] for x in tx); totalbits=sum(len(v.encode("utf-8"))*8 for v in delivered.values())
    duration=max(now,1); metrics={"originalPackets":n,"transmissions":len(tx),"deliveredPackets":len(delivered),"lostOrCorrupt":sum(e["kind"] in ("loss","corrupt") and "ACK" not in e["text"] for e in log),"acksSent":ack_sent,"acksReceived":ack_recv,"retransmissions":retrans,"timeouts":timeouts,"simulatedTime":now,"throughput":round(totalbits/duration,2),"deliveryRatio":round(len(delivered)/n*100,1),"retransmissionRate":round(retrans/len(tx)*100,1),"complete":complete}
    return {"protocol":protocol,"message":message,"reassembled":assembled,"packets":[{"id":p.id,"seq":p.seq,"payload":p.payload,"checksum":p.checksum,"retransmissions":p.retries} for p in packets],"events":log,"metrics":metrics,"config":cfg,"receiverBuffer":sorted(recvbuf)}

class Handler(BaseHTTPRequestHandler):
    def send_json(self, code, obj):
        raw=json.dumps(obj,ensure_ascii=False).encode(); self.send_response(code); self.send_header("Content-Type","application/json; charset=utf-8"); self.send_header("Access-Control-Allow-Origin","*"); self.send_header("Content-Length",str(len(raw))); self.end_headers(); self.wfile.write(raw)
    def do_OPTIONS(self): self.send_response(204); self.send_header("Access-Control-Allow-Origin","*"); self.send_header("Access-Control-Allow-Headers","Content-Type"); self.end_headers()
    def do_GET(self):
        if self.path=="/api/health": self.send_json(200,{"ok":True,"service":"ReliableNet"}); return
        if self.path in ("/", "/index.html"):
            try: raw=open("index.html","rb").read()
            except OSError: self.send_json(404,{"error":"index.html missing"}); return
            self.send_response(200); self.send_header("Content-Type","text/html; charset=utf-8"); self.end_headers(); self.wfile.write(raw); return
        self.send_json(404,{"error":"Not found"})
    def do_POST(self):
        if self.path not in ("/api/simulations", "/api/simulations/compare"): self.send_json(404,{"error":"Not found"}); return
        try:
            cfg=json.loads(self.rfile.read(int(self.headers.get("Content-Length","0"))) or b"{}")
            if self.path.endswith("compare"):
                results=[simulate({**cfg,"protocol":p}) for p in ("Stop-and-Wait","Go-Back-N","Selective Repeat")]
                self.send_json(200,{"results":results})
            else: self.send_json(200,simulate(cfg))
        except (ValueError,TypeError,json.JSONDecodeError) as e: self.send_json(400,{"error":str(e)})
    def log_message(self,*args): pass

if __name__=="__main__":
    port=8765
    print(f"ReliableNet ready at http://127.0.0.1:{port}")
    ThreadingHTTPServer(("127.0.0.1",port),Handler).serve_forever()
