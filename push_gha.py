#!/usr/bin/env python3
import json, gzip, time, threading, queue, urllib.request, urllib.error, sys, base64
acc=json.load(open("gha_accounts.json"))
qs=[(a["aid"],base64.b64decode(a["t64"]).decode(),qid) for a in acc for qid in a["q"]]
lines=[]
with gzip.open("gha_chunks.txt.gz","rt") as f:
    for l in f:
        p=l.strip().split()
        if len(p)==2: lines.append((int(p[0]), p[1].split(",")))
print("accounts", len(acc), "queues", len(qs), "msgs", len(lines), flush=True)
jobs=queue.Queue()
for it in lines: jobs.put(it)
stats={"ok":0,"fail":0}; lock=threading.Lock(); fails=[]; t0=time.time()
def worker():
    while True:
        try: j, ips = jobs.get_nowait()
        except queue.Empty: return
        aid, tok, qid = qs[j % len(qs)]
        msg={"id":f"e2-{j:06d}","mode":"rawhello","port":443,"sni":"api-pub.bitfi.one","host":"api-pub.bitfi.one","path":"/api/v1/public/tvl","timeout":1200,"conc":8,"rb":300,"ips":ips,"noack":True,"onlyhit":1}
        if j%64==0: msg["sample"]=1
        data=json.dumps({"body":json.dumps(msg,separators=(",",":")),"content_type":"text"}).encode()
        url=f"https://api.cloudflare.com/client/v4/accounts/{aid}/queues/{qid}/messages"
        ok=False; last=""
        for attempt in range(5):
            try:
                req=urllib.request.Request(url, data=data, method="POST", headers={"Authorization":"Bearer "+tok,"Content-Type":"application/json"})
                with urllib.request.urlopen(req, timeout=15) as r:
                    if r.status==200: ok=True; break
            except urllib.error.HTTPError as e:
                last=f"{e.code}"; 
                if e.code in (429,500,502,503): time.sleep(0.3+0.2*attempt)
                elif e.code in (401,403): break
            except Exception as e:
                last=str(e)[:60]; time.sleep(0.2)
        with lock:
            stats["ok" if ok else "fail"]+=1
            if not ok: fails.append(j)
            d=stats["ok"]+stats["fail"]
            if d%2000==0 or d==len(lines):
                print(f"{time.strftime('%H:%M:%S', time.gmtime())} {d}/{len(lines)} ok={stats['ok']} fail={stats['fail']} rate={d/(time.time()-t0):.1f}/s last={last}", flush=True)
ths=[threading.Thread(target=worker) for _ in range(16)]
for t in ths: t.start()
for t in ths: t.join()
print("DONE", stats, "elapsed", round(time.time()-t0,1), "fails", fails[:50], flush=True)
