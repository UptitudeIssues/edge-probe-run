#!/usr/bin/env python3
"""R38 GHA pusher v2: keep-alive 12 threads x 8 conns, gz chunk list, CF Queues API."""
import json, gzip, base64, ssl, http.client, time, threading, queue, argparse

UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36"

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--accounts", default="gha_accounts.json")
    ap.add_argument("--chunks", default="gha_chunks.txt.gz")
    ap.add_argument("--tag", default="e2")
    ap.add_argument("--threads", type=int, default=12)
    ap.add_argument("--conns", type=int, default=8)
    ap.add_argument("--timeout", type=int, default=1200)
    ap.add_argument("--sample", type=int, default=128)
    ap.add_argument("--onlyhit", type=int, default=1)
    ap.add_argument("--start", type=int, default=0)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--log-every", type=int, default=1000)
    a = ap.parse_args()

    acc = json.load(open(a.accounts))
    qs = [(x["aid"], base64.b64decode(x["t64"]).decode(), qid) for x in acc for qid in x["q"]]
    lines = []
    with gzip.open(a.chunks, "rt") as f:
        for l in f:
            p = l.strip().split()
            if len(p) == 2:
                j = int(p[0])
                if j < a.start: continue
                lines.append((j, p[1].split(",")))
    if a.limit: lines = lines[:a.limit]
    print("queues", len(qs), "msgs", len(lines), "range", lines[0][0] if lines else None, lines[-1][0] if lines else None, flush=True)
    if not lines: return

    jobs = queue.Queue()
    for it in lines: jobs.put(it)
    stats = {"ok": 0, "fail": 0}
    lock = threading.Lock()
    t0 = time.time()
    ctx = ssl.create_default_context()

    def mkreq(j, ips):
        aid, tk, qid = qs[j % len(qs)]
        msg = {"id": f"{a.tag}-{j:06d}", "mode": "rawhello", "port": 443, "sni": "api-pub.bitfi.one",
               "host": "api-pub.bitfi.one", "path": "/api/v1/public/tvl", "timeout": a.timeout,
               "conc": 8, "rb": 300, "ips": ips, "noack": True}
        if a.onlyhit:
            msg["onlyhit"] = 1
            if a.sample and (j % a.sample == 0): msg["sample"] = 1
        data = json.dumps({"body": json.dumps(msg, separators=(",", ":")), "content_type": "text"}).encode()
        path = f"/client/v4/accounts/{aid}/queues/{qid}/messages"
        hdrs = {"Authorization": f"Bearer {tk}", "Content-Type": "application/json", "Connection": "keep-alive", "User-Agent": UA}
        return path, data, hdrs

    def flush(slot, conns, pend):
        item = pend[slot]; pend[slot] = None
        j, (path, data, hdrs) = item
        ok = False
        try:
            r = conns[slot].getresponse(); r.read()
            if r.status == 200: ok = True
        except Exception:
            pass
        last_status = None
        if not ok:
            try: conns[slot].close()
            except Exception: pass
            conns[slot] = None
            for attempt in range(6):
                try:
                    c = http.client.HTTPSConnection("api.cloudflare.com", timeout=20, context=ctx)
                    c.request("POST", path, body=data, headers=hdrs)
                    r = c.getresponse(); r.read()
                    last_status = r.status
                    if r.status == 200: conns[slot] = c; ok = True; break
                    c.close()
                    if r.status in (400, 401): break
                    if r.status == 403: time.sleep(0.4 + 0.5 * attempt)
                    else: time.sleep(0.15 + 0.2 * attempt)
                except Exception:
                    last_status = "EXC"
                    time.sleep(0.15 + 0.2 * attempt)
        with lock:
            stats["ok" if ok else "fail"] += 1
            st = str(last_status) if not ok else "200"
            stats.setdefault("st", {})
            stats["st"][st] = stats["st"].get(st, 0) + 1
            done = stats["ok"] + stats["fail"]
            if done % a.log_every == 0 or done == len(lines):
                el = time.time() - t0
                print(f"[{time.strftime('%H:%M:%S', time.gmtime())}] pushed={done}/{len(lines)} ok={stats['ok']} fail={stats['fail']} rate={done/el:.1f}/s", flush=True)

    def worker(tid):
        conns = [None] * a.conns
        pend = [None] * a.conns
        idx = tid % a.conns
        while True:
            try: j, ips = jobs.get_nowait()
            except queue.Empty: break
            item = (j, mkreq(j, ips))
            while True:
                slot = idx % a.conns; idx += 1
                try:
                    if pend[slot] is not None: flush(slot, conns, pend)
                    path, data, hdrs = item[1]
                    c = conns[slot]
                    if c is None:
                        c = http.client.HTTPSConnection("api.cloudflare.com", timeout=20, context=ctx)
                        conns[slot] = c
                    c.request("POST", path, body=data, headers=hdrs)
                    pend[slot] = item
                    break
                except Exception:
                    try: conns[slot].close()
                    except Exception: pass
                    conns[slot] = None
                    pend[slot] = None
                    if time.time() - t0 > 3600 * 5: raise
                    time.sleep(0.05)
        for s in range(a.conns):
            if pend[s] is not None: flush(s, conns, pend)

    ths = [threading.Thread(target=worker, args=(i,)) for i in range(a.threads)]
    for t in ths: t.start()
    for t in ths: t.join()
    el = time.time() - t0
    print(f"DONE tag={a.tag} n={len(lines)} ok={stats['ok']} fail={stats['fail']} st={stats.get('st')} in {el:.1f}s rate={(stats['ok']+stats['fail'])/el:.1f}/s", flush=True)

if __name__ == "__main__":
    main()
