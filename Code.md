# NAT
```python
import asyncio, time, random

TTL = 8
NAT = {}        # (priv_ip, dst_ip, dst_port) -> (pub_port, last_seen)
PORT = 50000

Q_out = asyncio.Queue()  # internal -> server
Q_in  = asyncio.Queue()  # server -> NAT -> client
INBOXES = {}             # pub_port -> asyncio.Queue

def ts(): return f"{time.time()%1000:.3f}"
def log(who, msg): print(f"[{ts()}] {who:8} {msg}")

async def nat_out(pkt):
    global PORT
    key = (pkt['src'], pkt['dst'], pkt['dport'])
    if key in NAT:
        pub, _ = NAT[key]
        NAT[key] = (pub, time.time())
        INBOXES[pub] = pkt['inbox']
        log("NAT", f"REUSE  {pkt['src']}:{pkt['sport']} → :{pub} → {pkt['dst']}:{pkt['dport']}")
    else:
        pub = PORT; PORT += 1
        NAT[key] = (pub, time.time())
        INBOXES[pub] = pkt['inbox']
        log("NAT", f"CREATE {pkt['src']}:{pkt['sport']} → :{pub} → {pkt['dst']}:{pkt['dport']}  (ttl={TTL}s)")
    await Q_out.put({**pkt, 'sport': pub})

async def nat_in():
    while True:
        r = await Q_in.get()
        pub = r['dport']
        expired = [k for k,(p,t) in NAT.items() if p==pub and time.time()-t>=TTL]
        if expired or pub not in INBOXES:
            log("NAT", f"DROP   reply → :{pub}  (no mapping)")
        else:
            await INBOXES[pub].put(r)

async def expire_loop():
    while True:
        await asyncio.sleep(1)
        now = time.time()
        for k in list(NAT):
            pub, t = NAT[k]
            if now - t >= TTL:
                log("NAT", f"EXPIRE :{pub} ↔ {k[0]}  idle={now-t:.1f}s")
                del NAT[k]; INBOXES.pop(pub, None)

async def server():
    while True:
        p = await Q_out.get()
        log("SERVER", f"RX {p['src']}:{p['sport']} → :{p['dport']}  '{p['data']}'")
        await asyncio.sleep(0.05)
        await Q_in.put({'src':'203.0.113.1','sport':p['dport'],'dst':p['src'],'dport':p['sport'],'data':f"ACK({p['data']})"})

async def send(name, ip, dport, data):
    inbox = asyncio.Queue()
    sport = random.randint(1024, 65000)
    log(name, f"SEND   → 203.0.113.1:{dport}  '{data}'")
    await nat_out({'src':ip,'sport':sport,'dst':'203.0.113.1','dport':dport,'data':data,'inbox':inbox})
    try:
        r = await asyncio.wait_for(inbox.get(), timeout=2)
        log(name, f"RECV   ← :{r['sport']}  '{r['data']}'")
    except asyncio.TimeoutError:
        log(name, "TIMEOUT (mapping expired?)")

def show():
    print("\n── NAT TABLE ──────────────────────────────────")
    for (s,d,dp),(p,t) in NAT.items():
        idle = time.time()-t
        print(f"  {s} → :{p} → {d}:{dp}  idle={idle:.1f}s  ttl={max(0,TTL-idle):.1f}s")
    print(f"  (empty)" if not NAT else "", end="")
    print("───────────────────────────────────────────────\n")

async def main():
    asyncio.create_task(server())
    asyncio.create_task(nat_in())
    asyncio.create_task(expire_loop())
    await asyncio.sleep(0.05)

    print("\n=== DEMO 1: mapping reuse ===")
    for i in range(3):
        await send("C1", "10.0.0.11", 80, f"GET/{i+1}")
        await asyncio.sleep(0.3)
    show()

    print("=== DEMO 2: expiry ===")
    await send("C2", "10.0.0.12", 80, "hello")
    print(f"  waiting {TTL+1}s for expiry...")
    await asyncio.sleep(TTL + 1)
    show()
    await send("C2", "10.0.0.12", 80, "reconnect")
    show()

    print("=== DEMO 3: long-idle flow ===")
    await send("C3", "10.0.0.13", 443, "SSH_OPEN")
    print(f"  C3 idle. C4 sends keepalives. waiting {TTL+1}s...")
    for i in range(3):
        await asyncio.sleep(TTL / 3)
        await send("C4", "10.0.0.14", 80, f"ping-{i+1}")
    await asyncio.sleep(2)
    show()
    print("  C3 retransmits on 'live' connection (mapping gone):")
    await send("C3", "10.0.0.13", 443, "SSH_DATA")
    show()

asyncio.run(main())
