"""Générateur SahlPay. Remplacer par le producer.py du professeur s'il est disponible."""
import argparse, json, os, random, time
from datetime import datetime, timedelta, timezone

CITIES = ["Rabat", "Casablanca", "Kenitra", "Fes", "Marrakech", "Tanger", "Agadir", "Oujda"]
CATS = ["epicerie", "carburant", "telecom", "restauration", "pharmacie", "e-commerce"]
WALLETS = [f"W-{10000+i}" for i in range(3000)]
ROOT = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(ROOT, "data")

def merchants():
    r = random.Random(1)
    path = os.path.join(DATA, "merchants.json")
    ms = [{"merchant_id": f"M-{i:03d}", "name": f"Commerce {i}", "city": r.choice(CITIES),
           "category": r.choice(CATS), "latitude": round(r.uniform(30, 35.8), 5),
           "longitude": round(r.uniform(-9.6, -1.9), 5)} for i in range(1, 301)]
    with open(path, "w", encoding="utf-8") as f:
        f.writelines(json.dumps(m) + "\n" for m in ms)
    return ms

def device(w):
    return f"D-{int(w[2:])*7919 % 16**6:06x}"

def fraud_plan():
    r = random.Random(2)
    pool = r.sample(WALLETS, 40)
    return {"shared_device": {"D-fraud01": pool[:12]},
            "cycles": [pool[12:15], pool[15:18], pool[18:21]],
            "collectors": pool[21:23]}

class Gen:
    def __init__(self):
        self.ms, self.plan, self.n = merchants(), fraud_plan(), 0
        with open(os.path.join(DATA, "ground_truth.json"), "w") as f:
            json.dump(self.plan, f, indent=1)
        self.run = int(time.time()) % 100000   # évite de réutiliser les tx_id entre deux lancements

    def tx(self, payer, payee, dev, amount, t):
        self.n += 1
        kind = "P2M" if payee.startswith("M-") else "P2P"
        base = {"tx_id": f"TX-{self.run:05d}-{self.n:07d}", "type": kind, "payer_wallet": payer,
                "payee_id": payee, "device_id": dev, "city": random.choice(CITIES),
                "channel": random.choice(["APP", "QR", "USSD"]), "amount_mad": round(amount, 2)}
        states = ["INITIATED", "AUTHORIZED", "COMPLETED"]
        x = random.random()
        if x < 0.08:
            states = ["INITIATED", "REJECTED"]
        elif x < 0.10:
            states.append("REVERSED")
        return [dict(base, status=s, event_time=(t + timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ"))
                for i, s in enumerate(states)]

    def scenario(self, t):
        x = random.random()
        if x < 0.004:
            d, ws = next(iter(self.plan["shared_device"].items()))
            return self.tx(random.choice(ws), random.choice(self.ms)["merchant_id"], d, random.uniform(20, 500), t)
        if x < 0.007:
            c = random.choice(self.plan["cycles"])
            out = []
            for i in range(3):
                out += self.tx(c[i], c[(i+1) % 3], device(c[i]), random.uniform(3000, 9000), t)
            return out
        if x < 0.017:
            p = random.choice(WALLETS)
            return self.tx(p, random.choice(self.plan["collectors"]), device(p), random.uniform(5, 49), t)
        p = random.choice(WALLETS)
        payee = random.choice(self.ms)["merchant_id"] if random.random() < 0.7 else random.choice(WALLETS)
        return self.tx(p, payee, device(p), random.lognormvariate(4.8, 1.2), t)

def noisy(e):
    """~5 % en retard (jusqu'à 15 min), ~2 % de doublons."""
    if random.random() < 0.05:
        t = datetime.strptime(e["event_time"], "%Y-%m-%dT%H:%M:%SZ") - timedelta(minutes=random.uniform(1, 15))
        e = dict(e, event_time=t.strftime("%Y-%m-%dT%H:%M:%SZ"))
    return [e, e] if random.random() < 0.02 else [e]

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["file", "kafka"], default="file")
    ap.add_argument("--n", type=int, default=50000)
    ap.add_argument("--rate", type=float, default=20)
    ap.add_argument("--accel", type=float, default=1, help="1 s réelle = accel s d'event_time")
    a = ap.parse_args()
    os.makedirs(DATA, exist_ok=True)
    g = Gen()
    if a.mode == "file":
        start = datetime.now(timezone.utc) - timedelta(days=7)
        count = 0
        with open(os.path.join(DATA, "transactions_history.jsonl"), "w") as f:
            while count < a.n:
                for ev in g.scenario(start + timedelta(seconds=count * 12)):
                    for e in noisy(ev):
                        if count < a.n:
                            f.write(json.dumps(e) + "\n")
                            count += 1
        print(count, "événements écrits")
    else:
        from kafka import KafkaProducer
        p = KafkaProducer(bootstrap_servers=os.getenv("KAFKA", "kafka:9092"),
                          key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode())
        t0, sent = time.time(), 0
        while True:
            now = datetime.now(timezone.utc) + timedelta(seconds=(time.time() - t0) * (a.accel - 1))
            for ev in g.scenario(now):
                for e in noisy(ev):
                    p.send("transactions", key=e["payer_wallet"], value=e)
                    sent += 1
                    time.sleep(1 / a.rate)
            if sent % 200 < 3:
                print("envoyés:", sent, flush=True)
