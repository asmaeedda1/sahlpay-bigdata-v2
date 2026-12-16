import json, os, statistics as st

base = "lake/checkpoints/silver"
lots = sorted(int(n) for n in os.listdir(f"{base}/offsets") if n.isdigit())
precedent, res = 0, []
for n in lots:
    lignes = open(f"{base}/offsets/{n}").read().splitlines()
    debut = json.loads(lignes[1])["batchTimestampMs"] / 1000
    total = sum(json.loads(lignes[2])["transactions"].values())
    fin = f"{base}/commits/{n}"
    if os.path.exists(fin):
        res.append((n, total - precedent, os.path.getmtime(fin) - debut))
    precedent = total

print(f"{'lot':>4}{'messages':>10}{'durée (s)':>11}{'msg/s':>9}")
for n, m, d in res:
    print(f"{n:>4}{m:>10}{d:>11.1f}{m / d:>9.0f}")

rattrapage = [m / d for _, m, d in res if m >= 4000]
normal = [d for _, m, d in res if m < 1500]
if rattrapage:
    print(f"\nDébit en rattrapage (médiane) : {st.median(rattrapage):.0f} msg/s")
if normal:
    print(f"Durée d'un lot en régime normal (médiane) : {st.median(normal):.1f} s (max {max(normal):.1f} s)")