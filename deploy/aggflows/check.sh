#!/usr/bin/env bash
# aggflows status on the VM: containers, restarts, memory, disk, symbols aggr-server
# couldn't match, and which markets produced trades recently (from the /historical API).
#   sudo bash /opt/aggflows/check.sh [MINUTES]      # default: last 15 closed minutes
set -euo pipefail
cd "$(dirname "$0")"
MINUTES="${1:-15}"
CONF="${AGGFLOWS_CONF:-/etc/aggflows}/aggr.config.json"
DATA="${AGGFLOWS_DATA:-/var/lib/aggflows}"

echo "== containers"
docker compose ps --format 'table {{.Service}}\t{{.Status}}'
for c in $(docker compose ps -q); do
  docker inspect -f '   {{.Name}}: restarts={{.RestartCount}} started={{.State.StartedAt}}' "$c"
done
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}'

echo "== disk"
du -sh "$DATA/influx" 2>/dev/null || true
df -h / | tail -1

echo "== unmatched symbols (logged while debug is on)"
docker compose logs --no-log-prefix aggr 2>&1 \
  | grep -oE "\[[A-Z_]+\.isMatching\] couldn't match .*" | sort -u || echo "   none"

echo "== markets, last $MINUTES closed minutes (1m bars)"
python3 - "$MINUTES" "$CONF" <<'PY'
import json, sys, time, urllib.parse, urllib.request

minutes, conf = int(sys.argv[1]), sys.argv[2]
pairs = json.load(open(conf))["pairs"]
to = (int(time.time() * 1000) // 60000 - 1) * 60000      # exclude the minute still forming
frm = to - minutes * 60000
url = "http://127.0.0.1:3000/historical/{}/{}/60000/{}".format(
    frm, to, urllib.parse.quote("+".join(pairs), safe=":+-"))
try:
    data = json.load(urllib.request.urlopen(url, timeout=30))
except Exception as e:
    sys.exit(f"   /historical failed: {e}")
cols = data.get("columns") or {}

def rows():
    for r in data.get("results", []):
        if isinstance(r, dict):              # pending 10s bar, time in ms
            yield {**r, "time": r["time"] / 1000}
        else:                                # stored bar, time in s
            yield {k: r[i] for k, i in cols.items()}

stats = {p: {"bars": 0, "vol": 0.0, "liq": 0.0, "last": None} for p in pairs}
for r in rows():
    s = stats.get(r.get("market"))
    if s is None:
        continue
    n = (r.get("cbuy") or 0) + (r.get("csell") or 0)
    if n > 0:
        s["bars"] += 1
        s["last"] = max(s["last"] or 0, r["time"])
    s["vol"] += (r.get("vbuy") or 0) + (r.get("vsell") or 0)
    s["liq"] += (r.get("lbuy") or 0) + (r.get("lsell") or 0)

silent = 0
print(f"   {'market':26} {'bars w/ trades':>14} {'volume $':>14} {'liq $':>12}  last trade bar")
for p in pairs:
    s = stats[p]
    last = time.strftime("%H:%M", time.gmtime(s["last"])) if s["last"] else "-"
    flag = "" if s["bars"] else "   <-- SILENT"
    silent += not s["bars"]
    print(f"   {p:26} {s['bars']:>8}/{minutes:<5} {s['vol']:>14,.0f} {s['liq']:>12,.0f}  {last}{flag}")
print(f"   {len(pairs) - silent}/{len(pairs)} markets reporting")
PY
