"""Live Counters: which items top players buy more often than usual against each enemy hero.

Reads match_player from deadlock-api's data lake (same files and helpers as pro_usage.py).

  python3 counters.py <tracked.json> <items.json> <out.json> [days]
      tracked.json: [account_id, ...]  the top players whose purchases count (written by build_data.js)
      items.json:   {"data": {item id: [name, image, slot, tier]}}  shop items (written by build_data.js)
      out.json:     {"v": 1, "generatedAt", "days", "games",
                     "heroes": {enemy hero id: {"n": games facing it,
                                "items": [[item, lift x100, % of those games x10, games], ...]}},
                     "items":  {item id: [name, slot, tier, image URL]},
                     "names":  {hero id: [name, image URL, class name]}}   (heroes from deadlock-api's assets, if reachable)

Method, per enemy hero E and shop item I, over tracked players' ranked games in the window:
  actual   = games facing E in which the player bought I (and kept it 5+ minutes)
  expected = for the same games, the rate of I on the player's own hero in games without E, summed
             (so a hero that always buys I anyway doesn't make I look like a counter)
  lift     = actual / expected      shown as "bought 2.4x as often"
Kept when actual >= MIN_GAMES and lift >= MIN_LIFT, or lift >= COUNTER_LIFT for the mod's counter items
(counter_items.json, written by the mod's tools/make_counter_list.js); counters ranked first, then by lift x log(actual).
No win rates: buyers of defensive items are often already behind, so win rate would mislead.

Needs: pip install duckdb
"""
import json
import math
import os
import sys
import time
import urllib.request

import duckdb

from pro_usage import (SCAN_BATCH, USER_AGENT, SCAN_FAIL_STREAK, SCAN_MAX_FAILED, SCAN_TRIES, connect,
                       manifest, match_player_files, patient_http)

DAYS = 21          # recent enough to follow balance patches, big enough for rare heroes
MIN_GAMES = 60     # games facing E with I bought, below this the lift is noise
MIN_LIFT = 1.15
COUNTER_LIFT = 1.05  # lower bar for real counter items: staples like Dispel Magic rarely reach 1.15 per hero
TOP = 12           # items kept per enemy hero (the tab shows them by tier)
KEEP_S = 300       # an item sold within 5 minutes of buying (a stepping stone) doesn't count
HEROES_URL = "https://assets.deadlock-api.com/v2/heroes?only_active=true"


def hero_names():
    """{hero id: [name, small image URL]}; {} when the assets host can't be reached (the mod then
    uses the game's own hero names)."""
    try:
        req = urllib.request.Request(HEROES_URL, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as r:
            heroes = json.load(r)
    except Exception as e:
        print(f"hero names skipped: {e}", flush=True)
        return {}
    out = {}
    for h in heroes or []:
        img = h.get("images") or {}
        out[str(h["id"])] = [h.get("name", ""), img.get("icon_image_small") or img.get("minimap_image") or "", h.get("class_name", "")]
    return out


def run(tracked_path, items_path, out_path, days=DAYS):
    tracked = sorted({int(x) for x in json.load(open(tracked_path))})
    shop = (json.load(open(items_path)) or {}).get("data", {}) if os.path.exists(items_path) else {}
    now = int(time.time())
    since = now - days * 86400
    con = connect()

    listing, _ = match_player_files(manifest(), since)
    if not listing:
        raise SystemExit("no match_player files for the window")
    print(f"counters: reading {len(listing)} match_player files ({days} days)", flush=True)
    if listing[0][1].startswith("http"):
        con.execute("INSTALL httpfs; LOAD httpfs;")
        patient_http(con)

    con.execute("CREATE TABLE watch(id UBIGINT)")
    con.executemany("INSERT INTO watch VALUES (?)", [(i,) for i in tracked])
    con.execute("CREATE TABLE p (match_id UBIGINT, team VARCHAR, hero_id UBIGINT)")          # everyone
    con.execute("CREATE TABLE b (match_id UBIGINT, account_id UBIGINT, team VARCHAR, hero_id UBIGINT)")  # tracked
    con.execute("CREATE TABLE bi (match_id UBIGINT, account_id UBIGINT, item UBIGINT)")      # their items

    logged = []

    def scan(files):
        con.execute(f"CREATE OR REPLACE VIEW mp AS SELECT * FROM read_parquet({[u for _, u in files]!r}, union_by_name = true)")
        types = {r[0]: r[1].upper() for r in con.execute("DESCRIBE mp").fetchall()}
        if not logged:
            print("match_player columns: " + ", ".join(f"{c} {t}" for c, t in sorted(types.items())), flush=True)
            logged.append(True)
        for need in ("team", "hero_id", "items.item_id"):
            if need not in types:
                raise SystemExit(f"match_player has no {need} column: counters can't be worked out")
        st = "epoch(start_time)" if ("TIMESTAMP" in types.get("start_time", "") or "DATE" in types.get("start_time", "")) \
            else "CAST(start_time AS BIGINT)"
        mm = types.get("match_mode", "")
        ranked = "CAST(match_mode AS VARCHAR) = 'Ranked'" if ("VARCHAR" in mm or "ENUM" in mm) else "CAST(match_mode AS INTEGER) = 4"
        sold = '"items.sold_time_s"' if "items.sold_time_s" in types else 'list_transform("items.item_id", x -> 0)'
        bought = '"items.game_time_s"' if "items.game_time_s" in types else 'list_transform("items.item_id", x -> 0)'
        con.execute(f"""CREATE OR REPLACE TEMP TABLE cur AS
            SELECT match_id, account_id, CAST(team AS VARCHAR) AS team, hero_id,
                   "items.item_id" AS ids, {bought} AS bt, {sold} AS sold
            FROM mp WHERE {st} >= {since} AND {ranked}""")
        con.execute("INSERT INTO p SELECT DISTINCT match_id, team, hero_id FROM cur")
        con.execute("INSERT INTO b SELECT DISTINCT match_id, account_id, team, hero_id FROM cur WHERE account_id IN (SELECT id FROM watch)")
        con.execute(f"""INSERT INTO bi
            SELECT DISTINCT match_id, account_id, item FROM (
                SELECT match_id, account_id, unnest(ids) AS item, unnest(bt) AS t, unnest(sold) AS s
                FROM cur WHERE account_id IN (SELECT id FROM watch))
            WHERE s = 0 OR s IS NULL OR s - t >= {KEEP_S}""")

    t0, failed, streak = time.time(), 0, 0
    batches = [listing[i:i + SCAN_BATCH] for i in range(0, len(listing), SCAN_BATCH)]

    def read(files, label, tries):
        for attempt in range(1, tries + 1):
            try:
                scan(files)
                return True
            except duckdb.Error as e:
                print(f"{label} try {attempt} failed: {str(e).splitlines()[0][:160]}", flush=True)
                if attempt < tries and files[0][1].startswith("http"):
                    time.sleep(10 * attempt)
        return False

    for n, batch in enumerate(batches):
        if read(batch, f"batch {n + 1}/{len(batches)}", SCAN_TRIES):
            streak = 0
        else:
            for f in batch:
                if read([f], f[0], 2):
                    streak = 0
                    continue
                failed += 1
                streak += 1
                if streak >= SCAN_FAIL_STREAK:
                    raise SystemExit(f"{streak} match_player files in a row could not be read")
        if (n + 1) % 4 == 0 or n + 1 == len(batches):
            print(f"  {min((n + 1) * SCAN_BATCH, len(listing))}/{len(listing)} files, {round(time.time() - t0)}s", flush=True)
    if failed > SCAN_MAX_FAILED * len(listing):
        raise SystemExit(f"{failed} of {len(listing)} files could not be read")

    # deltas can repeat rows of base files
    con.execute("CREATE TABLE pp AS SELECT DISTINCT * FROM p")
    con.execute("CREATE TABLE bb AS SELECT DISTINCT * FROM b")
    con.execute("CREATE TABLE ii AS SELECT DISTINCT * FROM bi")
    games = con.execute("SELECT count(*) FROM bb").fetchone()[0]
    print(f"{games} tracked (match, player) rows, {con.execute('SELECT count(DISTINCT match_id) FROM pp').fetchone()[0]} matches", flush=True)

    rows = con.execute(f"""
        WITH
        nh AS (SELECT hero_id AS h, count(*) AS n FROM bb GROUP BY 1),
        hi AS (SELECT bb.hero_id AS h, ii.item, count(*) AS c
               FROM bb JOIN ii USING (match_id, account_id) GROUP BY 1, 2),
        f AS (SELECT DISTINCT bb.match_id, bb.account_id, bb.hero_id AS h, pp.hero_id AS e
              FROM bb JOIN pp ON pp.match_id = bb.match_id AND pp.team <> bb.team),
        ne AS (SELECT e, count(*) AS n FROM f GROUP BY 1),
        neh AS (SELECT e, h, count(*) AS n FROM f GROUP BY 1, 2),
        aeh AS (SELECT f.e, f.h, ii.item, count(*) AS a FROM f JOIN ii USING (match_id, account_id) GROUP BY 1, 2, 3),
        -- the usual rate of I on hero h in games WITHOUT E on the other side, times the games h faced E
        x AS (SELECT neh.e, hi.item, sum(neh.n * (hi.c - coalesce(aeh.a, 0)) / (nh.n - neh.n)) AS x
              FROM neh JOIN nh USING (h) JOIN hi USING (h)
              LEFT JOIN aeh ON aeh.e = neh.e AND aeh.h = neh.h AND aeh.item = hi.item
              WHERE nh.n > neh.n GROUP BY 1, 2),
        act AS (SELECT e, item, sum(a) AS a FROM aeh GROUP BY 1, 2)
        SELECT act.e, act.item, act.a, x.x, ne.n
        FROM act JOIN x USING (e, item) JOIN ne USING (e)
        WHERE act.a >= {MIN_GAMES} AND x.x > 0 AND act.a / x.x >= {min(MIN_LIFT, COUNTER_LIFT)}
    """).fetchall()

    counters = set()
    try:
        counters = {int(i) for i in json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "counter_items.json")))}
    except Exception as e:
        print(f"counter_items.json not read ({e}): every item needs lift {MIN_LIFT}", flush=True)
    per = {}
    for e, item, a, x, n in rows:
        if shop and str(item) not in shop:
            continue                                   # ability unlocks and other non-shop ids
        lift = a / x
        ctr = int(item) in counters
        if lift < MIN_LIFT and not ctr:
            continue
        per.setdefault(int(e), {"n": int(n), "items": []})["items"].append(
            ((ctr, lift * math.log(a)), [int(item), round(100 * lift), round(1000 * a / n), int(a)]))
    heroes, used = {}, set()
    for e, d in per.items():
        top = [r for _, r in sorted(d["items"], key=lambda t: (not t[0][0], -t[0][1]))[:TOP]]
        used.update(r[0] for r in top)
        heroes[str(e)] = {"n": d["n"], "items": top}
    meta = {str(i): [shop[str(i)][0], shop[str(i)][2], shop[str(i)][3], shop[str(i)][1]] for i in sorted(used) if str(i) in shop}
    names = {} if os.environ.get("BI_MANIFEST") else hero_names()
    if not names:                      # names without images from build_data.js's heroes.json
        try:
            hj = json.load(open(os.path.join(os.path.dirname(os.path.abspath(items_path)), "heroes.json")))
            names = {str(h["id"]): [h["name"], "", h.get("cls", "")] for h in hj.get("data", [])}
        except Exception:
            pass

    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    json.dump({"v": 1, "generatedAt": now, "days": days, "games": games, "heroes": heroes, "items": meta, "names": names},
              open(out_path, "w"), separators=(",", ":"))
    print(f"counters for {len(heroes)} heroes, {len(meta)} distinct items, {round(time.time() - t0)}s", flush=True)


if __name__ == "__main__":
    a = sys.argv
    if len(a) < 4:
        raise SystemExit("usage: counters.py <tracked.json> <items.json> <out.json> [days]")
    run(a[1], a[2], a[3], int(a[4]) if len(a) > 4 else DAYS)
