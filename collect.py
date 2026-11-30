#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Collecteur de veille presse — presse nationale + PQR.

Ne récupère que les métadonnées publiques des flux RSS (titre, chapô, date,
source, rubrique, lien). Jamais le texte intégral des articles.

Usage :
    python collect.py --check          # santé des flux, sans rien écrire
    python collect.py                  # collecte + digest
    python collect.py --slot soir      # force la fenêtre du soir
"""
from __future__ import annotations

import argparse, gzip, hashlib, json, math, os, re, sys, unicodedata
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import feedparser, yaml

try:
    import requests
except ImportError:
    requests = None
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parent
DATA, DIGEST = ROOT / "data", ROOT / "digest"
try:                                   # fuseau réel : gère l'heure d'été
    from zoneinfo import ZoneInfo
    PARIS = ZoneInfo("Europe/Paris")
except Exception:
    PARIS = timezone(timedelta(hours=1))
UA = ("Mozilla/5.0 (compatible; VeillePresseBot/1.0; collecte de titres RSS "
      "pour revue de presse interne)")
TIMEOUT, WORKERS = 20, 16
GNEWS = ("https://news.google.com/rss/search?q=site:{dom}+when:1d"
         "&hl=fr&gl=FR&ceid=FR:fr")

# ----------------------------------------------------------------- utilitaires
def strip_accents(s: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", s)
                   if unicodedata.category(c) != "Mn")

def norm_key(s: str) -> str:
    """Clé de dédoublonnage : minuscules, sans accents ni ponctuation."""
    s = strip_accents((s or "").lower())
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9 ]+", " ", s)).strip()

def clean_html(s: str, limit: int = 240) -> str:
    s = re.sub(r"<[^>]+>", " ", s or "")
    s = re.sub(r"&[a-z]+;|&#\d+;", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s[:limit] + ("…" if len(s) > limit else "")

def fetch(url: str) -> bytes | None:
    try:
        if requests:
            r = requests.get(url, timeout=TIMEOUT, headers={"User-Agent": UA})
            return r.content if r.status_code == 200 else None
        with urlopen(Request(url, headers={"User-Agent": UA}), timeout=TIMEOUT) as r:
            return r.read()
    except Exception:
        return None

def entry_time(e, fallback: datetime) -> datetime:
    for k in ("published_parsed", "updated_parsed"):
        t = getattr(e, k, None) or (e.get(k) if hasattr(e, "get") else None)
        if t:
            try:
                return datetime(*t[:6], tzinfo=timezone.utc)
            except Exception:
                pass
    return fallback

# -------------------------------------------------------------- collecte flux
def pull(src: dict, dim: str) -> dict:
    """Lit un flux ; si vide, bascule sur Google Actualités (site:domaine)."""
    now = datetime.now(timezone.utc)
    out = {"name": src["name"], "dim": dim, "url": src["url"],
           "items": [], "via": "rss", "error": None}
    for attempt, url in enumerate([src["url"], GNEWS.format(dom=src.get("domain", ""))]):
        if attempt == 1:
            if not src.get("domain"):
                break
            out["via"] = "google-news"
        raw = fetch(url)
        if not raw:
            out["error"] = "injoignable"
            continue
        parsed = feedparser.parse(raw)
        items = []
        for e in parsed.entries:
            title = clean_html(getattr(e, "title", ""), 300)
            if not title:
                continue
            tags = getattr(e, "tags", None) or []
            items.append({
                "src": src["name"], "dim": dim, "title": title,
                # « Le Parisien » et « Le Parisien / Politique » sont UN seul
                # titre de presse : c'est "pub" qui sert à compter.
                "pub": src["name"].split(" / ")[0],
                "summary": clean_html(getattr(e, "summary", "")),
                "link": getattr(e, "link", ""),
                "time": entry_time(e, now).isoformat(),
                "rubrique": (tags[0].get("term") if tags else "") or "",
            })
        if items:
            out["items"], out["error"] = items, None
            return out
        out["error"] = out["error"] or "flux vide"
    return out

def collect(feeds: dict) -> tuple[list, list]:
    jobs = [(s, dim) for dim in ("national", "pqr")
            for s in feeds.get(dim, []) if s.get("enabled", True)]
    items, health = [], []
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(pull, s, dim): (s, dim) for s, dim in jobs}
        for f in as_completed(futs):
            r = f.result()
            items.extend(r["items"])
            health.append({"name": r["name"], "dim": r["dim"], "via": r["via"],
                           "n": len(r["items"]), "error": r["error"],
                           "url": r["url"]})
    health.sort(key=lambda h: (h["dim"], h["name"]))
    return items, health

# ------------------------------------------------------- regroupement TF-IDF
NUM_WORDS = set("un une deux trois quatre cinq six sept huit neuf dix onze douze "
                "treize quatorze quinze seize vingt trente quarante cinquante "
                "soixante cent cents mille premier premiere second seconde".split())

def source_noise(feeds: dict) -> set:
    """Noms des journaux : ils saturent les flux (« Les Echos », « TF1 », « RTL »
    reviennent dans chaque chapô) sans jamais constituer un sujet."""
    out = set()
    for dim in ("national", "pqr"):
        for s in feeds.get(dim, []):
            for part in re.split(r"[^A-Za-zÀ-ÿ0-9]+",
                                 s["name"] + " " + s.get("domain", "")):
                if len(part) >= 2:
                    out.add(strip_accents(part.lower()))
    return out | {"fr", "com", "info", "actu", "actualite", "actualites",
                  "journal", "quotidien", "redaction", "abonnes", "article",
                  "lire", "edition", "video", "photos", "direct"}

def tokens_of(it: dict, stop: set) -> list[str]:
    """Mots significatifs d'un titre. Découpe les élisions (l'Assemblée ->
    assemblee) et les traits d'union, qui sinon cassent les rapprochements."""
    text = it["title"] + " " + it["summary"][:120]
    raw = re.split(r"[^A-Za-zÀ-ÿ0-9]+", text.replace("'", " ").replace("\u2019", " "))
    toks = []
    for w in raw:
        if not w:
            continue
        low = strip_accents(w.lower())
        if low in stop or len(low) < 2:
            continue
        if low in NUM_WORDS:
            continue
        if low.isdigit():                     # un nombre nu n'est pas un sujet,
            if len(low) == 4 and 1900 <= int(low) <= 2099:       # sauf une année
                toks.append(low)
            continue
        if len(low) >= 4 or (w.isupper() and len(w) >= 2):
            toks.append(low)
    return toks

def grams(toks: list[str]) -> list[str]:
    """Unigrammes + bigrammes adjacents ("budget 2027", "commission europeenne")."""
    return toks + [f"{a} {b}" for a, b in zip(toks, toks[1:])]

def tfidf(items: list, stop: set):
    n = len(items)
    toks = [tokens_of(it, stop) for it in items]
    df = defaultdict(int)
    for t in toks:
        for w in set(t):
            df[w] += 1
    idf = {w: math.log(1 + n / c) for w, c in df.items()}
    vecs, sets = [], []
    for t in toks:
        tf = defaultdict(float)
        for w in t:
            tf[w] += 1.0
        v = {w: (1 + math.log(c)) * idf[w] for w, c in tf.items()}
        nrm = math.sqrt(sum(x * x for x in v.values())) or 1.0
        vecs.append({w: x / nrm for w, x in v.items()})
        sets.append(set(t))
    return toks, df, idf, vecs, sets

def topics(items: list, stop: set, top: int = 20, min_sources: int = 3) -> list[dict]:
    """Sujets classés par NOMBRE DE SOURCES DISTINCTES qui les mentionnent.
    C'est la mesure qui répond à "les 5 sujets les plus mentionnés" : robuste
    aux formulations différentes, là où le regroupement de documents échoue."""
    n = len(items)
    if not n:
        return []
    toks, df, idf, _, _ = tfidf(items, stop)
    by_gram = defaultdict(lambda: {"srcs": set(), "idx": []})
    for i, (it, t) in enumerate(zip(items, toks)):
        for g in set(grams(t)):
            by_gram[g]["srcs"].add(it.get("pub", it["src"]))
            by_gram[g]["idx"].append(i)

    # À 1 700 articles, "france" ou "prison" sont des mots fréquents, pas des
    # sujets. Un unigramme ne devient un sujet que s'il est RARE ; un bigramme,
    # naturellement plus spécifique, est admis plus largement.
    cap_uni = max(4, int(0.012 * n))
    cap_bi = max(6, int(0.100 * n))
    cand = {}
    for g, d in by_gram.items():
        if len(d["srcs"]) < min_sources:
            continue
        nb = len(set(d["idx"]))
        if " " in g:
            if nb <= cap_bi:
                cand[g] = d
        elif nb <= cap_uni and len(g) >= 5:
            cand[g] = d

    # Déduplication : deux termes qui recouvrent les mêmes articles ne font
    # qu'un sujet. On garde le plus spécifique. On s'arrête là volontairement :
    # fusionner plus loin reviendrait à relier des histoires sans rapport par
    # un mot générique. Le rapprochement final est fait à la lecture.
    ordered = sorted(cand.items(),
                     key=lambda kv: (-len(kv[1]["srcs"]), -len(kv[1]["idx"]),
                                     -kv[0].count(" ")))
    kept = []
    for g, d in ordered:
        st = set(d["idx"])
        if any(len(st & ks) / max(1, min(len(st), len(ks))) > 0.6
               for _, ks in kept):
            continue
        kept.append((g, st))
    cand = {g: cand[g] for g, _ in kept}

    out = []
    for g, d in cand.items():
        mem = sorted(({**items[i]} for i in set(d["idx"])),
                     key=lambda m: m["time"], reverse=True)
        seen, heads = set(), []
        for m in mem:                        # un titre = une ligne en priorité
            p = m.get("pub", m["src"])
            if p not in seen or len(heads) < 4:
                seen.add(p)
                heads.append({"src": m["src"], "title": m["title"],
                              "time": m["time"][11:16], "link": m["link"]})
            if len(heads) >= 6:
                break
        titles = {norm_key(m["title"]) for m in mem}
        out.append({
            "sujet": g, "n_sources": len(d["srcs"]), "n_items": len(set(d["idx"])),
            "poids": round(len(d["srcs"]) * idf.get(g, 1.0), 2),
            "syndique": len(mem) >= 4 and len(titles) <= max(1, len(mem) // 3),
            "signature": g, "sources": sorted(d["srcs"])[:20], "titres": heads,
        })
    out.sort(key=lambda c: (-c["n_sources"], -c["n_items"]))
    return out[:top]

def cluster(items: list, stop: set, min_idf: float = 2.2,
            min_cos: float = 0.20) -> list[dict]:
    """Regroupement strict (union-find) : sert à repérer les reprises quasi
    identiques, notamment les dépêches AFP republiées telles quelles en PQR."""
    n = len(items)
    if not n:
        return []
    _, df, idf, vecs, sets = tfidf(items, stop)
    inv = defaultdict(list)
    for i, s in enumerate(sets):
        for w in s:
            inv[w].append(i)
    parent = list(range(n))

    def find(a):
        while parent[a] != a:
            parent[a] = parent[parent[a]]
            a = parent[a]
        return a

    for w, idxs in inv.items():
        if not 2 <= len(idxs) <= 60:
            continue
        for p, i in enumerate(idxs):
            for j in idxs[p + 1:]:
                ri, rj = find(i), find(j)
                if ri == rj:
                    continue
                shared = sets[i] & sets[j]
                if sum(idf[x] for x in shared) < min_idf:
                    continue
                if sum(vecs[i].get(x, 0.0) * y for x, y in vecs[j].items()) >= min_cos:
                    parent[rj] = ri

    groups = defaultdict(list)
    for i in range(n):
        groups[find(i)].append(i)
    out = []
    for mem_idx in groups.values():
        if len(mem_idx) < 2:
            continue
        mem = sorted((items[i] for i in mem_idx),
                     key=lambda m: m["time"], reverse=True)
        acc = defaultdict(float)
        for i in mem_idx:
            for w, x in vecs[i].items():
                acc[w] += x
        terms = [w for w, _ in sorted(acc.items(), key=lambda kv: -kv[1])[:6]]
        srcs = sorted({m.get("pub", m["src"]) for m in mem})
        titles = {norm_key(m["title"]) for m in mem}
        out.append({
            "n_sources": len(srcs), "n_items": len(mem),
            "syndique": len(mem) >= 4 and len(titles) <= max(1, len(mem) // 3),
            "terms": terms, "signature": sorted(terms[:4]), "sources": srcs,
            "titres": [{"src": m["src"], "title": m["title"], "time": m["time"],
                        "link": m["link"]} for m in mem[:8]],
        })
    out.sort(key=lambda c: (-c["n_sources"], -c["n_items"]))
    return out

# ------------------------------------------------------------ filtres thème
def build_matchers(terms: list[str]):
    pats = []
    for t in terms:
        t = t.lower()
        pats.append((t, re.compile(r"\b" + re.escape(t) + r"\b")
                     if len(t) <= 5 else re.compile(re.escape(t))))
    return pats

def match_terms(it: dict, pats) -> list[str]:
    hay = (it["title"] + " " + it["summary"]).lower()
    return [t for t, p in pats if p.search(hay)]

def thematic(items: list, kw: dict) -> dict:
    """Filtres thématiques, calibrés sur le RAPPEL : mieux vaut un faux positif
    écarté à la lecture qu'un article manquant."""
    ue_s = build_matchers(kw["ue"]["strong"])
    ue_w = build_matchers(kw["ue"]["weak"])
    ue_x = build_matchers(kw["ue"].get("exclude", []))
    pr_s = build_matchers(kw["presidentielle"]["strong"])
    pr_c = build_matchers(kw["presidentielle"]["course"])
    pr_p = build_matchers(kw["presidentielle"]["personnalites"])

    ue, core, pers = [], [], []
    for it in items:
        s_hit, w_hit = match_terms(it, ue_s), match_terms(it, ue_w)
        if s_hit:
            ue.append({**it, "match": s_hit, "tier": "strong"})
        elif w_hit and not match_terms(it, ue_x):
            ue.append({**it, "match": w_hit, "tier": "weak"})

        ms, mc, mp = (match_terms(it, pr_s), match_terms(it, pr_c),
                      match_terms(it, pr_p))
        if ms:
            core.append({**it, "match": ms + mp, "motif": "terme présidentielle"})
        elif mp and mc:
            core.append({**it, "match": mp + mc, "motif": "personnalité + course"})
        elif mp:
            pers.append({**it, "match": mp, "motif": "personnalité seule"})

    key = lambda x: x["time"]
    for lst in (ue, core, pers):
        lst.sort(key=key, reverse=True)
    ue.sort(key=lambda x: 0 if x["tier"] == "strong" else 1)
    slim = lambda L: [{"src": x["src"], "title": x["title"],
                       "time": x["time"][11:16], "link": x["link"],
                       "match": x["match"][:3],
                       **({"tier": x["tier"]} if "tier" in x else {})}
                      for x in L]
    return {"ue": slim(ue), "presidentielle_core": slim(core[:120]),
            "presidentielle_personnalites": slim(pers[:40])}

# ------------------------------------------------------------------ pipeline
def accumulate(items: list) -> list:
    """Fusionne dans l'accumulateur du jour, dédoublonné par (source, titre)."""
    DATA.mkdir(exist_ok=True)
    day = datetime.now(PARIS).strftime("%Y-%m-%d")
    path = DATA / f"{day}.json"
    old = json.loads(path.read_text("utf-8")) if path.exists() else []
    seen = {(o["src"], norm_key(o["title"])) for o in old}
    added = [it for it in items
             if (it["src"], norm_key(it["title"])) not in seen
             and not seen.add((it["src"], norm_key(it["title"])))]
    merged = old + added
    path.write_text(json.dumps(merged, ensure_ascii=False), "utf-8")
    return merged, len(added), path.name

def window_bounds(slot: str) -> tuple[datetime, datetime, str]:
    """Trois créneaux jointifs, qui couvrent la journée sans trou ni recouvrement.
       matin 8h30 : la veille 20h -> maintenant
       midi  14h  : ce matin 8h30 -> maintenant
       soir  20h  : cet après-midi 14h -> maintenant"""
    now = datetime.now(PARIS)
    if slot == "auto":
        slot = "matin" if now.hour < 11 else ("midi" if now.hour < 17 else "soir")
    j = lambda h, m=0: now.replace(hour=h, minute=m, second=0, microsecond=0)
    if slot == "matin":
        start = j(20) - timedelta(days=1)
    elif slot == "midi":
        start = j(8, 30)
    else:
        start = j(14)
    if start > now:
        start = now - timedelta(hours=6)
    return start, now, slot

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="santé des flux")
    ap.add_argument("--slot", default="auto",
                    choices=["auto", "matin", "midi", "soir"])
    args = ap.parse_args()

    feeds = yaml.safe_load((ROOT / "feeds.yaml").read_text("utf-8"))
    kw = yaml.safe_load((ROOT / "keywords.yaml").read_text("utf-8"))
    stop = {strip_accents(w) for w in kw["stopwords"].split()}

    stop |= source_noise(feeds)
    items, health = collect(feeds)

    if args.check:
        ko = [h for h in health if h["error"]]
        gn = [h for h in health if h["via"] == "google-news" and not h["error"]]
        print(f"\n{'SOURCE':38} {'DIM':9} {'VIA':13} {'N':>4}  ÉTAT")
        print("-" * 78)
        for h in health:
            print(f"{h['name'][:37]:38} {h['dim']:9} {h['via']:13} "
                  f"{h['n']:>4}  {h['error'] or 'ok'}")
        print("-" * 78)
        print(f"{len(health)} sources | {len(health)-len(ko)} vivantes | "
              f"{len(ko)} muettes | {len(gn)} via repli Google Actualités | "
              f"{len(items)} items")
        if ko:
            print("\nFlux à corriger dans feeds.yaml :")
            for h in ko:
                print(f"  - {h['name']}: {h['url']}")
        return 0

    merged, added, dayfile = accumulate(items)
    start, end, slot = window_bounds(args.slot)
    win = [it for it in merged if it["time"] >= start.isoformat()]

    prev = {}
    latest = DIGEST / "latest.json.gz"
    if latest.exists():
        try:
            with gzip.open(latest, "rt", encoding="utf-8") as fh:
                p = json.load(fh)
            for dim in ("national", "pqr"):
                for c in p.get(dim, {}).get("sujets", []):
                    prev[(dim, c["signature"])] = c["n_sources"]
        except Exception:
            pass

    digest = {
        "generated_at": datetime.now(PARIS).isoformat(),
        "slot": slot,
        "window": {"from": start.isoformat(), "to": end.isoformat()},
        "stats": {"sources": len(health),
                  "sources_ko": sum(1 for h in health if h["error"]),
                  "items_collectes": len(items), "items_nouveaux": added,
                  "items_fenetre": len(win), "jour_cumule": len(merged)},
        "sources_muettes": [h["name"] for h in health if h["error"]],
    }
    for dim in ("national", "pqr"):
        sub = [it for it in win if it["dim"] == dim]
        tp = topics(sub, stop)
        for c in tp:
            before = prev.get((dim, c["signature"]))
            c["nouveau"] = before is None
            c["delta"] = None if before is None else c["n_sources"] - before
        digest[dim] = {"n_items": len(sub), "sujets": tp,
                       "reprises": cluster(sub, stop)[:8],
                       **thematic(sub, kw)}

    DIGEST.mkdir(exist_ok=True)
    for folder, keep in ((DATA, 60), (DIGEST, 120)):
        olds = sorted(p for p in folder.glob("*.json") if "latest" not in p.name)
        for p in olds[:-keep]:
            p.unlink(missing_ok=True)
    blob = json.dumps(digest, ensure_ascii=False)
    with gzip.open(latest, "wt", encoding="utf-8") as fh:
        fh.write(blob)

    s = digest["stats"]
    print(f"[{digest['generated_at']}] slot={slot} "
          f"{s['items_collectes']} items ({added} nouveaux) | "
          f"fenêtre {s['items_fenetre']} | "
          f"national {len(digest['national']['sujets'])} sujets / "
          f"{len(digest['national']['ue'])} UE | "
          f"pqr {len(digest['pqr']['sujets'])} sujets / "
          f"{len(digest['pqr']['ue'])} UE | "
          f"{s['sources_ko']} sources muettes | "
          f"digest {latest.stat().st_size // 1024} Ko compressé")
    return 0

if __name__ == "__main__":
    sys.exit(main())
