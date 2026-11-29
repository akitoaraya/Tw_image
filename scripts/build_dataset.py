#!/usr/bin/env python3
"""Hugging Face に公開されている、X（Twitter）から収集されたデータセットから
画像付きツイートを抜き出して、サイト用のデータ（画像URLと元ツイートの情報だけ）を作る。

画像そのものはダウンロード・保存しない。保存するのは pbs.twimg.com の URL と
ツイートID・ユーザー名・日付だけ。

データセットごとに列名がばらばらなので、列名には頼らず、各行の値の中から
  - ツイートのURL（https://x.com/<user>/status/<id> や twitter.com の形）
  - 画像のURL（https://pbs.twimg.com/media/...）
を探して使う。日付はツイートIDから計算する（ID に投稿時刻が入っているため）。

例:
  python scripts/build_dataset.py --count 20000 --out site/data
  python scripts/build_dataset.py --local some.parquet other.jsonl --out site/data
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Iterable, Iterator, Optional

USER_AGENT = "tw-image-sampler/2.0 (+static random image viewer)"
HF = "https://huggingface.co"
# "twitter_dataset_<時刻>" という名前のデータセット群（id, url, image_urls などの列を持つ）。
# "x_dataset_*" 系はツイートURLやユーザー名が難読化されていて使えないので対象外。
SEARCH_TERMS = ["twitter_dataset"]
EXTRA_DATASETS = ["bittensor-dataset/twitter-image-dataset"]
SKIP_DATASET_RE = re.compile(r"x_dataset", re.I)
DATA_EXTS = (".parquet", ".jsonl", ".json", ".csv")
MAX_FILE_BYTES = 30 << 20

STATUS_RE = re.compile(r"https?://(?:www\.|mobile\.)?(?:twitter|x)\.com/([A-Za-z0-9_]{1,15})/status(?:es)?/(\d{5,20})")
MEDIA_RE = re.compile(r"https?://pbs\.twimg\.com/media/[A-Za-z0-9_\-]+(?:\.[a-z]{3,4})?(?:\?[A-Za-z0-9_=&\-]*)?")
TWITTER_EPOCH_MS = 1288834974657


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------

def http_get(url: str, timeout: int = 120, retries: int = 4) -> bytes:
    return http_get_with_headers(url, timeout, retries)[0]


def http_get_with_headers(url: str, timeout: int = 120, retries: int = 4):
    last: Exception | None = None
    for attempt in range(retries):
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        token = os.environ.get("HF_TOKEN")
        if token and url.startswith(HF):
            req.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read(), r.headers
        except urllib.error.HTTPError as e:
            if e.code in (401, 403, 404):
                raise
            last = e
            if e.code == 429:
                time.sleep(10 * (attempt + 1))
                continue
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            last = e
        time.sleep(2 * (attempt + 1))
    raise last  # type: ignore[misc]


def http_json(url: str):
    return json.loads(http_get(url))


# --------------------------------------------------------------------------
# Finding datasets and files
# --------------------------------------------------------------------------

def search_datasets(terms: Iterable[str], limit: int, log) -> list[str]:
    """検索語に合うデータセットIDを、ページをたどって最大 limit 件まで集める。"""
    ids: list[str] = []
    for term in terms:
        url: Optional[str] = f"{HF}/api/datasets?" + urllib.parse.urlencode({"search": term, "limit": 1000})
        found = 0
        while url and found < limit:
            try:
                body, headers = http_get_with_headers(url)
            except Exception as e:  # noqa: BLE001
                log(f"search '{term}' failed: {e}")
                break
            page = [d["id"] for d in json.loads(body) if "id" in d]
            ids.extend(page)
            found += len(page)
            m = re.search(r'<([^>]+)>;\s*rel="next"', headers.get("Link", "") or "")
            url = m.group(1) if m and page else None
        log(f"search '{term}': {found} datasets")
    ids.extend(EXTRA_DATASETS)
    return [d for d in dict.fromkeys(ids) if not SKIP_DATASET_RE.search(d)]


def data_files(ds: str) -> list[tuple[str, int]]:
    """データセットのリポジトリにある表データファイル (パス, サイズ) の一覧。"""
    tree = http_json(f"{HF}/api/datasets/{ds}/tree/main?recursive=true")
    out = []
    for f in tree:
        if f.get("type") != "file":
            continue
        path, size = f.get("path", ""), int(f.get("size") or 0)
        if path.lower().endswith(DATA_EXTS) and 0 < size <= MAX_FILE_BYTES:
            out.append((path, size))
    return out


def file_url(ds: str, path: str) -> str:
    return f"{HF}/datasets/{ds}/resolve/main/{urllib.parse.quote(path)}"


# --------------------------------------------------------------------------
# Reading rows
# --------------------------------------------------------------------------

def iter_rows(name: str, data: bytes) -> Iterator[dict]:
    n = name.lower()
    if n.endswith(".parquet"):
        import pyarrow.parquet as pq  # 必要なときだけ読み込む
        table = pq.read_table(io.BytesIO(data))
        for batch in table.to_batches(max_chunksize=5000):
            yield from batch.to_pylist()
    elif n.endswith(".csv"):
        csv.field_size_limit(1 << 26)
        yield from csv.DictReader(io.StringIO(data.decode("utf-8", "replace")))
    else:
        text = data.decode("utf-8", "replace").lstrip()
        if text.startswith("["):
            for row in json.loads(text):
                if isinstance(row, dict):
                    yield row
        else:
            for line in text.splitlines():
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if isinstance(row, dict):
                    yield row


def _strings(value, depth: int = 0) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict) and depth < 4:
        for v in value.values():
            yield from _strings(v, depth + 1)
    elif isinstance(value, (list, tuple)) and depth < 4:
        for v in value:
            yield from _strings(v, depth + 1)


def date_from_id(tweet_id: str) -> str:
    try:
        ms = (int(tweet_id) >> 22) + TWITTER_EPOCH_MS
        if int(tweet_id) < 30_000_000_000:  # 2010年以前の ID には時刻が入っていない
            return ""
        return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d")
    except (ValueError, OverflowError, OSError):
        return ""


SENSITIVE_KEYS = ("possibly_sensitive", "sensitive", "is_sensitive", "nsfw")


def extract(row: dict) -> Optional[dict]:
    """1行から {画像URL, ツイートID, ユーザー名, 日付} を取り出す。"""
    status = None
    # url / link を名前に含む列のツイートURLを優先（本文中の引用URLより確か）
    keys = sorted(row, key=lambda k: (0 if re.search(r"url|link", str(k), re.I) and "image" not in str(k).lower() else 1))
    for k in keys:
        if "image" in str(k).lower() or "media" in str(k).lower():
            continue
        for s in _strings(row[k]):
            m = STATUS_RE.search(s)
            if m:
                status = m
                break
        if status:
            break
    if not status:
        return None
    images = []
    for s in _strings(list(row.values())):
        images.extend(MEDIA_RE.findall(s))
    if not images:
        return None
    user, tid = status.group(1), status.group(2)
    item = {"m": random.choice(images), "t": tid, "u": user, "d": date_from_id(tid)}
    for k in SENSITIVE_KEYS:
        v = row.get(k)
        if v is True or (isinstance(v, str) and v.lower() == "true") or v == 1:
            item["s"] = 1
    return item


def items_from_file(name: str, data: bytes, cap: int, rng: random.Random) -> tuple[list[dict], list[str], int]:
    out, rows, cols = [], 0, []
    for row in iter_rows(name, data):
        if not cols:
            cols = list(row)
        rows += 1
        item = extract(row)
        if item:
            out.append(item)
    rng.shuffle(out)
    return out[:cap], cols, rows


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------

def write_dataset(items: list[dict], out_dir: str, shard_size: int, sources: list[str]) -> None:
    os.makedirs(out_dir, exist_ok=True)
    for f in os.listdir(out_dir):
        if f.startswith("shard-") and f.endswith(".json"):
            os.remove(os.path.join(out_dir, f))
    random.shuffle(items)
    shards = []
    for i in range(0, len(items), shard_size):
        fname = f"shard-{i // shard_size:04d}.json"
        with open(os.path.join(out_dir, fname), "w", encoding="utf-8") as f:
            json.dump(items[i:i + shard_size], f, ensure_ascii=False, separators=(",", ":"))
        shards.append(fname)
    years = sorted({it["d"][:4] for it in items if it.get("d")})
    manifest = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "count": len(items),
        "sensitive": sum(1 for it in items if it.get("s")),
        "years": years,
        "shards": shards,
        "source": "Hugging Face で公開されている X（Twitter）収集データセット",
        "datasets": sorted(set(sources)),
    }
    with open(os.path.join(out_dir, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--count", type=int, default=20000, help="集める画像の件数（目標）")
    ap.add_argument("--per-dataset", type=int, default=0, help="1データセットから採る上限（0 = count/15）")
    ap.add_argument("--max-datasets", type=int, default=6000, help="見に行くデータセット数の上限")
    ap.add_argument("--search-limit", type=int, default=20000, help="検索語ごとのデータセット数の上限")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--verbose", action="store_true", help="画像が無かったデータセットもログに出す")
    ap.add_argument("--shard-size", type=int, default=1000)
    ap.add_argument("--local", nargs="+", metavar="FILE", help="ネットではなく手元の parquet/jsonl/json/csv から採る")
    ap.add_argument("--seed", type=int)
    ap.add_argument("--out", default="site/data")
    args = ap.parse_args(argv)

    def log(msg: str) -> None:
        print(msg, file=sys.stderr, flush=True)

    rng = random.Random(args.seed)
    if args.seed is not None:
        random.seed(args.seed)
    per = args.per_dataset or max(50, args.count // 15)
    seen_m: set[str] = set()
    seen_t: set[str] = set()
    items: list[dict] = []
    sources: list[str] = []

    def add(got: list[dict], src: str) -> int:
        n = 0
        for it in got:
            if it["m"] in seen_m or it["t"] in seen_t:
                continue
            seen_m.add(it["m"])
            seen_t.add(it["t"])
            items.append(it)
            n += 1
        if n:
            sources.append(src)
        return n

    if args.local:
        for path in args.local:
            with open(path, "rb") as f:
                got, cols, rows = items_from_file(path, f.read(), per, rng)
            log(f"{path}: rows={rows} columns={cols} → +{add(got, os.path.basename(path))}")
    else:
        candidates = search_datasets(SEARCH_TERMS, args.search_limit, log)
        rng.shuffle(candidates)
        candidates = candidates[:args.max_datasets]
        log(f"{len(candidates)} candidate datasets")
        stats: Counter = Counter()

        def collect(ds: str, seed: int):
            r = random.Random(seed)
            files = data_files(ds)
            r.shuffle(files)
            got, notes = [], []
            for path, size in files[:3]:   # 1データセットにつき最大3ファイル
                part, cols, rows = items_from_file(path, http_get(file_url(ds, path)), per, r)
                got.extend(part)
                notes.append(f"{path} rows={rows}" + ("" if part else f" columns={cols[:10]}"))
                if len(got) >= per:
                    break
            return got[:per], notes

        with ThreadPoolExecutor(args.workers) as ex:
            it = iter(candidates)
            pending = {}
            def submit_next() -> bool:
                ds = next(it, None)
                if ds is None:
                    return False
                pending[ex.submit(collect, ds, rng.getrandbits(64))] = ds
                return True
            for _ in range(args.workers * 2):
                submit_next()
            while pending:
                done = next(as_completed(pending))
                ds = pending.pop(done)
                try:
                    got, notes = done.result()
                except Exception as e:  # noqa: BLE001
                    stats["error"] += 1
                    log(f"  {ds}: error {type(e).__name__}: {e}")
                    got, notes = [], []
                n = add(got, ds)
                stats["useful" if n else "empty"] += 1
                if n or args.verbose:
                    log(f"  [{len(items)}/{args.count}] {ds} +{n}  " + "; ".join(notes))
                if len(items) < args.count:
                    submit_next()
                else:
                    for f in pending:
                        f.cancel()
                    break
        log(f"datasets: {dict(stats)}")

    items = items[:args.count]
    if not items:
        log("no images collected")
        return 1
    write_dataset(items, args.out, args.shard_size, sources)
    years = Counter(it["d"][:4] for it in items if it.get("d"))
    log(f"wrote {len(items)} items from {len(set(sources))} sources to {args.out}; years={dict(sorted(years.items()))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
