#!/usr/bin/env python3
"""Twitter Stream Grab（Internet Archive）から画像付きツイートをランダムに抜き出し、
サイト用のデータ（画像URLと元ツイートの情報だけ）を作るスクリプト。

画像そのものはダウンロード・保存しない。保存するのは pbs.twimg.com の URL と
ツイートID・ユーザー名などのメタデータだけ。

仕組み:
  1. archive.org の twitterstream コレクションにあるアーカイブ（.tar / .zip）を列挙
  2. サイズに比例した確率でアーカイブを選び、ファイル内のランダムな位置に
     HTTP Range リクエストを送る（数十GBのファイルを丸ごと落とさない）
  3. その位置から次のエントリ（1分ぶんのツイートが入った .json.bz2 など）の
     ヘッダを探して、そのエントリだけを取得・展開
  4. 画像付きツイートから数件ランダムに選ぶ
  5. 目標件数になるまで繰り返し、シャッフルして分割した JSON を書き出す

標準ライブラリのみで動く。

例:
  python scripts/build_dataset.py --count 20000 --out site/data
  python scripts/build_dataset.py --local ~/Downloads/twitter_stream_2018_01_01.tar --out site/data
"""

from __future__ import annotations

import argparse
import bz2
import gzip
import json
import os
import random
import struct
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Callable, Iterable, Optional

USER_AGENT = "tw-image-sampler/1.0 (+static random image viewer)"
ARCHIVE_SEARCH = "https://archive.org/advancedsearch.php"
ARCHIVE_METADATA = "https://archive.org/metadata/{}"
ARCHIVE_DOWNLOAD = "https://archive.org/download/{}/{}"
COLLECTION = "twitterstream"

SCAN_WINDOW = 1 << 20          # ランダム位置から読む量（ヘッダ探索用）1MB
MAX_MEMBER_BYTES = 64 << 20    # 1エントリの上限（これより大きいものは飛ばす）
MIN_ARCHIVE_BYTES = 16 << 20
MEMBER_SUFFIXES = (".json", ".json.bz2", ".json.gz", ".bz2", ".gz", ".jsonl")


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------

class RangeNotSupported(Exception):
    pass


def http_get(url: str, headers: Optional[dict] = None, timeout: int = 60, retries: int = 3):
    last = None
    for attempt in range(retries):
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, **(headers or {})})
        try:
            return urllib.request.urlopen(req, timeout=timeout)
        except urllib.error.HTTPError as e:
            if e.code in (403, 404, 416):
                raise
            last = e
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            last = e
        time.sleep(1.5 * (attempt + 1))
    raise last  # type: ignore[misc]


def http_json(url: str):
    with http_get(url) as r:
        return json.load(r)


def http_range(url: str, start: int, length: int) -> bytes:
    headers = {"Range": f"bytes={start}-{start + length - 1}"}
    with http_get(url, headers=headers, timeout=120) as r:
        if r.status != 206:
            raise RangeNotSupported(url)
        return r.read(length)


# --------------------------------------------------------------------------
# Archive sources
# --------------------------------------------------------------------------

@dataclass
class Archive:
    label: str
    size: int
    kind: str                                   # "tar" or "zip"
    fetch: Callable[[int, int], bytes]          # (start, length) -> bytes


def kind_of(name: str) -> Optional[str]:
    n = name.lower()
    if n.endswith(".tar"):
        return "tar"
    if n.endswith(".zip"):
        return "zip"
    return None


def list_remote_archives(max_items: int, log) -> list[Archive]:
    q = urllib.parse.urlencode(
        {"q": f"collection:{COLLECTION}", "fl[]": "identifier", "rows": max_items, "output": "json"}
    )
    ids = [d["identifier"] for d in http_json(f"{ARCHIVE_SEARCH}?{q}")["response"]["docs"]]
    log(f"archive.org: {len(ids)} items in collection '{COLLECTION}'")

    def files_of(ident: str) -> list[Archive]:
        try:
            meta = http_json(ARCHIVE_METADATA.format(ident))
        except Exception as e:  # noqa: BLE001
            log(f"  skip {ident}: {e}")
            return []
        out = []
        for f in meta.get("files", []):
            name, k = f.get("name", ""), kind_of(f.get("name", ""))
            size = int(f.get("size") or 0)
            if k and size >= MIN_ARCHIVE_BYTES and not f.get("private"):
                url = ARCHIVE_DOWNLOAD.format(ident, urllib.parse.quote(name))
                out.append(Archive(f"{ident}/{name}", size, k, lambda s, n, u=url: http_range(u, s, n)))
        return out

    archives: list[Archive] = []
    with ThreadPoolExecutor(8) as ex:
        for res in ex.map(files_of, ids):
            archives.extend(res)
    log(f"archive.org: {len(archives)} archive files, {sum(a.size for a in archives) / 1e12:.2f} TB total")
    if not archives:
        describe_items(ids, log)
    return archives


def describe_items(ids: list[str], log) -> None:
    """使えるアーカイブが見つからなかったときに、実際の中身をログに出す（原因調査用）。"""
    from collections import Counter
    exts: Counter = Counter()
    private = 0
    for n, ident in enumerate(ids):
        try:
            meta = http_json(ARCHIVE_METADATA.format(ident))
        except Exception as e:  # noqa: BLE001
            log(f"  [diag] {ident}: metadata error {e}")
            continue
        files = meta.get("files", [])
        for f in files:
            name = f.get("name", "")
            exts[name.rsplit(".", 1)[-1].lower() if "." in name else "(none)"] += 1
            private += bool(f.get("private"))
        if n % max(1, len(ids) // 6) == 0:
            keys = sorted(k for k in meta if k not in ("files", "metadata"))
            md = meta.get("metadata", {})
            log(f"  [diag] {ident}: keys={keys} access-restricted={md.get('access-restricted-item')} "
                f"collection={md.get('collection')} files={len(files)}")
            for f in sorted(files, key=lambda f: -int(f.get("size") or 0))[:8]:
                log(f"  [diag]    {f.get('name')} size={f.get('size')} format={f.get('format')} "
                    f"source={f.get('source')} private={f.get('private')}")
    log(f"  [diag] extensions: {dict(exts.most_common(20))}  private files: {private}")


def local_archive(path: str) -> Archive:
    k = kind_of(path)
    if not k:
        raise SystemExit(f"unsupported file (need .tar or .zip): {path}")

    def fetch(start: int, length: int) -> bytes:
        with open(path, "rb") as f:
            f.seek(start)
            return f.read(length)

    return Archive(os.path.basename(path), os.path.getsize(path), k, fetch)


# --------------------------------------------------------------------------
# Finding an entry at a random offset
# --------------------------------------------------------------------------

def _octal(field: bytes) -> Optional[int]:
    if field and field[0] & 0x80:  # GNU base-256
        return int.from_bytes(bytes([field[0] & 0x7F]) + field[1:], "big")
    s = field.split(b"\0", 1)[0].strip()
    if not s:
        return None
    try:
        return int(s, 8)
    except ValueError:
        return None


def parse_tar_header(block: bytes) -> Optional[tuple[str, int]]:
    """512バイトのブロックが通常ファイルの tar ヘッダなら (名前, サイズ) を返す。"""
    if len(block) < 512 or block[156:157] not in (b"0", b"\0"):
        return None
    chk = _octal(block[148:156])
    if chk is None or chk != sum(block[:148]) + 256 + sum(block[156:512]):
        return None
    size = _octal(block[124:136])
    raw = block[:100].split(b"\0", 1)[0]
    if block[257:262] == b"ustar" and block[345:346] != b"\0":
        raw = block[345:500].split(b"\0", 1)[0] + b"/" + raw
    try:
        name = raw.decode("utf-8")
    except UnicodeDecodeError:
        return None
    if not name or size is None:
        return None
    return name, size


def find_tar_member(arc: Archive, offset: int) -> Optional[tuple[str, bytes]]:
    start = offset - offset % 512
    chunk = arc.fetch(start, SCAN_WINDOW)
    for i in range(0, len(chunk) - 511, 512):
        hdr = parse_tar_header(chunk[i:i + 512])
        if not hdr:
            continue
        name, size = hdr
        if not name.lower().endswith(MEMBER_SUFFIXES) or not (0 < size <= MAX_MEMBER_BYTES):
            continue
        data_start = i + 512
        if data_start + size <= len(chunk):
            data = chunk[data_start:data_start + size]
        else:
            data = arc.fetch(start + data_start, size)
        return name, data
    return None


def find_zip_member(arc: Archive, offset: int) -> Optional[tuple[str, bytes]]:
    chunk = arc.fetch(offset, SCAN_WINDOW)
    pos = chunk.find(b"PK\x03\x04")
    while 0 <= pos <= len(chunk) - 30:
        (_, _, flags, method, _, _, _, csize, usize, nlen, xlen) = struct.unpack_from("<IHHHHHIIIHH", chunk, pos)
        name_b = chunk[pos + 30:pos + 30 + nlen]
        extra = chunk[pos + 30 + nlen:pos + 30 + nlen + xlen]
        if csize == 0xFFFFFFFF or usize == 0xFFFFFFFF:  # zip64
            j = 0
            while j + 4 <= len(extra):
                hid, hlen = struct.unpack_from("<HH", extra, j)
                if hid == 0x0001:
                    vals = extra[j + 4:j + 4 + hlen]
                    if usize == 0xFFFFFFFF and len(vals) >= 8:
                        usize, vals = struct.unpack_from("<Q", vals)[0], vals[8:]
                    if csize == 0xFFFFFFFF and len(vals) >= 8:
                        csize = struct.unpack_from("<Q", vals)[0]
                    break
                j += 4 + hlen
        try:
            name = name_b.decode("utf-8")
        except UnicodeDecodeError:
            name = ""
        ok = (
            name.lower().endswith(MEMBER_SUFFIXES)
            and method in (0, 8)
            and not flags & 0x8          # サイズ不明（data descriptor）は扱わない
            and not flags & 0x1          # 暗号化
            and 0 < csize <= MAX_MEMBER_BYTES
            and len(name_b) == nlen
        )
        if ok:
            data_start = pos + 30 + nlen + xlen
            if data_start + csize <= len(chunk):
                data = chunk[data_start:data_start + csize]
            else:
                data = arc.fetch(offset + data_start, csize)
            if method == 8:
                data = zlib.decompress(data, -15)
            return name, data
        pos = chunk.find(b"PK\x03\x04", pos + 4)
    return None


def decompress(name: str, data: bytes) -> bytes:
    if data[:3] == b"BZh":
        return bz2.decompress(data)
    if data[:2] == b"\x1f\x8b":
        return gzip.decompress(data)
    return data


# --------------------------------------------------------------------------
# Tweet parsing
# --------------------------------------------------------------------------

def to_iso_date(created_at: str) -> str:
    try:
        return parsedate_to_datetime(created_at).astimezone(timezone.utc).strftime("%Y-%m-%d")
    except (TypeError, ValueError):
        return ""


def extract_photo(tweet: dict) -> Optional[dict]:
    """ツイート（リツイートなら元ツイート）から写真を1枚選んで、表示用の小さな dict にする。"""
    if "retweeted_status" in tweet and isinstance(tweet["retweeted_status"], dict):
        tweet = tweet["retweeted_status"]
    media = (tweet.get("extended_entities") or {}).get("media") or (tweet.get("entities") or {}).get("media") or []
    photos = [m for m in media if m.get("type") == "photo" and m.get("media_url_https")]
    user = tweet.get("user") or {}
    if not photos or not tweet.get("id_str") or not user.get("screen_name"):
        return None
    m = random.choice(photos)
    item = {
        "m": m["media_url_https"],
        "t": tweet["id_str"],
        "u": user["screen_name"],
        "d": to_iso_date(tweet.get("created_at", "")),
    }
    if tweet.get("lang"):
        item["l"] = tweet["lang"]
    if tweet.get("possibly_sensitive"):
        item["s"] = 1
    return item


def photos_in(raw: bytes) -> list[dict]:
    out = []
    for line in raw.splitlines():
        if b"media_url" not in line:  # 速くするための事前チェック
            continue
        try:
            tw = json.loads(line)
        except ValueError:
            continue
        if isinstance(tw, dict) and (item := extract_photo(tw)):
            out.append(item)
    return out


def sample_once(arc: Archive, per_entry: int, rng: random.Random) -> tuple[str, list[dict]]:
    offset = rng.randrange(0, max(1, arc.size - 1024))
    finder = find_tar_member if arc.kind == "tar" else find_zip_member
    found = finder(arc, offset)
    if not found:
        return arc.label, []
    name, data = found
    items = photos_in(decompress(name, data))
    rng.shuffle(items)
    return f"{arc.label}:{name}", items[:per_entry]


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------

def write_dataset(items: list[dict], out_dir: str, shard_size: int, sources: Iterable[str]) -> None:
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
        "source": "Internet Archive – Twitter Stream Grab (https://archive.org/details/twitterstream)",
        "entries_sampled": len(set(sources)),
    }
    with open(os.path.join(out_dir, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--count", type=int, default=20000, help="集める画像の件数（目標）")
    ap.add_argument("--per-entry", type=int, default=15, help="1エントリ（≒1分ぶん）から採る最大件数")
    ap.add_argument("--shard-size", type=int, default=1000)
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--max-attempts", type=int, default=0, help="試行回数の上限（0 = count から自動）")
    ap.add_argument("--max-items", type=int, default=2000, help="archive.org から列挙するアイテム数の上限")
    ap.add_argument("--local", nargs="+", metavar="FILE", help="ネットではなく手元の .tar/.zip から採る")
    ap.add_argument("--seed", type=int)
    ap.add_argument("--out", default="site/data")
    args = ap.parse_args(argv)

    def log(msg: str) -> None:
        print(msg, file=sys.stderr, flush=True)

    if args.seed is not None:
        random.seed(args.seed)
    archives = [local_archive(p) for p in args.local] if args.local else list_remote_archives(args.max_items, log)
    if not archives:
        log("no archives found")
        return 1
    weights = [a.size for a in archives]
    max_attempts = args.max_attempts or max(200, args.count // max(1, args.per_entry // 3) * 2)

    seen: set[str] = set()
    items: list[dict] = []
    sources: list[str] = []
    attempts = failures = 0
    rng_base = random.Random(args.seed)

    def task(seed: int):
        rng = random.Random(seed)
        arc = rng.choices(archives, weights)[0]
        return sample_once(arc, args.per_entry, rng)

    with ThreadPoolExecutor(args.workers) as ex:
        pending = set()
        while len(items) < args.count and (attempts < max_attempts or pending):
            while len(pending) < args.workers * 2 and attempts < max_attempts and len(items) < args.count:
                pending.add(ex.submit(task, rng_base.getrandbits(64)))
                attempts += 1
            done = next(as_completed(pending))
            pending.discard(done)
            try:
                src, got = done.result()
            except Exception as e:  # noqa: BLE001
                failures += 1
                log(f"  error: {type(e).__name__}: {e}")
                continue
            new = [it for it in got if it["m"] not in seen]
            seen.update(it["m"] for it in new)
            items.extend(new)
            if new:
                sources.append(src)
            log(f"[{len(items)}/{args.count}] +{len(new):<3} {src}")
        for p in pending:
            p.cancel()

    items = items[:args.count]
    if not items:
        log(f"no images collected ({attempts} attempts, {failures} errors)")
        return 1
    write_dataset(items, args.out, args.shard_size, sources)
    log(f"wrote {len(items)} items to {args.out} ({attempts} attempts, {failures} errors)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
