"""build_dataset.py のテスト。合成した tar / zip アーカイブで、ランダム位置からの
エントリ探索とツイートの抽出を確かめる（ネットワーク不要）。

  python -m unittest discover -s scripts
"""

import bz2
import io
import json
import os
import random
import sys
import tarfile
import tempfile
import unittest
import zipfile

sys.path.insert(0, os.path.dirname(__file__))
import build_dataset as bd  # noqa: E402


def make_tweet(i, photo=True, retweet=False, sensitive=False, video=False):
    tw = {
        "id_str": str(1000 + i),
        "created_at": "Sun Jan 01 12:34:56 +0000 2017",
        "lang": "ja",
        "user": {"screen_name": f"user{i}"},
        "text": "x" * 200,
    }
    if photo or video:
        media = [{"type": "video" if video else "photo", "media_url_https": f"https://pbs.twimg.com/media/IMG{i}.jpg"}]
        tw["entities"] = {"media": media}
        tw["extended_entities"] = {"media": media}
    if sensitive:
        tw["possibly_sensitive"] = True
    if retweet:
        return {"id_str": str(9000 + i), "user": {"screen_name": "rter"}, "retweeted_status": tw}
    return tw


def minute_blob(start, n=300):
    lines = []
    for i in range(start, start + n):
        lines.append(json.dumps(make_tweet(i, photo=i % 3 == 0)))
        lines.append(json.dumps({"delete": {"status": {"id_str": "1"}}}))
    return bz2.compress("\n".join(lines).encode())


class ParseTests(unittest.TestCase):
    def test_extract_photo(self):
        it = bd.extract_photo(make_tweet(1, sensitive=True))
        self.assertEqual(it["m"], "https://pbs.twimg.com/media/IMG1.jpg")
        self.assertEqual(it["t"], "1001")
        self.assertEqual(it["u"], "user1")
        self.assertEqual(it["d"], "2017-01-01")
        self.assertEqual(it["s"], 1)

    def test_retweet_uses_original(self):
        it = bd.extract_photo(make_tweet(2, retweet=True))
        self.assertEqual((it["t"], it["u"]), ("1002", "user2"))

    def test_skips_non_photo(self):
        self.assertIsNone(bd.extract_photo(make_tweet(3, photo=False)))
        self.assertIsNone(bd.extract_photo(make_tweet(4, photo=False, video=True)))
        self.assertIsNone(bd.extract_photo({"delete": {}}))


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def _tar(self):
        path = os.path.join(self.tmp.name, "stream.tar")
        with tarfile.open(path, "w", format=tarfile.GNU_FORMAT) as tf:
            for k in range(40):
                data = minute_blob(k * 1000)
                ti = tarfile.TarInfo(f"2017/01/01/{k:02d}/00.json.bz2")
                ti.size = len(data)
                tf.addfile(ti, io.BytesIO(data))
        return path

    def _zip(self, compression):
        path = os.path.join(self.tmp.name, f"stream{compression}.zip")
        with zipfile.ZipFile(path, "w", compression=compression) as zf:
            for k in range(40):
                zf.writestr(f"2020/05/01/{k:02d}/00.json.bz2", minute_blob(k * 1000))
                zf.writestr(f"2020/05/01/{k:02d}/raw.json", "\n".join(
                    json.dumps(make_tweet(k * 1000 + j)) for j in range(50)))
        return path

    def _check(self, path, monkey_window=None):
        old = bd.SCAN_WINDOW
        if monkey_window:
            bd.SCAN_WINDOW = monkey_window
        try:
            arc = bd.local_archive(path)
            rng = random.Random(0)
            hits = 0
            for _ in range(60):
                src, items = bd.sample_once(arc, 10, rng)
                for it in items:
                    self.assertTrue(it["m"].startswith("https://pbs.twimg.com/media/IMG"))
                    self.assertEqual(it["m"], f"https://pbs.twimg.com/media/IMG{int(it['t']) - 1000}.jpg")
                hits += bool(items)
            self.assertGreater(hits, 30)
        finally:
            bd.SCAN_WINDOW = old

    def test_tar_random_offsets(self):
        self._check(self._tar())

    def test_tar_member_beyond_window(self):
        # ヘッダは窓の中、中身は窓の外 → 追加の読み出しが正しく動くか
        self._check(self._tar(), monkey_window=4096)

    def test_zip_stored(self):
        self._check(self._zip(zipfile.ZIP_STORED))

    def test_zip_deflated_small_window(self):
        self._check(self._zip(zipfile.ZIP_DEFLATED), monkey_window=4096)

    def test_main_writes_manifest(self):
        out = os.path.join(self.tmp.name, "out")
        rc = bd.main(["--local", self._tar(), "--count", "200", "--shard-size", "50",
                      "--out", out, "--seed", "1", "--workers", "2"])
        self.assertEqual(rc, 0)
        with open(os.path.join(out, "manifest.json")) as f:
            man = json.load(f)
        self.assertEqual(man["count"], 200)
        self.assertEqual(len(man["shards"]), 4)
        urls = []
        for s in man["shards"]:
            with open(os.path.join(out, s)) as f:
                urls += [it["m"] for it in json.load(f)]
        self.assertEqual(len(urls), len(set(urls)))


if __name__ == "__main__":
    unittest.main()
