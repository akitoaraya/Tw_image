"""build_dataset.py のテスト（ネットワーク不要）。

  python -m unittest discover -s scripts
"""

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(__file__))
import build_dataset as bd  # noqa: E402

# 2024-04-18 ごろの実在しそうな形式の ID
TID = "1780930312345678901"


class ExtractTests(unittest.TestCase):
    def test_list_column_and_url(self):
        row = {
            "id": TID,
            "tweet_content": "hello https://x.com/other/status/111111111111 quoted",
            "url": f"https://x.com/alice/status/{TID}",
            "image_urls": ["https://pbs.twimg.com/media/GLabcDEF123.jpg"],
        }
        it = bd.extract(row)
        self.assertEqual(it["u"], "alice")
        self.assertEqual(it["t"], TID)
        self.assertEqual(it["m"], "https://pbs.twimg.com/media/GLabcDEF123.jpg")
        self.assertEqual(it["d"], "2024-04-18")

    def test_json_string_and_new_format_url(self):
        row = {
            "link": f"https://twitter.com/Bob_1/status/{TID}?s=20",
            "media": json.dumps([{"url": "https://pbs.twimg.com/media/GLxyz?format=jpg&name=large"}]),
            "nsfw": "true",
        }
        it = bd.extract(row)
        self.assertEqual((it["u"], it["t"]), ("Bob_1", TID))
        self.assertEqual(it["m"], "https://pbs.twimg.com/media/GLxyz?format=jpg&name=large")
        self.assertEqual(it["s"], 1)

    def test_rejects_without_photo_or_status(self):
        self.assertIsNone(bd.extract({"url": f"https://x.com/a/status/{TID}",
                                      "image": "https://pbs.twimg.com/profile_images/1/a.jpg"}))
        self.assertIsNone(bd.extract({"image_urls": ["https://pbs.twimg.com/media/abc.jpg"]}))

    def test_date_from_id(self):
        self.assertEqual(bd.date_from_id("20"), "")
        self.assertEqual(bd.date_from_id(TID), "2024-04-18")


class FileTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def rows(self, n):
        out = []
        for i in range(n):
            tid = str(int(TID) + i * 4194304)
            r = {"id": tid, "url": f"https://x.com/u{i}/status/{tid}", "text": "t"}
            if i % 2 == 0:
                r["image_urls"] = [f"https://pbs.twimg.com/media/IMG{i}.jpg"]
            out.append(r)
        return out

    def test_parquet_jsonl_csv_and_main(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        rows = self.rows(400)
        p1 = os.path.join(self.tmp.name, "a.parquet")
        pq.write_table(pa.Table.from_pylist(rows[:200]), p1)
        p2 = os.path.join(self.tmp.name, "b.jsonl")
        with open(p2, "w") as f:
            f.write("\n".join(json.dumps(r) for r in rows[200:300]))
        p3 = os.path.join(self.tmp.name, "c.csv")
        with open(p3, "w") as f:
            f.write("id,url,image_urls\n")
            for r in rows[300:]:
                f.write(f"{r['id']},{r['url']},\"{json.dumps(r.get('image_urls', []))}\"\n".replace('""', '"'))
        out = os.path.join(self.tmp.name, "out")
        rc = bd.main(["--local", p1, p2, p3, "--count", "1000", "--per-dataset", "1000",
                      "--shard-size", "60", "--out", out, "--seed", "3"])
        self.assertEqual(rc, 0)
        with open(os.path.join(out, "manifest.json")) as f:
            man = json.load(f)
        items = []
        for s in man["shards"]:
            with open(os.path.join(out, s)) as f:
                items += json.load(f)
        self.assertGreaterEqual(len(items), 150)   # parquet 100 + jsonl 50 (+ csv)
        self.assertEqual(man["count"], len(items))
        self.assertEqual(man["years"], ["2024"])
        for it in items:
            i = int(it["u"][1:])
            self.assertEqual(it["m"], f"https://pbs.twimg.com/media/IMG{i}.jpg")


if __name__ == "__main__":
    unittest.main()
