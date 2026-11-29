# Tw Random Image

過去に世界中で投稿されたツイートの画像を、ランダムに1枚ずつ表示するサイトです。

- 「次の画像」を押すとすぐに次が出ます（裏で数枚先まで読み込み済み）
- ← / → と履歴のサムネイルで、前に見た画像に戻れます（履歴はブラウザに最大300件保存）
- 画像はこのサイトに保存しません。`pbs.twimg.com` の元画像を直接表示し、元ツイートへのリンクを付けています
- 削除済みで表示できない画像は自動で飛ばします
- センシティブ判定（`possibly_sensitive`）の付いた画像は、初期設定では出しません

## データの出どころ

[Internet Archive の Twitter Stream Grab](https://archive.org/details/twitterstream) を使っています。
公開ツイート全体のおよそ1%を、何年分も記録したアーカイブです。

`scripts/build_dataset.py` の動き:

1. コレクション内のアーカイブ（`.tar` / `.zip`、1つ数GB〜数十GB）を列挙する
2. サイズに比例した確率でアーカイブを選び、ファイル内のランダムな位置に HTTP Range で 1MB だけ読みに行く
3. その位置から次のエントリ（1分ぶんの `.json.bz2` など）を探し、そのエントリだけ取得して展開する
4. 画像付きツイート（リツイートは元ツイート）から数件ランダムに選ぶ
5. 目標件数になるまで繰り返し、シャッフルして `site/data/shard-*.json` と `manifest.json` に書き出す

アーカイブを丸ごとダウンロードしないので、2万件程度なら数GBの通信で済みます。
保存するのは画像URL・ツイートID・ユーザー名・日付・言語・センシティブフラグだけです。

## 公開（GitHub Pages）

1. リポジトリの **Settings → Pages → Source** を **GitHub Actions** にする
2. このブランチを `main` にマージする（または Actions タブから「Build data & deploy to GitHub Pages」を手動実行）
3. Actions がデータを作ってデプロイします。その後は毎週月曜に新しいサンプルで作り直します

件数は手動実行時の `count` で変えられます（初期値 20000）。

## 手元で動かす

```sh
python scripts/build_dataset.py --count 2000 --out site/data   # archive.org に接続できる環境で
python -m http.server -d site 8000                             # http://localhost:8000
```

アーカイブを自分でダウンロード済みなら、ネットを使わずにそこから採ることもできます。

```sh
python scripts/build_dataset.py --local twitter_stream_2018_01_01.tar --out site/data
```

テスト（合成したアーカイブで動作確認、ネット不要）:

```sh
python -m unittest discover -s scripts
```

## 注意

- 画像の著作権は各投稿者にあります。このサイトは画像を複製せず、元の場所から表示してリンクしているだけです
- 元ツイートが削除・非公開になった画像は表示されません（古い年ほど多くなります）
- センシティブ判定は投稿時のフラグによるもので完全ではないため、意図しない画像が出ることがあります
