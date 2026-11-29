"use strict";

(() => {
  const MANIFEST_URL = "data/manifest.json";
  const PRELOAD = 4;              // 先読みしておく枚数
  const HISTORY_MAX = 300;        // 履歴に残す最大件数
  const STORE_HISTORY = "twr.history.v1";
  const STORE_SENSITIVE = "twr.sensitive.v1";

  const $ = (id) => document.getElementById(id);
  const el = {
    stats: $("stats"), stage: $("stage"), image: $("image"), imageLink: $("imageLink"),
    message: $("message"), meta: $("meta"), metaUser: $("metaUser"), metaDate: $("metaDate"),
    tweetLink: $("tweetLink"), prev: $("prevBtn"), next: $("nextBtn"), fwd: $("fwdBtn"),
    position: $("position"), list: $("historyList"), empty: $("historyEmpty"),
    sensitive: $("sensitiveToggle"), clear: $("clearBtn"),
  };

  // ---------------------------------------------------------------- storage
  const store = {
    get(key, fallback) {
      try { const v = localStorage.getItem(key); return v == null ? fallback : JSON.parse(v); }
      catch { return fallback; }
    },
    set(key, value) {
      try { localStorage.setItem(key, JSON.stringify(value)); } catch { /* 保存できなくても動く */ }
    },
  };

  // ---------------------------------------------------------------- helpers
  const shuffle = (a) => {
    for (let i = a.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      [a[i], a[j]] = [a[j], a[i]];
    }
    return a;
  };

  // pbs.twimg.com/media/xxx.jpg は ?name=small|medium|large|thumb でサイズ指定できる
  const imageUrl = (item, size) => {
    try {
      const u = new URL(item.m);
      if (u.hostname === "pbs.twimg.com" && u.pathname.startsWith("/media/")) {
        // 旧形式 xxx.jpg と新形式 xxx?format=jpg&name=large の両方に対応
        if (!/\.[a-z]{3,4}$/i.test(u.pathname) && !u.searchParams.has("format")) u.searchParams.set("format", "jpg");
        u.searchParams.set("name", size);
        return u.toString();
      }
    } catch { /* そのまま使う */ }
    return item.m;
  };
  const tweetUrl = (item) => `https://x.com/${encodeURIComponent(item.u)}/status/${encodeURIComponent(item.t)}`;
  const formatDate = (d) => {
    if (!d) return "";
    const [y, m, day] = d.split("-").map(Number);
    return day ? `${y}年${m}月${day}日` : d;
  };

  // ---------------------------------------------------------------- state
  let manifest = null;
  let shardOrder = [];
  let shardPos = 0;
  let shardLoading = null;
  const allItems = [];
  let pool = [];
  const used = new Set();

  const ready = [];               // 読み込み済みの {item}
  const waiters = [];
  let inflight = 0;
  let consecutiveErrors = 0;

  let showSensitive = !!store.get(STORE_SENSITIVE, false);
  const saved = store.get(STORE_HISTORY, null);
  let history = Array.isArray(saved?.items) ? saved.items.filter((x) => x && x.m && x.t && x.u) : [];
  let index = Math.min(Number.isInteger(saved?.index) ? saved.index : history.length - 1, history.length - 1);

  const saveHistory = () => store.set(STORE_HISTORY, { items: history, index });

  // ---------------------------------------------------------------- data
  async function loadNextShard() {
    if (shardLoading) return shardLoading;
    shardLoading = (async () => {
      const name = shardOrder[shardPos++];
      const res = await fetch(`data/${name}`);
      if (!res.ok) throw new Error(`${name}: ${res.status}`);
      const items = await res.json();
      allItems.push(...items);
      pool.push(...shuffle(items.slice()));
    })().finally(() => { shardLoading = null; });
    return shardLoading;
  }

  async function takeItem() {
    for (let guard = 0; guard < 10000; guard++) {
      if (pool.length === 0) {
        if (shardPos < shardOrder.length) {
          try { await loadNextShard(); } catch (e) { console.warn(e); }
          continue;
        }
        if (allItems.length === 0) return null;
        used.clear();                         // 一巡したら最初から
        pool = shuffle(allItems.slice());
      }
      const item = pool.pop();
      if (used.has(item.m)) continue;
      if (item.s && !showSensitive) continue;
      used.add(item.m);
      return item;
    }
    return null;
  }

  function deliver(entry) {
    const w = waiters.shift();
    if (w) w(entry); else ready.push(entry);
  }

  async function preloadOne() {
    const item = await takeItem();
    if (!item) {
      inflight--;
      if (waiters.length) showMessage("表示できる画像がありません。");
      return;
    }
    const img = new Image();
    img.referrerPolicy = "no-referrer";
    img.decoding = "async";
    const ok = await new Promise((resolve) => {
      img.onload = () => resolve(img.naturalWidth > 1);
      img.onerror = () => resolve(false);
      img.src = imageUrl(item, "medium");
    });
    inflight--;
    if (ok) {
      consecutiveErrors = 0;
      deliver({ item, img });          // img を持っておくとキャッシュから即表示できる
    } else {
      consecutiveErrors++;             // 削除済みの画像などは飛ばす
      if (consecutiveErrors > 40) {
        showMessage("画像を読み込めません。ネットワークを確認してください。");
        await new Promise((r) => setTimeout(r, 5000));
        consecutiveErrors = 20;
      }
    }
    fill();
  }

  function fill() {
    while (ready.length + inflight < PRELOAD + waiters.length) {
      inflight++;
      preloadOne();
    }
  }

  const nextReady = () => {
    const entry = ready.shift();
    const p = entry ? Promise.resolve(entry) : new Promise((r) => waiters.push(r));
    fill();
    return p;
  };

  // ---------------------------------------------------------------- view
  function showMessage(text) {
    el.message.textContent = text;
    el.message.hidden = !text;
  }

  function render() {
    const item = history[index];
    el.prev.disabled = index <= 0;
    el.fwd.disabled = index >= history.length - 1;
    el.position.textContent = history.length ? `履歴 ${index + 1} / ${history.length}` : "";
    if (!item) { el.meta.hidden = true; el.image.hidden = true; return; }

    const src = imageUrl(item, "medium");
    if (el.image.getAttribute("src") !== src) {
      el.image.hidden = true;
      el.image.onload = () => { el.image.hidden = false; showMessage(""); };
      el.image.onerror = () => { el.image.hidden = true; showMessage("この画像は表示できません（元ツイートが削除された可能性があります）"); };
      el.image.src = src;
      if (el.image.complete && el.image.naturalWidth) { el.image.hidden = false; showMessage(""); }
    }
    el.image.alt = `@${item.u} のツイートの画像`;
    el.imageLink.href = tweetUrl(item);
    el.tweetLink.href = tweetUrl(item);
    el.metaUser.textContent = `@${item.u}`;
    el.metaDate.textContent = formatDate(item.d);
    el.meta.hidden = false;
    markCurrent();
  }

  function renderHistory() {
    el.list.textContent = "";
    el.empty.hidden = history.length > 0;
    for (let i = history.length - 1; i >= 0; i--) {
      const item = history[i];
      const li = document.createElement("li");
      const b = document.createElement("button");
      b.type = "button";
      b.dataset.i = String(i);
      b.title = `@${item.u}  ${formatDate(item.d)}`;
      const img = document.createElement("img");
      img.loading = "lazy";
      img.referrerPolicy = "no-referrer";
      img.alt = `@${item.u}`;
      img.src = imageUrl(item, "thumb");
      b.append(img);
      li.append(b);
      el.list.append(li);
    }
    markCurrent();
  }

  function markCurrent() {
    for (const b of el.list.querySelectorAll("button")) {
      b.setAttribute("aria-current", String(Number(b.dataset.i) === index));
    }
  }

  // ---------------------------------------------------------------- actions
  let busy = false;
  async function showNew() {
    if (busy || !manifest) return;
    busy = true;
    el.next.disabled = true;
    const timer = setTimeout(() => showMessage("読み込み中…"), 150);
    try {
      const { item } = await nextReady();
      history.push(item);
      if (history.length > HISTORY_MAX) history = history.slice(-HISTORY_MAX);
      index = history.length - 1;
      saveHistory();
      renderHistory();
      render();
    } finally {
      clearTimeout(timer);
      busy = false;
      el.next.disabled = false;
    }
  }

  function go(i) {
    if (i < 0 || i >= history.length || i === index) return;
    index = i;
    saveHistory();
    render();
  }

  el.next.addEventListener("click", showNew);
  el.prev.addEventListener("click", () => go(index - 1));
  el.fwd.addEventListener("click", () => go(index + 1));
  el.list.addEventListener("click", (e) => {
    const b = e.target.closest("button[data-i]");
    if (b) { go(Number(b.dataset.i)); el.stage.scrollIntoView({ behavior: "smooth", block: "nearest" }); }
  });
  el.clear.addEventListener("click", () => {
    if (!history.length || !confirm("履歴をすべて消しますか？")) return;
    const cur = history[index];
    history = cur ? [cur] : [];
    index = history.length - 1;
    saveHistory();
    renderHistory();
    render();
  });
  el.sensitive.checked = showSensitive;
  el.sensitive.addEventListener("change", () => {
    showSensitive = el.sensitive.checked;
    store.set(STORE_SENSITIVE, showSensitive);
    if (!showSensitive) {
      for (let i = ready.length - 1; i >= 0; i--) if (ready[i].item.s) ready.splice(i, 1);
      fill();
    }
  });
  document.addEventListener("keydown", (e) => {
    if (e.altKey || e.ctrlKey || e.metaKey || e.shiftKey) return;
    const t = e.target;
    const interactive = t instanceof HTMLElement && t.closest("button, a, input, textarea, select");
    if (e.key === "ArrowLeft") { e.preventDefault(); go(index - 1); }
    else if (e.key === "ArrowRight") {
      e.preventDefault();
      if (index < history.length - 1) go(index + 1); else showNew();
    } else if ((e.key === " " || e.key === "Enter") && !interactive) { e.preventDefault(); showNew(); }
  });

  // ---------------------------------------------------------------- start
  async function start() {
    renderHistory();
    render();
    try {
      const res = await fetch(MANIFEST_URL, { cache: "no-cache" });
      if (!res.ok) throw new Error(res.status);
      manifest = await res.json();
      if (!manifest.count || !manifest.shards?.length) throw new Error("empty");
    } catch {
      el.stats.textContent = "データがありません";
      el.next.disabled = true;
      showMessage("画像データがまだありません。scripts/build_dataset.py を実行して site/data を作成してください（README 参照）。");
      return;
    }
    const years = manifest.years || [];
    const first = years[0], last = years[years.length - 1];
    const span = !years.length ? "" : first === last ? `　${first}年` : `　${first}〜${last}年`;
    el.stats.textContent = `${manifest.count.toLocaleString("ja-JP")} 枚${span}`;
    shardOrder = shuffle(manifest.shards.slice());
    for (const h of history) used.add(h.m);   // 履歴にあるものはなるべく出さない
    fill();
    await showNew();                           // 開いたら新しい1枚（履歴は ← で戻れる）
  }

  start();
})();
