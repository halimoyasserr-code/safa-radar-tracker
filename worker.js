// Safa Radar + Safa Tracker — exact bot structure (menus, panels, flows).
// One Worker, two webhook routes, KV-backed user settings.
// Secrets: RADAR_BOT_TOKEN, TRACKER_BOT_TOKEN, RADAR_WEBHOOK_SECRET,
// TRACKER_WEBHOOK_SECRET. Bindings: CHANNEL_ID, DATA (KV).

const VERSION = "proxy-0.17.16";

const CATEGORIES = [
  "📱 موبايلات", "💻 لابتوبات وكمبيوتر", "🎮 ألعاب وفيديو جيم", "📺 تلفزيونات وصوتيات",
  "🏠 أجهزة منزلية كبيرة", "🍳 أجهزة مطبخ صغيرة", "🛋️ أثاث وديكور", "🧴 عناية وجمال",
  "💊 صيدلية وصحة", "👶 أطفال ورضع", "👕 ملابس رجالي", "👗 ملابس حريمي",
  "👟 أحذية وشنط", "⌚ ساعات وإكسسوارات", "🌸 عطور", "🐾 حيوانات أليفة",
  "🛒 سوبر ماركت", "🏋️ رياضة ولياقة", "🚗 سيارات وإكسسواراتها", "🧸 ألعاب أطفال",
];
const BANKS = ["الأهلي المصري", "مصر", "CIB", "QNB", "الإسكندرية", "العربي الأفريقي", "فودافون كاش", "انستاباي", "فاليو", "أمان"];
const SIZES = ["XS", "S", "M", "L", "XL", "XXL", "40", "41", "42", "43", "44", "45"];

function json(data, status = 200) {
  return new Response(JSON.stringify(data), { status, headers: { "content-type": "application/json; charset=utf-8" } });
}
let PROXY = null; // service binding to safa-bot-proxy (holds bot tokens; never redeployed)
let CAPTURE = null; // audit mode: record Telegram calls instead of sending
let CAPTURE_SEQ = 0;
let AMAZON_TAG = null; // set from env.AMAZON_TAG only; never invented
async function tg(token, method, payload) {
  if (CAPTURE) {
    CAPTURE.push({ bot: token, method, payload });
    return { ok: true, result: { message_id: ++CAPTURE_SEQ } };
  }
  if (PROXY && !String(token).includes(":")) {
    const r = await PROXY.fetch("https://proxy/telegram", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ bot: token, method, payload }),
    }).catch(() => null);
    return r ? r.json().catch(() => ({ ok: false })) : { ok: false };
  }
  const r = await fetch(`https://api.telegram.org/bot${token}/${method}`, {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(payload),
  });
  return r.json().catch(() => ({ ok: false }));
}
const btn = (text, data) => ({ text, callback_data: data });
const rows = (arr, n) => { const o = []; for (let i = 0; i < arr.length; i += n) o.push(arr.slice(i, i + n)); return o; };

// Strong-consistency state: KV reads lag up to ~60s across isolates, which
// lost onboarding choices between rapid taps (categories/onboarded reverted).
// A Durable Object per key gives read-after-write consistency; KV stays as a
// mirror for scheduled user listing and rollback. No paid service involved.
export class UserState {
  constructor(state, env) { this.state = state; this.env = env; }
  async alarm() {
    const storage = this.state.storage;
    await runJobStep(this.env, {
      load: async () => (await storage.get("job")) || null,
      save: async (job) => storage.put("job", job),
      clear: async () => storage.delete("job"),
      schedule: async () => storage.setAlarm(Date.now() + 400),
    });
  }
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/get") {
      const v = await this.state.storage.get("v");
      return v == null ? new Response("not found", { status: 404 }) : new Response(v);
    }
    if (url.pathname === "/put") { await this.state.storage.put("v", await request.text()); return new Response("ok"); }
    if (url.pathname === "/delete") { await this.state.storage.delete("v"); return new Response("ok"); }
    if (url.pathname === "/job/start") {
      await this.state.storage.put("job", JSON.parse(await request.text()));
      await this.state.storage.setAlarm(Date.now() + 400);
      return new Response("ok");
    }
    if (url.pathname === "/job/cancel") {
      const job = await this.state.storage.get("job");
      if (job) { job.cancelled = true; await this.state.storage.put("job", job); await this.state.storage.setAlarm(Date.now() + 100); }
      return new Response("ok");
    }
    if (url.pathname === "/job/get") {
      const job = await this.state.storage.get("job");
      return job ? Response.json(job) : new Response("not found", { status: 404 });
    }
    if (url.pathname === "/job/put") { await this.state.storage.put("job", JSON.parse(await request.text())); return new Response("ok"); }
    if (url.pathname === "/job/clear") { await this.state.storage.delete("job"); return new Response("ok"); }
    return new Response("not found", { status: 404 });
  }
}
async function stateGet(env, key) {
  if (!env.STATE) return null;
  try {
    const r = await env.STATE.get(env.STATE.idFromName(key)).fetch("https://state/get");
    return r.ok ? await r.text() : null;
  } catch { return null; }
}
async function statePut(env, key, value) {
  if (!env.STATE) return false;
  try {
    const r = await env.STATE.get(env.STATE.idFromName(key)).fetch("https://state/put", { method: "POST", body: value });
    return r.ok;
  } catch { return false; }
}
async function stateDelete(env, key) {
  if (!env.STATE) return;
  try { await env.STATE.get(env.STATE.idFromName(key)).fetch("https://state/delete", { method: "POST" }); } catch {}
}
const USER_CACHE = new Map();
async function load(env, kind, id) {
  const cached = USER_CACHE.get(`${kind}:${id}`);
  // Durable Object first (consistent); KV fallback migrates existing users.
  const raw = (await stateGet(env, `u:${kind}:${id}`))
    || (env.DATA ? await env.DATA.get(`u:${kind}:${id}`, { cacheTtl: 30 }) : null);
  if (cached && (!raw || (cached._v || 0) >= (JSON.parse(raw)._v || 0)))
    return JSON.parse(JSON.stringify(cached));
  const base = kind === "radar"
    ? { onboarded: false, step: 0, mode: "manual", auto: false, advanced: false, lang: "ar",
        discount: 10, categories: [], keywords: [], timer: "off", quiet: "", lastScan: null,
        filters: { detailed: true, trusted: false, prime: false, used: false, now: false, bypass70: false, instock: false },
        minRating: 0, storesOff: [],
        minSaving: 0, maxPrice: 0, banks: [], sizes: [], ignored: [], ignoredCards: {}, sent: 0, savedTotal: 0, awaiting: null,
        seenDeals: {}, scanIdx: 0, lastAutoScan: 0, turbo: false }
    : { advanced: false, lang: "ar", percent: 5, pausedAll: false, quiet: "", detailed: true,
        items: [], purchases: [], awaiting: null, checks: 0, onboarded: false, langChosen: false, pendingStart: null };
  const u = raw ? { ...base, ...JSON.parse(raw) } : base;
  if (kind === "tracker" && raw && !u.onboarded && ((u.items || []).length || (u.purchases || []).length)) {
    u.onboarded = true; u.langChosen = true; // existing users never see first-time setup
  }
  if (kind === "radar") {
    u.filters = { ...base.filters, ...(u.filters || {}) };
    u.storesOff = u.storesOff || [];
    u.minRating = u.minRating || 0;
  }
  return u;
}
async function save(env, kind, id, u) {
  u._v = Date.now();
  USER_CACHE.set(`${kind}:${id}`, JSON.parse(JSON.stringify(u)));
  const key = `u:${kind}:${id}`, value = JSON.stringify(u);
  await statePut(env, key, value);
  if (!env.DATA) return;
  try { await env.DATA.put(key, value); }
  catch (e) {
    // Cloudflare KV allows ~1 write/sec per key; rapid button taps hit 429.
    await new Promise(r => setTimeout(r, 1300));
    try { await env.DATA.put(key, value); } catch (_) { /* reply already sent */ }
  }
}

// ---------------- Radar screens ----------------
function radarKeyboard() {
  return { keyboard: [[{ text: "🔍 فحص العروض الآن" }, { text: "🎛️ لوحة تحكم الرادار" }]], resize_keyboard: true };
}
function radarPanel(u) {
  const ar = u.lang === "ar";
  const last = u.lastScanAt ? `${new Date(u.lastScanAt).toLocaleTimeString("en-US", { timeZone: "Africa/Cairo", hour: "numeric", minute: "2-digit" })} القاهرة (${u.lastScanType === "auto" ? "فحص تلقائي" : "فحص يدوي"}) (${u.lastScanMatched || 0} عرض مطابق)` : "لسه مفيش";
  const text = ar
    ? `رادار وفرلي للعروض الحقيقية\n\nالحالة: ${u.auto ? "إشعارات تلقائية مفعلة" : "فحص يدوي فقط (بدون إشعارات تلقائية)"}\nآخر فحص: ${last}\nأقل خصم: -${u.discount}% • الأقسام: ${u.categories.length}\nالكلمات: ${u.keywords.length ? u.keywords.join("، ") : "بدون كلمات مخصصة"}\nفلاتر مفعلة: ${u.minRating ? u.minRating + "+" : "3.5+"}\n${u.auto ? "الوضع الحالي تلقائي — الإشعارات التلقائية شغالة." : "الوضع الحالي يدوي — لتفعيل الإشعارات التلقائية اضغط تشغيل التلقائي."}\nتوضيح: عند إضافة كلمات بحث مخصصة، يبحث البوت بها فقط ويلغي الأقسام مؤقتاً لحين مسحها.`
    : `Waffarly Radar\nMode: ${u.auto ? "Automatic" : "Manual"}\nMin discount: -${u.discount}% • Categories: ${u.categories.length}\nKeywords: ${u.keywords.length}`;
  const kb = [
    [btn(ar ? "فحص الآن" : "Scan now", "r:scan"), btn(ar ? "فحص رابط" : "Check link", "r:link")],
    [btn(ar ? `الخصم (-${u.discount}%)` : `Discount (-${u.discount}%)`, "r:discount"),
     btn(u.auto ? (ar ? "إيقاف التلقائي" : "Stop auto") : (ar ? "تشغيل التلقائي" : "Start auto"), "r:auto")],
    [btn(ar ? `الأقسام (${u.categories.length})` : `Categories (${u.categories.length})`, "r:cats"),
     btn(ar ? `الكلمات (${u.keywords.length})` : `Keywords (${u.keywords.length})`, "r:kw")],
  ];
  if (u.advanced) kb.push(
    [btn(ar ? "⏰ المؤقت والعرض" : "⏰ Timer & display", "r:timer"), btn(ar ? "🧹 الفلاتر والجودة" : "🧹 Filters", "r:filters")],
    [btn(ar ? "🪪 بياناتي" : "🪪 My data", "r:mydata"), btn(ar ? "📊 إحصائياتي" : "📊 My stats", "r:stats")],
  );
  kb.push([btn(u.advanced ? (ar ? "الوضع البسيط" : "Simple mode") : (ar ? "الوضع المتقدم" : "Advanced mode"), "r:adv"),
           btn(ar ? "EN" : "عربي", "r:lang")]);
  return { text, reply_markup: { inline_keyboard: kb } };
}
function catsScreen(u, prefix) {
  const kb = rows(CATEGORIES.map((c, i) => btn(`${u.categories.includes(i) ? "✅" : "⬜"} ${c}`, `${prefix}cat:${i}`)), 2);
  kb.push([btn("✅ تحديد الكل", `${prefix}catall`), btn("🧹 مسح الكل", `${prefix}catnone`)]);
  kb.push([btn("⬅️ رجوع", prefix === "r:" ? "r:panel" : "r:ob2")]);
  return { text: `🗂️ اختار الأقسام اللي تهمك (${u.categories.length} مختار):`, reply_markup: { inline_keyboard: kb } };
}
function discountScreen(u) {
  const vals = [5, 10, 15, 20, 25, 30, 40, 50, 60, 70];
  const kb = rows(vals.map(v => btn(`${u.discount === v ? "✅" : ""} ${v}%`, `r:disc:${v}`)), 5);
  kb.push([btn("✏️ نسبة مخصصة", "r:disc:custom")], [btn("⬅️ رجوع", "r:panel")]);
  return { text: `🏷️ أقل نسبة خصم توصلك؟\nالحالية: ${u.discount}%`, reply_markup: { inline_keyboard: kb } };
}
function keywordsScreen(u) {
  const list = u.keywords.length ? u.keywords.map((k, i) => `${i + 1}. ${k}`).join("\n") : "لسه مفيش كلمات.";
  return {
    text: `🔤 كلمات البحث:\n${list}\n\nالصيغة:\n• + لربط البراند والمنتج والمواصفة (مثال: Anker+سماعات)\n• / للبدائل (مثال: ايفون/سامسونج)\n• فاصلة لبحثين منفصلين — خد بالك، الفاصلة ممكن توسع البحث جدًا\n• - للاستبعاد (مثال: سماعات -سلكية)\n\n⚠️ طول ما فيه كلمات، الأقسام بتتوقف مؤقتًا.`,
    reply_markup: { inline_keyboard: [[btn("➕ إضافة كلمة", "r:kwadd"), btn("🧹 مسح الكلمات", "r:kwclear")], [btn("⬅️ رجوع", "r:panel")]] },
  };
}
function timerScreen(u) {
  const opts = [["20 دقيقة", "20m"], ["30 دقيقة", "30m"], ["ساعة", "1h"], ["3 ساعات", "3h"], ["إيقاف", "off"]];
  const kb = rows(opts.map(([t, v]) => btn(`${u.timer === v ? "✅" : ""} ${t}`, `r:timer:${v}`)), 3);
  kb.push([btn(`🌙 ساعات الهدوء: ${u.quiet || "غير مضبوطة"}`, "r:quiet")]);
  kb.push([btn(`${u.turbo ? "✅" : "⬜"} ⚡ التيربو (فحص أسرع 50%)`, "r:turbo")]);
  kb.push([btn(`🃏 بطاقة العرض: ${u.filters.detailed ? "مفصلة" : "ملخص 4 أسطر"}`, "r:detailed")]);
  kb.push([btn("⬅️ رجوع", "r:panel")]);
  return { text: "⏰ المؤقت والعرض\nالفحص السريع لخصومات 50%+ كل 15 دقيقة لما التلقائي يشتغل.", reply_markup: { inline_keyboard: kb } };
}
function filtersScreen(u) {
  const f = u.filters;
  const line = (label, key) => [btn(`${f[key] ? "✅" : "⬜"} ${label}`, `r:f:${key}`)];
  const storesOn = STORE_SEARCH.length - (u.storesOff || []).length;
  return {
    text: `🧹 الفلاتر والجودة\nأقل توفير: ${u.minSaving || "بدون حد"} ج.م\nأقصى سعر: ${u.maxPrice || "بدون حد"} ج.م\nأقل تقييم: ${u.minRating ? u.minRating + " ⭐" : "بدون حد"}\nالمتاجر الشغالة: ${storesOn} من ${STORE_SEARCH.length}\nالمنتجات المتجاهلة: ${u.ignored.length}`,
    reply_markup: { inline_keyboard: [
      ...line("بائع موثوق فقط", "trusted"), ...line("Prime / Express فقط", "prime"),
      ...line("المتوفر فقط", "instock"),
      ...line("تجاوز الفلاتر لعروض +70%", "bypass70"),
      [btn(`⭐ أقل تقييم: ${u.minRating || "بدون حد"}`, "r:rating"), btn(`🏪 المتاجر (${storesOn}/${STORE_SEARCH.length})`, "r:stores")],
      [btn("💰 أقل توفير", "r:minsaving"), btn("💸 أقصى سعر", "r:maxprice")],
      [btn("🚫 قائمة التجاهل", "r:ignored")], [btn("⬅️ رجوع", "r:panel")],
    ] },
  };
}
function storesScreen(u) {
  const kb = rows(STORE_SEARCH.map(([name], i) =>
    btn(`${(u.storesOff || []).includes(name) ? "⬜" : "✅"} ${name}`, `r:store:${i}`)), 2);
  kb.push([btn("⬅️ رجوع للفلاتر", "r:filters")]);
  return { text: "🏪 المتاجر اللي الرادار يبحث ويقارن فيها:\nالمتجر المقفول مش هيتفحص ولا يظهر في المقارنة.", reply_markup: { inline_keyboard: kb } };
}
function myDataScreen(u) {
  const kb = rows(BANKS.map((b, i) => btn(`${u.banks.includes(i) ? "✅" : "⬜"} ${b}`, `r:bank:${i}`)), 2);
  kb.push(...rows(SIZES.map((s, i) => btn(`${u.sizes.includes(i) ? "✅" : "⬜"} ${s}`, `r:size:${i}`)), 4));
  kb.push([btn("⬅️ رجوع", "r:panel")]);
  return { text: "🪪 بياناتي\nاختار بنوكك ومحافظك وخدمات التقسيط عشان نحسب السعر بعد خصم البطاقة، ومقاساتك لتصفية الملابس.\nمش بنطلب أرقام بطاقات أبدًا.", reply_markup: { inline_keyboard: kb } };
}
function onboarding(u) {
  if (u.step === 0) {
    const s = catsScreen(u, "r:ob:");
    return { text: `أهلًا بيك في رادار العروض 🛰️\nإعداد سريع في 3 خطوات.\n\nالخطوة 1 من 3: اختار أقسامك (${u.categories.length} مختار)`,
      reply_markup: { inline_keyboard: [...s.reply_markup.inline_keyboard.slice(0, -1), [btn("التالي ➡️", "r:ob2")]] } };
  }
  if (u.step === 1) {
    return { text: `الخطوة 2 من 3: طريقة الفحص وأقل خصم\nالوضع الحالي: ${u.auto ? "تلقائي" : "يدوي"} — أقل خصم ${u.discount}%`,
      reply_markup: { inline_keyboard: [
        [btn(`${!u.auto ? "✅" : "⬜"} يدوي`, "r:obmode:manual"), btn(`${u.auto ? "✅" : "⬜"} تلقائي`, "r:obmode:auto")],
        ...rows([5, 10, 15, 20, 30, 50].map(v => btn(`${u.discount === v ? "✅" : ""} ${v}%`, `r:obdisc:${v}`)), 3),
        [btn("التالي ➡️", "r:ob3")],
      ] } };
  }
  const kb = rows(BANKS.map((b, i) => btn(`${u.banks.includes(i) ? "✅" : "⬜"} ${b}`, `r:obbank:${i}`)), 2);
  kb.push(...rows(SIZES.map((s, i) => btn(`${u.sizes.includes(i) ? "✅" : "⬜"} ${s}`, `r:obsize:${i}`)), 4));
  kb.push([btn("✅ إنهاء الإعداد", "r:obdone"), btn("تخطي", "r:obdone")]);
  return { text: "الخطوة 3 من 3: بطاقاتك ومقاساتك (اختياري)\nمش بنطلب أرقام بطاقات أبدًا.", reply_markup: { inline_keyboard: kb } };
}


// ---------------- proxy-0.16.0: DO job engine ----------------
// Scan/hunt/link used to run every store sweep inside the webhook
// invocation; one slow store (20s x2 + 50s fallback) stalled the batch
// and the invocation died silently mid-progress (Muhammad, 2026-12-16,
// after stores reached 70). Now each job is a state machine in the
// UserState Durable Object: the webhook records the job and replies
// immediately, each alarm invocation processes ONE batch of 12 stores,
// edits real progress, and schedules the next batch. Any failure sends
// an explicit stage+reason message — never a silent «جاري».
const JOB_BATCH = 8;
function entryByName(name) { return STORE_SEARCH.find(e => e[0] === name) || null; }
async function jobEntries(env, u, excludeStore = null, includeBlocked = true) {
  const healthy = await healthyStores(env);
  return rotateSweep(STORE_SEARCH
    .filter(([name]) => !healthy || healthy.has(name) || (includeBlocked && BLOCKED_STORES.includes(name)))
    .filter(([name]) => name !== excludeStore && !(u.storesOff || []).includes(name)))
    .map(e => e[0]);
}
async function huntOne(env, entry, name, tokens) {
  const [store, make] = entry;
  const page = await fetchStorePage(env, entry, name);
  const cands = extractHuntCandidates(page, make(name), name).sort((a, b) => a.price - b.price);
  if (cands.length) return { found: { store, ...cands[0] } };
  return { excluded: page && searchPrice(page, tokens) ? 1 : 0 };
}
async function compareOne(env, entry, product, query, tokens) {
  const [name, make] = entry;
  const page = BLOCKED_STORES.includes(name) ? null : await fetchStorePage(env, entry, query);
  const cands = extractHuntCandidates(page, make(query), product.title)
    .filter(c => !product.price || (c.price >= product.price * 0.6 && c.price <= product.price * 1.6))
    .sort((a, b) => a.price - b.price);
  if (cands.length) return { store: name, price: cands[0].price, url: cands[0].url, title: cands[0].title };
  // No bare search-page price in comparisons: a price without a matching
  // title (brand+model+capacity, not an accessory) is excluded, never
  // shown (iFit 890 for a 20,000mAh Anker, Muhammad 2026-12-16).
  return null;
}
async function searchOne(env, entry, spec, tokens) {
  const [store, make] = entry;
  try {
    const idx = JSON.parse(await stateGet(env, "idx:" + store) || "[]");
    const hit = idx.filter(r => r.price && huntTitleMatches(r.name, spec.term)).sort((a, b) => a.price - b.price)[0];
    if (hit) return { store, price: hit.price, url: hit.link, title: hit.name };
  } catch {}
  const CATQ = { "موبايلات": "smartphone", "كمبيوتر": "laptop", "ألعاب": "playstation", "أجهزة منزلية": "washing machine", "صيدليات وفيتامينات": "vitamin", "سوبرماركت": "coffee", "ملابس": "t-shirt", "أحذية": "shoes" };
  const qterm = CATQ[spec.term] || spec.term;
  const page = BLOCKED_STORES.includes(store) ? null : await fetchStorePage(env, entry, qterm);
  // Only a real product (title + product-page link + price) counts; a bare
  // first price on a search page (e.g. 115 EGP for «موبايلات») is dropped.
  let cands = extractHuntCandidates(page, make(qterm), qterm)
    .filter(c => c.title && c.url && c.price > 0 && c.url !== make(spec.term) && !/\/search|route=product\/search|[?&](q|search|searchText)=/i.test(c.url))
    .sort((a, b) => a.price - b.price);
  if (!cands.length) {
    try {
      const origin = new URL(make(spec.term)).origin;
      const sj = await fetchPage(env, `${origin}/search/suggest.json?q=${encodeURIComponent(spec.term)}&resources[type]=product&resources[limit]=10`, { attempts: 1, timeout: 8000, noFallback: true });
      const prods = JSON.parse(sj || "{}")?.resources?.results?.products || [];
      cands = prods.filter(x => x.title && x.price)
        .map(x => ({ title: x.title, price: parseFloat(String(x.price).replace(/[^0-9.]/g, "")), url: origin + x.url }))
        .filter(x => x.price > 0 && huntTitleMatches(x.title, spec.term));
    } catch {}
  }
  cands = cands.filter(c => c.title && c.url && c.price > 0 && c.url !== make(spec.term) && !/\/search|route=product\/search|[?&](q|search|searchText)=/i.test(c.url))
    .sort((a, b) => a.price - b.price);
  return cands.length ? { store, price: cands[0].price, url: cands[0].url, title: cands[0].title } : null;
}
async function jobBatch(names, cursor, fn) {
  const slice = names.slice(cursor, cursor + JOB_BATCH);
  const out = [];
  for (let i = 0; i < slice.length; i += 6) {
    const res = await Promise.all(slice.slice(i, i + 6).map(async (name) => {
      const entry = entryByName(name);
      if (!entry) return null;
      try {
        return await Promise.race([fn(entry),
          new Promise(r => setTimeout(() => r(null), 12000))]);
      } catch { return null; }
    }));
    out.push(...res);
  }
  return { results: out, next: cursor + slice.length };
}
async function startJob(env, uid, job) {
  if (!env.STATE) return false;
  try {
    const stub = env.STATE.get(env.STATE.idFromName(`job:radar:${uid}`));
    const r = await stub.fetch("https://state/job/start", { method: "POST", body: JSON.stringify(job) });
    return r.ok;
  } catch { return false; }
}
async function cancelJob(env, uid) {
  if (!env.STATE) return;
  try {
    await env.STATE.get(env.STATE.idFromName(`job:radar:${uid}`))
      .fetch("https://state/job/cancel", { method: "POST" });
  } catch {}
}
function jobProgress(job, txt) {
  if (!job.progressId || job.lastProgress === txt) return Promise.resolve();
  job.lastProgress = txt;
  return edit("radar", job.chatId, job.progressId, { text: txt,
    reply_markup: { inline_keyboard: [[btn("إلغاء الفحص", "r:scancancel")]] } }).catch(() => {});
}
async function finishJobUser(env, job, patch) {
  try {
    const u = await load(env, "radar", job.uid);
    Object.assign(u, patch(u) || {});
    await save(env, "radar", job.uid, u);
  } catch {}
}
// io: { load(), save(job), clear(), schedule() }
async function runJobStep(env, io) {
  PROXY = env.BOT_PROXY || null;
  AMAZON_TAG = env.AMAZON_TAG || null;
  subreqReset(40);
  const job = await io.load();
  if (!job) return { done: true };
  if (job.lockUntil && job.lockUntil > Date.now()) return { done: false, locked: true };
  job.lockUntil = Date.now() + 120000;
  await io.save(job);
  const stage = `${job.type}:${job.stage || "batch"}`;
  try {
    if (job.cancelled) {
      await send("radar", job.chatId, { text: `⏹️ اتلغى الشغل (${job.type}) قبل ما يكمل.` });
      await io.clear();
      return { done: true };
    }
    if (job.type === "hunt") {
      const tokens = modelTokens(job.name);
      const { results, next } = await jobBatch(job.entries, job.cursor,
        (entry) => huntOne(env, entry, job.name, tokens));
      for (const r of results) {
        if (r?.found) job.found.push(r.found);
        else if (r?.excluded) job.excludedNoTitle++;
      }
      job.cursor = next;
      await jobProgress(job, `🎯 بدور على «${job.name}»: خلصت ${job.cursor} من ${job.entries.length} متجر...`);
      if (job.cursor < job.entries.length) { job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false }; }
      const filtered = filterOutlierOffers(job.found);
      let found = filtered.offers;
      let excluded = job.excludedNoTitle + filtered.excluded;
      // Different pack sizes are not the same offer: keep one size group
      // (the query's size, else the most common, tie = smallest), exclude
      // and count the rest.
      const qPack = packKey(job.name);
      const packs = found.map(f => packKey(f.title + " " + (f.url || "").replace(/[-_]/g, " ")));
      if (packs.some(Boolean)) {
        let keepPack = qPack;
        if (!keepPack) {
          const counts = {};
          for (const pk of packs) if (pk) counts[pk] = (counts[pk] || 0) + 1;
          keepPack = Object.entries(counts).sort((a, b) =>
            b[1] - a[1] || parseInt(a[0]) - parseInt(b[0]))[0]?.[0];
        }
        const beforePack = found.length;
        found = found.filter((f, i) => !packs[i] || packs[i] === keepPack);
        excluded += beforePack - found.length;
        if (beforePack > found.length) job.packNote = keepPack;
      }
      if (!found.length) {
        await send("radar", job.chatId, { text: `لم نجد ${job.name} بسعر ≤ ${fmt(job.maxPrice)} ج.م حالياً.${excluded ? `\nℹ️ استبعدنا ${excluded} سعر عنوانه مش مطابق للموديل/السعة أو حجم عبوة مختلف.` : ""}` });
      } else {
        const under = found.filter(f => f.price <= job.maxPrice);
        const lines = found.slice(0, 8).map((f, i) =>
          `${i + 1}. ${escHtml(f.title)}\n   ${storeLink(f)} — ${f.price.toLocaleString("en-US")} ج.م\n   ${escHtml(f.url)}`);
        await tg("radar", "sendMessage", { chat_id: job.chatId, parse_mode: "HTML", disable_web_page_preview: true,
          text: `🎯 خلص الصيد ✅ نتائج «${job.name}» (عنوان مطابق للموديل):\n${lines.join("\n")}\n\n${under.length ? `✅ فيه ${under.length} نتيجة تحت سعرك المستهدف.` : "لسه مفيش نتيجة تحت سعرك المستهدف."}${excluded ? `\nℹ️ استبعدنا ${excluded} سعر عنوانه مش مطابق للموديل/السعة أو حجم عبوة مختلف أو بعيد جدًا عن باقي الأسعار.` : ""}\n🕐 السعر وقت الفحص` });
      }
      await finishJobUser(env, job, () => ({ lastScanType: "قناص /hunt", lastScan: nowCairo() }));
      await io.clear();
      return { done: true };
    }
    if (job.type === "link") {
      const url = job.links[job.idx];
      if (job.stage === "read") {
        const meta = {};
        const html = await fetchPage(env, url, { meta });
        const finalUrl = meta.finalUrl || url;
        job.links[job.idx] = finalUrl;
        const product = extractProduct(html, finalUrl);
        if (!product || !isUsableTitle(product.title)) {
          await send("radar", job.chatId, { text: `❌ معرفتش أقرأ اسم المنتج من الرابط ده، فمش هقارن بأسعار مش مؤكدة. جرب تبعته تاني أو ابعت رابط تاني للمنتج:\n${url}` });
          job.idx++;
          if (job.idx >= job.links.length) { await io.clear(); return { done: true }; }
          job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false };
        }
        const tokens = modelTokens(product.title);
        const queryTokens = [...tokens.filter(t => /\d/.test(t)), ...tokens.filter(t => !/\d/.test(t))].slice(0, 5);
        job.product = product; job.tokens = tokens; job.query = queryTokens.join(" ");
        job.entries = await jobEntries(env, job.u, product.store);
        job.cursor = 0; job.rawOffers = product.price
          ? [{ store: product.store, price: product.price, url, submitted: true }] : [];
        job.stage = "compare";
        await jobProgress(job, `🔗 قريت المنتج، بقارن بين المتاجر: خلصت 0 من ${job.entries.length} متجر...`);
        job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false };
      }
      // compare batch
      const { results, next } = await jobBatch(job.entries, job.cursor,
        (entry) => compareOne(env, entry, job.product, job.query, job.tokens));
      for (const r of results) if (r) job.rawOffers.push(r);
      job.cursor = next;
      await jobProgress(job, `🔗 بقارن بين المتاجر: خلصت ${job.cursor} من ${job.entries.length} متجر...`);
      if (job.cursor < job.entries.length) { job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false }; }
      let { offers, excluded } = filterOutlierOffers(job.rawOffers);
      if (job.product.price) {
        const before = offers.length;
        offers = offers.filter(o => o.submitted
          || (o.price >= job.product.price * 0.6 && o.price <= job.product.price * 1.6));
        excluded += before - offers.length;
      }
      if (!offers.length) {
        await send("radar", job.chatId, { text: `📦 ${job.product.title}\nالفحص فشل — مصدر الأسعار مش متاح حاليًا، جرّب بعد شوية` });
      } else {
        const ignoreKey = hashKey(url + "|" + job.product.title);
        const pass = passesFilters(job.u, job.product);
        const myBankNames = (job.u.banks || []).map(i => BANKS[i]);
        const discounts = (job.product.bankDiscounts || [])
          .filter(d => !myBankNames.length || myBankNames.includes(d.bank));
        let bankNote;
        if (discounts.length && job.product.price) {
          bankNote = discounts.map(d =>
            `🏦 خصم ${d.bank} ${d.pct}% من صفحة المنتج: ${fmt(Math.round(job.product.price * (1 - d.pct / 100)))} ج.م بدل ${fmt(job.product.price)}`).join("\n");
        } else {
          const myBanks = (job.product.bankMentions || []).filter(b => myBankNames.includes(b));
          if (myBanks.length) bankNote = `🏦 فيه عروض/تقسيط لبنوكك: ${myBanks.join("، ")}`;
        }
        const card = await sendDealCard("radar", job.chatId, job.product, offers,
          { detailed: job.u.filters?.detailed, excluded, ignoreKey, bankNote,
            note: pass.ok ? undefined : `ℹ️ المنتج ده بره فلاترك: ${pass.reason} — بعتّهولك عشان أنت اللي طلبته.` });
        const history = await recordPriceHistory(env, job.product);
        await tg("radar", "sendMessage", { chat_id: job.chatId, parse_mode: "HTML",
          disable_web_page_preview: true, text: compassReport(job.product, offers, excluded, history),
          reply_markup: { inline_keyboard: [[{ text: "فتح المنتج في المتجر", url: job.product.url }], [btn("فحص رابط آخر", "r:link"), btn("لوحة التحكم", "r:panel")]] } });
        if (card && card.ok) {
          job.sentCount = (job.sentCount || 0) + 1;
          if (job.product.oldPrice && job.product.price && job.product.oldPrice > job.product.price)
            job.savedTotal = (job.savedTotal || 0) + job.product.oldPrice - job.product.price;
          job.ignoreKeys = [...(job.ignoreKeys || []), [ignoreKey, job.product.title]];
        }
        if (!job.cheapest || offers[0].price < job.cheapest.price) job.cheapest = offers[0];
      }
      job.idx++; job.stage = "read"; job.product = null;
      if (job.idx < job.links.length) { job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false }; }
      if (job.links.length > 1 && job.cheapest)
        await send("radar", job.chatId, { text: `🏆 أرخص نتيجة في الدفعة: ${job.cheapest.store} بسعر ${job.cheapest.price.toLocaleString("en-US")} ج.م` });
      await finishJobUser(env, job, (u) => {
        u.ignoredCards = u.ignoredCards || {};
        for (const [k, t] of job.ignoreKeys || []) u.ignoredCards[k] = t;
        return { sent: (u.sent || 0) + (job.sentCount || 0),
          savedTotal: (u.savedTotal || 0) + (job.savedTotal || 0),
          lastScanType: "فحص رابط", lastScan: nowCairo() };
      });
      await io.clear();
      return { done: true };
    }
    if (job.type === "scan") {
      const spec = job.specs[job.idx];
      if (!spec) {
        await send("radar", job.chatId, { text: `انتهى الفحص — بعتنالك ${job.sentNow} عرض.\nفيه ${job.notSent || 0} عروض موثقة ما اتبعتتش لأنه اتعرض قبل كده أو اتفلتر وقت الإرسال.\nلسه فيه ${job.remaining || 0} منتج مرشح ما اتفحصش — فحص يدوي جديد ممكن يكمل ويطلع عروض أكتر.`, reply_markup: { inline_keyboard: [[btn("فحص مرة أخرى", "r:scan"), btn("لوحة تحكم الرادار", "r:panel")]] } });
        await finishJobUser(env, job, (u) => ({ sent: (u.sent || 0) + job.sentNow,
          lastScan: nowCairo(), lastScanAt: Date.now(), lastScanType: "manual", lastScanMatched: job.sentNow }));
        await io.clear();
        return { done: true };
      }
      if (job.stage === "discover") {
        await jobProgress(job, `تم العثور على ${(job.entries || job.specs || []).length} منتج مرشح — جاري التحقق (${job.cursor || 0}/${(job.entries || job.specs || []).length}) عبر المتاجر المصرية...\n(قد تستغرق العملية حتى حوالي 10 دقيقة كحد أقصى — يمكنك إلغاء الفحص في أي وقت من الزر بالأسفل)`);
        const found = await discoverDeal(env, job.u, spec);
        console.log("scan discover", spec.term, found.status, found.reason || "");
        if (found.status === "deal") {
          const { product, offers, excluded, asin } = found;
          const ignoreKey = hashKey(product.url + "|" + product.title);
          const r = await sendDealCard("radar", job.chatId, product, offers,
            { detailed: job.u.filters?.detailed, excluded, ignoreKey, note: `🛰️ من فحص «${spec.term}»` });
          if (r && r.ok) {
            job.sentNow++;
            job.u.seenDeals = job.u.seenDeals || {};
            job.u.seenDeals[`deal:${asin}`] = { price: product.price, at: Date.now() };
            job.ignoreKeys = [...(job.ignoreKeys || []), [ignoreKey, product.title]];
          }
          job.idx++; job.stage = "discover";
          job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false };
        }
        if (found.status === "filtered") {
          await send("radar", job.chatId, { text: `🔍 «${spec.term}»: لقيت عروض بس بره فلاترك (${found.reason}). عدّل الفلاتر من لوحة التحكم لو عايزها توصلك.` });
          job.idx++; job.stage = "discover";
          job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false };
        }
        if (!job.retried) { job.retried = true; job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false }; }
        job.entries = await jobEntries(env, job.u);
        job.cursor = 0; job.prices = []; job.stage = "search";
        await jobProgress(job, `🔍 بفحص «${spec.term}»: خلصت 0 من ${job.entries.length} متجر...`);
        job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false };
      }
      // search batch
      const tokens = modelTokens(spec.term);
      const { results, next } = await jobBatch(job.entries, job.cursor,
        (entry) => searchOne(env, entry, spec, tokens));
      for (const r of results) if (r) job.prices.push(r);
      job.cursor = next;
      await jobProgress(job, `🔍 بفحص «${spec.term}»: خلصت ${job.cursor} من ${job.entries.length} متجر...`);
      if (job.cursor < job.entries.length) { job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false }; }
      const prices = job.prices.sort((a, b) => a.price - b.price);
      if (!prices.length) {
        console.log("scan fallback empty", spec.term, "stores", job.entries.length);
        await send("radar", job.chatId, { text: `🔍 «${spec.term}»: لفّيت على ${job.entries.length} متجر وملقيتش منتج مطابق بعنوان وسعر مؤكد في الفحص ده.` });
      } else if (job.u.maxPrice && prices[0].price > job.u.maxPrice) {
        await send("radar", job.chatId, { text: `🔍 «${spec.term}»: أرخص سعر لقيناه ${fmt(prices[0].price)} ج.م في ${prices[0].store}، وده فوق أقصى سعر حددته (${fmt(job.u.maxPrice)} ج.م).` });
      } else {
        const lines = prices.map((f, i) => `${i + 1}. ${storeLink(f)} — ${fmt(f.price)} ج.م${f.title ? ` — ${escHtml(f.title.slice(0, 80))}` : ""}`);
        const r = await send("radar", job.chatId, {
          text: `🛰️ أرخص سعر لقيناه لـ«${escHtml(spec.term)}»: ${fmt(prices[0].price)} ج.م في ${storeLink(prices[0])}\n\nالأسعار اللي لقيناها:\n${lines.join("\n")}\n\nالسعر وقت الفحص — ممكن يختلف في المتجر حسب حسابك وموقعك.`,
          reply_markup: { inline_keyboard: [[{ text: "🛒 فتح نتائج الأرخص", url: prices[0].url }]] },
        });
        if (r && r.ok) job.sentNow++;
      }
      job.idx++; job.stage = "discover";
      job.lockUntil = 0; await io.save(job); await io.schedule(); return { done: false };
    }
    await io.clear();
    return { done: true };
  } catch (e) {
    const reason = String(e && e.message || e).slice(0, 200);
    try {
      await send("radar", job.chatId, { text: `⚠️ وقف الشغل في مرحلة ${stage}: ${reason}\nجرّب تاني بعد شوية.` });
    } catch {}
    await io.clear();
    return { done: true, error: reason };
  }
}

// ---------------- Tracker screens ----------------
function trackerKeyboard() {
  return { keyboard: [[{ text: "📦 منتجاتي" }, { text: "➕ إضافة منتج" }], [{ text: "🎛️ لوحة تحكم التتبع" }]], resize_keyboard: true };
}
function trackerPanel(u) {
  const kb = [
    [btn("قائمة المتابعة", "t:list"), btn("فحص الأسعار الآن", "t:check")],
    [btn("نسبة الخصم العامة", "t:percent"), btn("إيقاف / تشغيل التنبيهات", "t:pauseall")],
  ];
  if (u.advanced) kb.push(
    [btn("إحصائياتي والعروض", "t:stats"), btn("سجل المشتريات", "t:purchases")],
    [btn(`ساعات الهدوء: ${u.quiet ? u.quiet : "متوقف"}`, "t:quiet"), btn("مسح القائمة", "t:clear")],
    [btn(`بيانات المنتج: ${u.detailed ? "كاملة" : "مختصرة"}`, "t:detailed")],
  );
  kb.push([btn("Language: English", "t:lang"), btn(u.advanced ? "الوضع البسيط" : "الوضع المتقدم", "t:adv")]);
  return { text: `متتبع الأسعار في مصر — لوحة التحكم (${u.advanced ? "الوضع المتقدم " : "الوضع البسيط"})\nالفحص التلقائي مضبوط حالياً كل 15 دقيقة\nأرسل أي رابط منتج (أو حتى 10 روابط معاً) من Amazon.eg أو Noon Egypt في أي وقت لمتابعته، أو اختر من الأدوات بالأسفل:`,
    reply_markup: { inline_keyboard: kb } };
}
function trackerLangScreen() {
  return { text: "أهلًا بيك في بوت تتبع الأسعار 🎯\nإعداد أول مرة في خطوتين.\n\n🌐 اختار اللغة / Choose language",
    reply_markup: { inline_keyboard: [[btn("العربية 🇪🇬", "t:oblang:ar"), btn("English", "t:oblang:en")]] } };
}
function trackerModeScreen(u) {
  return { text: "متتبع الأسعار في مصر — اختر وضع الواجهة\nكيف تفضل عرض لوحة التحكم الخاصة بك؟\nيمكنك إرسال أي رابط منتج فوراً في أي وقت، كما يمكنك التبديل بين الوضعين بضغطة زر!",
    reply_markup: { inline_keyboard: [
      [btn("الوضع البسيط (موصى به)", "t:obmode:simple")],
      [btn("الوضع المتقدم (الشامل)", "t:obmode:advanced")],
      [btn("Language: English", "t:oblang:en")],
    ] } };
}
function itemCard(it, i) {
  const change = (it.addedPrice && it.price && it.addedPrice !== it.price)
    ? `\nمن ساعة ما ضفته: ${it.price < it.addedPrice ? "نزل" : "زاد"} ${Math.abs(Math.round((1 - it.price / it.addedPrice) * 100))}% (كان ${Number(it.addedPrice).toLocaleString("en-US")} ج.م)` : "";
  const meta = [
    it.rating ? `⭐ ${it.rating}${it.reviewCount ? ` (${Number(it.reviewCount).toLocaleString("en-US")} تقييم)` : ""}` : "",
    it.express ? "🚀 نون إكسبريس" : it.prime ? "🚀 Prime" : "",
    it.seller ? `🏪 البائع: ${it.seller}` : "",
    it.outOfStock ? "📭 غير متوفر دلوقتي" : "",
  ].filter(Boolean).join(" • ");
  return {
    text: `📦 <a href="${escHtml(it.url)}">${escHtml(it.title || it.url)}</a>\nالمتجر: <a href="${escHtml(it.url)}">${escHtml(it.store || "")}</a>\n${it.price ? `السعر الحالي: ${Number(it.price).toLocaleString("en-US")} ج.م${it.oldPrice ? ` (بدلاً من ${Number(it.oldPrice).toLocaleString("en-US")})` : ""}\n` : "السعر: لسه هيتفحص\n"}${it.addedPrice ? `🏁 السعر المبدئي: ${Number(it.addedPrice).toLocaleString("en-US")} ج.م\n` : ""}${meta ? meta + "\n" : ""}${it.target ? `🎯 هدفك: ${it.target} ج.م\n` : ""}📉 تنبيه عند نزول ${it.percent}%${it.restock ? " + عودة المخزون" : ""}${change}${it.paused ? "\n⏸️ موقوف مؤقتًا" : ""}`,
    reply_markup: { inline_keyboard: [
      [btn("🔄 تحديث السعر", `t:refresh:${i}`), btn("📈 السجل", `t:hist:${i}`)],
      [btn("سعر مستهدف", `t:target:${i}`), btn("نسبة خصم للمنتج", `t:pct:${i}`)],
      [btn(`إشعار التوفر: ${it.restock ? "مفعل" : "متوقف"}`, `t:restock:${i}`), btn("تحديث السعر", `t:refresh:${i}`)],
      [btn(it.paused ? "▶️ تشغيل" : "⏸️ إيقاف مؤقت", `t:pause:${i}`), btn("🛍️ اشتريته", `t:bought:${i}`), btn("🗑️ حذف", `t:del:${i}`)],
    ] },
  };
}

// ---------------- Store engine (Scrape.do) ----------------
const STORE_SEARCH = [
  ["أمازون مصر", q => `https://www.amazon.eg/s?k=${encodeURIComponent(q)}&language=en_AE`],
  ["نون مصر", q => `https://www.noon.com/egypt-en/search/?q=${encodeURIComponent(q)}`],
  ["جوميا", q => `https://www.jumia.com.eg/catalog/?q=${encodeURIComponent(q)}`],
  ["بي تك", q => `https://btech.com/en/catalogsearch/result/?q=${encodeURIComponent(q)}`,
    q => `https://btech.com/ar/catalogsearch/result/?q=${encodeURIComponent(q)}`],
  ["كارفور", q => `https://www.carrefouregypt.com/mafegy/en/search?text=${encodeURIComponent(q)}`],
  ["تو بي", q => `https://2b.com.eg/en/catalogsearch/result/?q=${encodeURIComponent(q)}`,
    q => `https://2b.com.eg/ar/catalogsearch/result/?q=${encodeURIComponent(q)}`],
  ["كمبيوساينس", q => `https://compuscience.com.eg/en/search?controller=search&s=${encodeURIComponent(q)}`],
  ["كمبيومارتس", q => `https://www.compumarts.com/search?q=${encodeURIComponent(q)}`],
  // proxy-0.9.2: verified live 2026-12-16 (searchPrice on real pages:
  // Raya iphone-15 -> 57,999; El Ghazawy Arabic titles need aliases below).
  ["راية شوب", q => `https://www.rayashop.com/en/search/${encodeURIComponent(q.trim().replace(/\s+/g, "-"))}`],
  ["الغزاوي", q => `https://elghazawy.com/ar/search?search=${encodeURIComponent(q)}`],
  ["سبينيس", q => `https://spinneys-egypt.com/en/search?q=${encodeURIComponent(q)}`],
  ["تريدلاين", q => `https://tradelinestores.com/search?q=${encodeURIComponent(q)}`],
  ["دريم 2000", q => `https://dream2000.com/en/search?q=${encodeURIComponent(q)}`],
  ["البدر", q => `https://elbadrgroupeg.store/index.php?route=product/search&search=${encodeURIComponent(q)}`],
  ["الفرنسية", q => `https://alfrensia.com/en/?s=${encodeURIComponent(q)}&post_type=product`],
  ["كيمو ستور", q => `https://kimostore.net/ar/search?q=${encodeURIComponent(q)}`],
  ["هاردوير ماركت", q => `https://hardwaremarket.net/shop/?s=${encodeURIComponent(q)}&post_type=product`],
  ["كايرو سيلز", q => `https://cairosales.com/ar/search?controller=search&s=${encodeURIComponent(q)}`],
  ["أدوات مصر", q => `https://adwatmisr.com/search?q=${encodeURIComponent(q)}`],
  ["كوركماز", q => `https://korkmazeg.com/?s=${encodeURIComponent(q)}`],
  ["أور كيدز", q => `https://shop-ourkids.com/search?q=${encodeURIComponent(q)}`],
  ["فن فاكتوري", q => `https://funfactorystores.com/search?q=${encodeURIComponent(q)}`],
  ["هوكس بوكس", q => `https://hocuspocuseg.com/search?q=${encodeURIComponent(q)}`],
  ["هوبي كورنر", q => `https://www.hobbycorneregypt.com/search?q=${encodeURIComponent(q)}`],
  ["كروكودايس", q => `https://crocodice.net/search?q=${encodeURIComponent(q)}`],
  ["صيدلية بلوم", q => `https://www.bloompharmacy.com/search?q=${encodeURIComponent(q)}`],
  ["سورس بيوتي", q => `https://sourcebeauty.com/search?q=${encodeURIComponent(q)}`],
  ["إيجيبشان دراج ستور", q => `https://egyptiandrugstore.com/index.php?route=product/search&search=${encodeURIComponent(q)}`],
  ["صيدليات الفؤاد", q => `https://alfouadpharmacies.com/search?q=${encodeURIComponent(q)}`],
  ["أنور ستور", q => `https://anwar.store/search?q=${encodeURIComponent(q)}`],
  ["آي فيت", q => `https://ifit-eg.com/?s=${encodeURIComponent(q)}&post_type=product`],
  ["ماكس ماصل", q => `https://www.maxmuscleelite.com/search?q=${encodeURIComponent(q)}`],
  ["أمين بيت شوب", q => `https://aminpetshop.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["بيتسيكا", q => `https://petsika.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["زيما بيتس", q => `https://zimapets.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["بيتس زون مصر", q => `https://petszone-eg.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["بيت يارد", q => `https://petyardstores.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["بيت فريند", q => `https://petfriendstores.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["أنيمالز ريبابليك", q => `https://animalsrepublic.org/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["بيتس لاونج", q => `https://pets-lounge.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["بيتس أوفيس", q => `https://www.petsoffice.com/search?q=${encodeURIComponent(q)}`],
  ["بيت بيبول مصر", q => `https://petpeopleegypt.com/search?q=${encodeURIComponent(q)}`],
  ["على بابك", q => `https://3alababak.com/search?q=${encodeURIComponent(q)}`],
  ["إنترسبورت", q => `https://www.intersport.com.eg/search?q=${encodeURIComponent(q)}`],
  ["سبورتس مول", q => `https://sportsmallegypt.com/search?q=${encodeURIComponent(q)}`],
  ["إماراتي سنتس", q => `https://emaratiscents.com/search?q=${encodeURIComponent(q)}`],
  ["رامفا بيوتي", q => `https://ramfabeauty.com/search?q=${encodeURIComponent(q)}`],
  ["إكس بي آر إس", q => `https://myxprs.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["رزق الله", q => `https://riz.shop/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["سمارت كشك", q => `https://smartkoshk.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["أوديو تك", q => `https://audioteceg.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["مور شوبينج", q => `https://moreshopping.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["شوب نمبر 99", q => `https://shopno99.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["آي بي مصر", q => `https://ipmasr.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  ["ريتش فون", q => `https://richphones.com/search/suggest.json?q=${encodeURIComponent(q)}&resources[type]=product&resources[limit]=5`],
  // proxy-0.14.1 batch toward 83: verified 2026-12-16, search HTML carries
  // real prices (curl check): Sigma, Switch Plus, El Araby, Zanussi, Ehab
  // Group, Kabbani, Ariika, Unionaire. Title matching guards accessories.
  ["سيجما كمبيوتر", q => `https://www.sigma-computer.com/en/search?q=${encodeURIComponent(q)}`],
  ["سويتش بلس", q => `https://switchpluseg.com/search?q=${encodeURIComponent(q)}`],
  ["العربي جروب", q => `https://www.elarabygroup.com/ar/catalogsearch/result/?q=${encodeURIComponent(q)}`],
  ["زانوسي مصر", q => `https://www.zanussi.com.eg/ar/catalogsearch/result/?q=${encodeURIComponent(q)}`],
  ["إيهاب جروب", q => `https://www.ehabgroup.com/?s=${encodeURIComponent(q)}`],
  ["قباني للأثاث", q => `https://www.kabbanifurniture.com/search?q=${encodeURIComponent(q)}`],
  ["أريكا", q => `https://ariika.com/search?q=${encodeURIComponent(q)}`],
  ["يونيون إير", q => `https://unionaire.com/?s=${encodeURIComponent(q)}&post_type=product`],
  // proxy-0.15.1 batch: curl-verified search prices 2026-12-16 (Gourmet deferred: JSON-only prices)
  ["الشامي ستورز", q => `https://shamystores.com/search?q=${encodeURIComponent(q)}`],
  ["آي إس إم موبايل", q => `https://ism-mobileshop.com/search?q=${encodeURIComponent(q)}`],
  ["أوليمبيك إلكتريك", q => `https://olympic-electric.com/search?q=${encodeURIComponent(q)}`],
  ["تاون تيم", q => `https://townteam.com/search?q=${encodeURIComponent(q)}`],
  ["داليدرس", q => `https://dalydress.com/search?q=${encodeURIComponent(q)}`],
  ["ديوان", q => `https://diwanegypt.com/search/?q=${encodeURIComponent(q)}`],
  ["بركة كمبيوتر", q => `https://barakacomputer.net/?s=${encodeURIComponent(q)}&post_type=product`],
  ["العبد", q => `https://elabdfoods.com/search?q=${encodeURIComponent(q)}`],
  ["سامسونايت مصر", q => `https://samsonite.com.eg/search?q=${encodeURIComponent(q)}`],
  ["بوما مصر", q => `https://eg.puma.com/en-eg/search?q=${encodeURIComponent(q)}&section_id=template--28688232284462__main`],
  ["ألدو مصر", q => `https://aldoshoes.com.eg/search?q=${encodeURIComponent(q)}`],
  ["أحمد السلاب", q => `https://www.ahmedelsallab.com/catalogsearch/result/?q=${encodeURIComponent(q)}`],
  ["براون نوز", q => `https://brownnosecoffee.com/search?q=${encodeURIComponent(q)}`],
  ["سمارت فيرنتشر", q => `https://smartfurniture.com.eg/search?q=${encodeURIComponent(q)}`],
  ["جولي بصريات", q => `https://jolyoptics.com/search?q=${encodeURIComponent(q)}`],
  ["أمريكان توريستر", q => `https://americantourister.com.eg/search?q=${encodeURIComponent(q)}`],
  ["بن شاهين", q => `https://shaheencoffee.com/search?q=${encodeURIComponent(q)}`],
  ["إل سي وايكيكي", q => `https://www.lcwaikiki.eg/en/search?searchText=${encodeURIComponent(q)}`],
  ["قطونيل", q => `https://cottonilshop.com/search?q=${encodeURIComponent(q)}`],
  ["التوحيد والنور", q => `https://tawheedwnour.com/search?q=${encodeURIComponent(q)}`],
];
async function fetchStorePage(env, entry, term) {
  for (const make of entry.slice(1)) {
    for (let attempt = 0; attempt < 1 && subreqLeft() > 2; attempt++) {
      const page = await fetchPage(env, make(term), { attempts: 1, timeout: 8000, noFallback: true });
      if (page) return page.slice(0, 350000);
    }
  }
  return null;
}

// Stores whose egress blocks the Worker (Noon/Jumia/B.TECH/Carrefour) are
// fetched by a free GitHub Actions workflow into data/blocked-stores.json in
// the public repo; the Worker reads it (KV-cached 10 min) and only uses a
// price whose saved context matches the searched tokens, fresh < 2h.
const BLOCKED_STORES = ["نون مصر", "جوميا", "بي تك", "كارفور"];
const BLOCKED_JSON_URL = "https://raw.githubusercontent.com/halimoyasserr-code/safa-radar-tracker/main/data/blocked-stores.json";
async function blockedStoresData(env) {
  try {
    const cached = await env.DATA.get("blocked:json");
    if (cached) return JSON.parse(cached);
  } catch {}
  try {
    const r = await fetch(BLOCKED_JSON_URL, { signal: AbortSignal.timeout(8000) });
    if (!r.ok) return null;
    const data = await r.json();
    try { await env.DATA.put("blocked:json", JSON.stringify(data), { expirationTtl: 600 }); } catch {}
    return data;
  } catch { return null; }
}
async function blockedStorePrice(env, store, term, tokens) {
  if (!BLOCKED_STORES.includes(store)) return null;
  const data = await blockedStoresData(env);
  const byTerm = data?.stores?.[store];
  if (!byTerm) return null;
  if (Date.now() - Date.parse(data.updated || 0) > 2 * 3600000) return null;
  const toks = (tokens && tokens.length ? tokens : term.toLowerCase().split(/\s+/)).map(t => normalizeText(t)).filter(Boolean);
  const prices = [];
  for (const [t, v] of Object.entries(byTerm)) {
    const tToks = t.toLowerCase().split(/\s+/);
    if (!toks.every(x => tToks.includes(x)) && normalizeText(t) !== normalizeText(term)) continue;
    for (const c of v.candidates || []) {
      const ctx = normalizeText(c.context || "");
      const hits = toks.filter(x => ctx.includes(x) || (TOKEN_ALIASES[x] && ctx.includes(normalizeText(TOKEN_ALIASES[x])))).length;
      if (hits >= Math.min(2, toks.length) && c.price >= 20) prices.push(c.price);
    }
  }
  if (!prices.length) return null;
  prices.sort((a, b) => a - b);
  return prices[Math.floor(prices.length / 4)];
}
// Subrequest budget: Workers free plan caps ~50 subrequests per invocation.
// /scan used to die silently after «بفحص دلوقتي» because discoverDeal +
// searchTerm each swept all stores. Count every outbound fetch, stop
// fetching past the budget, and let callers report what remains.
let SUBREQ = { count: 0, limit: 44 };
function subreqReset(limit = 44) { SUBREQ = { count: 0, limit }; }
function subreqLeft() { return Math.max(0, SUBREQ.limit - SUBREQ.count); }
async function fetchPage(env, url, opts = {}) {
  if (SUBREQ.count >= SUBREQ.limit) return null;
  SUBREQ.count++;
  if (/amazon\.eg/i.test(url) && !/language=/.test(url))
    url += (url.includes("?") ? "&" : "?") + "language=en_AE";
  // 1) Direct fetch from the worker with full browser headers (primary path, free)
  let d = null;
  for (let attempt = 0; attempt < (opts.attempts ?? 2) && !d; attempt++) {
  d = await fetch(url, { headers: {
      "user-agent": /cairosales|compuscience|2b\.com|compumarts/.test(url)
        ? "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
        : "Mozilla/5.0 (Linux; Android 14; HONOR 400 Pro) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36", // desktop UA only for PrestaShop/Magento stores that serve a price-less AJAX shell to mobile UA; Amazon reads better as mobile
      "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
      "accept-language": "ar-EG,ar;q=0.9,en-US;q=0.8,en;q=0.7" },
    signal: AbortSignal.timeout(opts.timeout ?? 9000) }).catch(() => null);
  if (d && !d.ok) d = null;
  }
  if (d && d.ok) { const t = await d.text().catch(() => null); if (t && (t.length > 500 || t.trim().startsWith("{"))) { if (opts.meta) opts.meta.finalUrl = d.url || url; return t.slice(0, 600000); } }
  // 2) Rare assisted fallback via proxy, capped at 20/day in KV, never repeated for same URL same day
  if (!opts.noFallback && env.BOT_PROXY && env.DATA) {
    const day = new Date().toISOString().slice(0, 10);
    const capKey = `fallback:${day}`;
    let used = [];
    try { used = JSON.parse(await env.DATA.get(capKey)) || []; } catch {}
    if (used.length >= 20 || used.includes(url)) return null;
    used.push(url);
    await env.DATA.put(capKey, JSON.stringify(used), { expirationTtl: 172800 });
    const r = await env.BOT_PROXY.fetch("https://proxy/scrape", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ url }), signal: AbortSignal.timeout(15000),
    }).catch(() => null);
    if (!r || !r.ok) return null;
    const t = await r.text().catch(() => null);
    return t && t.length > 500 ? t.slice(0, 600000) : null;
  }
  return null;
}
function cleanText(s) {
  return (s || "").replace(/<[^>]+>/g, " ").replace(/&nbsp;/gi, " ")
    .replace(/&#x([0-9a-f]+);/gi, (_, h) => String.fromCodePoint(parseInt(h, 16)))
    .replace(/&#(\d+);/g, (_, d) => String.fromCodePoint(parseInt(d, 10)))
    .replace(/&amp;/g, "&").replace(/&quot;/g, '"')
    .replace(/&#39;|&apos;/g, "'").replace(/\s+/g, " ").trim();
}
function parsePrice(s) {
  if (!s) return null;
  const n = parseFloat(String(s).replace(/[^\d.]/g, ""));
  return n > 0 ? Math.round(n * 100) / 100 : null;
}
// --- proxy-0.5.1: extraction sanity (Muhammad's FreeBuds screenshot bug) ---
// Root cause was: og:title "Amazon.eg" accepted as the product title, the
// first generic "price": JSON value (an installment/fragment amount) taken
// as the Amazon price, then a generic search query returning junk store
// prices, with no outlier guard before the median. Every layer below now
// rejects or sanity-checks its input instead of trusting the first match.
const GENERIC_TITLES = new Set([
  "amazon", "amazon eg", "amazon.eg", "amazon egypt", "noon", "noon egypt",
  "jumia", "jumia egypt", "b tech", "b.tech", "btech", "carrefour",
  "carrefour egypt", "2b", "أمازون", "أمازون مصر", "نون", "نون مصر",
  "جوميا", "بي تك", "كارفور", "متجر", "تسوق", "online shopping", "shopping",
]);
const STORE_WORDS = new Set([
  "amazon", "noon", "jumia", "btech", "carrefour", "eg", "egypt", "store",
  "shop", "online", "buy", "price", "أمازون", "نون", "جوميا", "كارفور",
  "مصر", "متجر", "سعر", "شراء", "اونلاين", "أونلاين",
]);
function normalizeText(s) {
  return String(s || "").toLowerCase()
    .replace(/[إأآ]/g, "ا").replace(/ة/g, "ه").replace(/ى/g, "ي")
    .replace(/ؤ/g, "و").replace(/ئ/g, "ي").replace(/ـ/g, "");
}
function cleanTitle(s) {
  let t = cleanText(s);
  // Strip store suffixes/prefixes glued onto <title> / og:title values.
  t = t.replace(/^(amazon\.eg|amazon|noon|jumia|b\.?tech|carrefour|2b)\s*[-|:–—]\s*/i, "");
  t = t.replace(/\s*[-|:–—]\s*(amazon\.eg|amazon egypt|amazon|noon( egypt)?|jumia( egypt)?|b\.?tech|carrefour( egypt)?|2b)(\s.*)?$/i, "");
  t = t.replace(/\s*[-|:–—]\s*(تسوق|اشتري|شراء).*$/i, "");
  return t.replace(/\s+/g, " ").trim();
}
function isUsableTitle(title) {
  const t = cleanTitle(title);
  if (!t || t.length < 8) return false;
  const norm = normalizeText(t).replace(/[^\p{L}\p{N} ]/gu, " ").replace(/\s+/g, " ").trim();
  if (!norm || GENERIC_TITLES.has(norm) || GENERIC_TITLES.has(t.toLowerCase())) return false;
  const words = norm.split(" ").filter(Boolean);
  const productWords = words.filter(w => !STORE_WORDS.has(w));
  if (!productWords.length) return false;
  if (words.length === 1 && !(t.length >= 6 && /\d/.test(t) && /\p{L}/u.test(t))) return false;
  return true;
}
function pickTitle(candidates) {
  for (const c of candidates) {
    if (c && isUsableTitle(c)) return cleanTitle(c);
  }
  return null;
}
// Prices whose nearby context says installment/shipping/discount-amount etc.
// are not the product price, wherever they appear.
const BAD_PRICE_CONTEXT = /قسط|تقسيط|شهري|شهريا|مقدم|شحن|توصيل|خصم|وفّر|وفر|كاش\s*باك|installment|monthly|per\s*month|\/\s*month|down\s*payment|shipping|delivery|cashback|\bsave\b/i;
function badPriceContext(text, index, matchLen = 0) {
  const win = text.slice(Math.max(0, index - 180), index + matchLen + 100);
  return BAD_PRICE_CONTEXT.test(win);
}
function priceFromWholeFraction(segment) {
  const m = segment.match(/a-price-whole["']?[^>]*>\s*([\d,]+)[\s\S]{0,160}?a-price-fraction["']?[^>]*>\s*(\d{1,2})/i)
    || segment.match(/a-price-whole["']?[^>]*>\s*([\d,]+)/i);
  if (!m) return null;
  const whole = parsePrice(m[1]);
  if (!whole) return null;
  const frac = m[2] ? parseInt(m[2], 10) : 0;
  return Math.round((whole + frac / 100) * 100) / 100;
}
// The real Amazon buy-box price block, never the first "price": in the page
// (that is routinely an installment, shipping, or other-product value).
function amazonPriceBlock(html) {
  const anchors = [
    /id=["']corePriceDisplay[^"']*["']/i,
    /id=["']corePrice_feature_div["']/i,
    /id=["']corePrice_desktop["']/i,
    /class=["'][^"']*priceToPay[^"']*["']/i,
    /id=["']priceblock_ourprice["']/i,
    /id=["']price_inside_buybox["']/i,
  ];
  for (const anchor of anchors) {
    const m = html.match(anchor);
    if (!m) continue;
    const segment = html.slice(m.index, m.index + 6000);
    const off = segment.match(/a-offscreen["']?[^>]*>\s*(?:EGP|ج\.م|جنيه)?\s*([\d,]+(?:\.\d+)?)/i);
    const wf = priceFromWholeFraction(segment);
    // a-offscreen inside the price block is the full price; whole+fraction
    // agrees with it when both exist. Prefer whichever is present, and if
    // they disagree wildly trust whole+fraction (offscreen can be a
    // per-unit or installment line in some layouts).
    if (off && wf) {
      const offPrice = parsePrice(off[1]);
      if (offPrice && offPrice / wf >= 0.35 && offPrice / wf <= 3) return wf; // whole+fraction = buybox sale price
      return wf;
    }
    if (wf) return wf;
    if (off) return parsePrice(off[1]);
    const plain = segment.match(/(?:EGP|ج\.م|جنيه)\s*([\d,]{2,})/i);
    if (plain && !badPriceContext(segment, plain.index, plain[0].length)) return parsePrice(plain[1]);
  }
  // No buy-box anchor: first a-price-whole that is not a struck-through
  // list price (a-text-price) and not in installment context.
  const re = /a-price-whole["']?[^>]*>\s*([\d,]+)/gi;
  let m;
  while ((m = re.exec(html)) !== null) {
    const before = html.slice(Math.max(0, m.index - 300), m.index);
    if (/a-text-price/i.test(before.slice(-200))) continue;
    if (badPriceContext(html, m.index, m[0].length)) continue;
    const wf = priceFromWholeFraction(html.slice(m.index, m.index + 400));
    if (wf) return wf;
  }
  return null;
}
function genericPrice(html) {
  // Last resort only, and every candidate must survive context checks.
  const patterns = [
    /"price"\s*:\s*"?([\d,]+\.?\d*)"?/gi,
    /(?:EGP|ج\.م|جنيه)\s*([\d,]{2,})/gi,
    /([\d,]{2,})\s*(?:EGP|ج\.م|جنيه)/gi,
  ];
  for (const re of patterns) {
    let m;
    while ((m = re.exec(html)) !== null) {
      const price = parsePrice(m[1]);
      if (!price || price < 20 || price > 500000) continue;
      if (badPriceContext(html, m.index, m[0].length)) continue;
      return price;
    }
  }
  return null;
}
// --- proxy-0.6.0: full product read (image, rating+reviews, seller,
// Prime/Express, availability, used) for the photo deal card. Every field
// is optional and only shown when actually found on the page.
function validImage(u) {
  if (!u || typeof u !== "string") return null;
  let s = u.replace(/&amp;/g, "&").trim();
  if (s.startsWith("//")) s = "https:" + s;
  if (!/^https:\/\//i.test(s)) return null;
  if (/logo|sprite|placeholder|no[-_]?image|favicon|icon/i.test(s)) return null;
  return s.slice(0, 600);
}
function metaContent(html, key) {
  const re1 = new RegExp(`<meta[^>]+(?:property|name)=["']${key}["'][^>]+content=["']([^"']+)["']`, "i");
  const re2 = new RegExp(`<meta[^>]+content=["']([^"']+)["'][^>]+(?:property|name)=["']${key}["']`, "i");
  const m = html.match(re1) || html.match(re2);
  return m ? m[1] : null;
}
function cleanSeller(s) {
  if (!s) return null;
  const t = cleanText(String(s)).replace(/\s+/g, " ").trim();
  if (!t || t.length < 2 || t.length > 60) return null;
  if (/^(amazon|noon|jumia|أمازون|نون|جوميا)$/i.test(t)) return t;
  if (/^(seller|بائع|المتجر|store)$/i.test(t)) return null;
  if (/["{}<>]/.test(t)) return null;
  return t;
}
function slugTitle(url) {
  try {
    const parts = new URL(url).pathname.split("/").filter(Boolean);
    const slug = parts.find(x => x.includes("-") && x.length > 15);
    if (!slug) return null;
    const t = decodeURIComponent(slug).replace(/-/g, " ").replace(/\s+/g, " ").trim();
    return t.length > 10 ? t[0].toUpperCase() + t.slice(1) : null;
  } catch { return null; }
}
function extractProduct(html, url) {
  if (!html) {
    // Blocked product page (Noon): the URL slug still carries the full
    // product name; price comes from the Actions JSON via blockedStorePrice.
    const st = slugTitle(url);
    return st ? { title: st, price: null, oldPrice: null, image: null, rating: null,
      reviewCount: null, seller: null, store: storeOf(url), url,
      inStock: null, express: false, prime: false, used: false, bankMentions: [] } : null;
  }
  let ldTitle = null, ldPrice = null, rating = null, reviewCount = null;
  let ldImage = null, ldSeller = null, ldAvailability = null;
  const ld = html.match(/<script[^>]+type="application\/ld\+json"[^>]*>([\s\S]*?)<\/script>/gi) || [];
  for (const block of ld) {
    try {
      const data = JSON.parse(block.replace(/<script[^>]*>|<\/script>/gi, ""));
      const queue = Array.isArray(data) ? [...data] : [data];
      while (queue.length) {
        const it = queue.shift();
        if (!it || typeof it !== "object") continue;
        if (Array.isArray(it["@graph"])) queue.push(...it["@graph"]);
        if (it["@type"] === "Product" || it.offers) {
          if (!ldTitle && it.name) ldTitle = it.name;
          if (!ldImage && it.image) {
            const im = Array.isArray(it.image) ? it.image[0] : it.image;
            ldImage = typeof im === "string" ? im : (im && im.url);
          }
          const off = Array.isArray(it.offers) ? it.offers[0] : it.offers;
          if (off && !ldPrice) ldPrice = parsePrice(off.price || off.lowPrice);
          if (off && !ldAvailability && off.availability) ldAvailability = String(off.availability);
          if (off && !ldSeller && off.seller) ldSeller = typeof off.seller === "string" ? off.seller : off.seller.name;
          if (it.aggregateRating) {
            if (!rating) rating = it.aggregateRating.ratingValue;
            if (!reviewCount) reviewCount = parseInt(it.aggregateRating.reviewCount || it.aggregateRating.ratingCount, 10) || null;
          }
        }
      }
    } catch {}
  }
  // Title priority: #productTitle, JSON-LD name, <h1>, og:title, <title>.
  // Generic store-name titles are rejected at every step, so a generic
  // title can never become the comparison search query.
  const productTitleEl = html.match(/id=["']productTitle["'][^>]*>([\s\S]*?)<\//i);
  const h1 = html.match(/<h1[^>]*>([\s\S]*?)<\/h1>/i);
  const ogTitle = metaContent(html, "og:title");
  const docTitle = html.match(/<title[^>]*>([^<]+)<\/title>/i);
  const title = pickTitle([
    productTitleEl && productTitleEl[1],
    ldTitle,
    h1 && h1[1],
    ogTitle,
    docTitle && docTitle[1],
  ]);
  // Price: real price block first; JSON-LD offers sanity-checked against
  // it; generic first-match only as a context-checked last resort.
  const blockPrice = amazonPriceBlock(html);
  let price = null;
  if (blockPrice && ldPrice) {
    price = blockPrice;
  } else {
    price = blockPrice || ldPrice || genericPrice(html);
  }
  let oldPrice = null;
  const old = html.match(/basisPrice[\s\S]{0,300}?a-offscreen">\s*(?:EGP|ج\.م)?\s*([\d,]+)/i)
    || html.match(/a-text-price[^>]*>[\s\S]{0,200}?a-offscreen">\s*(?:EGP|ج\.م)?\s*([\d,]+)/i)
    || html.match(/"basisPrice"\s*:\s*\{[^}]*"amount"\s*:\s*([\d.]+)/i)
    || html.match(/"(?:oldPrice|old_price|wasPrice|was_price|listPrice|list_price|price_was|originalPrice|original_price|retailPrice|retail_price|msrp|strikePrice|strike_price|crossedPrice|was)"\s*:\s*"?([\d,]+\.?\d*)"?/i)
    || html.match(/(?:السعر قبل الخصم|بدلاً من|بدلا من)\s*:?\s*([\d,]{2,})/);
  if (old) oldPrice = parsePrice(old[1]);
  if (oldPrice && price && (oldPrice <= price || oldPrice > price * 4)) oldPrice = null;
  if (!rating) {
    const m = html.match(/([\d.]+)\s*(?:من|out of)\s*5/) || html.match(/acrPopover[^>]*title="([\d.]+)/)
      || html.match(/"ratingValue"\s*:\s*"?([\d.]+)/)
      || html.match(/"rating"\s*:\s*"?([\d.]+)"?/);
    if (m) rating = m[1];
  }
  rating = parseFloat(rating);
  rating = (rating > 0 && rating <= 5) ? Math.round(rating * 10) / 10 : null;
  if (!reviewCount) {
    const m = html.match(/id=["']acrCustomerReviewText["'][^>]*>\s*([\d,]+)/i)
      || html.match(/"reviewCount"\s*:\s*"?([\d,]+)/)
      || html.match(/([\d,]+)\s*(?:تقييم|مراجعة|ratings?|reviews?)/i);
    if (m) reviewCount = parseInt(String(m[1]).replace(/,/g, ""), 10) || null;
  }
  // Image: JSON-LD, og:image, Amazon landing image, Noon CDN, first big img.
  const landing = html.match(/id=["']landingImage["'][^>]*(?:data-old-hires|src)=["']([^"']+)["']/i)
    || html.match(/(?:data-old-hires|src)=["']([^"']+)["'][^>]*id=["']landingImage["']/i);
  const noonImg = html.match(/https:\/\/f\.nooncdn\.com\/[^"'\s\\]+/i);
  const amzImg = html.match(/"(?:hiRes|large)"\s*:\s*"(https:\/\/m\.media-amazon\.com\/images\/I\/[^"]+)"/i)
    || html.match(/data-a-dynamic-image=["']\{&quot;(https:\/\/m\.media-amazon\.com\/images\/I\/[^&"]+)/i)
    || html.match(/(https:\/\/m\.media-amazon\.com\/images\/I\/[A-Za-z0-9._%-]+\.(?:jpg|png))/i);
  const image = validImage(ldImage) || validImage(metaContent(html, "og:image"))
    || validImage(metaContent(html, "twitter:image")) || validImage(landing && landing[1])
    || validImage(amzImg && amzImg[1]) || validImage(noonImg && noonImg[0]);
  // Seller / fulfilment.
  const sellerM = html.match(/id=["']sellerProfileTriggerId["'][^>]*>([\s\S]*?)<\//i)
    || html.match(/(?:يباع من|يُباع من|Sold by)\s*:?\s*(?:<[^>]+>\s*)*([^<\n"{}]{2,60})/i)
    || html.match(/"(?:seller_name|sellerName|partner_name)"\s*:\s*"([^"]{2,60})"/);
  let seller = cleanSeller(sellerM && sellerM[1]) || cleanSeller(ldSeller);
  if (!seller) {
    const arSeller = html.match(/(?:البائع|بائع)\s*:\s*(?:<[^>]+>\s*)*([^<\n"{}]{2,60})/);
    seller = cleanSeller(arSeller && arSeller[1]);
  }
  const head = html.slice(0, 300000);
  const express = /noon[\s_-]?express|نون\s*إكسبريس|نون\s*اكسبريس/i.test(head);
  const prime = /amazon\s*prime|أمازون\s*برايم|prime\s*delivery|توصيل\s*برايم/i.test(head)
    || /class=["'][^"']*prime[^"']*["']/i.test(head.slice(0, 120000));
  if (!seller && /بائع مستقل|independent seller/i.test(head)) seller = "بائع مستقل";
  // No used/resale feature in these bots (Muhammad, 2026-12-16): every
  // product is shown as new, never tagged or filtered as used.
  const used = false;
  const condition = null;
  const outExplicit = /غير متوفر|out of stock|currently unavailable|نفدت الكمية|غير متاح حاليًا/i.test(head)
    || /OutOfStock/i.test(ldAvailability || "");
  const inStock = /InStock/i.test(ldAvailability || "") || Boolean(price && !outExplicit);
  const pageText = cleanText(html.slice(0, 400000));
  const bankMentions = BANKS.filter(b => pageText.includes(b)
    || (b === "CIB" && /\bCIB\b/.test(pageText))
    || (b === "QNB" && /\bQNB\b/.test(pageText)));
  const installment = /تقسيط|installment/i.test(pageText);
  const bankDiscounts = [];
  for (const bank of bankMentions) {
    let idx = pageText.indexOf(bank);
    while (idx >= 0) {
      const segStart = Math.max(pageText.lastIndexOf(".", idx), pageText.lastIndexOf("\n", idx), idx - 120);
      const segEndRaw = [pageText.indexOf(".", idx), pageText.indexOf("\n", idx)].filter(x => x > idx);
      const segEnd = Math.min(segEndRaw.length ? Math.min(...segEndRaw) : idx + 160, idx + bank.length + 120);
      const window = pageText.slice(segStart + 1, segEnd);
      const m = window.match(/(?:خصم|discount|off)[^%]{0,40}?(\d{1,2})\s*%/i)
        || window.match(/(\d{1,2})\s*%[^%]{0,40}?(?:خصم|discount|off)/i);
      if (m) {
        const pct = parseInt(m[1], 10);
        if (pct >= 1 && pct <= 60 && !bankDiscounts.some(d => d.bank === bank))
          bankDiscounts.push({ bank, pct });
        break;
      }
      idx = pageText.indexOf(bank, idx + bank.length);
    }
  }
  return { title: title || slugTitle(url), price, oldPrice, rating, reviewCount, image, seller, bankMentions, bankDiscounts, installment,
    express, prime, used, condition, inStock, outOfStock: outExplicit && !price, url, store: storeOf(url) };
}

const AR_SYN = {"باور":"power","بانك":"bank","انكر":"anker","أنكر":"anker","سماعات":"earbuds","سماعة":"headphones","موبايل":"phone","هاتف":"phone","شاحن":"charger","كابل":"cable","ساعة":"watch","لابتوب":"laptop","تلفزيون":"tv","ثلاجة":"refrigerator","غسالة":"washing","مكيف":"air","تكييف":"air","فيتامين":"vitamin","قهوة":"coffee","عطر":"perfume","حذاء":"shoes","كوتشي":"shoes","بلوتوث":"bluetooth","لاسلكي":"wireless","مللي":"mah","أمبير":"mah","امبير":"mah"};
function modelTokens(title) {
  const seen = new Set();
  const out = [];
  for (let w of normCapacityText(title).replace(/[^\p{L}\p{N} ]/gu, " ").split(/\s+/)) {
    w = AR_SYN[w] || w;
    if (!w || seen.has(w)) continue;
    if (STORE_WORDS.has(w)) continue;
    if (/^(with|and|for|the|new|جديد|اصلي|أصلي)$/.test(w)) continue;
    // 2-char tokens allowed only when they carry a digit (model codes
    // like 6i, A17 fragments, S24 pieces).
    if (w.length < 3 && !(w.length === 2 && /\d/.test(w))) continue;
    seen.add(w);
    out.push(w);
  }
  return out.slice(0, 8);
}
const TOKEN_ALIASES = {
  iphone: "ايفون", apple: "ابل", samsung: "سامسونج", galaxy: "جالاكسي",
  anker: "انكر", soundcore: "ساوند", xiaomi: "شاومي", redmi: "ريدمي",
  huawei: "هواوي", honor: "هونر", oppo: "اوبو", vivo: "فيفو",
  realme: "ريلمي", infinix: "انفينكس", nokia: "نوكيا", lenovo: "لينوفو",
  asus: "اسوس", hp: "اتش بي", dell: "ديل", sony: "سوني", lg: "ال جي",
  toshiba: "توشيبا", sharp: "شارب", beko: "بيكو", tornado: "تورنيدو",
  fresh: "فريش", kiriazi: "كريازي", unionaire: "يونيون اير",
  blender: "خلاط", cooker: "بوتجاز", coffee: "قهوه", laptop: "لابتوب", phone: "موبايل",
  washing: "غساله", fridge: "ثلاجه", conditioner: "تكييف", tv: "تلفزيون",
};
function badSearchPriceContext(text, index, matchLen = 0) {
  const win = text.slice(Math.max(0, index - 180), index + matchLen + 100);
  if (/قسط|تقسيط|شهري|مقدم|شحن|توصيل|كاش\s*باك|installment|monthly|per\s*month|a\s*month|\/\s*month|down\s*payment|shipping|delivery|cashback/.test(win)) return true;
  const near = text.slice(Math.max(0, index - 15), index + matchLen + 15);
  return /خصم|وفّر|وفر|\bsave\b/.test(near);
}
function structuredSearchPrice(html, tokens, exclude = []) {
  const lowerHtml = html.toLowerCase();
  const normTokens = (tokens || []).map(t => normalizeText(t)).filter(t => /[a-z0-9]/.test(t));
  if (!normTokens.length) return null;
  const cands = [];
  const res = [/data-price-amount=["']([\d.]+)["']/gi, /"price"\s*:\s*"?(\d{3,7}(?:\.\d{1,2})?)"?/gi];
  for (const re of res) {
    let m;
    while ((m = re.exec(html)) !== null) {
      let price = Math.round(parseFloat(m[1]));
      if (re.source.startsWith('"price"') && price >= 100000) price = Math.round(price / 100);
      if (!price || price < 50 || price > 500000) continue;
      const window = lowerHtml.slice(Math.max(0, m.index - 2500), m.index + 800);
      if (exclude.some(x => window.includes(normalizeText(x)))) continue;
      if (/installment|monthly|تقسيط|قسط/.test(window.slice(-900))) continue;
      let hits = 0, score = 0;
      for (const t of normTokens) {
        const alias = TOKEN_ALIASES[t];
        if (!window.includes(t) && !(alias && window.includes(normalizeText(alias)))) continue;
        hits++; score += /\d/.test(t) ? 3 : 1;
      }
      if (hits < Math.min(2, normTokens.length)) continue;
      cands.push({ price, score });
    }
  }
  if (!cands.length) return null;
  cands.sort((a, b) => b.score - a.score || a.price - b.price);
  let top = cands.filter(c => c.score === cands[0].score).map(c => c.price).sort((a, b) => a - b);
  // Accessories for the same model sit far below the product itself.
  const maxP = top[top.length - 1];
  if (maxP > 5000) top = top.filter(x => x >= maxP / 8);
  return top[Math.floor(top.length / 4)]; // lower quartile: real base-model price, not bundle/max variant
}
function searchPrice(html, tokens, exclude = []) {
  if (!html) return null;
  if (html.trim().startsWith("{")) {
    try { const j = JSON.parse(html);
      const prods = j?.resources?.results?.products || [];
      const avail = prods.filter(x => x.available !== false && Number(x.price) > 0);
      if (avail.length) return Math.min(...avail.map(x => Number(x.price)));
    } catch {}
  }
  tokens = (tokens || []).filter(t => /[a-z0-9]/i.test(t));
  const text = cleanText(html.replace(/<script[\s\S]*?<\/script>/gi, " ").replace(/<style[\s\S]*?<\/style>/gi, " "));
  const lower = normalizeText(text);
  const normTokens = tokens.map(t => normalizeText(t)).filter(Boolean);
  const hasDigitToken = normTokens.some(t => /\d/.test(t));
  const candidates = [];
  const priceRes = [/([\d,]{2,}(?:\.\d{1,2})?)\s*(?:EGP|ج\.م|جنيه|\bLE\b)/gi, /(?:EGP|ج\.م|\bLE\b)\s*([\d,]{2,}(?:\.\d{1,2})?)/gi];
  for (const re of priceRes) {
  let m;
  while ((m = re.exec(text)) !== null) {
    const price = parsePrice(m[1]);
    if (!price || price < 20 || price > 500000) continue;
    // Installment/shipping/discount-amount context kills the candidate
    // no matter how well the product tokens match around it.
    if (badSearchPriceContext(lower, m.index, m[0].length)) continue;
    if (/-\s*$/.test(text.slice(Math.max(0, m.index - 4), m.index))) continue;
    const window = lower.slice(Math.max(0, m.index - 400), m.index + 120);
    // Accessory results (case/cover/charger for the searched device) are not the product
    if (/iphone|laptop|rtx|macbook|playstation|samsung|galaxy/.test(normTokens.join(" "))
        && /\b(case|cover|charger|cable|protector|holder|stand|adapter|strap|band|refurbished|renewed)\b|جراب|كفر|شاحن|كابل|حامل|واقي|اسكرينة|مستعمل|مجدد/.test(window)) continue;
    // Electronics searches: a sub-5000 price is an accessory, not the device
    if (/iphone|laptop|rtx|macbook|playstation/.test(normTokens.join(" ")) && price < 5000) continue;
    if (exclude.some(x => window.includes(normalizeText(x)))) continue;
    let hits = 0, score = 0, digitHit = false;
    for (const t of normTokens) {
      const alias = TOKEN_ALIASES[t];
      if (!window.includes(t) && !(alias && window.includes(normalizeText(alias)))) continue;
      hits++;
      if (/\d/.test(t)) { digitHit = true; score += 3; }
      else score += t.length >= 5 ? 2 : 1;
    }
    if (normTokens.length && hits < Math.min(2, normTokens.length)) continue;
    // When the product name carries a model number, a price with no
    // model-number match nearby needs broad name agreement to count.
    if (hasDigitToken && !digitHit && hits < 3) continue;
    candidates.push({ price, hits, score, at: m.index });
  }
  }
  // Store-specific price markup (Noon selling price, Amazon offscreen) tied to matched title nearby
  const rawLower = html.toLowerCase();
  const markupRes = [/_sellingprice[^>]*>[\s\S]{0,200}?<strong[^>]*>([\d,]+)<\/strong>/gi,
                     /a-offscreen["']?>\s*(?:EGP|ج\.م)\s*([\d,]+)/gi];
  for (const re of markupRes) { let mm;
    while ((mm = re.exec(html)) !== null) {
      const price = parsePrice(mm[1]);
      if (!price || price < 20 || price > 500000) continue;
      if (/iphone|laptop|rtx|macbook|playstation/.test(normTokens.join(" ")) && price < 5000) continue;
      const win = rawLower.slice(Math.max(0, mm.index - 3000), mm.index + 500);
      if (/\b(case|cover|charger|cable|protector|holder)\b|جراب|كفر|شاحن/.test(win.slice(-1200))) continue;
      const hits = normTokens.filter(t => win.includes(t)).length;
      if (normTokens.length && hits < Math.min(2, normTokens.length)) continue;
      candidates.push({ price, hits, score: 5 + hits, at: mm.index });
    } }
  if (!candidates.length) {
    // PrestaShop (Cairo Sales) ships prices only inside script JSON, which the
    // text pass above strips. Rescan raw HTML incl. scripts, token-tied.
    const rawNorm = normalizeText(cleanText(html));
    const re2 = /(?:EGP|ج\.م)\s*([\d,]{2,}(?:\.\d{1,2})?)|([\d,]{2,}(?:\.\d{1,2})?)\s*(?:EGP|ج\.م|جنيه)/gi;
    let m2;
    while ((m2 = re2.exec(rawNorm)) !== null) {
      const price = parsePrice(m2[1] || m2[2]);
      if (!price || price < 20 || price > 500000) continue;
      if (badSearchPriceContext(rawNorm, m2.index, m2[0].length)) continue;
      const win = rawNorm.slice(Math.max(0, m2.index - 3000), m2.index + 300);
      let hits = 0;
      for (const t of normTokens) {
        const alias = TOKEN_ALIASES[t];
        if (win.includes(t) || (alias && win.includes(normalizeText(alias)))) hits++;
      }
      if (normTokens.length && hits < Math.min(2, normTokens.length)) continue;
      candidates.push({ price, hits, score: hits, at: m2.index });
    }
  }
  if (!candidates.length) return structuredSearchPrice(html, tokens, exclude);
  const keptC = candidates.filter(c => !candidates.some(o =>
    o !== c && o.price < c.price && c.price <= o.price * 1.6
    && c.at > o.at && c.at - o.at < 60));
  const pool = keptC.length ? keptC : candidates;
  const topScore = Math.max(...pool.map(c => c.score));
  const top = pool.filter(c => c.score === topScore).map(c => c.price).sort((a, b) => a - b);
  // Among equally-matching candidates take the median, not the cheapest,
  // so one fragment price cannot win the store.
  return top[Math.floor(top.length / 4)]; // lower quartile: real base-model price, not bundle/max variant
}
function medianOf(nums) {
  if (!nums.length) return null;
  const s = [...nums].sort((a, b) => a - b);
  const mid = Math.floor(s.length / 2);
  return s.length % 2 ? s[mid] : (s[mid - 1] + s[mid]) / 2;
}
// Iteratively drop implausible offers (<30% or >3x the median of the
// others), worst first. Applies to the submitted link's price too.
function filterOutlierOffers(offers) {
  let kept = [...offers];
  let excluded = 0;
  while (kept.length >= 3) {
    let worstIdx = -1, worstDev = 0;
    for (let i = 0; i < kept.length; i++) {
      const others = kept.filter((_, j) => j !== i).map(o => o.price);
      const med = medianOf(others);
      if (!med) continue;
      const ratio = kept[i].price / med;
      if (ratio < 0.3 || ratio > 3) {
        const dev = Math.max(ratio, 1 / ratio);
        if (dev > worstDev) { worstDev = dev; worstIdx = i; }
      }
    }
    if (worstIdx < 0) break;
    kept.splice(worstIdx, 1);
    excluded++;
  }
  kept.sort((a, b) => a.price - b.price);
  return { offers: kept, excluded };
}

// ---------------- proxy-0.12.9: /hunt title-matched results ----------------
// A hunt price is only shown tied to a full product title + product link
// whose title matches the hunted model (and capacity/variant when named).
// A store price with no matching titled product is excluded and counted,
// never shown as a bare store+price line (Muhammad, 2026-12-16: a 34,444
// "iphone 15" line with no title was a different product).
const HUNT_VARIANTS = ["pro max", "pro", "max", "plus", "ultra", "mini", "fe", "lite", "note", "fold", "flip"];
function normCapacityText(t) {
  return normalizeText(t)
    .replace(/(\d+(?:\.\d+)?)\s*k\s*mah/g, (_, n) => `${Math.round(parseFloat(n) * 1000)}mah`)
    .replace(/(\d{1,3}(?:,\d{3})+)\s*mah/g, (_, n) => `${n.replace(/,/g, "")}mah`)
    .replace(/(\d+)\s*mah/g, "$1mah");
}
function packKey(title) {
  const t = normCapacityText(title);
  let m = t.match(/(\d+)\s*(?:tablets?|capsules?|softgels?|count|ct|قرص|اقراص|أقراص|كبسوله|كبسولة|حبه|حبة)/);
  if (m) return `${m[1]}tab`;
  m = t.match(/(\d+(?:\.\d+)?)\s*(kg|كجم|كيلو)/);
  if (m) return `${Math.round(parseFloat(m[1]) * 1000)}g`;
  m = t.match(/(\d+(?:\.\d+)?)\s*(g|gm|grams?|جم|جرام)\b/);
  if (m) return `${Math.round(parseFloat(m[1]))}g`;
  m = t.match(/(\d+(?:\.\d+)?)\s*(ml|مل)\b/);
  if (m) return `${Math.round(parseFloat(m[1]))}ml`;
  m = t.match(/(\d+)mah/);
  if (m) return `${m[1]}mah`;
  m = t.match(/(\d+)\s*(gb|tb)\b/);
  if (m) return `${m[1]}${m[2]}`;
  return null;
}
function huntTitleMatches(title, name) {
  const t = " " + normCapacityText(cleanTitle(title)).replace(/[^a-z0-9\u0600-\u06FF]+/g, " ").replace(/\s+/g, " ") + " ";
  const q = " " + normCapacityText(name).replace(/[^a-z0-9\u0600-\u06FF]+/g, " ").replace(/\s+/g, " ") + " ";
  // Accessory titles are not the product — unless the searched product
  // itself is that thing (a power bank title legitimately says Charger).
  const acc = t.match(/\b(case|cover|charger|cable|protector|holder|stand|adapter|strap|band|screen)\b|جراب|كفر|شاحن|كابل|حامل|واقي|اسكرينة/);
  if (acc && !q.includes(acc[0])) return false;
  // Capacity / pack size: 20KmAh == 20000mah; a different pack size
  // (30 vs 100 tablets, 10000 vs 20000mah) is a different offer.
  const packQ = packKey(name), packT = packKey(title);
  if (packQ && packT && packQ !== packT) return false;
  if (packQ && !packT && modelTokens(name).length >= 4) return false;
  if (/\b(refurbished|used|renewed)\b|مستعمل|مجدد/.test(t) && !/refurbished|used|مستعمل/.test(q)) return false;
  const allToks = modelTokens(name);
  const requiredToks = [...new Set([...allToks.slice(0, 4), ...allToks.filter(t => /\d/.test(t))])];
  for (const tok of requiredToks) {
    const alias = TOKEN_ALIASES[tok];
    const hit = t.includes(" " + tok + " ") || t.includes(" " + tok) && /\d$/.test(tok)
      || (alias && t.includes(normalizeText(alias)));
    if (!hit) return false;
  }
  // Variant named in the hunt must be in the title; a variant in the title
  // that was not hunted (iPhone 15 Pro for "iphone 15") is another model.
  for (const v of HUNT_VARIANTS) {
    const inQ = q.includes(" " + v + " "), inT = t.includes(" " + v + " ");
    if (inQ !== inT && allToks.length <= 4 && (inQ || /iphone|galaxy|pixel|redmi|note/.test(q))) return false;
  }
  // Capacity named in the hunt (128, 256gb, 1tb...) must match the title.
  const capQ = q.match(/\b(64|128|256|512|1024|1|2)\s*(gb|tb)?\b/g) || [];
  const caps = capQ.map(x => x.replace(/\s+/g, "")).filter(x => /gb|tb/.test(x) || ["64","128","256","512"].includes(x));
  for (const c of caps) {
    const num = c.replace(/gb|tb/, "");
    if (!new RegExp("\\b" + num + "\\s*(gb|tb|جيجا)").test(t) && !t.includes(" " + num + " ")) return false;
  }
  return true;
}
function huntPriceNear(chunk) {
  const text = cleanText(chunk.replace(/<script[\s\S]*?<\/script>/gi, " ").replace(/<style[\s\S]*?<\/style>/gi, " "));
  const lower = normalizeText(text);
  const prices = [];
  const res = [/([\d,]{2,}(?:\.\d{1,2})?)\s*(?:EGP|ج\.م|جنيه|\bLE\b)/gi, /(?:EGP|ج\.م|\bLE\b)\s*([\d,]{2,}(?:\.\d{1,2})?)/gi,
               /data-price-amount=["']([\d.]+)["']/gi];
  for (const re of res) {
    let m;
    while ((m = re.exec(re.source.startsWith("data-") ? chunk : text)) !== null) {
      const price = parsePrice(m[1]);
      if (!price || price < 20 || price > 500000) continue;
      if (!re.source.startsWith("data-") && badSearchPriceContext(lower, m.index, m[0].length)) continue;
      prices.push({ price, at: re.source.startsWith("data-") ? -1 : m.index });
    }
  }
  if (!prices.length) return null;
  // Only the first two prices belong to this card (sale + struck old, in
  // either order); later prices are the next cards. Sale = lower of the
  // two, unless the lower is a fragment (<40% of the higher).
  prices.sort((a, b) => a.at - b.at);
  const first = prices.slice(0, 2).map(x => x.price);
  const hi = Math.max(...first), lo = Math.min(...first);
  return lo >= hi * 0.4 ? lo : hi;
}
function extractHuntCandidates(html, searchUrl, name) {
  if (!html) return [];
  const out = [];
  if (html.trim().startsWith("{")) {
    try {
      const j = JSON.parse(html);
      for (const x of j?.resources?.results?.products || []) {
        if (x.available === false || !(Number(x.price) > 0) || !x.title) continue;
        let url = x.url || "";
        try { url = new URL(url, searchUrl).href; } catch {}
        out.push({ title: cleanTitle(x.title), price: Math.round(Number(x.price)), url });
      }
    } catch {}
    return out.filter(c => huntTitleMatches(c.title, name));
  }
  const seen = new Set();
  const anchorRe = /<a\b[^>]*href=["']([^"']+)["'][^>]*>([\s\S]{0,1200}?)<\/a>/gi;
  let m;
  while ((m = anchorRe.exec(html)) !== null) {
    let url;
    try { url = new URL(m[1].replace(/&amp;/g, "&"), searchUrl).href; } catch { continue; }
    if (/\/search|catalogsearch|\?q=|\?s=|s\?k=|\/category|\/collections?\//i.test(url)) continue;
    const inner = m[2];
    const titleAttr = (m[0].match(/\btitle=["']([^"']{8,300})["']/i) || [])[1];
    const alt = (inner.match(/<img[^>]+alt=["']([^"']{8,300})["']/i) || [])[1];
    const title = pickTitle([titleAttr, alt, cleanText(inner)]);
    if (!title || !huntTitleMatches(title, name)) continue;
    const key = url.split("?")[0];
    if (seen.has(key)) continue;
    const price = huntPriceNear(html.slice(m.index, m.index + 3000));
    if (!price) continue;
    seen.add(key);
    out.push({ title, price, url });
  }
  return out;
}


async function sweepStores(entries, fn, onBatch = null) {
  const out = [];
  for (let i = 0; i < entries.length; i += 6) {
    const batch = entries.slice(i, i + 6);
    const res = await Promise.all(batch.map(async (entry) => {
      try {
        return await Promise.race([fn(entry),
          new Promise(r => setTimeout(() => r(null), 12000))]);
      } catch { return null; }
    }));
    for (const r of res) if (r) out.push(r);
    if (onBatch) { try { await onBatch(Math.min(i + 6, entries.length), entries.length); } catch {} }
    if (subreqLeft() <= 2) break;
  }
  return out;
}

const HIST_CACHE = new Map();
async function recordPriceHistory(env, product) {
  if (!env.DATA || !product?.price || !product.title) return null;
  // Key by canonical product identity (ASIN/Noon SKU/URL), not title:
  // Amazon serves the same product with Arabic or English titles between
  // checks, and a title key resets the history count to 1 every flip.
  const key = "hist:" + (product.url ? canonicalRef(product.url)
    : hashKey(normalizeText(product.title).slice(0, 80)));
  let h = HIST_CACHE.get(key) || null;
  if (!h) { try { h = JSON.parse(await stateGet(env, key) || await env.DATA.get(key, { cacheTtl: 30 })); } catch {} }
  const now = nowCairo();
  if (!h) h = { min: product.price, max: product.price, count: 0, firstAt: now, lastAt: now };
  if (h.min < product.price * 0.4 || h.max > product.price * 2.5) { h.min = product.price; h.max = product.price; h.count = 0; }
  h.min = Math.min(h.min, product.price); h.max = Math.max(h.max, product.price);
  h.count++; h.lastAt = now;
  HIST_CACHE.set(key, { ...h });
  await statePut(env, key, JSON.stringify(h));
  try { await env.DATA.put(key, JSON.stringify(h)); } catch {}
  return h;
}
async function compareProduct(env, url, opts = {}) {
  const meta = {};
  let html = await fetchPage(env, url, { meta });
  if (meta.finalUrl) url = meta.finalUrl;
  let product = extractProduct(html, url);
  if (product && !product.price && subreqLeft() > 10) {
    html = await fetchPage(env, url);
    const retry = extractProduct(html, url);
    if (retry && retry.price) product = retry;
  }
  if (!product || !isUsableTitle(product.title)) {
    return { product, offers: [], excluded: 0, unusableTitle: true };
  }
  const tokens = modelTokens(product.title);
  if (!tokens.length) return { product, offers: [], excluded: 0, unusableTitle: true };
  // Query: model-number tokens first, then name tokens.
  const queryTokens = [...tokens.filter(t => /\d/.test(t)), ...tokens.filter(t => !/\d/.test(t))].slice(0, 5);
  const query = queryTokens.join(" ");
  const rawOffers = [];
  if (product.price) rawOffers.push({ store: product.store, price: product.price, url, submitted: true });
  const healthy = await healthyStores(env);
  const compareEntries = rotateSweep(STORE_SEARCH
    .filter(([name]) => !healthy || healthy.has(name) || BLOCKED_STORES.includes(name))
    .filter(([name]) => name !== product.store && !(opts.storesOff || []).includes(name)), opts.maxStores || 24);
  const results = await sweepStores(compareEntries, async (entry) => {
      const [name, make] = entry;
      const page = BLOCKED_STORES.includes(name) ? null : await fetchStorePage(env, entry, query);
      const cands = extractHuntCandidates(page, make(query), product.title)
        .filter(c => !product.price || (c.price >= product.price * 0.6 && c.price <= product.price * 1.6))
        .sort((a, b) => a.price - b.price);
      if (cands.length) return { store: name, price: cands[0].price, url: cands[0].url, title: cands[0].title };
      return null;
    }, opts.onBatch);
  for (const r of results) if (r) rawOffers.push(r);
  let { offers, excluded } = filterOutlierOffers(rawOffers);
  // A comparison price far from the submitted product's own price is a
  // different product/variant, not a comparison (verified live: 25,000 vs
  // 11,499 for the same phone).
  if (product.price) {
    const before = offers.length;
    offers = offers.filter(o => o.submitted
      || (o.price >= product.price * 0.6 && o.price <= product.price * 1.6));
    excluded += before - offers.length;
  }
  return { product, offers, excluded, unusableTitle: false };
}
function median(nums) {
  return medianOf(nums);
}
function storeHome(name) {
  const e = STORE_SEARCH.find(([n]) => n === name);
  if (!e) return null;
  try { return new URL(e[1]("x")).origin + "/"; } catch { return null; }
}
function storeLink(o) {
  const url = o.url || storeHome(o.store);
  return url ? `<a href="${escHtml(url)}">${escHtml(o.store)}</a>` : escHtml(o.store);
}
function sellerType(product) {
  return /^(amazon\.eg|amazon|noon|جوميا|jumia)$/i.test(product.seller || "") ? "رسمي" : "بائع مستقل";
}
function compassReport(product, offers, excluded = 0, history = null) {
  const titleLink = product.url ? `<a href="${escHtml(product.url)}">${escHtml(product.title)}</a>` : escHtml(product.title);
  if (!offers.length) {
    return `تقرير بوصلة الأسعار — فحص وكشف سعر المنتج\n${titleLink} | البائع ${sellerType(product)}\nالفحص فشل — مصدر الأسعار مش متاح حاليًا، جرّب بعد شوية`;
  }
  const lines = [`تقرير بوصلة الأسعار — فحص وكشف سعر المنتج`, `${titleLink} | البائع ${sellerType(product)}`];
  const cheaper = product.price ? offers.filter(o => !o.submitted && o.price < product.price) : [];
  const others = offers.filter(o => !o.submitted);
  if (product.price && !cheaper.length && others.length) {
    const near = others[0];
    const diff = near.price - product.price;
    lines.push(`النتيجة: صفقة حقيقية وأقل سعر وجدته حالياً! (أرخص بـ ${fmt(diff)} ج.م / -${(diff / near.price * 100).toFixed(1)}% عن أقرب متجر)`);
  }
  if (cheaper.length) lines.push(`ملاحظة: يوجد لون أو إصدار آخر من نفس الموديل في متجر آخر بسعر أرخص بـ ${fmt(product.price - cheaper[0].price)} ج.م.`);
  if (product.price) lines.push(`السعر في رابطك الآن: ${fmt(product.price)} ج.م`);
  if (product.oldPrice && product.oldPrice > product.price) lines.push(`السعر المشطوب في المتجر: ${fmt(product.oldPrice)} ج.م`);
  if (history && history.count >= 2) lines.push(`بوصلة السعر التاريخي: ${new Date().getFullYear()}: ${fmt(history.min)} – ${fmt(history.max)} ج.م`);
  if (offers.length === 1) {
    lines.push(`متاح في متجر واحد: ${storeLink(offers[0])} — ${fmt(offers[0].price)} ج.م`);
  } else {
    lines.push(`ترتيب جميع المتاجر المكتشفة (من الأرخص للأغلى):`);
    for (const o of offers) lines.push(`${storeLink(o)}: ${fmt(o.price)} ج.م${o.submitted ? " (رابطك)" : ""}`);
  }
  const med = median(offers.map(o => o.price));
  if (med && offers.length >= 3) lines.push(`📊 وسيط السوق: ${fmt(Math.round(med))} ج.م`);
  if (excluded > 0) lines.push(`ℹ️ استبعدنا ${excluded} سعر غير مؤكد كان بعيد جدًا عن باقي الأسعار.`);
  lines.push(`السعر وقت الفحص — ممكن يختلف في المتجر حسب حسابك وموقعك.`);
  return lines.join("\n");
}


// ---------------- proxy-0.6.0: photo deal card (screenshot format) ----------------
// 🎯 عرض حقيقي على نون (-14%)!
// 📦 <linked title>
// 💰 الآن: 60,444 ج.م (بدلاً من 70,400 • وفر 9,956 ج.م)
// 🚀 نون إكسبريس • بائع مستقل
// <blockquote>قارن: تو بي (63,599) • كمبيوساينس (64,999)</blockquote>
// Buttons: فتح العرض / تتبع المنتج (+ تجاهل in the Radar bot).
// A discount is only claimed when an old price was actually read, and
// «حقيقي» only when no compared store is cheaper.
function escHtml(s) {
  return String(s ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}
function hashKey(s) {
  let h = 5381;
  const str = String(s || "");
  for (let i = 0; i < str.length; i++) h = ((h << 5) + h + str.charCodeAt(i)) >>> 0;
  return h.toString(36);
}
function discountPct(product) {
  if (!product || !product.price || !product.oldPrice || product.oldPrice <= product.price) return 0;
  return Math.round((1 - product.price / product.oldPrice) * 100);
}
function dealHeadline(product, offers = []) {
  const store = product.store || "المتجر";
  const pct = discountPct(product);
  const others = offers.filter(o => !o.submitted);
  const cheaperElsewhere = product.price && others.some(o => o.price < product.price);
  if (product.outOfStock) return `📭 غير متوفر على ${store} دلوقتي`;
  if (pct >= 50 && !cheaperElsewhere) return `🔥 عرض لا يُفوّت على ${store} (-${pct}%)!`;
  if (pct >= 30 && !cheaperElsewhere) return `🎯 عرض قوي على ${store} (-${pct}%)!`;
  if (pct > 0 && !cheaperElsewhere) return `🎯 عرض حقيقي على ${store} (-${pct}%)!`;
  if (pct > 0) return `🏷️ خصم على ${store} (-${pct}%) — وفيه أرخص في المقارنة تحت`;
  if (product.price && !cheaperElsewhere && others.length) return `🎯 أرخص سعر لقيناه على ${store}`;
  return `🎯 عرض حقيقي على ${store}`;
}
function dealCaption(product, offers = [], opts = {}) {
  const detailed = opts.detailed !== false;
  const lines = [escHtml(opts.headline || dealHeadline(product, offers))];
  const title = escHtml(product.title || product.url);
  lines.push(`📦 <a href="${escHtml(product.url)}">${title}</a>`);
  if (product.price) {
    const save = product.oldPrice && product.oldPrice > product.price
      ? ` (بدلاً من <s>${fmt(product.oldPrice)}</s> • وفر ${fmt(product.oldPrice - product.price)} ج.م)` : "";
    lines.push(`💰 الآن: <b>${fmt(product.price)} ج.م</b>${save}`);
  } else {
    lines.push(`💰 السعر: لسه هيتأكد من المتجر`);
  }
  if (!detailed) return lines.join("\n");
  const platformSeller = /^(amazon\.eg|amazon|noon|جوميا|jumia)$/i.test(product.seller || "");
  const sellerHtml = platformSeller ? "رسمي" : "بائع مستقل";
  const meta = [
    product.rating ? `${product.rating}${product.reviewCount ? ` (${fmt(product.reviewCount)})` : ""} • ${sellerHtml}` : sellerHtml,
    product.express ? "🚀 نون إكسبريس" : product.prime ? "🚀 Prime" : "",
    product.outOfStock ? "📭 غير متوفر" : product.inStock ? "✅ متوفر" : "",
  ].filter(Boolean);
  if (meta.length) lines.push(meta.join(" • "));
  const others = offers.filter(o => !o.submitted).slice(0, 3);
  if (others.length) {
    lines.push(`قارن: ${others.map(o => `${storeLink(o)} (${fmt(o.price)})`).join(" • ")}`);
  }
  const med = offers.length ? median(offers.map(o => o.price)) : null;
  if (med && product.oldPrice && product.oldPrice > med * 1.3 && offers.some(o => o.submitted)) {
    lines.push(`⚠️ السعر المشطوب أعلى بكتير من وسيط السوق (${fmt(Math.round(med))} ج.م)، فالخصم المعلن مبالغ فيه غالبًا.`);
  } else if (med && offers.length >= 3) {
    lines.push(`📊 وسيط السوق: ${fmt(Math.round(med))} ج.م`);
  }
  if (opts.excluded > 0) lines.push(`ℹ️ استبعدنا ${opts.excluded} سعر غير مؤكد كان بعيد جدًا عن باقي الأسعار.`);
  if (offers.length === 1 && offers.some(o => o.submitted))
    lines.push("ℹ️ متاح في متجر واحد دلوقتي حسب فحصنا.");
  if (opts.bankNote) lines.push(escHtml(opts.bankNote));
  if (opts.note) lines.push(escHtml(opts.note));
  return lines.join("\n");
}
function dealButtons(product, opts = {}) {
  let openUrl = product.url;
  if (AMAZON_TAG && /amazon\.eg/.test(openUrl) && !/[?&]tag=/.test(openUrl))
    openUrl += (openUrl.includes("?") ? "&" : "?") + "tag=" + encodeURIComponent(AMAZON_TAG);
  const row = [{ text: "🛒 فتح العرض", url: openUrl }];
  if (opts.track !== false) row.push({ text: "📌 تتبع المنتج", url: trackerDeepLink(product.url) });
  const kb = [row];
  if (opts.ignoreKey) kb.push([{ text: "🚫 تجاهل المنتج ده", callback_data: `r:ignore:${opts.ignoreKey}` }]);
  return { inline_keyboard: kb };
}

// ---------------- proxy-0.14.1: generated deal card image ----------------
// Free, in-Worker PNG banner (store name + discount % + price), no external
// or paid image service. Caption keeps median/excluded/ignore as before.
const STORE_LATIN = {
  "أمازون مصر": "AMAZON.EG", "نون مصر": "NOON", "جوميا": "JUMIA", "بي تك": "B.TECH",
  "كارفور": "CARREFOUR", "تو بي": "2B", "كمبيوساينس": "COMPUSCIENCE", "كمبيومارتس": "COMPUMARTS",
  "راية شوب": "RAYA SHOP", "الغزاوي": "EL GHAZAWY", "سبينيس": "SPINNEYS", "تريدلاين": "TRADELINE",
  "دريم 2000": "DREAM 2000", "البدر": "EL BADR", "الفرنسية": "ALFRENSIA", "كيمو ستور": "KIMO STORE",
  "هاردوير ماركت": "HARDWARE MARKET", "كايرو سيلز": "CAIRO SALES", "أدوات مصر": "ADWAT MISR",
  "كوركماز": "KORKMAZ", "أور كيدز": "OUR KIDS", "فن فاكتوري": "FUN FACTORY", "هوكس بوكس": "HOCUS POCUS",
  "هوبي كورنر": "HOBBY CORNER", "كروكودايس": "CROCODICE", "صيدلية بلوم": "BLOOM PHARMACY",
  "سورس بيوتي": "SOURCE BEAUTY", "إيجيبشان دراج ستور": "EGYPTIAN DRUG STORE",
  "صيدليات الفؤاد": "ALFOUAD PHARMACIES", "أنور ستور": "ANWAR STORE", "آي فيت": "IFIT",
  "ماكس ماصل": "MAX MUSCLE", "أمين بيت شوب": "AMIN PET SHOP", "بيتسيكا": "PETSIKA",
  "زيما بيتس": "ZIMA PETS", "بيتس زون مصر": "PETSZONE EG", "بيت يارد": "PET YARD",
  "بيت فريند": "PET FRIEND", "أنيمالز ريبابليك": "ANIMALS REPUBLIC", "بيتس لاونج": "PETS LOUNGE",
  "بيتس أوفيس": "PETS OFFICE", "بيت بيبول مصر": "PET PEOPLE EG", "على بابك": "3ALABABAK",
  "إنترسبورت": "INTERSPORT", "سبورتس مول": "SPORTS MALL", "إماراتي سنتس": "EMARATI SCENTS",
  "رامفا بيوتي": "RAMFA BEAUTY", "سيجما كمبيوتر": "SIGMA COMPUTER",
  "سويتش بلس": "SWITCH PLUS", "العربي جروب": "EL ARABY", "زانوسي مصر": "ZANUSSI",
  "إيهاب جروب": "EHAB GROUP", "قباني للأثاث": "KABBANI", "أريكا": "ARIIKA",
  "يونيون إير": "UNIONAIRE", "الشامي ستورز": "SHAMY STORES", "آي إس إم موبايل": "ISM MOBILE", "أوليمبيك إلكتريك": "OLYMPIC ELECTRIC", "تاون تيم": "TOWN TEAM", "داليدرس": "DALYDRESS", "ديوان": "DIWAN", "بركة كمبيوتر": "BARAKA COMPUTER", "إكس بي آر إس": "XPRS", "رزق الله": "RIZKALLAH",
  "العبد": "EL ABD", "سامسونايت مصر": "SAMSONITE", "بوما مصر": "PUMA", "ألدو مصر": "ALDO", "أحمد السلاب": "AHMED ELSALLAB", "براون نوز": "BROWN NOSE", "سمارت فيرنتشر": "SMART FURNITURE", "جولي بصريات": "JOLY OPTICS", "أمريكان توريستر": "AMERICAN TOURISTER", "بن شاهين": "SHAHEEN COFFEE", "إل سي وايكيكي": "LC WAIKIKI", "قطونيل": "COTTONIL", "التوحيد والنور": "TAWHEED WEL NOUR",
  "سمارت كشك": "SMART KOSHK", "أوديو تك": "AUDIO TEC", "مور شوبينج": "MORE SHOPPING",
  "شوب نمبر 99": "SHOP NO 99", "آي بي مصر": "IP MASR", "ريتش فون": "RICH PHONES",
};
const CARD_FONT = {"A": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAH/AAAB/4AAA/+AAAP/gAAD/8AAB//AAAf/wAAH/+AAD+/gAA/n8AAPx/AAH8fwAB/D+AA/g/gAP4P4AD+B/AB/AfwAfwH8AH///gD///4A////AP///wH///8B/AB/g/wAP4P4AD+D+AA/w/gAH8AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "B": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAH//wAB///AAf//4AH///AB///4Af4H+AH+A/gB/gP4Af4D+AH+A/gB/gf4Af//8AH//+AB///AAf//8AH///gB/gf8Af4B/AH+AfwB/gH8Af4B/AH+AfwB/gf8Af///AH///gB///wAf//4AH//wAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "C": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAD/wAAH//AAD//8AD///AB///wAf+D8AP+AHAH/AAAB/gAAAfwAAAP8AAAD/AAAA/gAAAP4AAAD+AAAA/gAAAP4AAAD/AAAA/wAAAH8AAAB/gAAAf8AAAD/gBwAf+D8AH///AA///wAD//8AAf/8AAA/8AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "D": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAf/+AAH//8AB///wAf//+AH///wB/g/+Af4B/wH+AP8B/gB/gf4Af4H+AD+B/gA/gf4AP8H+AD/B/gA/wf4AP8H+AD+B/gA/gf4Af4H+AH+B/gD/Af4B/wH+D/4B///8Af//+AH///AB///AAf/+AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "E": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD///AA///wAP//8AD///AA///wAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP//4AD//+AA///gAP//4AD//+AA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP//8AD///AA///wAP//8AD///AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "F": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD///AA///wAP//8AD///AA///wAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP//4AD//+AA///gAP//4AD//+AA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "G": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAD/wAAH//gAH//8AH///AD///wA/8D8Af8AHAP+AAQD/AAAA/gAAAf4AAAH+AAAB/AAAAfwAAAH8A/+B/AP/gfwD/4H+A/+B/gP/gP4AH4D/AB+A/4AfgH/AH4A/8D+AP///gB///4AH//+AA//+AAB/4AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "H": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAf4AfwH+AH8B/gB/Af4AfwH+AH8B/gB/Af4AfwH+AH8B/gB/Af4AfwH+AH8B////Af///wH///8B////Af///wH+AH8B/gB/Af4AfwH+AH8B/gB/Af4AfwH+AH8B/gB/Af4AfwH+AH8B/gB/Af4AfwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "I": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "J": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP4AAAH+AAAD/gAAH/wAAB/8AAAf+AAA==", "K": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAP8Af8D/AP+A/wH/AP8D/gD/B/wA/w/4AP8f8AD/P+AA/3/AAP//gAD//wAA//4AAP/8AAD/+AAA//wAAP/+AAD//wAA//+AAP9/wAD/P+AA/x/wAP8P+AD/B/wA/wP+AP8B/wD/AP+A/wB/wP8AP8AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "L": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB/gAAAf4AAAH+AAAB/gAAAf4AAAH+AAAB/gAAAf4AAAH+AAAB/gAAAf4AAAH+AAAB/gAAAf4AAAH+AAAB/gAAAf4AAAH+AAAB/gAAAf4AAAH+AAAB/gAAAf4AAAH//+AB///gAf//4AH//+AB///gAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "M": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA/wAP8P8AD/D/gB/w/4Af8P/AP/D/wD/w/8B/8P/gf/D/4H/w+/D/8Pvw+/D58fvw+fn78Pj58/D4//Pw+P/j8Ph/4/D4f+Pw+D/D8Pg/w/D4H4Pw+B+D8PgfA/D4AAPw+AAD8PgAA/D4AAPw+AAD8AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "N": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAf8AfwH/AH8B/4B/Af+AfwH/wH8B/8B/Af/gfwH/4H8B//B/Af/4fwH9+H8B/Px/Afz8fwH8fn8B/H5/Afw/fwH8P38B/B//Afwf/wH8D/8B/A//AfwH/wH8B/8B/AP/AfwD/wH8Af8B/AH/AfwA/wAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "O": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAP+AAAf/4AAf//gAP//8AH///gD/w/8A/wD/gf4Af4H+AD+B/AA/w/wAP8P8AB/D+AAfw/gAH8P4AB/D+AAfw/gAH8P8AB/D/AA/wfwAP8H+AD/B/gB/gP8A/4D/wf8Af//+AD///AAf//gAB//gAAD/gAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "P": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAH//wAB///AAf//8AH///gB///4Af4H/AH+A/wB/gH8Af4B/AH+AfwB/gH8Af4D/AH+B/wB///4Af//+AH///AB///AAf//AAH+AAAB/gAAAf4AAAH+AAAB/gAAAf4AAAH+AAAB/gAAAf4AAAH+AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "Q": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAP+AAAf/4AAf//gAP//8AH///gD/w/8A/wD/gf4Af4H+AD/B/AA/w/wAP8P8AB/D+AAfw/gAH8P4AB/D+AAfw/gAH8P8AB/D/AA/w/wAP8H+AD+B/gB/gP8A/4D/wf8Af//+AD///AAf//gAB//gAAD/4AAAB/AAAAP4AAAB/AAAAfwAAAD+AAAAfwA==", "R": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAH//gAB///AAf//4AH///AB///4Af4P+AH+B/gB/gP4Af4D+AH+A/gB/gfwAf4P8AH//+AB///AAf//AAH//8AB///gAf4f4AH+D/AB/gf4Af4H+AH+A/wB/gP8Af4B/AH+Af4B/gD+Af4A/wH+AH8AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "S": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAP/AAAf//AAP//wAH//8AB///AA/wHwAP4AMAD8AAAA/AAAAP4AAAD/gAAA//wAAH//gAB//+AAP//wAA//+AAD//gAAD/4AAAH/AAAA/wAAAH8AIAB/ADgA/gA/Af4AP//+AD///AA///gAH//wAAH/gAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "T": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAf///4H///+B////gf///4H///+AAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAA/wAAAP8AAAD/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "U": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAP8AfwD/AH8A/wB/AP8AfwD/AH8A/wB/AP8AfwD/AH8A/wB/AP8AfwD/AH8A/wB/AP8AfwD/AH8A/wB/AP8AfwD/AH8A/wB/AH8AfwB/AH8AfwB/AH+A/wA/wf4AP//+AB///AAP//gAB//wAAD/gAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "V": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA/gAH8P4AD/D+AA/g/wAP4H8AH+B/AB/AP4AfwD+AP8A/gD+AH8A/gB/AfwAf4H8AD+B/AA/g/gAP8P4AB/H+AAfx/AAD+fwAA/v8AAP7+AAB//gAAf/wAAH/8AAA//AAAP/gAAD/4AAAf+AAAH/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "W": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAgD/AEIA/wBDAP8AwwD/AMMB/4DDAf+Aw4H/gcOB/4HDg/+Bw4PnwcPD58PDw+fDw8Pnw8PHx+PDx8Pnw+fD58Pnw+fD74P3w++B98P/gf/D/4H/w/+B/8P/AP/D/wD/w/8A/8P/AP/D/gB/wf4Af4AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "X": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAf4AP8D/AD+AfwB/gH+A/wA/wP4AH8H+AB/j/AAP8/gAB/fwAAf/8AAD/+AAAf/AAAH/wAAA/4AAAP/AAAH/wAAD/+AAA//wAAf/8AAP9/gAD+P8AB/h/AA/wf4AP4D/AH+AfwD/AH+A/gA/wf4AH8AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "Y": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAf4AH8D+AD/A/wB/gH+Af4B/gP8AP8D+AB/h/gAf4/wAD/P4AAf/+AAH//AAA//gAAH/4AAB/8AAAP/AAAB/gAAAfwAAAH8AAAB/AAAAfwAAAH8AAAB/AAAAfwAAAH8AAAB/AAAAfwAAAH8AAAB/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "Z": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAP///gD///4A///+AP///gD///4AAAP+AAAH/AAAD/gAAA/wAAAf4AAAP+AAAH/AAAD/gAAA/wAAAf4AAAP+AAAH/AAAD/gAAA/wAAAf4AAAP+AAAH/AAAD/gAAA////AP///wD///8A////AP///wAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "0": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAH8AAAP/wAAH/+AAD//wAB//+AAf4/wAP4H8AD+A/gB/gP4AfwD+AH8A/gB/AP8AfwD/AH8A/wB/AP8AfwD/AH8A/wB/AP8AfwD+AH8A/gB/gP4AP4D+AD+B/AAf4/wAH//4AA//8AAH/+AAA//AAAB/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "1": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAP/gAAf/4AAH/+AAB//gAAf/4AAHj+AAAA/gAAAP4AAAD+AAAA/gAAAP4AAAD+AAAA/gAAAP4AAAD+AAAA/gAAAP4AAAD+AAAA/gAAAP4AAAD+AAAA/gAAAP4AAH//+AB///gAf//4AH//+AB///gAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "2": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAf8AAB//wAA//+AAP//wAD//+AA+D/gAOAP8ACAD/AAAAfwAAAH8AAAB/AAAA/wAAAP4AAAH+AAAD/AAAB/gAAA/wAAAf4AAAP8AAAH+AAAD/AAAB/gAAA/wAAA/4AAAP//8AD///AA///wAP//8AD///AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "3": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAf8AAA//4AAf//AAH//4AB//+AAeB/wAEAP8AAAD/AAAA/wAAAP4AAAH+AAD//AAA//AAAP/4AAD//AAA//4AAAP/AAAA/wAAAH8AAAB/AAAAfwAAAH8ACAD/AB8D/wAf//4AH//+AB///AAf//AAA/+AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "4": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAf8AAAH/AAAD/wAAB/8AAAf/AAAP/wAAH/8AAB9/AAA+fwAAfn8AAHx/AAD4fwAB+H8AAfB/AAPwfwAH4H8AB8B/AAfAfwAH///wB///8Af///AH///wB///8AAAfwAAAH8AAAB/AAAAfwAAAH8AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "5": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB//+AAf//gAH//4AB//+AAf//gAH4AAAB+AAAAfgAAAH4AAAB//AAAf/+AAH//wAB//+AAf//wAHgf8ABAD/AAAAf4AAAH+AAAA/gAAAf4AIAH+ADgD/AA+B/wAP//4AD//+AA///AAH//AAAP/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "6": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAD/AAAD/+AAD//wAB//8AA///AAP8DwAH+AMAB/AAAA/gAAAP4AAAD8fwAA///AAf//4AH///AB///wAf+H+AH/A/gB/gP4AP4D+AD+A/gA/gP4AP4D+AB/A/gAf4f4AD//8AA//+AAH//AAAf/gAAB/gAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "7": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAH///AB///wAf//8AH///AB///wAAAH8AAAD+AAAA/gAAAfwAAAH8AAAD/AAAA/gAAAf4AAAH8AAAB/AAAA/gAAAP4AAAH8AAAB/AAAA/wAAAP4AAAH+AAAB/AAAAfwAAAP4AAAD+AAAB/AAAAfwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "8": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAf+AAAf/4AAP//gAH//8AD///AA/w/wAP4H8AD+A/gA/gPwAP4H8AB/D/AAP//gAB//wAAP/wAAP//AAH//4AD/D/AA/gP4AfwD+AH8A/gB/AP4AfwD+AH+A/gA/w/4AP//8AB///AAP//gAB//gAAH/gAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "9": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAP4AAAf/wAAP/+AAH//wAD//+AA/w/gAf4H8AH8B/AB/AfwAfwH+AH8B/gB/Af4Af4H+AD/D/gA///4AH//+AA///gAH//4AAfz+AAAA/AAAAfwAAAH8ABAD+AAcD/gAH//wAB//4AAf/8AAD/8AAAP8AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "%": "AAAAAAAAAAAAAAAAAAAAAAAAAAD+AA+A/4APAP/AHgDHwD4Aw+A8AIPgfACD4HgAg+DwAIPh8ACD4eAAw+PgAMfDwAD/x4AA/4eAAP4PB/AAHw/wAB4f8AA8PjAAPHwQAHh8EAD4fBAA8HwQAeB8EAHgfBADwHwQB8A+MAeAH/APAA/wDwAH8AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", ".": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB/AAAAfwAAAH8AAAB/AAAAfwAAAH8AAAB/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", ",": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB/AAAAfwAAAH8AAAB/AAAAfwAAAH8AAAB+AAAA/gAAAPwAAAD4AAAA+AAAAfAAAAHgAAA==", "-": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA//AAAP/wAAD/8AAA//AAAP/wAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "/": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB4AAAA8AAAAPAAAADwAAAB8AAAAeAAAAHgAAAD4AAAA8AAAAPAAAAHwAAAB4AAAAeAAAAPgAAADwAAAA8AAAAfAAAAHgAAAB4AAAAeAAAAPAAAADwAAAA8AAAAfAAAAHgAAAB4AAAA+AAAAPAAAADwAAAB8AAAAeAAAAAAAAAAAAAAAAAAAA==", ":": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAfwAAAH8AAAB/AAAAfwAAAH8AAAB/AAAAfwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB/AAAAfwAAAH8AAAB/AAAAfwAAAH8AAAB/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", "+": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAPAAAADwAAAA8AAAAPAAAADwAAAA8AAAAPAAAADwAAAA8AAAAPAAA////AP///wD///8A////AAA8AAAAPAAAADwAAAA8AAAAPAAAADwAAAA8AAAAPAAAADwAAAA8AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==", " ": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=="};
const CARD_FW = 28, CARD_FH = 40;
let cardFontCache = null;
function cardFontBits(ch) {
  if (!cardFontCache) cardFontCache = {};
  if (!(ch in cardFontCache)) {
    const b64 = CARD_FONT[ch] || CARD_FONT[" "];
    const bin = atob(b64); const arr = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) arr[i] = bin.charCodeAt(i);
    cardFontCache[ch] = arr;
  }
  return cardFontCache[ch];
}
function crc32(bytes) {
  let table = crc32.table;
  if (!table) {
    table = crc32.table = new Int32Array(256);
    for (let n = 0; n < 256; n++) { let c = n; for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1; table[n] = c; }
  }
  let crc = -1;
  for (let i = 0; i < bytes.length; i++) crc = (crc >>> 8) ^ table[(crc ^ bytes[i]) & 0xff];
  return (crc ^ -1) >>> 0;
}
function pngChunk(type, data) {
  const out = new Uint8Array(12 + data.length);
  const dv = new DataView(out.buffer);
  dv.setUint32(0, data.length);
  for (let i = 0; i < 4; i++) out[4 + i] = type.charCodeAt(i);
  out.set(data, 8);
  dv.setUint32(8 + data.length, crc32(out.subarray(4, 8 + data.length)));
  return out;
}
async function renderCardPng({ store, pct, price, oldPrice }) {
  const W = 1200, H = 630;
  const px = new Uint8Array(W * H * 3);
  const set = (x, y, r, g, b) => { if (x < 0 || y < 0 || x >= W || y >= H) return; const i = (y * W + x) * 3; px[i] = r; px[i + 1] = g; px[i + 2] = b; };
  for (let y = 0; y < H; y++) for (let x = 0; x < W; x++) {
    const t = x / W;
    set(x, y, Math.round(10 + 6 * t), Math.round(26 + 44 * t), Math.round(52 + 62 * t));
  }
  const rect = (x0, y0, x1, y1, r, g, b) => { for (let y = y0; y < y1; y++) for (let x = x0; x < x1; x++) set(x, y, r, g, b); };
  rect(0, H - 14, W, H, 245, 166, 35);
  const circle = (cx, cy, rad, r, g, b) => { for (let y = cy - rad; y < cy + rad; y++) for (let x = cx - rad; x < cx + rad; x++) if ((x - cx) ** 2 + (y - cy) ** 2 <= rad * rad) set(x, y, r, g, b); };
  const textW = (str, scale) => str.length * 24 * scale;
  const drawText = (str, cx, y, scale, r, g, b) => {
    str = String(str).toUpperCase();
    let x = Math.round(cx - textW(str, scale) / 2);
    for (const ch of str) {
      const bits = cardFontBits(ch);
      for (let fy = 0; fy < CARD_FH; fy++) for (let fx = 0; fx < CARD_FW; fx++) {
        const bitIdx = fy * CARD_FW + fx;
        const byte = bits[Math.floor(fy * 4 + fx / 8)];
        if (byte & (0x80 >> (fx % 8))) rect(x + fx * scale, y + fy * scale, x + (fx + 1) * scale, y + (fy + 1) * scale, r, g, b);
      }
      x += 24 * scale;
    }
    return textW(str, scale);
  };
  const fitScale = (str, maxW, maxScale) => Math.max(1, Math.min(maxScale, Math.floor(maxW / (str.length * 24))));
  drawText("SAFA RADAR", W / 2, 36, 2, 245, 166, 35);
  const storeName = (STORE_LATIN[store] || String(store || "SAFA STORE").replace(/[^A-Za-z0-9 .&-]/g, "").trim() || "SAFA STORE").toUpperCase();
  drawText(storeName, W / 2, 118, fitScale(storeName, 1080, 3), 255, 255, 255);
  if (pct > 0) {
    circle(W / 2, 345, 108, 220, 38, 38);
    circle(W / 2, 345, 95, 185, 28, 28);
    const label = `-${pct}%`;
    const ls = fitScale(label, 175, 2);
    drawText(label, W / 2, 345 - CARD_FH * ls / 2, ls, 255, 255, 255);
  } else {
    drawText("BEST PRICE", W / 2, 300, 3, 74, 222, 128);
  }
  if (price) {
    const priceLabel = `${Number(price).toLocaleString("en-US")} EGP`;
    drawText(priceLabel, W / 2, 472, fitScale(priceLabel, 900, 2), 255, 255, 255);
    if (oldPrice && oldPrice > price) {
      const oldLabel = `${Number(oldPrice).toLocaleString("en-US")} EGP`;
      const wOld = drawText(oldLabel, W / 2, 560, 1, 170, 180, 200);
      rect(W / 2 - wOld / 2, 578, W / 2 + wOld / 2, 582, 220, 38, 38);
    }
  }
  const raw = new Uint8Array(H * (1 + W * 3));
  for (let y = 0; y < H; y++) raw.set(px.subarray(y * W * 3, (y + 1) * W * 3), y * (1 + W * 3) + 1);
  const compressed = new Uint8Array(await new Response(
    new Blob([raw]).stream().pipeThrough(new CompressionStream("deflate"))).arrayBuffer());
  const ihdr = new Uint8Array(13);
  const dv = new DataView(ihdr.buffer);
  dv.setUint32(0, W); dv.setUint32(4, H); ihdr[8] = 8; ihdr[9] = 2;
  const parts = [new Uint8Array([137, 80, 78, 71, 13, 10, 26, 10]), pngChunk("IHDR", ihdr), pngChunk("IDAT", compressed), pngChunk("IEND", new Uint8Array(0))];
  const out = new Uint8Array(parts.reduce((a, b) => a + b.length, 0));
  let off = 0; for (const part of parts) { out.set(part, off); off += part.length; }
  return out;
}
function generatedCardUrl(product) {
  const q = new URLSearchParams({
    store: product.store || "", pct: String(discountPct(product)),
    price: String(product.price || 0), old: String(product.oldPrice || 0),
  });
  return `https://safaqatk-radar.safa-radar.workers.dev/card.png?${q}`;
}

// Generated card first; product image, then plain HTML, as fallbacks.
// and a text fallback if Telegram rejects the photo URL.
async function sendDealCard(token, chatId, product, offers = [], opts = {}) {
  const caption = dealCaption(product, offers, opts);
  const reply_markup = dealButtons(product, opts);
  if (product.price) {
    const r = await tg(token, "sendPhoto", {
      chat_id: chatId, photo: generatedCardUrl(product), caption, parse_mode: "HTML", reply_markup,
    });
    if (r && r.ok) return r;
  }
  if (product.image) {
    const r = await tg(token, "sendPhoto", {
      chat_id: chatId, photo: product.image, caption, parse_mode: "HTML", reply_markup,
    });
    if (r && r.ok) return r;
  }
  return tg(token, "sendMessage", {
    chat_id: chatId, text: caption, parse_mode: "HTML",
    disable_web_page_preview: true, reply_markup,
  });
}
function addCard(it, i) {
  const titleLink = it.url ? `<a href="${escHtml(it.url)}">${escHtml(it.title || it.url)}</a>` : escHtml(it.title || "");
  const storeHtml = it.url ? `<a href="${escHtml(it.url)}">${escHtml(it.store || "")}</a>` : escHtml(it.store || "");
  const histMin = (it.history || []).reduce((m, h) => Math.min(m, h.price || m), it.price || Infinity);
  const status = it.outOfStock ? "غير متوفر حالياً" : (it.price && it.price <= histMin ? "يباع حالياً بأقل سعر في تاريخه!" : "متوفر");
  return { text: `بدأت المتابعة بنجاح!\n📦 ${titleLink}\n💰 السعر الحالي: ${it.price ? fmt(it.price) + " ج.م" : "لسه هيتفحص"}\n📊 الحالة: ${status} • ${storeHtml}`,
    reply_markup: { inline_keyboard: [
      [{ text: "فتح المنتج في المتجر", url: it.url }],
      [btn("السجل والرسم", `t:hist:${i}`), btn("ضبط التنبيه", `t:alert:${i}`)],
      [btn("تم الشراء!", `t:bought:${i}`), btn("إيقاف المتابعة", `t:del:${i}`)],
    ] } };
}
async function sendAddCard(token, chatId, it, i) {
  const card = addCard(it, i);
  if (it.image) {
    const r = await tg(token, "sendPhoto", {
      chat_id: chatId, photo: it.image, caption: card.text, reply_markup: card.reply_markup,
    });
    if (r && r.ok) return r;
  }
  return send(token, chatId, card);
}
async function sendItemCard(token, chatId, it, i) {
  const card = itemCard(it, i);
  if (it.image) {
    const r = await tg(token, "sendPhoto", {
      chat_id: chatId, photo: it.image, caption: card.text, reply_markup: card.reply_markup,
    });
    if (r && r.ok) return r;
  }
  return send(token, chatId, card);
}

// ---------------- Phase proxy-0.5.0: scheduled engine + real radar scan ----------------
const CATEGORY_QUERIES = [
  "موبايلات", "لابتوب", "بلايستيشن", "تلفزيون", "تلاجة", "خلاط", "كنبة", "شامبو",
  "فيتامين", "حفاضات أطفال", "تيشيرت رجالي", "فستان حريمي", "كوتشي", "ساعة ذكية",
  "عطر", "أكل قطط", "زيت طبخ", "دمبل", "إكسسوارات سيارة", "لعبة أطفال",
];
const fmt = n => Number(n).toLocaleString("en-US",
  { minimumFractionDigits: Number(n) % 1 ? 2 : 0, maximumFractionDigits: 2 });
function nowCairo() {
  return new Date().toLocaleString("sv-SE", { timeZone: "Africa/Cairo" }).slice(0, 16);
}
// Keyword operators, minimal: + links terms, / alternatives, comma = separate
// searches, -term excludes results whose context contains the term.
function parseKeywordSpecs(keywords) {
  const specs = [];
  for (const kw of keywords || []) {
    for (const part of String(kw).split(/[,،]/)) {
      const exclude = [];
      const words = [];
      for (const tok of part.replace(/\+/g, " ").split(/\s+/)) {
        if (!tok) continue;
        if (tok.startsWith("-") && tok.length > 1) exclude.push(tok.slice(1).toLowerCase());
        else words.push(tok.replace(/\//g, " "));
      }
      const term = words.join(" ").replace(/\s+/g, " ").trim();
      if (term) specs.push({ term, exclude });
    }
  }
  return specs;
}
function radarTerms(u) {
  if (u.keywords && u.keywords.length) return parseKeywordSpecs(u.keywords);
  return (u.categories || []).map(i => ({ term: CATEGORY_QUERIES[i], exclude: [] })).filter(s => s.term);
}
// Sweep cap is 24 stores/invocation (subrequest budget). Keep the core
// stores always, rotate the rest hourly so stores past position 24
// (the expansion batches toward 83) actually get swept over time.
function rotateSweep(entries, cap = 24) {
  if (entries.length <= cap) return entries;
  const core = entries.slice(0, 12), rest = entries.slice(12);
  const slots = cap - core.length;
  const off = (Math.floor(Date.now() / 3600000) * slots) % rest.length;
  return [...core, ...rest.slice(off, off + slots), ...rest.slice(0, Math.max(0, slots - (rest.length - off)))];
}
async function healthyStores(env) {
  try {
    const h = JSON.parse(await env.DATA.get("health:stores")) || {};
    return new Set(Object.entries(h).filter(([, v]) => v.status === "ok").map(([k]) => k));
  } catch { return null; }
}
async function searchTerm(env, spec, u = null, onBatch = null) {
  const tokens = modelTokens(spec.term);
  const healthy = await healthyStores(env);
  const entries = rotateSweep(STORE_SEARCH
    .filter(([store]) => !healthy || healthy.has(store) || BLOCKED_STORES.includes(store))
    .filter(([store]) => !u || !(u.storesOff || []).includes(store)));
  const found = await sweepStores(entries, async (entry) => {
    const [store, make] = entry;
    const page = BLOCKED_STORES.includes(store) ? null : await fetchStorePage(env, entry, spec.term);
    const price = searchPrice(page, tokens.length ? tokens : [spec.term.toLowerCase()], spec.exclude)
      || await blockedStorePrice(env, store, spec.term, tokens);
    return price ? { store, price, url: make(spec.term) } : null;
  }, onBatch);
  return filterOutlierOffers(found).offers;
}
function parseQuiet(quiet) {
  const m = String(quiet || "").trim().match(/^(\d{1,2})\s*-\s*(\d{1,2})$/);
  if (!m) return null;
  const start = +m[1], end = +m[2];
  if (start > 23 || end > 23) return null;
  return { start, end };
}
function cairoHour(date = new Date()) {
  return parseInt(new Intl.DateTimeFormat("en-GB", { timeZone: "Africa/Cairo", hour: "numeric", hour12: false }).format(date), 10) % 24;
}
function isQuiet(quiet, date = new Date()) {
  const q = parseQuiet(quiet);
  if (!q || q.start === q.end) return false;
  const h = cairoHour(date);
  return q.start < q.end ? (h >= q.start && h < q.end) : (h >= q.start || h < q.end);
}
// One alert per product: after alerting, stay silent until the condition
// fully clears (price back above target/threshold, or out of stock again),
// which re-arms the next alert. Quiet hours are handled by the scheduler
// skipping the user entirely, so no alert is consumed during quiet hours.
function alertDecision(item, price, kind) {
  if (!kind) return false;
  return !item.lastAlertKind;
}
function rearmAlert(item, kind) {
  if (!kind) { item.lastAlertKind = null; item.lastAlertPrice = null; }
}
function applyPrice(it, p) {
  it.lastCheckedAt = Date.now();
  if (!p) return;
  if (p.title && (!it.title || /^منتج .+ \(.+\)$/.test(it.title))) it.title = p.title;
  for (const k of ["image", "rating", "reviewCount", "seller", "express", "prime", "used", "condition", "oldPrice", "bankDiscounts"]) {
    if (p[k]) it[k] = p[k];
  }
  if (p.price) {
    if (!it.addedPrice) it.addedPrice = p.price;
    it.prevPrice = it.price || null;
    it.price = p.price;
    it.low = it.low ? Math.min(it.low, p.price) : p.price;
    it.high = it.high ? Math.max(it.high, p.price) : p.price;
    it.history = [...(it.history || []), { at: nowCairo(), price: p.price }].slice(-50);
  }
  it.outOfStock = p.outOfStock;
}
function trackerDeepLink(url) {
  const amz = String(url || "").match(/\/(?:dp|gp\/product)\/([A-Z0-9]{10})/i);
  if (amz) return `https://t.me/Tracker_safaqatak_bot?start=amz_${amz[1].toUpperCase()}`;
  const noon = String(url || "").match(/noon\.com\/[^?#]*\/([A-Z]{1,3}\d{6,}[A-Z]?)\/p\//i);
  if (noon) return `https://t.me/Tracker_safaqatak_bot?start=noon_${noon[1].toUpperCase()}`;
  return "https://t.me/Tracker_safaqatak_bot";
}


// ---------------- proxy-0.7.0: real filters, discovery, chart ----------------
function passesFilters(u, product) {
  const f = u.filters || {};
  const pct = discountPct(product);
  if (f.bypass70 && pct >= 70) return { ok: true };
  if (u.maxPrice && product.price && product.price > u.maxPrice)
    return { ok: false, reason: `فوق أقصى سعر حددته (${fmt(u.maxPrice)} ج.م)` };
  if (u.minSaving && product.oldPrice && product.price && (product.oldPrice - product.price) < u.minSaving)
    return { ok: false, reason: `التوفير أقل من ${fmt(u.minSaving)} ج.م` };
  if (u.minRating && (!product.rating || product.rating < u.minRating))
    return { ok: false, reason: `التقييم أقل من ${u.minRating} ⭐` };
  if (f.instock && product.outOfStock)
    return { ok: false, reason: "غير متوفر وفلتر المتوفر فقط شغال" };
  if (f.prime && !product.prime && !product.express)
    return { ok: false, reason: "مش Prime/Express" };
  if (product.used && !f.used)
    return { ok: false, reason: "مستعمل/Resale وفلتر المستعمل مقفول" };
  if (f.trusted) {
    const seller = (product.seller || "").toLowerCase();
    const trusted = product.express || product.prime
      || /amazon|noon|official|رسمي|أمازون|نون/.test(seller)
      || seller === (product.store || "").toLowerCase();
    if (!trusted) return { ok: false, reason: "البائع مش موثوق حسب فلترك" };
  }
  if ((u.storesOff || []).includes(product.store))
    return { ok: false, reason: `متجر ${product.store} مقفول في فلاترك` };
  // Sizes: only when the title itself carries a size and none is the user's.
  if ((u.sizes || []).length && product.title) {
    const found = SIZES.filter(sz => new RegExp(`(^|[^A-Z0-9])${sz}([^A-Z0-9]|$)`, "i").test(product.title));
    const mine = (u.sizes || []).map(i => SIZES[i]);
    if (found.length && !found.some(sz => mine.includes(sz)))
      return { ok: false, reason: `المقاس (${found.join("/")}) مش من مقاساتك` };
  }
  return { ok: true };
}
// Real deal discovery for a category/keyword: candidates with a proven
// struck-through price from Amazon search, re-verified on the product page
// with a cross-store comparison before any card is sent.
async function discoverDeal(env, u, spec) {
  const sources = [];
  if (!(u.storesOff || []).includes("أمازون مصر"))
    sources.push({ make: STORE_SEARCH[0][1], extract: extractAmazonSearchCandidates });
  if (!(u.storesOff || []).includes("نون مصر"))
    sources.push({ make: STORE_SEARCH[1][1], extract: extractNoonSearchCandidates });
  let filteredReason = null;
  for (const source of sources) {
    const html = await fetchPage(env, source.make(spec.term));
    const candidates = source.extract(html)
      .filter(c => c.pct >= (u.discount || 0))
      .filter(c => !u.maxPrice || c.price <= u.maxPrice)
      .filter(c => !u.minSaving || (c.oldPrice - c.price) >= u.minSaving)
      .filter(c => !(spec.exclude || []).some(x => normalizeText(c.title).includes(normalizeText(x))))
      .filter(c => !(u.ignored || []).some(t => normalizeText(c.title) === normalizeText(t)));
    for (const cand of candidates.slice(0, 3)) {
      const seen = (u.seenDeals || {})[`deal:${cand.asin}`];
      if (seen && Date.now() - seen.at < 7 * 86400000 && cand.price > seen.price * 0.97) continue;
      const { product, offers, excluded, unusableTitle } =
        await compareProduct(env, cand.url, { storesOff: u.storesOff, maxStores: 12 });
      if (unusableTitle || !product || !product.price) continue;
      if (Math.abs(product.price - cand.price) / cand.price > 0.25) continue;
      // The search page's struck-through price is proven evidence when the
      // product page itself does not expose an old price.
      if (!product.oldPrice && cand.oldPrice > product.price) product.oldPrice = cand.oldPrice;
      if (!product.image && cand.image) product.image = cand.image;
      if (discountPct(product) < (u.discount || 0)) { filteredReason = `الخصم المتأكد منه أقل من ${u.discount}%`; continue; }
      const pass = passesFilters(u, product);
      if (!pass.ok) { filteredReason = pass.reason; continue; }
      return { status: "deal", product, offers, excluded, asin: cand.asin };
    }
  }
  return { status: filteredReason ? "filtered" : "none", reason: filteredReason };
}
function historyChart(it) {
  const hist = (it.history || []).filter(h => h.price);
  if (!hist.length) return "لسه مفيش فحوص مسجلة.";
  const prices = hist.map(h => h.price);
  const min = Math.min(...prices), max = Math.max(...prices);
  const avg = Math.round(prices.reduce((a, b) => a + b, 0) / prices.length);
  const blocks = "▁▂▃▄▅▆▇█";
  const spark = hist.slice(-30).map(h =>
    blocks[max === min ? 3 : Math.round((h.price - min) / (max - min) * 7)]).join("");
  const bars = hist.slice(-10).map(h => {
    const n = max === min ? 10 : Math.max(1, Math.round((h.price - min) / (max - min) * 14) + 1);
    return `${h.at.slice(5)} ${"█".repeat(n)} ${fmt(h.price)}`;
  }).join("\n");
  const first = prices[0], last = prices[prices.length - 1];
  const change = first !== last
    ? `\nالتغير من أول قراءة: ${last < first ? "نزل" : "زاد"} ${Math.abs(Math.round((1 - last / first) * 100))}% (${fmt(first)} ← ${fmt(last)} ج.م)` : "";
  return `📈 سجل ${it.title || it.url}\nاتضاف: ${it.addedAt}\nالحالي: ${it.price ? fmt(it.price) + " ج.م" : "لسه هيتفحص"}\nأقل سعر: ${fmt(min)} ج.م — أعلى سعر: ${fmt(max)} ج.م\nالمتوسط (${hist.length} فحص): ${fmt(avg)} ج.م${change}\n\n${spark}\n${bars}`;
}
function canonicalRef(url) {
  const amz = String(url || "").match(/\/(?:dp|gp\/product)\/([A-Z0-9]{10})/i);
  if (amz) return `amz_${amz[1].toUpperCase()}`;
  const noon = String(url || "").match(/noon\.com\/[^?#]*\/([A-Z]{1,3}\d{6,}[A-Z]?)\/p\//i);
  if (noon) return `noon_${noon[1].toUpperCase()}`;
  return `url_${hashKey(String(url || "").split(/[?#]/)[0])}`;
}


function extractNoonSearchCandidates(html) {
  if (!html) return [];
  const out = [];
  const seen = new Set();
  const re = /_sellingPrice_[^"]*"[^>]*>[\s\S]{0,300}?_amount_[^"]*">([\d,]+)<\/strong>[\s\S]{0,600}?_oldPrice_[^"]*">([\d,]+)</g;
  let m;
  while ((m = re.exec(html)) !== null) {
    const price = parsePrice(m[1]), oldPrice = parsePrice(m[2]);
    if (!price || !oldPrice || oldPrice <= price) continue;
    const pct = Math.round((1 - price / oldPrice) * 100);
    if (pct < 5) continue;
    const before = html.slice(Math.max(0, m.index - 8000), m.index);
    const urls = [...before.matchAll(/href=["']([^"']*\/([A-Z]\d{8}V)\/p\/[^"']*)["']/g)];
    if (!urls.length) continue;
    const last = urls[urls.length - 1];
    const sku = last[2];
    if (seen.has(sku)) continue;
    seen.add(sku);
    const alts = [...before.matchAll(/<img[^>]+alt=["']([^"']{10,300})["']/g)];
    const title = alts.length ? cleanTitle(alts[alts.length - 1][1]) : null;
    if (!isUsableTitle(title)) continue;
    const imgs = [...before.matchAll(/src=["'](https:\/\/f\.nooncdn\.com[^"']+)["']/g)];
    out.push({ asin: sku, title, price, oldPrice, pct,
      image: validImage(imgs.length ? imgs[imgs.length - 1][1] : null),
      url: `https://www.noon.com/egypt-ar/x/${sku}/p/` });
  }
  return out.sort((a, b) => b.pct - a.pct);
}

// ---------------- Handlers ----------------
async function send(token, chatId, screen, extra = {}) {
  return tg(token, "sendMessage", { chat_id: chatId, text: screen.text, reply_markup: screen.reply_markup, ...extra });
}
async function edit(token, chatId, msgId, screen) {
  const r = await tg(token, "editMessageText", { chat_id: chatId, message_id: msgId, text: screen.text, reply_markup: screen.reply_markup });
  if (r.ok) return;
  // Photo cards carry their text as a caption instead.
  const c = await tg(token, "editMessageCaption", { chat_id: chatId, message_id: msgId, caption: screen.text, reply_markup: screen.reply_markup });
  if (!c.ok) await send(token, chatId, screen);
}

async function radarCallback(env, token, cq, u, uid) {
  const chatId = cq.message.chat.id, msgId = cq.message.message_id, d = cq.data;
  const show = s => edit(token, chatId, msgId, s);
  if (d === "r:panel") return show(radarPanel(u));
  if (d === "r:adv") { u.advanced = !u.advanced; return show(radarPanel(u)); }
  if (d === "r:lang") { u.lang = u.lang === "ar" ? "en" : "ar"; return show(radarPanel(u)); }
  if (d === "r:auto") { u.auto = !u.auto; return show(radarPanel(u)); }
  if (d === "r:cats") return show(catsScreen(u, "r:"));
  if (d === "r:discount") return show(discountScreen(u));
  if (d === "r:kw") return show(keywordsScreen(u));
  if (d === "r:timer") return show(timerScreen(u));
  if (d === "r:filters") return show(filtersScreen(u));
  if (d === "r:mydata") return show(myDataScreen(u));
  if (d.startsWith("r:cat:")) { const i = +d.slice(6); u.categories = u.categories.includes(i) ? u.categories.filter(x => x !== i) : [...u.categories, i]; return show(catsScreen(u, "r:")); }
  if (d === "r:catall") { u.categories = CATEGORIES.map((_, i) => i); return show(catsScreen(u, "r:")); }
  if (d === "r:catnone") { u.categories = []; return show(catsScreen(u, "r:")); }
  if (d.startsWith("r:disc:")) {
    const v = d.slice(7);
    if (v === "custom") { u.awaiting = "discount"; return send(token, chatId, { text: "ابعت أقل نسبة خصم كرقم من 1 إلى 95، مثال: 35" }); }
    u.discount = +v; return show(discountScreen(u));
  }
  if (d === "r:kwadd") { u.awaiting = "keyword"; return send(token, chatId, { text: "ابعت الكلمة أو الصيغة، مثال: Anker+سماعات -سلكية" }); }
  if (d === "r:kwclear") { u.keywords = []; return show(keywordsScreen(u)); }
  if (d.startsWith("r:timer:")) { u.timer = d.slice(8); u.auto = u.timer !== "off"; return show(timerScreen(u)); }
  if (d === "r:turbo") { u.turbo = !u.turbo; return show(timerScreen(u)); }
  if (d === "r:scancancel") {
    await cancelJob(env, uid);
    if (env.DATA) await env.DATA.put(`cancel:radar:${uid}`, String(Date.now()), { expirationTtl: 300 });
    return send(token, chatId, { text: "⏹️ هيتلغي الفحص عند أول نقطة توقف." });
  }
  if (d === "r:quiet") { u.awaiting = "quiet"; return send(token, chatId, { text: "ابعت ساعات الهدوء بصيغة 23-8 (من 11 بالليل لـ8 الصبح)، أو ابعت «إلغاء» لمسحها." }); }
  if (d === "r:detailed") { u.filters.detailed = !u.filters.detailed; return show(timerScreen(u)); }
  if (d.startsWith("r:f:")) { const k = d.slice(4); u.filters[k] = !u.filters[k]; return show(filtersScreen(u)); }
  if (d === "r:stores") return show(storesScreen(u));
  if (d.startsWith("r:store:")) {
    const name = STORE_SEARCH[+d.slice(8)]?.[0];
    if (name) u.storesOff = (u.storesOff || []).includes(name)
      ? u.storesOff.filter(x => x !== name) : [...(u.storesOff || []), name];
    return show(storesScreen(u));
  }
  if (d === "r:rating") {
    const steps = [0, 3.5, 4, 4.5];
    u.minRating = steps[(steps.indexOf(u.minRating || 0) + 1) % steps.length];
    return show(filtersScreen(u));
  }
  if (d === "r:minsaving") { u.awaiting = "minsaving"; return send(token, chatId, { text: "ابعت أقل توفير بالجنيه، مثال: 200 (0 لإلغاء الحد)" }); }
  if (d === "r:maxprice") { u.awaiting = "maxprice"; return send(token, chatId, { text: "ابعت أقصى سعر بالجنيه، مثال: 5000 (0 لإلغاء الحد)" }); }
  if (d === "r:ignored") return send(token, chatId, { text: u.ignored.length ? `🚫 المتجاهل:\n${u.ignored.join("\n")}` : "قائمة التجاهل فاضية." });
  if (d.startsWith("r:bank:")) { const i = +d.slice(7); u.banks = u.banks.includes(i) ? u.banks.filter(x => x !== i) : [...u.banks, i]; return show(myDataScreen(u)); }
  if (d.startsWith("r:size:")) { const i = +d.slice(7); u.sizes = u.sizes.includes(i) ? u.sizes.filter(x => x !== i) : [...u.sizes, i]; return show(myDataScreen(u)); }
  if (d === "r:stats") return send(token, chatId, radarStatsMsg(u));
  if (d.startsWith("r:ignore:")) {
    const key = d.slice(9);
    const known = (u.ignoredCards || {})[key];
    if (known && !u.ignored.includes(known)) u.ignored.push(known);
    if (u.ignoredCards) delete u.ignoredCards[key];
    return send(token, chatId, { text: `🚫 اتجاهل${known ? `: ${known}` : ""}\nمش هيوصلك تاني في عروض الرادار. قائمة التجاهل في الفلاتر والجودة.` });
  }
  if (d === "r:link") { u.awaiting = "links"; return send(token, chatId, { text: "🔗 ابعت من رابط لحد 15 رابط منتج، كل رابط في سطر، وأنا أقارن الأسعار بين المتاجر." }); }
  if (d === "r:scan") return radarScan(env, token, chatId, u, uid);
  if (d.startsWith("r:lang:")) { u.lang = d.slice(7); u.langChosen = true; return show(onboarding(u)); }
  if (d === "r:customize") { u.step = 0; return show(onboarding(u)); }
  // onboarding
  if (d.startsWith("r:ob:cat:")) { const i = +d.slice(9); u.categories = u.categories.includes(i) ? u.categories.filter(x => x !== i) : [...u.categories, i]; return show(onboarding(u)); }
  if (d === "r:ob:catall") { u.categories = CATEGORIES.map((_, i) => i); return show(onboarding(u)); }
  if (d === "r:ob:catnone") { u.categories = []; return show(onboarding(u)); }
  if (d === "r:ob2") { u.step = 1; return show(onboarding(u)); }
  if (d.startsWith("r:obmode:")) { u.auto = d.endsWith("auto"); return show(onboarding(u)); }
  if (d.startsWith("r:obdisc:")) { u.discount = +d.slice(9); return show(onboarding(u)); }
  if (d === "r:ob3") { u.step = 2; return show(onboarding(u)); }
  if (d.startsWith("r:obbank:")) { const i = +d.slice(9); u.banks = u.banks.includes(i) ? u.banks.filter(x => x !== i) : [...u.banks, i]; return show(onboarding(u)); }
  if (d.startsWith("r:obsize:")) { const i = +d.slice(9); u.sizes = u.sizes.includes(i) ? u.sizes.filter(x => x !== i) : [...u.sizes, i]; return show(onboarding(u)); }
  if (d === "r:obdone") {
    u.onboarded = true; u.step = 0;
    await send(token, chatId, { text: "✅ الإعداد خلص. ابعت رابط منتج لمقارنة سعره، أو افحص العروض من القائمة تحت.", reply_markup: radarKeyboard() });
    return show(radarPanel(u));
  }
}

function radarStats(u) {
  const last = u.lastScanAt ? `${new Date(u.lastScanAt).toLocaleTimeString("en-US", { timeZone: "Africa/Cairo", hour: "numeric", minute: "2-digit" })} Cairo (${(u.lastScanType || "manual").toUpperCase()})` : "لسه مفيش";
  return `إحصائيات التوفير الخاصة بك (Waffarly Radar)\nالصفقات الموثقة التي وصلتك: ${u.sent} صفقة\nإجمالي التوفير المحتمل: ${fmt(u.savedTotal || 0)} ج.م\nالأقسام المفعّلة: ${(u.categories || []).length} | الكلمات: ${(u.keywords || []).length}\nمنتجات متجاهلة: ${(u.ignored || []).length} (تُمسح عند /reset)\nآخر فحص: ${last}`;
}
function radarStatsMsg(u) {
  return { text: radarStats(u), reply_markup: { inline_keyboard: [[btn("فحص العروض الآن", "r:scan"), btn("لوحة تحكم الرادار", "r:panel")]] } };
}
async function radarScan(env, token, chatId, u, uid = null, opts = {}) {
  const scanStart = Date.now();
  subreqReset(44);
  const specs = radarTerms(u).slice(0, u.turbo ? 3 : 2);
  if (!specs.length) {
    return send(token, chatId, { text: "🔍 لسه مخترتش أقسام ولا كلمات. افتح لوحة التحكم واختار قسم أو ضيف كلمة بحث، وبعدين افحص تاني." });
  }
  if (!opts.inline && env.STATE && uid) {
    const progress = await send(token, chatId, { text: `تم العثور على ${specs.length} منتج مرشح — جاري التحقق (0/${specs.length}) عبر المتاجر المصرية...\n(قد تستغرق العملية حتى حوالي 10 دقيقة كحد أقصى — يمكنك إلغاء الفحص في أي وقت من الزر بالأسفل)`,
      reply_markup: { inline_keyboard: [[btn("إلغاء الفحص", "r:scancancel")]] } });
    const ok = await startJob(env, uid, { type: "scan", chatId, uid, u, specs, idx: 0,
      stage: "discover", sentNow: 0, progressId: progress?.result?.message_id || null,
      startedAt: Date.now() });
    if (ok) return progress;
    await send(token, chatId, { text: "⚠️ مقدرتش أسجل مهمة الفحص، هفحص مباشرة دلوقتي." });
  }
  const storesOn = STORE_SEARCH.length - (u.storesOff || []).length;
  const progress = await send(token, chatId, { text: `🔍 بفحص دلوقتي${u.turbo ? " ⚡ تيربو" : ""}: ${specs.map(x => `«${x.term}»`).join(" و")} في ${storesOn} متاجر...`,
    reply_markup: { inline_keyboard: [[btn("إلغاء الفحص", "r:scancancel")]] } });
  const progressId = progress?.result?.message_id;
  const setProgress = async (txt) => {
    if (progressId) { try { await edit(token, chatId, progressId, { text: txt,
      reply_markup: { inline_keyboard: [[btn("إلغاء الفحص", "r:scancancel")]] } }); } catch {} }
  };
  let sentNow = 0, remaining = specs.length, cancelled = false, scanError = null;
  try {
    for (const spec of specs) {
      if (uid && env.DATA) {
        const cancelAt = Number(await env.DATA.get(`cancel:radar:${uid}`)) || 0;
        if (cancelAt > scanStart) { cancelled = true; break; }
      }
      await setProgress(`🔍 بفحص «${spec.term}»... (طلبات متبقية: ${subreqLeft()})`);
      const onBatch = async (done, total) =>
        setProgress(`🔍 بفحص «${spec.term}»: ${done}/${total} متجر...`);
      // 1) Real deal card: proven discount, verified on the product page.
      const found = await discoverDeal(env, u, spec);
      if (found.status === "deal") {
        const { product, offers, excluded, asin } = found;
        const ignoreKey = hashKey(product.url + "|" + product.title);
        u.ignoredCards = u.ignoredCards || {};
        u.ignoredCards[ignoreKey] = product.title;
        const r = await sendDealCard(token, chatId, product, offers,
          { detailed: u.filters.detailed, excluded, ignoreKey, note: `🛰️ من فحص «${spec.term}»` });
        if (r && r.ok) {
          sentNow++;
          u.seenDeals = u.seenDeals || {};
          u.seenDeals[`deal:${asin}`] = { price: product.price, at: Date.now() };
          if (product.oldPrice > product.price) u.savedTotal += product.oldPrice - product.price;
        }
        remaining--;
        continue;
      }
      if (found.status === "filtered") {
        await send(token, chatId, { text: `🔍 «${spec.term}»: لقيت عروض بس بره فلاترك (${found.reason}). عدّل الفلاتر من لوحة التحكم لو عايزها توصلك.` });
        remaining--;
        continue;
      }
      // 2) Fallback: cheapest price for the term across enabled stores,
      // swept in batches of 8 with progress updates.
      const prices = subreqLeft() > 4 ? await searchTerm(env, spec, u, onBatch) : [];
      if (!prices.length) {
        await send(token, chatId, { text: `🔍 «${spec.term}»: الفحص فشل — مصدر الأسعار مش متاح حاليًا، جرّب بعد شوية` });
        remaining--;
        continue;
      }
      const cheapest = prices[0];
      if (u.maxPrice && cheapest.price > u.maxPrice) {
        await send(token, chatId, { text: `🔍 «${spec.term}»: أرخص سعر لقيناه ${fmt(cheapest.price)} ج.م في ${cheapest.store}، وده فوق أقصى سعر حددته (${fmt(u.maxPrice)} ج.م).` });
        remaining--;
        continue;
      }
      const lines = prices.map((f, i) => `${i + 1}. ${storeLink(f)} — ${fmt(f.price)} ج.م`);
      const r = await send(token, chatId, {
        text: `🛰️ أرخص سعر لقيناه لـ«${escHtml(spec.term)}»: ${fmt(cheapest.price)} ج.م في ${storeLink(cheapest)}

الأسعار اللي لقيناها:
${lines.join("\n")}

السعر وقت الفحص — ممكن يختلف في المتجر حسب حسابك وموقعك.`,
        reply_markup: { inline_keyboard: [[{ text: "🛒 فتح نتائج الأرخص", url: cheapest.url }]] },
      });
      if (r && r.ok) sentNow++;
      remaining--;
    }
  } catch (e) {
    scanError = String(e && e.message || e).slice(0, 200);
  } finally {
    u.sent += sentNow;
    u.lastScan = nowCairo();
    u.lastScanType = "فحص عروض /scan";
    if (uid) { try { await save(env, "radar", uid, u); } catch {} }
    const endText = cancelled
      ? `⏹️ اتلغى الفحص. بعتلك ${sentNow} نتيجة قبل الإلغاء، وفضل ${remaining} مرشح ما اتفحصش.`
      : scanError
        ? `⚠️ الفحص وقف بخطأ: ${scanError}
بعتلك ${sentNow} نتيجة، وفضل ${remaining} مرشح ما اتفحصش. جرّب /scan تاني.`
        : `خلص الفحص ✅ بعتلك ${sentNow} نتيجة، وفضل ${remaining} مرشح ما اتفحصش.`;
    await send(token, chatId, { text: endText });
  }
}

async function trackerCallback(env, token, cq, u) {
  const chatId = cq.message.chat.id, msgId = cq.message.message_id, d = cq.data;
  const show = s => edit(token, chatId, msgId, s);
  if (d.startsWith("t:oblang:")) { u.lang = d.slice(9); u.langChosen = true; return show(trackerModeScreen(u)); }
  if (d.startsWith("t:obmode:")) {
    u.advanced = d.endsWith("advanced"); u.onboarded = true;
    await send(token, chatId, { text: u.lang === "en"
      ? "✅ Setup done. Send an Amazon.eg or Noon product link and I will track it."
      : "✅ الإعداد خلص. ابعت رابط منتج من أمازون مصر أو نون مصر وأنا أتابعه وأنبهك عند نزول سعره أو رجوعه للمخزون.",
      reply_markup: trackerKeyboard() });
    if (u.pendingStart) {
      const payload = u.pendingStart; u.pendingStart = null;
      const store = payload.startsWith("amz_") ? "أمازون مصر" : "نون مصر";
      const id = payload.slice(payload.indexOf("_") + 1);
      if (!u.items.some(it => it.ref === payload))
        u.items.push({ ref: payload, store, title: `منتج ${store} (${id})`, url: payload.startsWith("amz_") ? `https://www.amazon.eg/dp/${id}` : `https://www.noon.com/egypt-ar/${id}/p/`, percent: u.percent, restock: true, paused: false, addedAt: new Date().toISOString().slice(0, 10) });
      const it = u.items.find(x => x.ref === payload);
      if (it && !it.price && (env.BOT_PROXY || env.SCRAPE_DO_TOKEN))
        applyPrice(it, extractProduct(await fetchPage(env, it.url), it.url));
      if (it) await sendAddCard(token, chatId, it, u.items.indexOf(it));
    }
    return show(trackerPanel(u));
  }
  if (d === "t:panel") return show(trackerPanel(u));
  if (d === "t:adv") { u.advanced = !u.advanced; return show(trackerPanel(u)); }
  if (d === "t:pauseall") { u.pausedAll = !u.pausedAll; return show(trackerPanel(u)); }
  if (d === "t:detailed") { u.detailed = !u.detailed; return show(trackerPanel(u)); }
  if (d === "t:lang") { u.lang = u.lang === "ar" ? "en" : "ar"; return show(trackerPanel(u)); }
  if (d === "t:add") { u.awaiting = "addlinks"; return send(token, chatId, { text: "➕ ابعت رابط منتج من أمازون مصر أو نون مصر، وتقدر تبعت لحد 10 روابط مرة واحدة، كل رابط في سطر." }); }
  if (d === "t:list") {
    if (!u.items.length) return send(token, chatId, { text: "📦 لسه مفيش منتجات متتبعة. دوس «إضافة منتج» وابعت رابط." });
    for (let i = 0; i < u.items.length; i++) await sendItemCard(token, chatId, u.items[i], i);
    return;
  }
  if (d === "t:check") {
    u.checks++;
    if (!env.SCRAPE_DO_TOKEN && !env.BOT_PROXY) return send(token, chatId, { text: "⚠️ مصدر جلب الأسعار لسه مش مربوط. ضيف سر SCRAPE_DO_TOKEN في إعدادات الـWorker وأنا أكمل." });
    await send(token, chatId, { text: `🔄 بفحص ${u.items.length} منتج دلوقتي...` });
    for (const it of u.items) {
      const html = await fetchPage(env, it.url);
      applyPrice(it, extractProduct(html, it.url));
    }
    if (!u.items.length) return send(token, chatId, { text: "خلص الفحص ✅ لسه مفيش منتجات متتبعة." });
    for (let i = 0; i < u.items.length; i++) await sendItemCard(token, chatId, u.items[i], i);
    return;
  }
  if (d === "t:percent") {
    const kb = rows([3, 5, 10, 15, 20, 30].map(v => btn(`${u.percent === v ? "✅" : ""} ${v}%`, `t:pctall:${v}`)), 3);
    kb.push([btn("⬅️ رجوع", "t:panel")]);
    return show({ text: `📉 نسبة النزول الافتراضية للتنبيه: ${u.percent}%`, reply_markup: { inline_keyboard: kb } });
  }
  if (d.startsWith("t:pctall:")) { u.percent = +d.slice(9); return show(trackerPanel(u)); }
  if (d === "t:quiet") { u.awaiting = "quiet"; return send(token, chatId, { text: "ابعت ساعات الهدوء بصيغة 23-8، أو «إلغاء» لمسحها." }); }
  if (d === "t:stats") return send(token, chatId, { text: `📊 إحصائياتي\nمنتجات متتبعة: ${u.items.length}\nمشتريات: ${u.purchases.length}\nفحوص يدوية: ${u.checks}` });
  if (d === "t:purchases") return send(token, chatId, { text: u.purchases.length ? `🛍️ مشترياتي:\n${u.purchases.map(p => `• ${p.title || p.url}`).join("\n")}` : "لسه مفيش مشتريات متعلمة." });
  if (d === "t:clear") return show({ text: "🗑️ متأكد إنك عايز تمسح كل المنتجات المتتبعة؟", reply_markup: { inline_keyboard: [[btn("✅ أيوه، امسح الكل", "t:clear:yes"), btn("⬅️ رجوع", "t:panel")]] } });
  if (d === "t:clear:yes") { u.items = []; return show(trackerPanel(u)); }
  const m = d.match(/^t:(target|pct|restock|hist|pause|bought|del|refresh|alert):(\d+)$/);
  if (m) {
    const [, action, idx] = m; const i = +idx; const it = u.items[i];
    if (!it) return send(token, chatId, { text: "المنتج ده مش موجود خلاص." });
    if (action === "refresh") {
      const before = it.price || null;
      await send(token, chatId, { text: `🔄 بحدّث سعر «${it.title || it.url}» دلوقتي...` });
      const html = await fetchPage(env, it.url);
      const prod = extractProduct(html, it.url);
      if (!prod || !prod.price) return send(token, chatId, { text: `⚠️ تحديث السعر فشل — مصدر الأسعار مش متاح حاليًا، جرّب بعد شوية.${before ? ` آخر سعر معروف: ${fmt(before)} ج.م` : ""}` });
      applyPrice(it, prod);
      const diff = before && before !== it.price
        ? `\n${it.price < before ? "📉 نزل" : "📈 زاد"} من ${fmt(before)} لـ${fmt(it.price)} ج.م`
        : before ? `\nالسعر زي ما هو: ${fmt(it.price)} ج.م` : "";
      await send(token, chatId, { text: `✅ اتحدّث السعر وقت الفحص.${diff}` });
      return sendItemCard(token, chatId, it, i);
    }
    if (action === "target") { u.awaiting = `target:${i}`; return send(token, chatId, { text: "🎯 ابعت السعر المستهدف بالجنيه، مثال: 4500" }); }
    if (action === "pct") { u.awaiting = `pct:${i}`; return send(token, chatId, { text: "📉 ابعت نسبة النزول اللي تنبهك، مثال: 10" }); }
    if (action === "restock") { it.restock = !it.restock; return show(itemCard(it, i)); }
    if (action === "pause") { it.paused = !it.paused; return show(itemCard(it, i)); }
    if (action === "hist") {
      return send(token, chatId, { text: historyChart(it) });
    }
    if (action === "bought") { u.purchases.push(it); u.items.splice(i, 1); return send(token, chatId, { text: `🛍️ اتعلم كمشترى واتنقل لمشترياتك. فاضل ${u.items.length} منتج متتبع.` }); }
    if (action === "alert") { const it=u.items[i]; return send(token, chatId, { text: `ضبط التنبيه\n${escHtml(it.title||it.url)}`, reply_markup: { inline_keyboard: [[btn("سعر مستهدف", `t:target:${i}`), btn("نسبة خصم للمنتج", `t:pct:${i}`)],[btn(it.paused?"تشغيل":"إيقاف مؤقت", `t:pause:${i}`), btn(`إشعار التوفر: ${it.restock?"مفعل":"متوقف"}`, `t:restock:${i}`)],[btn("تحديث السعر", `t:refresh:${i}`), btn("رجوع", "t:list")]] } }); }
    if (action === "del") { u.items.splice(i, 1); return send(token, chatId, { text: "تم إيقاف متابعة هذا المنتج.", reply_markup: { inline_keyboard: [[btn("قائمتي", "t:list"), btn("لوحة التحكم", "t:panel")]] } }); }
  }
}

function parseLinks(text) { return (text.match(/https?:\/\/[^\s]+/g) || []).slice(0, 15); }
function storeOf(url) {
  if (/amazon\.eg|link\.amazon|amzn\.to/i.test(url)) return "أمازون مصر";
  if (/noon\.com/i.test(url)) return "نون مصر";
  if (/jumia/i.test(url)) return "جوميا";
  if (/btech/i.test(url)) return "بي تك";
  if (/carrefour/i.test(url)) return "كارفور";
  if (/2b\.com/i.test(url)) return "تو بي";
  if (/compuscience/i.test(url)) return "كمبيوساينس";
  if (/compumarts/i.test(url)) return "كمبيومارتس";
  return "متجر آخر";
}

async function handleMessage(kind, env, token, msg, u, uid) {
  const chatId = msg.chat.id;
  const text = (msg.text || "").trim();
  const reply = (t, kb) => tg(token, "sendMessage", { chat_id: chatId, text: t, ...(kb ? { reply_markup: kb } : {}) });
  const replyHtml = (t, kb) => tg(token, "sendMessage", { chat_id: chatId, text: t, parse_mode: "HTML", disable_web_page_preview: true, ...(kb ? { reply_markup: kb } : {}) });

  if (kind === "radar") {
    if (text.startsWith("/start")) {
      if (!u.onboarded && !u.langChosen) return send(token, chatId, { text: "🌐 اختار اللغة / Choose language",
        reply_markup: { inline_keyboard: [[btn("العربية 🇪🇬", "r:lang:ar"), btn("English", "r:lang:en")]] } });
      if (!u.onboarded) return send(token, chatId, onboarding(u));
      return send(token, chatId, { text: "أهلاً بعودتك لرادار وفرلي!\nإعداداتك المفضلة محفوظة كما هي — اختر كيف تحب تبدأ:", reply_markup: { inline_keyboard: [
        [btn("فتح لوحة التحكم", "r:panel"), btn("إعادة التخصيص خطوة بخطوة", "r:customize")]] } });
    }
    if (text === "/menu" || text === "🎛️ لوحة تحكم الرادار") return send(token, chatId, radarPanel(u));
    if (text === "/scan" || text === "🔍 فحص العروض الآن") return radarScan(env, token, chatId, u, uid);
    if (text.startsWith("/hunt")) {
      const parts = text.split(/\s+/).slice(1);
      const price = parts.pop();
      if (!parts.length || !/^\d+$/.test(price || "")) return reply("🎯 صيغة القناص: /hunt اسم المنتج أقصى_سعر\nمثال: /hunt سماعات بلوتوث 1000");
      const name = parts.join(" ");
      if (env.STATE) {
        const progress = await send(token, chatId, { text: `تم تفعيل القناص السريع بنجاح!\nالمنتج: ${name}\nأقصى سعر مستهدف: ${fmt(price)} ج.م\nجاري الفحص الآن بهذا السقف فقط — إعداداتك العامة لم تتغير.`,
          reply_markup: { inline_keyboard: [[btn("إلغاء الفحص", "r:scancancel")]] } });
        const entries = (await jobEntries(env, u, null, false));
        const ok = await startJob(env, uid, { type: "hunt", chatId, uid, u, name,
          maxPrice: +price, entries, cursor: 0, found: [], excludedNoTitle: 0,
          progressId: progress?.result?.message_id || null, startedAt: Date.now() });
        if (ok) return progress;
      }
      await reply(`تم تفعيل القناص السريع بنجاح!\nالمنتج: ${name}\nأقصى سعر مستهدف: ${fmt(price)} ج.م\nجاري الفحص الآن بهذا السقف فقط — إعداداتك العامة لم تتغير.`);
      let huntError = null, huntFound = [], excluded = 0;
      try {
        const tokens = modelTokens(name);
        let excludedNoTitle = 0;
        const entries = rotateSweep(STORE_SEARCH
          .filter(([store]) => !(u.storesOff || []).includes(store) && !BLOCKED_STORES.includes(store)));
        const found = await sweepStores(entries, async (entry) => {
          const [store, make] = entry;
          const page = await fetchStorePage(env, entry, name);
          const cands = extractHuntCandidates(page, make(name), name)
            .sort((a, b) => a.price - b.price);
          if (cands.length) return { store, ...cands[0] };
          if (page && searchPrice(page, tokens)) excludedNoTitle++;
          return null;
        });
        const filtered = filterOutlierOffers(found);
        huntFound = filtered.offers;
        excluded = excludedNoTitle + filtered.excluded;
      } catch (e) {
        huntError = String(e && e.message || e).slice(0, 200);
      }
      if (huntError) return reply(`⚠️ الصيد وقف بخطأ: ${huntError}\nجرّب /hunt تاني بعد شوية.`);
        await send("radar", job.chatId, { text: `لم نجد ${job.name} بسعر ≤ ${fmt(job.maxPrice)} ج.م حالياً.${excluded ? `\nℹ️ استبعدنا ${excluded} سعر عنوانه مش مطابق للموديل/السعة أو حجم عبوة مختلف.` : ""}` });
      const under = huntFound.filter(f => f.price <= +price);
      const lines = huntFound.slice(0, 8).map((f, i) =>
        `${i + 1}. ${escHtml(f.title)}\n   ${storeLink(f)} — ${f.price.toLocaleString("en-US")} ج.م\n   ${escHtml(f.url)}`);
      u.lastScanType = "قناص /hunt"; u.lastScan = nowCairo();
      try { await save(env, "radar", uid, u); } catch {}
      return replyHtml(`🎯 خلص الصيد ✅ نتائج «${escHtml(name)}» (عنوان مطابق للموديل):\n${lines.join("\n")}\n\n${under.length ? `✅ فيه ${under.length} نتيجة تحت سعرك المستهدف.` : "لسه مفيش نتيجة تحت سعرك المستهدف."}${excluded ? `\nℹ️ استبعدنا ${excluded} سعر عنوانه مش مطابق للموديل/السعة أو بعيد جدًا عن باقي الأسعار.` : ""}\n🕐 السعر وقت الفحص`);
    }
    if (text === "/stats") return send(token, chatId, radarStatsMsg(u));
    if (text === "/reset") { u.ignored = []; u.keywords = []; u.seenDeals = {}; u.ignoredCards = {}; return reply("♻️ اتمسح سجل التجاهل والكلمات وسجل العروض اللي وصلتك. إعداداتك التانية زي ما هي."); }
    if (text === "/default_settings") {
      Object.assign(u, { mode: "manual", auto: false, discount: 10, timer: "off", quiet: "", filters: { detailed: true, trusted: false, prime: false, used: false, now: false, bypass70: false }, minSaving: 0, maxPrice: 0 });
      return send(token, chatId, radarPanel(u));
    }
    if (text === "/cancel") { const was = u.awaiting; u.awaiting = null; await cancelJob(env, uid); return reply(was ? "اتلغى ✅" : "لا يوجد فحص قيد التشغيل حالياً."); }
    if (text === "/help") return reply(`«الدليل الشامل لاستخدام رادار وفرلي (Waffarly Radar)»

1. الوضع البسيط و الوضع المتقدم:
• الوضع البسيط : واجهة مختصرة وسهلة تضم أهم الأزرار الأساسية فقط (وتعرض لك تلقائياً أي فلتر خاص مفعل مثل سقف السعر أو البائع الرسمي).
• الوضع المتقدم : يفتح كافة أدوات التحكم (نطاق السعر والتوفير، عرض بيانات المنتج، موثوقية البائع، التقييم، برايم/إكسبريس، المؤقت التلقائي، إيقاف الرادار، وتغيير اللغة).

2. فحص رابط منتج وكشف السعر (بوصلة الأسعار — 83 متجر مصري):
• اضغط على فحص رابط منتج وكشف السعر (أو الصق من 1 إلى 15 رابط منتج مباشرة من أمازون أو نون أو أي من الـ 83 متجر وصيدلية مصرية مدعومة).
• يفحص البوت المنتج فوراً ويعرض لك قائمة بالمتاجر اللي لقيناها مرتبة من الأرخص للأغلى (مع توضيح لو المنتج غير متوفر في رابطك ومتاح في متجر آخر).

3. فحص العروض الآن و بطاقاتي البنكية:
• فحص العروض الآن: يبحث عن الصفقات الحية المطابقة لإعداداتك، ويمكنك إيقاف أي فحص جاري (يدوي أو تلقائي) بزر إلغاء الفحص أو أمر /cancel. الصفقات التي وصلتك تُخفى 7 أيام ولا تتكرر إلا إذا انخفض سعرها 3% إضافية.
• تجاهل هذا المنتج: زر أسفل كل صفقة لإخفاء منتج معين نهائياً — لن يظهر لك مجدداً أبداً في أي فحص إلا إذا قمت بعمل /reset.
• بطاقاتي البنكية (الوضع المتقدم ← بياناتي): حدد أسماء بنوكك أو محافظك ليحسب لك الرادار السعر بعد خصم البطاقة أو يعرض لك التقسيط بلا فوائد تلقائياً أسفل كل عرض مطابق.

4. شكل كارت العرض (مفصل / مختصر):
• من الوضع المتقدم يمكنك التبديل بين بيانات المنتج المفصلة (كافة تفاصيل البائع والتقييم ونطاق السوق) وبيانات المنتج المختصرة (عرض سريع من 4 سطور).

5. بوصلة الأسعار + كوبون الصفحة على أمازون + صفقات +70%:
• بوصلة الأسعار: يطابق الماركة والموديل والإصدار (Edition) واللون عبر 83 متجر وصيدلية مصرية.
• كوبون الصفحة على أمازون: عندما يعرض أمازون مصر مربع كوبون أخضر أسفل سعر المنتج مباشرة (مثل «وفر 10% بكوبون»)، يخصمه البوت تلقائياً ليحسب لك السعر الصافي الحقيقي (وهو منفصل تماماً عن أكواد البنوك).
• صفقات +70%: عند تفعيلها تتجاوز شروط التقييم والتوفير الأدنى لتنبيهك بالهبوطات السعرية النادرة فورًا.
• أمازون ناو (Amazon Now): خدمة التوصيل السريع من أمازون (15–25 دقيقة)؛ يرصد الرادار عروضها ويقارنها تلقائياً بأسعار أمازون العادي والمتاجر الأخرى لتختار الأرخص دائماً.

6. الأقسام (20 قسم) و الكلمات المخصصة والاستبعاد:
• اختر من بين 20 قسماً دقيقاً (موبايلات، كمبيوتر، ألعاب، أجهزة منزلية، صيدليات وفيتامينات، سوبرماركت، ملابس، أحذية، إلخ).
• أو أضف كلماتك المخصصة في الكلمات باستخدام + للمواصفات، / للبدائل، الفاصلة , للبحث المنفصل، وعلامة - قبل أي كلمة لاستبعادها (مثل: Centrum, -ممحاة, -eraser).

الأوامر السريعة:
• /menu — فتح لوحة تحكم الرادار.
• /scan — تشغيل فحص فوري للعروض.
• /hunt اسم المنتج أقصى_سعر — القناص السريع (مثل: /hunt Centrum 280) لفحص فوري مرة واحدة عن منتج تحت سعر محدد (مش تتبع مستمر).
• /stats — كارت إحصائيات التوفير الخاص بك (عدد الصفقات الموثقة وإجمالي التوفير المحتمل بالجنيه).
• /reset — مسح سجل العروض السابقة والمنتجات المتجاهلة لإعادة عرضها من جديد فوراً.
• /default_settings — إعادة ضبط إعداداتك الشخصية فقط إلى الإعدادات الافتراضية (دون التأثير على أي مستخدم آخر).
• /cancel — إلغاء أي فحص جاري (يدوي أو تلقائي) أو إلغاء الإدخال والعودة للوحة التحكم.

ملحوظة مهمة: دقة «بوصلة الأسعار» وميزة «فحص رابط منتج وكشف السعر» مش 100% وممكن تحتمل نسبة خطأ بسيطة بسبب اختلاف أسماء المنتجات بين المتاجر، وإحنا شغالين على تطويرها وتحسينها باستمرار مع الوقت.`);
    if (u.awaiting === "discount") { const v = parseInt(text); u.awaiting = null; if (v >= 1 && v <= 95) { u.discount = v; return send(token, chatId, radarPanel(u)); } return reply("ابعت رقم من 1 إلى 95."); }
    if (u.awaiting === "keyword") { u.awaiting = null; u.keywords.push(text); return send(token, chatId, keywordsScreen(u)); }
    if (u.awaiting === "quiet") { u.awaiting = null; u.quiet = text === "إلغاء" ? "" : text; return send(token, chatId, timerScreen(u)); }
    if (u.awaiting === "minsaving") { u.awaiting = null; u.minSaving = parseInt(text) || 0; return send(token, chatId, filtersScreen(u)); }
    if (u.awaiting === "maxprice") { u.awaiting = null; u.maxPrice = parseInt(text) || 0; return send(token, chatId, filtersScreen(u)); }
    const links = parseLinks(text);
    if (links.length) {
      u.awaiting = null;
      if (!env.SCRAPE_DO_TOKEN && !env.BOT_PROXY) return reply("⚠️ مصدر جلب الأسعار لسه مش مربوط. ضيف سر SCRAPE_DO_TOKEN في إعدادات الـWorker وأنا أكمل.");
      if (env.STATE) {
        const progress = await send(token, chatId, { text: `🔗 استلمت ${links.length} رابط، بفحص وبقارن بين المتاجر — كل رابط لوحده والشغل متقسم دفعات، وهحدّث التقدم هنا.`,
          reply_markup: { inline_keyboard: [[btn("إلغاء الفحص", "r:scancancel")]] } });
        const ok = await startJob(env, uid, { type: "link", chatId, uid, u, links, idx: 0,
          stage: "read", sentCount: 0, savedTotal: 0,
          progressId: progress?.result?.message_id || null, startedAt: Date.now() });
        if (ok) return progress;
      }
      await reply(`🔗 استلمت ${links.length} رابط، بفحص وبقارن بين المتاجر... ده ممكن ياخد دقيقة.`);
      let cheapest = null;
      for (const link of links) {
        const { product, offers, excluded, unusableTitle } = await compareProduct(env, link, { storesOff: u.storesOff });
        if (!product || unusableTitle || !product.title) { await reply(`❌ معرفتش أقرأ اسم المنتج من الرابط ده، فمش هقارن بأسعار مش مؤكدة. جرب تبعته تاني أو ابعت رابط تاني للمنتج:\n${link}`); continue; }
        if (!offers.length) { await reply(`📦 ${product.title}\nالفحص فشل — مصدر الأسعار مش متاح حاليًا، جرّب بعد شوية`); continue; }
        const ignoreKey = hashKey(link + "|" + product.title);
        u.ignoredCards = u.ignoredCards || {};
        u.ignoredCards[ignoreKey] = product.title;
        const pass = passesFilters(u, product);
        const myBankNames = (u.banks || []).map(i => BANKS[i]);
        const discounts = (product.bankDiscounts || [])
          .filter(d => !myBankNames.length || myBankNames.includes(d.bank));
        let bankNote;
        if (discounts.length && product.price) {
          bankNote = discounts.map(d =>
            `🏦 خصم ${d.bank} ${d.pct}% من صفحة المنتج: ${fmt(Math.round(product.price * (1 - d.pct / 100)))} ج.م بدل ${fmt(product.price)}`).join("\n");
          if (env.DATA) {
            const log = JSON.parse(await env.DATA.get("log:bank").catch(() => null) || "[]");
            for (const d of discounts) log.push({ at: new Date().toISOString(),
              product: product.title, url: product.url, bank: d.bank, pct: d.pct,
              price: product.price, after: Math.round(product.price * (1 - d.pct / 100)) });
            await env.DATA.put("log:bank", JSON.stringify(log.slice(-200)));
          }
        } else {
          const myBanks = (product.bankMentions || []).filter(b => myBankNames.includes(b));
          if (myBanks.length) bankNote = `🏦 فيه عروض/تقسيط لبنوكك: ${myBanks.join("، ")}`;
        }
        const card = await sendDealCard(token, chatId, product, offers,
          { detailed: u.filters.detailed, excluded, ignoreKey,
            bankNote,
            note: pass.ok ? undefined : `ℹ️ المنتج ده بره فلاترك: ${pass.reason} — بعتّهولك عشان أنت اللي طلبته.` });
        u.lastScanType = "فحص رابط"; u.lastScan = nowCairo();
        try { await save(env, "radar", uid, u); } catch {}
        const history = await recordPriceHistory(env, product);
        await send(token, chatId, { text: compassReport(product, offers, excluded, history), reply_markup: { inline_keyboard: [[{ text: "فتح المنتج في المتجر", url: product.url }], [btn("فحص رابط آخر", "r:link"), btn("لوحة التحكم", "r:panel")]] } });
        if (card && card.ok) {
          u.sent++;
          if (product.oldPrice && product.price && product.oldPrice > product.price) {
            u.savedTotal += product.oldPrice - product.price;
          }
        }
        if (!cheapest || offers[0].price < cheapest.price) cheapest = offers[0];
      }
      if (links.length > 1 && cheapest) await reply(`🏆 أرخص نتيجة في الدفعة: ${cheapest.store} بسعر ${cheapest.price.toLocaleString("en-US")} ج.م`);
      return;
    }
    return reply("ابعت رابط منتج للمقارنة، أو اختار من القائمة تحت.", radarKeyboard());
  }

  // tracker
  if (text.startsWith("/start")) {
    const payload = text.split(/\s+/)[1] || "";
    if (!u.onboarded) {
      if (/^(amz|noon)_/.test(payload)) u.pendingStart = payload;
      if (!u.langChosen) return send(token, chatId, trackerModeScreen(u));
      return send(token, chatId, trackerModeScreen(u));
    }
    await reply("أهلًا بيك في بوت تتبع الأسعار 🎯\nابعت رابط منتج من أمازون مصر أو نون مصر وأنا أتابعه وأنبهك عند نزول سعره أو رجوعه للمخزون.", trackerKeyboard());
    if (/^(amz|noon)_/.test(payload)) {
      const store = payload.startsWith("amz_") ? "أمازون مصر" : "نون مصر";
      const id = payload.slice(payload.indexOf("_") + 1);
      if (!u.items.some(it => it.ref === payload)) {
        u.items.push({ ref: payload, store, title: `منتج ${store} (${id})`, url: payload.startsWith("amz_") ? `https://www.amazon.eg/dp/${id}` : `https://www.noon.com/egypt-ar/${id}/p/`, percent: u.percent, restock: true, paused: false, addedAt: new Date().toISOString().slice(0, 10) });
      }
      const addedItem = u.items.find(it => it.ref === payload);
      if (addedItem && !addedItem.price && (env.BOT_PROXY || env.SCRAPE_DO_TOKEN)) {
        applyPrice(addedItem, extractProduct(await fetchPage(env, addedItem.url), addedItem.url));
      }
      if (addedItem) await sendAddCard(token, chatId, addedItem, u.items.indexOf(addedItem));
    }
    return send(token, chatId, trackerPanel(u));
  }
  if (text === "/menu" || text === "🎛️ لوحة تحكم التتبع") {
    if (!u.onboarded) return send(token, chatId, trackerModeScreen(u));
    return send(token, chatId, trackerPanel(u));
  }
  if (text === "📦 منتجاتي") {
    if (!u.items.length) return reply("📦 لسه مفيش منتجات متتبعة. دوس «إضافة منتج» وابعت رابط.");
    for (let i = 0; i < u.items.length; i++) await sendItemCard(token, chatId, u.items[i], i);
    return;
  }
  if (text === "➕ إضافة منتج") { u.awaiting = "addlinks"; return reply("➕ ابعت رابط منتج من أمازون مصر أو نون مصر، لحد 10 روابط مرة واحدة."); }
  if (text === "/stats") return reply(`📊 إحصائيات التتبع\nمنتجات متتبعة: ${(u.items || []).length}\nتنبيهات وصلتك: ${u.alertsSent || 0}\nنسبة التنبيه: ${u.alertPct || 5}%\nالفحص كل 15 دقيقة.`);
  if (text === "/help") return reply(`❓ دليل بوت التتبع

• ابعت رابط أمازون مصر أو نون مصر (لحد 10 روابط مرة واحدة) — بيضيفهم للتتبع بالاسم والسعر والصورة.
• /menu — لوحة التحكم: منتجاتك، نسبة التنبيه، إيقاف/تشغيل الكل، ساعات الهدوء، مسح القائمة.
• منتجاتي — كارت لكل منتج: السعر الحالي، آخر فحص، وسجل الأسعار.
• على كارت المنتج: «🔄 تحديث السعر» للمنتج ده لوحده، سعر مستهدف، نسبة تنبيه خاصة، إيقاف/تشغيل، حذف، تعليم كمشترى، وسجل الأسعار برسم. الكارت بيوريك السعر المبدئي من ساعة ما ضفته.
• التنبيه الافتراضي: نزول 5% أو عودة للمخزون، تنبيه واحد لكل منتج لحد ما الحالة تتغير وترجع.
• الفحص التلقائي كل 15 دقيقة، وساعات الهدوء بصيغة 23-8 بتوقف التنبيهات فيها.
• /stats — منتجات متتبعة وتنبيهات وصلتك ونسبة التنبيه.
• /cancel — إلغاء أي إدخال منتظرك.`);
  if (text === "/cancel") { u.awaiting = null; return reply("اتلغى ✅"); }
  if (u.awaiting === "quiet") { u.awaiting = null; u.quiet = text === "إلغاء" ? "" : text; return send(token, chatId, trackerPanel(u)); }
  if (u.awaiting && u.awaiting.startsWith("target:")) {
    const i = +u.awaiting.slice(7); u.awaiting = null;
    if (u.items[i]) { u.items[i].target = parseInt(text) || null; return send(token, chatId, itemCard(u.items[i], i)); }
  }
  if (u.awaiting && u.awaiting.startsWith("pct:")) {
    const i = +u.awaiting.slice(4); u.awaiting = null;
    if (u.items[i]) { u.items[i].percent = parseInt(text) || u.percent; return send(token, chatId, itemCard(u.items[i], i)); }
  }
  const links = parseLinks(text).slice(0, 10);
  if (links.length) {
    u.awaiting = null;
    let rejected = 0, duplicates = 0;
    const newItems = [];
    for (const url of links) {
      const store = storeOf(url);
      if (store !== "أمازون مصر" && store !== "نون مصر") { rejected++; continue; }
      const ref = canonicalRef(url);
      if (u.items.some(it => it.ref === ref || canonicalRef(it.url) === ref)) { duplicates++; continue; }
      const item = { ref, store, title: null, url, percent: u.percent, restock: true, paused: false, addedAt: new Date().toISOString().slice(0, 10) };
      u.items.push(item);
      newItems.push(item);
    }
    if (newItems.length && (env.BOT_PROXY || env.SCRAPE_DO_TOKEN)) {
      for (let i = 0; i < newItems.length; i += 3) {
        await Promise.all(newItems.slice(i, i + 3).map(async item => {
          for (let attempt = 0; attempt < 2; attempt++) {
            const prod = extractProduct(await fetchPage(env, item.url), item.url);
            applyPrice(item, prod);
            if (item.price && item.title) break;
          }
        }));
      }
    }
    for (const item of newItems.slice(0, 3)) {
      await sendAddCard(token, chatId, item, u.items.indexOf(item));
    }
    return;
  }
  return reply("ابعت رابط منتج من أمازون مصر أو نون مصر، أو اختار من القائمة تحت.", trackerKeyboard());
}

async function processUpdate(kind, env, update, tokenOverride) {
  subreqReset(44); // budget is per-invocation; isolate globals persist across requests
  PROXY = env.BOT_PROXY || null;
  AMAZON_TAG = env.AMAZON_TAG || null;
  const token = tokenOverride || (env.BOT_PROXY ? kind : (kind === "radar" ? env.RADAR_BOT_TOKEN : env.TRACKER_BOT_TOKEN));
  if (update.callback_query) {
    const cq = update.callback_query;
    const uid = cq.from.id;
    const u = await load(env, kind, uid);
    const before = JSON.stringify({ ...u, _v: 0 });
    await tg(token, "answerCallbackQuery", { callback_query_id: cq.id });
    if (kind === "radar") await radarCallback(env, token, cq, u, uid); else await trackerCallback(env, token, cq, u);
    if (JSON.stringify({ ...u, _v: 0 }) !== before) await save(env, kind, uid, u);
    return u;
  }
  if (update.message) {
    const uid = update.message.from.id;
    const u = await load(env, kind, uid);
    const before = JSON.stringify({ ...u, _v: 0 });
    await handleMessage(kind, env, token, update.message, u, uid);
    if (JSON.stringify({ ...u, _v: 0 }) !== before) await save(env, kind, uid, u);
    return u;
  }
  return null;
}
async function handleTelegram(kind, request, env, ctx, tokenOverride) {
  const expected = kind === "radar" ? env.RADAR_WEBHOOK_SECRET : env.TRACKER_WEBHOOK_SECRET;
  if (!expected || request.headers.get("x-telegram-bot-api-secret-token") !== expected) return json({ ok: false }, 401);
  const update = await request.json().catch(() => null);
  if (update) ctx.waitUntil(processUpdate(kind, env, update, tokenOverride).catch(() => {}));
  return json({ ok: true });
}

// ---------------- Scheduled runs (cron */15) ----------------
async function listUserKeys(env, prefix) {
  const keys = [];
  let cursor;
  do {
    const page = await env.DATA.list({ prefix, cursor });
    for (const k of page.keys) keys.push(k.name);
    cursor = page.list_complete ? undefined : page.cursor;
  } while (cursor);
  return keys;
}
async function scheduledTracker(env, onlyUid = null) {
  const keys = await listUserKeys(env, "u:tracker:");
  const users = new Map();
  const candidates = [];
  for (const key of keys) {
    const uid = key.slice("u:tracker:".length);
    if (onlyUid && String(uid) !== String(onlyUid)) continue;
    const u = await load(env, "tracker", uid);
    users.set(uid, u);
    if (u.pausedAll || isQuiet(u.quiet)) continue;
    for (const it of u.items || []) {
      if (!it.paused) candidates.push({ uid, u, it });
    }
  }
  candidates.sort((a, b) => (a.it.lastCheckedAt || 0) - (b.it.lastCheckedAt || 0));
  const touched = new Set();
  for (const { uid, u, it } of candidates.slice(0, 6)) {
    const prevPrice = it.price || null;
    const wasOut = Boolean(it.outOfStock);
    let p = extractProduct(await fetchPage(env, it.url), it.url);
    if (!p || !p.price) p = extractProduct(await fetchPage(env, it.url), it.url); // one retry
    applyPrice(it, p);
    touched.add(uid);
    if (!p || !p.price) continue;
    const price = p.price;
    let kind = null, reason = "";
    if (wasOut && it.restock !== false) { kind = "restock"; reason = "رجع للمخزون 📦"; }
    else if (it.target && price <= it.target) { kind = "target"; reason = `وصل لسعرك المستهدف 🎯 (${fmt(it.target)} ج.م)`; }
    else if (prevPrice && Math.abs(price - prevPrice) / prevPrice > 0.05) {
      kind = price < prevPrice ? "drop" : "rise";
      reason = `السعر اتغير من ${fmt(prevPrice)} لـ${fmt(price)} ج.م`;
    }
    rearmAlert(it, kind);
    if (kind && alertDecision(it, price, kind)) {
      const r = await sendDealCard(env.BOT_PROXY ? "tracker" : env.TRACKER_BOT_TOKEN, uid,
        { ...it, price, inStock: true },
        [{ store: it.store, price, url: it.url, submitted: true }],
        { track: false, headline: `🔔 تنبيه سعر — ${reason}`,
          note: prevPrice && prevPrice !== price ? `كان ${fmt(prevPrice)} ج.م في آخر فحص.` : undefined });
      if (r && r.ok) { it.lastAlertPrice = price; it.lastAlertAt = Date.now(); it.lastAlertKind = kind; }
    }
  }
  for (const uid of touched) await save(env, "tracker", uid, users.get(uid));
}
const TIMER_MS = { "20m": 20 * 60000, "30m": 30 * 60000, "1h": 3600000, "3h": 3 * 3600000 };
async function scheduledRadar(env, onlyUid = null) {
  const keys = await listUserKeys(env, "u:radar:");
  let scanned = 0;
  for (const key of keys) {
    if (scanned >= 3) break;
    const uid = key.slice("u:radar:".length);
    if (onlyUid && String(uid) !== String(onlyUid)) continue;
    const u = await load(env, "radar", uid);
    if (!u.auto || isQuiet(u.quiet)) continue;
    const interval = (TIMER_MS[u.timer] || TIMER_MS["1h"]) / (u.turbo ? 1.5 : 1);
    if (u.lastAutoScan && Date.now() - u.lastAutoScan < interval) continue;
    const specs = radarTerms(u);
    if (!specs.length) continue;
    const spec = specs[(u.scanIdx || 0) % specs.length];
    u.scanIdx = (u.scanIdx || 0) + 1;
    u.lastAutoScan = Date.now();
    scanned++;
    const deal = await discoverDeal(env, u, spec);
    if (deal.status === "deal") {
      const { product, offers, excluded, asin } = deal;
      const ignoreKey = hashKey(product.url + "|" + product.title);
      u.ignoredCards = u.ignoredCards || {};
      u.ignoredCards[ignoreKey] = product.title;
      const r = await sendDealCard(env.BOT_PROXY ? "radar" : env.RADAR_BOT_TOKEN, uid,
        product, offers, { detailed: u.filters.detailed, excluded, ignoreKey,
          note: `🛰️ فحص تلقائي — «${spec.term}»` });
      if (r && r.ok) {
        u.seenDeals = u.seenDeals || {};
        u.seenDeals[`deal:${asin}`] = { price: product.price, at: Date.now() };
        if (product.oldPrice > product.price) u.savedTotal += product.oldPrice - product.price;
        u.sent++;
      }
      u.lastScan = nowCairo();
      await save(env, "radar", uid, u);
      continue;
    }
    const found = deal.status === "filtered" ? [] : await searchTerm(env, spec, u);
    if (found.length) {
      const cheapest = found[0];
      if (!u.maxPrice || cheapest.price <= u.maxPrice) {
        const dealKey = `${spec.term}|${cheapest.store}`;
        const seen = (u.seenDeals || {})[dealKey];
        const fresh = !seen || Date.now() - seen.at > 7 * 86400000 || cheapest.price <= seen.price * 0.97;
        if (fresh) {
          const lines = found.map((f, i) => `${i + 1}. ${storeLink(f)}: ${fmt(f.price)} ج.م${f.title ? ` — ${escHtml(f.title.slice(0, 80))}` : ""}`);
          const r = await tg(env.BOT_PROXY ? "radar" : env.RADAR_BOT_TOKEN, "sendMessage", {
            chat_id: uid,
            text: `🛰️ فحص تلقائي\nأرخص سعر لقيناه لـ«${escHtml(spec.term)}»: ${fmt(cheapest.price)} ج.م في ${storeLink(cheapest)}\n\nالأسعار اللي لقيناها:\n${lines.join("\n")}\n\nالسعر وقت الفحص — ممكن يختلف في المتجر حسب حسابك وموقعك.`,
            reply_markup: { inline_keyboard: [[{ text: "🛒 فتح نتائج الأرخص", url: cheapest.url }]] },
          });
          if (r && r.ok) {
            u.seenDeals = u.seenDeals || {};
            u.seenDeals[dealKey] = { price: cheapest.price, at: Date.now() };
            u.sent++;
          }
        }
      }
    }
    u.lastScan = nowCairo();
    await save(env, "radar", uid, u);
  }
}

// Amazon search-result candidates with a proven struck-through price,
// kept for Radar deal discovery. No channel publishing (Muhammad's call:
// focus on the two bots).
function extractAmazonSearchCandidates(html) {
  if (!html) return [];
  const out = [];
  const re = /data-asin=["']([A-Z0-9]{10})["']/g;
  let m;
  const starts = [];
  while ((m = re.exec(html)) !== null) starts.push({ asin: m[1], at: m.index });
  const seen = new Set();
  for (const { asin, at } of starts) {
    if (seen.has(asin)) continue;
    seen.add(asin);
    // A card contains nested data-asin mentions; bounding at the next one
    // cuts off title/price on real Amazon.eg pages (verified live).
    const block = html.slice(at, Math.min(html.length, at + 14000));
    const titleM = block.match(/<h2[^>]*aria-label=["']([^"']{10,300})["']/i)
      || block.match(/<h2[^>]*>[\s\S]*?<span[^>]*>([\s\S]*?)<\/span>/i)
      || block.match(/class=["'][^"']*a-text-normal[^"']*["'][^>]*>([\s\S]*?)<\//i)
      || block.match(/<img[^>]+alt=["']([^"']{10,300})["']/i);
    const title = titleM ? cleanTitle(titleM[1]) : null;
    if (!isUsableTitle(title)) continue;
    const titleAt = titleM ? block.indexOf(titleM[0]) : 2000;
    if (/s-sponsored|aria-label=["']Sponsored|>[\s]*Sponsored[\s]*</i.test(block.slice(0, Math.max(0, titleAt)))) continue;
    const oldM = block.match(/a-text-price[^>]*>[\s\S]{0,500}?a-offscreen">[^<]*?([\d,]+)/i);
    const oldPrice = oldM ? parsePrice(oldM[1]) : null;
    let price = null;
    const priceRe = /a-offscreen">[^<]*?([\d,]+)/gi;
    let pm;
    while ((pm = priceRe.exec(block)) !== null) {
      const before = block.slice(Math.max(0, pm.index - 250), pm.index);
      if (/a-text-price/i.test(before)) continue;
      if (badPriceContext(block, pm.index, pm[0].length)) continue;
      price = parsePrice(pm[1]);
      if (price) break;
    }
    if (!price) {
      const wf = priceFromWholeFraction(block);
      if (wf) price = wf;
    }
    if (!price || !oldPrice || oldPrice <= price) continue;
    const pct = Math.round((1 - price / oldPrice) * 100);
    if (pct < 5) continue;
    const imgM = block.match(/<img[^>]+src=["'](https:[^"']+)["']/i);
    out.push({ asin, title, price, oldPrice, pct,
      image: validImage(imgM && imgM[1]),
      url: `https://www.amazon.eg/dp/${asin}` });
  }
  return out.sort((a, b) => b.pct - a.pct);
}

const HEALTH_TERMS = {
  "أمين بيت شوب": "royal canin", "بيتسيكا": "royal canin", "زيما بيتس": "royal canin",
  "بيتس زون مصر": "royal canin", "بيت يارد": "royal canin", "بيت فريند": "royal canin",
  "أنيمالز ريبابليك": "royal canin", "بيتس لاونج": "royal canin", "بيتس أوفيس": "royal canin",
  "بيت بيبول مصر": "royal canin",
  "صيدلية بلوم": "vitamin c", "سورس بيوتي": "shampoo", "إيجيبشان دراج ستور": "vitamin",
  "صيدليات الفؤاد": "vitamin c", "أنور ستور": "vitamin c", "آي فيت": "whey protein",
  "ماكس ماصل": "whey protein",
  "أور كيدز": "stroller", "فن فاكتوري": "lego", "هوكس بوكس": "toy",
  "هوبي كورنر": "lego", "كروكودايس": "catan",
  "كايرو سيلز": "cooker", "كمبيوساينس": "laptop", "كوركماز": "tea pot", "أدوات مصر": "drill",
  "البدر": "rtx 4060", "الفرنسية": "rtx 4060", "كيمو ستور": "laptop",
  "هاردوير ماركت": "keyboard",
  "على بابك": "nike", "إنترسبورت": "nike", "سبورتس مول": "nike",
  "إماراتي سنتس": "perfume", "رامفا بيوتي": "perfume", "سبينيس": "coffee",
  "سيجما كمبيوتر": "laptop", "سويتش بلس": "iphone", "العربي جروب": "غسالة",
  "زانوسي مصر": "غسالة", "إيهاب جروب": "iphone", "قباني للأثاث": "sofa",
  "أريكا": "sofa", "يونيون إير": "air conditioner",
  "الشامي ستورز": "playstation 5", "آي إس إم موبايل": "iphone", "أوليمبيك إلكتريك": "heater",
  "تاون تيم": "t-shirt", "داليدرس": "dress", "ديوان": "novel", "بركة كمبيوتر": "keyboard",
  "العبد": "cake", "سامسونايت مصر": "bag", "بوما مصر": "shoes", "ألدو مصر": "shoes",
  "أحمد السلاب": "sink", "براون نوز": "coffee", "سمارت فيرنتشر": "sofa", "جولي بصريات": "sunglasses",
  "أمريكان توريستر": "bag", "بن شاهين": "coffee", "إل سي وايكيكي": "shirt", "قطونيل": "socks", "التوحيد والنور": "خلاط",
};
async function storeHealthCheck(env, batchSize = 8) {
  // Batched: Workers subrequest limit (~50) forbids checking all stores in one request.
  let prev = {};
  try { prev = JSON.parse(await env.DATA.get("health:stores")) || {}; } catch {}
  let cursor = 0;
  try { cursor = parseInt(await env.DATA.get("health:cursor")) || 0; } catch {}
  if (cursor >= STORE_SEARCH.length) cursor = 0;
  const batch = STORE_SEARCH.slice(cursor, cursor + batchSize);
  const out = { ...prev };
  for (const entry of batch) {
    const term = HEALTH_TERMS[entry[0]] || "iphone 15";
    const page = await fetchStorePage(env, entry, term);
    let price = page ? searchPrice(page, term.split(" ")) : null;
    let viaActions = false;
    if (!price) { price = await blockedStorePrice(env, entry[0], term, term.split(" ")); viaActions = Boolean(price); }
    const minPrice = /iphone|laptop|rtx|macbook|playstation/i.test(term) ? 5000 : 10;
    if (price != null && (price < minPrice || price > 300000)) price = null;
    const titleM = page && page.match(/<title[^>]*>([^<]{3,120})<\/title>/i);
    const ok = Boolean(price);
    out[entry[0]] = { status: ok ? "ok" : "failed", price: price || null, term,
      product: titleM ? titleM[1].trim().slice(0, 80) : null,
      domain: new URL(entry[1]("x")).hostname,
      reason: ok ? (viaActions ? "via github actions" : null) : (!page ? "fetch failed/blocked" : "no sane price in page"),
      lastOk: ok ? new Date().toISOString() : (prev[entry[0]]?.lastOk || null),
      checkedAt: new Date().toISOString() };
  }
  const next = cursor + batch.length;
  const done = next >= STORE_SEARCH.length;
  if (done) {
    // sanity: a price far from the same-term median is filtered out as an
    // offer, but the store itself stays ok — it fetched and returned a
    // price (Muhammad, 2026-12-16). Only fetch/extraction failure fails
    // a store.
    const byTerm = {};
    for (const v of Object.values(out)) if (v.status === "ok" && v.term) (byTerm[v.term] ||= []).push(v.price);
    for (const v of Object.values(out)) {
      if (v.status !== "ok" || !v.term) continue;
      const arr = [...byTerm[v.term]].sort((a, b) => a - b);
      const median = arr[Math.floor(arr.length / 2)];
      if (arr.length >= 3 && (v.price < median * 0.3 || v.price > median * 3)) {
        v.filteredPrice = v.price; v.price = null;
        v.note = `price filtered: ${v.filteredPrice} vs median ${median}`;
      }
    }
  }
  await env.DATA.put("health:stores", JSON.stringify(out));
  await env.DATA.put("health:cursor", String(done ? 0 : next));
  return { stores: out, cursor: done ? 0 : next, done, total: STORE_SEARCH.length };
}
async function runScheduled(env) {
  if (!env.DATA) return;
  AMAZON_TAG = env.AMAZON_TAG || null;
  await scheduledTracker(env);
  await scheduledRadar(env);
  const _h = new Date().getUTCHours();
  if (_h % 6 === 0) await storeHealthCheck(env, 8); // store health every 6 hours, batched inside subrequest limit
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/health") {
      let st = {};
      if (env.BOT_PROXY) {
        const r = await env.BOT_PROXY.fetch("https://proxy/status").catch(() => null);
        if (r && r.ok) st = await r.json().catch(() => ({}));
      }
      return json({ ok: true, service: "safaqatk-radar", version: VERSION,
        radarConfigured: Boolean(env.RADAR_BOT_TOKEN || st.radar), trackerConfigured: Boolean(env.TRACKER_BOT_TOKEN || st.tracker),
        channelConfigured: Boolean(env.CHANNEL_ID), dataConfigured: Boolean(env.DATA),
        scrapeConfigured: Boolean(env.SCRAPE_DO_TOKEN || st.scrape), proxyConfigured: Boolean(env.BOT_PROXY),
        radarWebhookConfigured: Boolean(env.RADAR_WEBHOOK_SECRET), trackerWebhookConfigured: Boolean(env.TRACKER_WEBHOOK_SECRET), stateConfigured: Boolean(env.STATE), newRadarConfigured: Boolean(env.NEW_RADAR_BOT_TOKEN), newTrackerConfigured: Boolean(env.NEW_TRACKER_BOT_TOKEN) });
    }
    if (request.method === "GET" && url.pathname === "/card.png") {
      const num = (v, max) => Math.min(max, Math.max(0, Math.round(Number(v) || 0)));
      const png = await renderCardPng({
        store: (url.searchParams.get("store") || "").slice(0, 60),
        pct: num(url.searchParams.get("pct"), 99),
        price: num(url.searchParams.get("price"), 10000000),
        oldPrice: num(url.searchParams.get("old"), 10000000),
      });
      return new Response(png, { headers: { "content-type": "image/png", "cache-control": "public, max-age=86400" } });
    }
    if (request.method === "POST" && url.pathname === "/selftest") {
      if (!env.SELFTEST_KEY || request.headers.get("x-selftest-key") !== env.SELFTEST_KEY)
        return json({ ok: false }, 401);
      PROXY = env.BOT_PROXY || null;
      const body = await request.json().catch(() => ({}));
      if (body.simulate) {
        const { kind, updates } = body.simulate;
        const results = [];
        for (const update of updates || []) {
          CAPTURE = [];
          let error = null;
          try { await processUpdate(kind, env, update); }
          catch (e) { error = String(e && e.message || e); }
          results.push({ error, calls: CAPTURE });
          CAPTURE = null;
        }
        return json({ ok: true, version: VERSION, results });
      }
      if (body.scheduledTest) {
        CAPTURE = [];
        let error = null;
        try {
          if (body.scheduledTest.kind === "tracker") await scheduledTracker(env, body.scheduledTest.uid);
          else await scheduledRadar(env, body.scheduledTest.uid);
        } catch (e) { error = String(e && e.message || e); }
        const calls = CAPTURE; CAPTURE = null;
        return json({ ok: true, version: VERSION, error, calls });
      }
      if (body.debugFetch) {
        const html = await fetchPage(env, body.debugFetch);
        const text = html ? cleanText(html.slice(0, 200000)) : "";
        return json({ ok: true, version: VERSION, length: html ? html.length : 0,
          captcha: /captcha|robot check|enter the characters|api-services-support/i.test(text),
          title: html ? (html.match(/<title[^>]*>([^<]+)<\/title>/i) || [])[1] || null : null,
          candidates: html ? extractAmazonSearchCandidates(html).slice(0, 5) : [],
          counts: html ? {
            asin: (html.match(/data-asin=/g) || []).length,
            textPrice: (html.match(/a-text-price/g) || []).length,
            offscreen: (html.match(/a-offscreen/g) || []).length,
            priceWhole: (html.match(/a-price-whole/g) || []).length,
          } : null,
          asinSample: html ? (() => { const i = html.indexOf("data-asin="); return i < 0 ? null : cleanText(html.slice(i, i + 3000)).slice(0, 600); })() : null,
          noonCounts: html ? {
            sku: (html.match(/N\d{8}V/g) || []).length,
            wasPrice: (html.match(/was_?price|old_?price|retail_?price/gi) || []).length,
            salePrice: (html.match(/sale_?price/gi) || []).length,
          } : null,
          pricePatterns: html ? {
            dataPriceAmount: (html.match(/data-price-amount=["'][\d.]+/g) || []).slice(0, 3),
            jsonPrice: (html.match(/"price"\s*:\s*"?[\d,]+\.?\d*"?/g) || []).slice(0, 3),
            egpAmounts: (html.match(/(?:EGP|ج\.م|LE)\s*[\d,]{3,}/g) || []).slice(0, 3),
            amountsEgp: (html.match(/[\d,]{3,}\s*(?:EGP|ج\.م)/g) || []).slice(0, 3),
          } : null,
          priceSample: html ? (() => { const m = html.match(/EGP|ج\.م|data-price-amount/i);
            return m ? html.slice(Math.max(0, m.index - 400), m.index + 400).replace(/\s+/g, " ") : null; })() : null,
          noonSample: html ? (() => { const m = html.match(/retail_?price|old_?price/i); return m ? html.slice(Math.max(0, m.index - 900), m.index + 500).replace(/\s+/g, " ").slice(0, 1200) : null; })() : null,
          snippet: text.slice(0, 400) });
      }
      if (body.botProfile) {
        PROXY = env.BOT_PROXY || null;
        const profiles = {
          radar: {
            commands: [
              { command: "start", description: "ابدأ واضبط الرادار" },
              { command: "menu", description: "لوحة تحكم الرادار" },
              { command: "scan", description: "افحص العروض دلوقتي" },
              { command: "hunt", description: "دور على منتج بسعر أقصى: /hunt سماعات 2000" },
              { command: "stats", description: "إحصائياتي" },
              { command: "help", description: "المساعدة" },
              { command: "cancel", description: "إلغاء الخطوة الحالية" },
            ],
            description: "رادار عروض مصر 🛰️ بيقارن الأسعار بين عشرات المتاجر المصرية، يكتشف الخصومات الحقيقية ببطاقات صورة، وينبهك حسب أقسامك وكلماتك وفلاترك. ابعت رابط منتج لمقارنة سعره، أو افحص العروض من القائمة.",
            short: "عروض ومقارنة أسعار بين متاجر مصر 🛰️",
          },
          tracker: {
            commands: [
              { command: "start", description: "ابدأ تتبع الأسعار" },
              { command: "menu", description: "لوحة تحكم التتبع ومنتجاتك" },
              { command: "help", description: "المساعدة" },
              { command: "cancel", description: "إلغاء الخطوة الحالية" },
            ],
            description: "بوت تتبع أسعار أمازون مصر ونون مصر 🎯 ابعت رابط منتج (لحد 10 مرة واحدة) وهنراقب سعره وننبهك مرة واحدة عند الوصول لهدفك أو نزوله أو رجوعه للمخزون، مع سجل أسعار ورسم بياني وساعات هدوء.",
            short: "تتبع أسعار أمازون ونون مصر وتنبيهات 🎯",
          },
        };
        const out = {};
        for (const [kind, prof] of Object.entries(profiles)) {
          out[kind] = {
            me: await tg(kind, "getMe", {}),
            commands: await tg(kind, "setMyCommands", { commands: prof.commands }),
            description: await tg(kind, "setMyDescription", { description: prof.description }),
            short: await tg(kind, "setMyShortDescription", { short_description: prof.short }),
            verifyCommands: await tg(kind, "getMyCommands", {}),
            verifyDescription: await tg(kind, "getMyDescription", {}),
            verifyShort: await tg(kind, "getMyShortDescription", {}),
            photos: await (async () => { const me = await tg(kind, "getMe", {});
              return me.result ? tg(kind, "getUserProfilePhotos", { user_id: me.result.id, limit: 1 }) : null; })(),
          };
        }
        return json({ ok: true, version: VERSION, profiles: out });
      }
      if (body.bankLog) {
        const log = JSON.parse(await env.DATA.get("log:bank").catch(() => null) || "[]");
        return json({ ok: true, version: VERSION, entries: log.slice(-20) });
      }
      if (body.checkUrl) {
        const page = await fetchPage(env, body.checkUrl);
        const titleM = page && page.match(/<title[^>]*>([^<]{3,200})<\/title>/i);
        // Availability scoped to THIS product: title, JSON-LD availability, or stock badge near top
        const ldAvail = page && (page.match(/"availability"\s*:\s*"[^"]*(OutOfStock|SoldOut|Discontinued)[^"]*"/i) || [])[0];
        const titleUnavail = titleM && /not\s*active|sold\s*out|out\s*of\s*stock|غير متاح|غير متوفر/i.test(titleM[1]);
        const bodyUnavail = page && /currently unavailable|we don.t know when or if this item will be back in stock|temporarily out of stock|غير متوفر حال|غير متاح حال|لا نعرف متى|سيتوفر|نفدت/i.test(page);
        const unavailable = page ? Boolean(ldAvail || titleUnavail || bodyUnavail) : null;
        const prod = page ? extractProduct(page, body.checkUrl) : null;
        return json({ ok: true, version: VERSION, url: body.checkUrl, available: page ? !unavailable : null,
          price: unavailable ? null : (prod && prod.price),
          priceCandidates: page ? [...page.matchAll(/(?:EGP|ج\.م)\s*([\d,]{3,})/g)].map(m => m[1]).slice(0, 15) : [],
          title: titleM ? titleM[1].trim() : null, pageBytes: page ? page.length : 0 });
      }
      if (body.indexStore) { try {
        const entry = STORE_SEARCH.find(e => e[0] === body.indexStore);
        if (!entry) return json({ ok: false, error: "unknown store" });
        const origin = new URL(entry[1]("x")).origin;
        const rows = [];
        for (let page = 1; page <= 1; page++) {
          const txt = await fetchPage(env, `${origin}/products.json?limit=50&page=${page}`, { attempts: 1, timeout: 12000, noFallback: true });
          let prods = [];
          try { prods = JSON.parse(txt || "{}").products || []; } catch {}
          if (!prods.length) break;
          for (const pr of prods) {
            const v = (pr.variants || []).find(x => x.available) || (pr.variants || [])[0];
            if (!v || !pr.title) continue;
            rows.push({ store: entry[0], name: pr.title, price: parseFloat(v.price) || null,
              link: `${origin}/products/${pr.handle}`, category: pr.product_type || "", last_updated: new Date().toISOString() });
          }
          if (prods.length < 250) break;
        }
        await statePut(env, "idx:" + entry[0], JSON.stringify(rows.slice(0, 1000)));
        return json({ ok: true, version: VERSION, store: entry[0], rows: Math.min(rows.length, 1000) });
      } catch (e) { return json({ ok: false, error: String(e && e.message || e).slice(0, 200) }); } }
      if (body.healthStore) {
        const entry = STORE_SEARCH.find(e => e[0] === body.healthStore);
        if (!entry) return json({ ok: false, error: "unknown store" });
        const term = HEALTH_TERMS[entry[0]] || "iphone 15";
        const page = await fetchStorePage(env, entry, term);
        const price = page ? searchPrice(page, term.split(" ")) : null;
        const titles = page ? [...page.matchAll(/(?:aria-label|alt|title)=["']([^"']{10,160})["']/gi)].map(m => m[1])
          .concat([...page.matchAll(/<h[23][^>]*>([\s\S]{5,200}?)<\/h[23]>/gi)].map(m => m[1].replace(/<[^>]+>/g, " ").trim()))
          .concat([...page.matchAll(/a-text-normal[^>]*>([^<]{10,160})</gi)].map(m => m[1].trim())) : [];
        const toks = term.toLowerCase().split(" ");
        const h2titles = page ? [...page.matchAll(/<h2[^>]*aria-label=["']([^"']{10,300})["']/gi)].map(m => m[1])
          .concat([...page.matchAll(/<img[^>]+alt=["']([^"']{10,300})["']/gi)].map(m => m[1]))
          .concat([...page.matchAll(/class=["'][^"']*a-size-(?:base-plus|medium)[^"']*["'][^>]*>([^<]{10,300})</gi)].map(m => m[1].trim())) : [];
        const amzTitle = h2titles.find(t => toks.every(x => t.toLowerCase().includes(x)) && !/case|cover|charger|protector|screen/i.test(t));
        const matched = amzTitle || titles.find(t => toks.every(x => t.toLowerCase().includes(x)) && !/case|cover|charger|protector|results for|جراب|كفر/i.test(t) && t.length > 15);
        return json({ ok: true, version: VERSION, store: entry[0], term, price, available: null, pageBytes: page ? page.length : 0, product: matched || null });
      }
      if (body.storeHealth) {
        const stores = await storeHealthCheck(env, body.batchSize || 8);
        return json({ ok: true, version: VERSION, stores });
      }
      if (body.jobRun) {
        CAPTURE = []; CAPTURE_SEQ = 0;
        const stub = env.STATE.get(env.STATE.idFromName(`job:radar:${body.jobRun}`));
        const io = {
          load: async () => { const r = await stub.fetch("https://state/job/get"); return r.ok ? r.json() : null; },
          save: async (job) => stub.fetch("https://state/job/put", { method: "POST", body: JSON.stringify(job) }),
          clear: async () => stub.fetch("https://state/job/clear", { method: "POST" }),
          schedule: async () => {},
        };
        let steps = 0, done = false, error = null;
        const t0 = Date.now();
        // One step per selftest call, exactly like one alarm invocation.
        const r = await runJobStep(env, io);
        steps = 1; done = r.done; error = r.error || null;
        const calls = CAPTURE; CAPTURE = null;
        return json({ ok: true, version: VERSION, steps, done, error,
          seconds: Math.round((Date.now() - t0) / 100) / 10, calls });
      }
      if (body.cleanupTestUsers) {
        // Only the audit's own test users, never real user data.
        await env.DATA.delete("u:radar:990001");
        await env.DATA.delete("u:tracker:990002");
        await env.DATA.delete("u:tracker:990001");
        await stateDelete(env, "u:radar:990001");
        await stateDelete(env, "u:tracker:990002");
        await stateDelete(env, "u:tracker:990001");
        USER_CACHE.delete("radar:990001"); USER_CACHE.delete("tracker:990002"); USER_CACHE.delete("tracker:990001");
        return json({ ok: true, version: VERSION, cleaned: true });
      }
      if (body.url) {
        const { product, offers, excluded, unusableTitle } = await compareProduct(env, body.url);
        return json({ ok: true, version: VERSION, unusableTitle, product, offers, excluded,
          caption: product && product.title ? dealCaption(product, offers, { excluded }) : null });
      }
      if (body.term) {
        const u = { discount: body.discount ?? 10, maxPrice: 0, minSaving: 0, minRating: 0,
          storesOff: [], ignored: [], seenDeals: {}, filters: { detailed: true } };
        const deal = await discoverDeal(env, u, { term: body.term, exclude: [] });
        const prices = deal.status === "deal" ? [] : await searchTerm(env, { term: body.term, exclude: [] }, u);
        return json({ ok: true, version: VERSION, dealStatus: deal.status, reason: deal.reason || null,
          product: deal.product || null, offers: deal.offers || [], prices,
          caption: deal.product ? dealCaption(deal.product, deal.offers, {}) : null });
      }
      return json({ ok: false, error: "url_or_term_required" }, 400);
    }
    if (request.method === "POST" && url.pathname === "/telegram/radar") return handleTelegram("radar", request, env, ctx);
    if (request.method === "POST" && url.pathname === "/telegram/tracker") return handleTelegram("tracker", request, env, ctx);
    if (request.method === "POST" && url.pathname === "/telegram/radar2") return handleTelegram("radar", request, env, ctx, env.NEW_RADAR_BOT_TOKEN);
    if (request.method === "POST" && url.pathname === "/telegram/tracker2") return handleTelegram("tracker", request, env, ctx, env.NEW_TRACKER_BOT_TOKEN);
    return json({ ok: false, error: "not_found" }, 404);
  },
  async scheduled(_event, env, ctx) {
    PROXY = env.BOT_PROXY || null;
    ctx.waitUntil(runScheduled(env).catch(() => {}));
  },
};
