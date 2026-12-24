"use strict";
const $ = id => document.getElementById(id);
const V = $("view"), M = $("modal"), LB = $("lb");
const esc = s => s == null ? "" : String(s).replace(/[&<>"']/g, c => "&#" + c.charCodeAt(0) + ";");
const inr = n => "₹" + Math.round(n).toLocaleString("en-IN"), num = n => Number(n || 0).toLocaleString("en-IN");
const pct = x => Math.round((x || 0) * 100) + "%";
const nice = a => a.replace("Ev ", "EV ");
const BOARD = {RO: "Room only", BB: "Breakfast included", HB: "Half board"};
const INC = {ticket: "Entry ticket", guide: "Guide", audio_guide: "Audio guide", transfer: "Hotel transfers", lunch: "Lunch", dinner: "Dinner", skip_line: "Fast-track entry"};
// The ranking: 100 points, split as in search/rank.py.
const PARTS = [["price", "Price", 45], ["reliability", "Supplier record", 20], ["cancellation", "Cancellation", 15], ["payment", "Pay later", 10], ["listing", "Complete listing", 10]];
const cancel = h => h == null ? "Non-refundable" : `Free cancellation until ${h} h before`;
const cancelS = h => h == null ? "Non-refundable" : `Free cancellation to ${h} h before`;
const starTxt = n => n ? `${n % 1 ? n : Math.round(n)}-star` : "Stars not listed";
const srcName = s => !s || s === "catalogue" || s === "TBO" ? "TBO" : "Supplier " + s;
const time = m => !m ? "Duration not stated" : m % 60 ? m + " min" : m / 60 + (m === 60 ? " hour" : " hours");
const initials = n => (n || "?").replace(/^(the|hotel)\s+/i, "").split(/\s+/).slice(0, 2).map(w => w[0]).join("").toUpperCase();
const ICON_FIND = `<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="11" cy="11" r="6.5" fill="none" stroke="currentColor" stroke-width="2"/><path d="m16 16 4.5 4.5" stroke="currentColor" stroke-width="2" stroke-linecap="round"/></svg>`;
let run = 0, STATUS = null, nights = 2, view = "";

async function api(path, body) {
  const r = await fetch(path, body ? {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body)} : {});
  const d = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(d.error || "The server did not answer.");
  return d;
}
function setStay(s) {
  if (!s || !s.check_in) return;
  const a = new Date(s.check_in + "T00:00:00"), b = new Date(a); b.setDate(a.getDate() + s.nights);
  const m = d => d.toLocaleString("en-GB", {month: "short"});
  nights = s.nights;
  $("stay").textContent = `${a.getDate()}${m(a) === m(b) ? "" : " " + m(a)}–${b.getDate()} ${m(b)} ${b.getFullYear()} · ${s.nights} nights · ${s.adults} adults`;
}

// A photo, or a designed placeholder when there is none or it fails to load.
window.noPic = alt => { const d = document.createElement("div"); d.className = "nopic"; d.innerHTML = `<span>${esc(initials(alt))}</span><small>No photo</small>`; return d; };
const img = (u, alt, extra = "") => u ? `<img ${extra} src="${esc(u)}" alt="${esc(alt)}" loading="lazy" decoding="async" onerror="this.replaceWith(noPic(this.alt))">`
  : `<div class="nopic"><span>${esc(initials(alt))}</span><small>No photo</small></div>`;

const LIVE = {cache: () => ["", "cached", "prices from the cache"], live: x => ["", (x.ms / 1000).toFixed(1) + " s", `answered in ${(x.ms / 1000).toFixed(1)} s`],
  asking: () => ["wait", "asking", "asking now"], late: () => ["bad", "late", "no answer in 8 s, showing its last prices"],
  failed: () => ["bad", "down", "not reachable, showing its last prices"], resting: () => ["bad", "down", "not reachable, showing its last prices"]};
const live = s => Object.entries(s || {}).sort().map(([c, x]) => {
  const [k, t, long] = (LIVE[x.state] || (() => ["", x.state, x.state]))(x);
  return `<span class="${k}" title="Supplier ${esc(c)}: ${esc(long)}"><i></i><b>${esc(c)}</b><em>${esc(t)}</em><span class="sr">: ${esc(long)}</span></span>`;
}).join("");
const scoreBar = p => `<span class="sbar" role="img" aria-label="${esc(PARTS.map(([k, l, w]) => `${l} ${Math.round(p[k] * w)} of ${w}`).join(", "))}">${PARTS.filter(([k]) => p[k] > 0).map(([k, , w]) => `<i style="flex:0 0 calc(${p[k] * w}% - 2px)"></i>`).join("")}<s></s></span>`;

// ------------------------------------------------------------------ search every city (GET /api/find: from TBO's catalogue, no prices)
let gRun = 0;
function gsearch() {
  const inp = $("gq"), box = $("gres");
  let items = [], at = -1, t;
  const hl = s => { const q = inp.value.trim().toLowerCase(), i = q ? (s || "").toLowerCase().indexOf(q) : -1;
    return i < 0 ? esc(s) : esc(s.slice(0, i)) + "<mark>" + esc(s.slice(i, i + q.length)) + "</mark>" + esc(s.slice(i + q.length)); };
  const open = on => { box.hidden = !on; inp.setAttribute("aria-expanded", on); if (!on) { at = -1; inp.removeAttribute("aria-activedescendant"); } };
  const mark = i => { items.forEach((x, k) => { x.classList.toggle("on", k === i); x.setAttribute("aria-selected", k === i); }); at = i;
    if (items[i]) { items[i].scrollIntoView({block: "nearest"}); inp.setAttribute("aria-activedescendant", items[i].id); } };
  const go = it => { open(false);
    if (it.dataset.city) { F.city = it.dataset.city; F.q = ""; F.amenity.clear(); hotels(); scrollTo(0, 0); }
    else location.hash = "#/hotel/" + encodeURIComponent(it.dataset.id); };
  const draw = (d, q) => {
    const cs = d.cities.map((c, i) => `<a class="gi" role="option" id="g-c${i}" href="#" data-city="${esc(c.city)}"><span class="cic">${esc(c.city[0])}</span>
      <span><b>${hl(c.city)}</b><span class="meta">${num(c.hotels)} hotels · show the city</span></span><span class="sp">City</span></a>`).join("");
    const hs = d.hotels.map((h, i) => `<a class="gi" role="option" id="g-h${i}" href="#/hotel/${encodeURIComponent(h.id)}" data-id="${esc(h.id)}"><span class="th">${img(h.photo, h.name)}</span>
      <span><b>${hl(h.name)}</b><span class="meta">${[h.stars ? starTxt(h.stars) : "", h.locality, h.city].filter(Boolean).map(esc).join(" · ")}</span></span>
      <span class="sp">${h.suppliers ? h.suppliers + (h.suppliers > 1 ? " suppliers" : " supplier") : "TBO only"}</span></a>`).join("");
    box.innerHTML = (cs ? `<h4>Cities</h4>${cs}` : "") + (hs ? `<h4>Hotels in every city</h4>${hs}` : "") +
      (!cs && !hs ? `<p class="gnone">No hotel, area or city called “${esc(q)}”.</p>`
        : d.total > d.hotels.length ? `<p class="gfoot">${d.hotels.length} of ${num(d.total)} hotels. Type more to narrow it down.</p>` : "");
    items = [...box.querySelectorAll(".gi")]; at = -1; open(true);
  };
  inp.oninput = () => { clearTimeout(t); const q = inp.value.trim();
    if (q.length < 2) { open(false); items = []; return; }
    t = setTimeout(async () => { const me = ++gRun;
      try { const d = await api("/api/find?q=" + encodeURIComponent(q)); if (me === gRun && inp.value.trim() === q) draw(d, q); } catch (e) { /* search service busy: try on the next key */ } }, 120); };
  inp.onkeydown = e => {
    if (e.key === "ArrowDown" && items.length) { e.preventDefault(); open(true); mark((at + 1) % items.length); }
    else if (e.key === "ArrowUp" && items.length) { e.preventDefault(); open(true); mark((at - 1 + items.length) % items.length); }
    else if (e.key === "Enter" && !box.hidden && items.length) { e.preventDefault(); go(items[Math.max(at, 0)]); }
    else if (e.key === "Escape") open(false);
  };
  inp.onfocus = () => { if (items.length && inp.value.trim().length >= 2) open(true); };
  box.onclick = e => { const it = e.target.closest(".gi"); if (it) { e.preventDefault(); go(it); } };
  box.onmousemove = e => { const it = e.target.closest(".gi"); if (it && items.indexOf(it) !== at) mark(items.indexOf(it)); };
}
addEventListener("pointerdown", e => { const b = $("gres"); if (b && !b.hidden && !e.target.closest("#gs")) { b.hidden = true; $("gq").setAttribute("aria-expanded", false); } });
addEventListener("keydown", e => { if (e.key === "/" && $("gq") && !/^(INPUT|TEXTAREA|SELECT)$/.test(document.activeElement.tagName)) { e.preventDefault(); $("gq").focus(); } });

// ------------------------------------------------------------------ hotels in a city
const F = {city: "Mumbai", stars: new Set(), amenity: new Set(), cancel: false, later: false, breakfast: false, max: 0, sort: "", q: ""};
let shownN = 20, backY = null, amOpen = false, lastD = null;
const filtered = () => F.stars.size || F.amenity.size || F.cancel || F.later || F.breakfast || F.max || F.q.trim();
const skRows = n => Array.from({length: n}, () => `<li class="sk-row" aria-hidden="true"><div class="sk ph"></div><div><div class="sk" style="width:34%;height:11px"></div><div class="sk" style="width:64%;height:30px;margin-top:14px"></div><div class="sk" style="width:46%;height:12px;margin-top:14px"></div><div class="sk" style="width:72%;height:12px;margin-top:24px"></div><div class="sk" style="width:58%;height:12px;margin-top:9px"></div></div><div class="sk-p"><div class="sk" style="width:62%;height:11px"></div><div class="sk" style="width:84%;height:38px;margin-top:14px"></div><div class="sk" style="width:70%;height:11px;margin-top:12px"></div></div></li>`).join("");

async function hotels() {
  const me = ++run; lastD = null;
  if (!V.querySelector(".lhead")) V.innerHTML = `<section class="lhead"><div class="sk" style="width:220px;height:12px"></div><div class="sk" style="width:420px;height:96px;margin-top:20px"></div></section><div style="margin-top:96px"><ol class="ledger">${skRows(3)}</ol></div>`;
  const st = await api("/api/status"); if (me !== run) return;
  STATUS = st;
  if (!st.cities.length) { V.innerHTML = `<div class="empty page"><h2>No hotels yet.</h2><p>TBO's catalogue is empty. Load it from the console, then come back.</p></div>`; return; }
  if (!st.cities.some(c => c.city === F.city)) F.city = st.cities[0].city;
  document.title = `Hotels in ${F.city} · TBO Voyage`;
  const total = st.cities.reduce((a, c) => a + c.hotels, 0);
  V.innerHTML = `<section class="lhead">
      <div class="gsearch" id="gs"><label class="gfind">${ICON_FIND}<input id="gq" type="search" placeholder="Search every city: a hotel, an area or a city" autocomplete="off" spellcheck="false"
        role="combobox" aria-expanded="false" aria-controls="gres" aria-autocomplete="list" aria-label="Search hotels in every city"><kbd aria-hidden="true">/</kbd></label>
        <div class="gres" id="gres" role="listbox" aria-label="Hotels and cities found" hidden></div></div>
      <p class="eyebrow">Hotels · ${st.cities.length} cities · ${num(total)} in TBO's catalogue</p>
      <div class="lhead-row"><h1 class="big" id="cityname">${esc(F.city)}</h1><p class="lede" id="lede">Asking the suppliers for prices…</p></div>
      <div class="cities" role="group" aria-label="City">${st.cities.map(c => `<button class="cx" type="button" data-city="${esc(c.city)}" aria-pressed="${c.city === F.city}">${esc(c.city)}<sup>${c.hotels}</sup></button>`).join("")}</div>
    </section>
    <div class="tools">
      <label class="find">${ICON_FIND}<input id="q" type="search" placeholder="Filter this city" autocomplete="off" value="${esc(F.q)}" aria-label="Filter this city by hotel name or area"></label>
      <div class="seg" role="group" aria-label="Sort by">${[["", "Recommended"], ["price", "Lowest price"], ["stars", "Most stars"]].map(([k, l]) => `<button type="button" data-sort="${k}" aria-pressed="${F.sort === k}">${l}</button>`).join("")}</div>
      <span class="count" id="n" aria-live="polite"></span>
      <div class="live" id="sups" aria-label="Supplier answers"></div>
    </div>
    <div class="lgrid">
      <aside class="rail" aria-label="Filters">
        <figure class="plot"><div class="fhead"><h3>Where they are</h3><b id="plot-n"></b></div>
          <svg id="plot" viewBox="0 0 300 200" role="img" aria-label="Positions of the hotels shown"></svg>
          <figcaption>Placed by each hotel's coordinates. Point at a hotel in the list to find it here.</figcaption></figure>
        <div class="fsec"><div class="fhead"><h3>Price for the stay</h3><b id="mx"></b></div><div class="hist" id="hist" aria-hidden="true"></div>
          <input type="range" id="max" min="5000" max="100000" step="2500" value="${F.max || 100000}" aria-label="Highest price for the stay"><div class="range-l"><span>₹5,000</span><span>No limit</span></div></div>
        <div class="fsec"><h3>Stars</h3><div class="tg" role="group" aria-label="Stars">${[5, 4, 3, 2].map(n => `<button type="button" data-star="${n}" aria-pressed="${F.stars.has(n)}">${n}★</button>`).join("")}</div></div>
        <div class="fsec"><h3>Terms</h3>${[["cancel", "Free cancellation"], ["later", "Pay later"], ["breakfast", "Breakfast included"]].map(([k, l]) => `<label class="ck"><input type="checkbox" data-k="${k}" ${F[k] ? "checked" : ""}><span>${l}</span></label>`).join("")}</div>
        <div class="fsec"><h3>Amenities</h3><div id="am"></div></div>
        <div class="clear" id="clear" ${filtered() ? "" : "hidden"}><button class="link" type="button" data-clear>Clear all filters</button></div>
      </aside>
      <section aria-label="Hotels"><ol class="ledger" id="list">${skRows(4)}</ol><div id="more"></div></section>
    </div>`;
  const mx = () => { const v = +$("max").value; $("mx").textContent = v >= 100000 ? "Any" : "≤ " + inr(v); if (lastD) hist(lastD.hotels); };
  mx();
  const reload = () => { $("clear").hidden = !filtered(); shownN = 20; load(); };
  V.querySelectorAll("[data-city]").forEach(b => b.onclick = () => {
    if (F.city === b.dataset.city) return;
    F.city = b.dataset.city; F.amenity.clear(); amOpen = false;
    V.querySelectorAll("[data-city]").forEach(x => x.setAttribute("aria-pressed", x === b));
    $("cityname").textContent = F.city; document.title = `Hotels in ${F.city} · TBO Voyage`;
    $("list").innerHTML = skRows(4); $("more").innerHTML = ""; $("lede").textContent = "Asking the suppliers for prices…"; lastD = null; reload();
  });
  $("max").oninput = mx; $("max").onchange = e => { F.max = +e.target.value >= 100000 ? 0 : +e.target.value; reload(); };
  V.querySelectorAll("[data-star]").forEach(b => b.onclick = () => { const n = +b.dataset.star; F.stars.has(n) ? F.stars.delete(n) : F.stars.add(n); b.setAttribute("aria-pressed", F.stars.has(n)); reload(); });
  V.querySelectorAll("[data-k]").forEach(b => b.onchange = () => { F[b.dataset.k] = b.checked; reload(); });
  V.querySelectorAll("[data-sort]").forEach(b => b.onclick = () => { F.sort = b.dataset.sort; V.querySelectorAll("[data-sort]").forEach(x => x.setAttribute("aria-pressed", x === b)); reload(); });
  $("am").onchange = e => { const a = e.target.dataset.a; if (!a) return; e.target.checked ? F.amenity.add(a) : F.amenity.delete(a); reload(); };
  $("am").onclick = e => { if (e.target.id === "am-more") { amOpen = !amOpen; amKey = ""; if (lastD) amen(lastD.amenities); } };
  gsearch();
  let qt; $("q").oninput = e => { clearTimeout(qt); qt = setTimeout(() => { F.q = e.target.value; $("clear").hidden = !filtered(); shownN = 20; if (lastD) paint(lastD); }, 110); };
  const list = $("list"), dot = id => $("plot").querySelector(`[data-id="${CSS.escape(id)}"]`);
  let hot = null;
  const mark = el => { const a = el && el.closest(".row"); const id = a && a.dataset.id; if (id === hot) return; if (hot) { const d = dot(hot); if (d) d.classList.remove("on"); } hot = id; if (id) { const d = dot(id); if (d) { d.classList.add("on"); d.parentNode.appendChild(d); } } };
  list.onmouseover = e => mark(e.target); list.onfocusin = e => mark(e.target); list.onmouseleave = () => mark(null);
  $("plot").onclick = e => { const id = e.target.dataset && e.target.dataset.id; if (id) location.hash = "#/hotel/" + encodeURIComponent(id); };

  let turn = 0, amKey = "";
  async function load() {
    const my = ++turn, q = new URLSearchParams({city: F.city, stream: 1, sort: F.sort, max: F.max || "", stars: [...F.stars].join(), amenity: [...F.amenity].join(), cancel: +F.cancel, later: +F.later, breakfast: +F.breakfast});
    try {
      const r = await fetch("/api/search?" + q);
      if (!r.ok) throw new Error((await r.json().catch(() => ({}))).error || "The search did not answer.");
      const rd = r.body.getReader(), dec = new TextDecoder(); let buf = "";
      for (;;) {
        const {done, value} = await rd.read(); if (done) break;
        buf += dec.decode(value, {stream: true}); const lines = buf.split("\n"); buf = lines.pop();
        if (my !== turn || me !== run) return rd.cancel();
        if (lines.length) paint(JSON.parse(lines[lines.length - 1]));
      }
    } catch (e) {
      if (my !== turn || me !== run) return;
      $("list").innerHTML = `<li class="empty"><h2>The search stopped.</h2><p>${esc(e.message)}</p><button class="btn" type="button" data-retry>Try again</button></li>`;
      $("more").innerHTML = ""; $("lede").textContent = "No answer from the search.";
      $("list").querySelector("[data-retry]").onclick = () => { $("list").innerHTML = skRows(4); load(); };
    }
  }
  function amen(all) {
    const key = all.join("|") + amOpen; if (key === amKey) return; amKey = key;
    const shown = amOpen ? all : all.slice(0, 8).concat(all.slice(8).filter(a => F.amenity.has(a)));
    $("am").innerHTML = shown.map(a => `<label class="ck"><input type="checkbox" data-a="${esc(a)}" ${F.amenity.has(a) ? "checked" : ""}><span>${esc(nice(a))}</span></label>`).join("")
      + (all.length > 8 ? `<button class="link am-more" type="button" id="am-more" aria-expanded="${amOpen}">${amOpen ? "Show fewer" : `Show all ${all.length}`}</button>` : "");
  }
  function hist(hs) {
    const lo = 5000, w = 5000, B = 19, c = Array(B).fill(0), cap = +$("max").value;
    hs.forEach(h => c[Math.min(B - 1, Math.max(0, Math.floor((h.offer.total - lo) / w)))]++);
    const m = Math.max(1, ...c);
    $("hist").innerHTML = c.map((n, i) => `<i class="${lo + i * w < cap ? "in" : ""}" style="height:${n ? Math.max(8, n / m * 100) : 0}%"></i>`).join("");
  }
  function plot(hs) {
    const svg = $("plot"), pts = hs.filter(h => h.lat != null && h.lon != null);
    $("plot-n").textContent = pts.length ? `${pts.length}` : "";
    if (!pts.length) { svg.innerHTML = `<text x="150" y="103" text-anchor="middle">No positions to show</text>`; return; }
    const W = 300, H = 200, P = 16, la = pts.map(h => h.lat), lo = pts.map(h => h.lon);
    const kx = Math.cos((Math.min(...la) + Math.max(...la)) / 2 * Math.PI / 180);
    const x0 = Math.min(...lo), y0 = Math.max(...la), sw = (Math.max(...lo) - x0) * kx || .01, sh = (y0 - Math.min(...la)) || .01;
    const s = Math.min((W - 2 * P) / sw, (H - 2 * P) / sh), ox = (W - sw * s) / 2, oy = (H - sh * s) / 2;
    const X = h => ox + (h.lon - x0) * kx * s, Y = h => oy + (y0 - h.lat) * s;
    const groups = {}; pts.forEach(h => { if (h.locality) (groups[h.locality] = groups[h.locality] || []).push(h); });
    const boxes = [], labels = Object.entries(groups).filter(([, g]) => g.length > 2).sort((a, b) => b[1].length - a[1].length).slice(0, 8).map(([n, g]) => {
      const cx = g.reduce((a, h) => a + X(h), 0) / g.length, cy = g.reduce((a, h) => a + Y(h), 0) / g.length - 9, w = n.length * 5.9 + 6;
      const anc = cx < w / 2 + 6 ? "start" : cx > W - w / 2 - 6 ? "end" : "middle", x0 = anc === "start" ? cx : anc === "end" ? cx - w : cx - w / 2;
      const b = [x0, cy - 9, x0 + w, cy + 3];
      if (boxes.length >= 4 || b[1] < 0 || boxes.some(o => b[0] < o[2] && b[2] > o[0] && b[1] < o[3] && b[3] > o[1])) return "";
      boxes.push(b); return `<text x="${cx.toFixed(1)}" y="${cy.toFixed(1)}" text-anchor="${anc}">${esc(n)}</text>`;
    }).join("");
    const grid = [1, 2, 3].map(i => `<line class="g" x1="${i * W / 4}" y1="0" x2="${i * W / 4}" y2="${H}"/><line class="g" x1="0" y1="${i * H / 4}" x2="${W}" y2="${i * H / 4}"/>`).join("");
    svg.innerHTML = grid + pts.slice().reverse().map(h => `<circle class="d ${h === hs[0] ? "top" : ""}" data-id="${esc(h.id)}" cx="${X(h).toFixed(1)}" cy="${Y(h).toFixed(1)}" r="${h === hs[0] ? 5.5 : 3.6}"><title>${esc(h.name)}, ${inr(h.offer.total)}</title></circle>`).join("") + labels;
    hot = null;
  }
  const row = (h, i) => `<li><a class="row" href="#/hotel/${encodeURIComponent(h.id)}" data-id="${esc(h.id)}">
      <div class="ph">${img(h.photo, h.name)}${h.n_photos > 1 ? `<span class="nph">${h.n_photos} photos</span>` : ""}</div>
      <div><div class="meta"><span class="rank">${String(i + 1).padStart(2, "0")}</span><span>${starTxt(h.stars)}</span><span>${esc([h.locality, h.city].filter(Boolean).join(", "))}</span></div>
        <h2>${esc(h.name)}</h2>
        <p class="am">${esc(h.amenities.slice(0, 5).map(nice).join(" / "))}${h.amenities.length > 5 ? ` <span>+${h.amenities.length - 5} more</span>` : ""}</p>
        <ul class="why">${h.reasons.map(r => `<li>${esc(r)}</li>`).join("")}</ul>
        <div class="score" title="Ranking score: ${esc(PARTS.map(([k, l, w]) => `${l} ${Math.round(h.parts[k] * w)}/${w}`).join(", "))}"><b>${Math.round(h.score)}</b><span>/100</span>${scoreBar(h.parts)}</div></div>
      <div class="pcol"><span class="eyebrow">${h.n_offers > 1 ? `Best of ${h.n_offers} offers` : "1 offer"}</span>
        <div class="price">${inr(h.offer.total)}</div><span class="per">${nights} nights, taxes included</span>
        <p class="room">${esc(h.offer.room)}<br><span>${esc(BOARD[h.offer.board] || h.offer.board)}</span></p>
        ${h.offer.old ? `<span class="flag" title="The supplier did not answer in time. This is its last price.">Last known price</span>` : ""}${h.offer.left ? `<span class="left">${h.offer.left} left at ${esc(h.offer.supplier)}</span>` : ""}
        <div class="codes" aria-label="Suppliers with a price: ${esc(h.suppliers.join(", "))}">${h.suppliers.slice().sort().map(c => `<span class="code ${c === h.offer.supplier ? "best" : ""}" title="Supplier ${esc(c)}${c === h.offer.supplier ? ", best offer" : ""}">${esc(c)}</span>`).join("")}</div></div></a></li>`;
  function paint(d) {
    lastD = d; setStay(d.stay);
    const q = F.q.trim().toLowerCase(), hs = q ? d.hotels.filter(h => (h.name + " " + (h.locality || "")).toLowerCase().includes(q)) : d.hotels;
    $("sups").innerHTML = live(d.suppliers); amen(d.amenities); hist(d.hotels); plot(hs);
    $("lede").innerHTML = `${d.total} hotels in ${esc(d.city || F.city)}. <b>${d.hotels.length}</b> ${d.hotels.length === 1 ? "has" : "have"} a price for this stay${F.stars.size || F.amenity.size || F.cancel || F.later || F.breakfast || F.max ? " and fit your filters" : ""}${d.done ? "" : ", more coming"}.`;
    $("n").innerHTML = q ? `<b>${hs.length}</b> match “${esc(F.q.trim())}”` : `<b>${hs.length}</b> of ${d.total}`;
    if (!hs.length) {
      $("more").innerHTML = "";
      $("list").innerHTML = d.done ? `<li class="empty"><h2>Nothing fits.</h2><p>No hotel in ${esc(F.city)}${q ? ` called “${esc(F.q.trim())}”` : ""} has a price for this stay with these filters.</p>${filtered() ? `<button class="btn ghost" type="button" data-clear>Clear all filters</button>` : ""}</li>` : skRows(4);
      return;
    }
    $("list").innerHTML = hs.slice(0, shownN).map(row).join("");
    const left = hs.length - shownN;
    $("more").innerHTML = left > 0 ? `<div class="more-w"><button class="btn ghost" type="button" id="more-b">Show ${Math.min(20, left)} more<span>${left} left</span></button></div>` : "";
    if (left > 0) $("more-b").onclick = () => { shownN += 20; paint(lastD); };
    if (backY != null && d.done) { const y = backY; backY = null; requestAnimationFrame(() => scrollTo(0, y)); }
  }
  V.onclick = e => {
    if (!e.target.closest("[data-clear]")) return;
    F.stars.clear(); F.amenity.clear(); F.cancel = F.later = F.breakfast = false; F.max = 0; F.q = ""; amKey = "";
    $("q").value = ""; $("max").value = 100000; mx();
    V.querySelectorAll("[data-star]").forEach(b => b.setAttribute("aria-pressed", false)); V.querySelectorAll("[data-k]").forEach(b => b.checked = false);
    reload();
  };
  load();
}

// ------------------------------------------------------------------ one hotel
const skDetail = () => `<div class="band"><div class="crumbs"><div class="sk" style="width:240px;height:11px"></div></div><div class="hhead"><div><div class="sk" style="width:180px;height:11px"></div><div class="sk" style="width:70%;height:84px;margin-top:20px"></div><div class="sk" style="width:46%;height:14px;margin-top:20px"></div></div><div class="sk" style="height:236px;border-radius:8px"></div></div><div class="gal n5"><div class="sk"></div><div class="sk"></div><div class="sk"></div><div class="sk"></div><div class="sk"></div></div></div>`;

async function hotel(id) {
  const me = ++run; V.innerHTML = skDetail(); V.style.removeProperty("--tint");
  const [h, st] = await Promise.all([api("/api/hotel/" + encodeURIComponent(id)), STATUS ? STATUS : api("/api/status").catch(() => null)]);
  if (me !== run) return;
  if (st) STATUS = st; setStay(h.stay);
  document.title = `${h.name} · TBO Voyage`;
  const KIND = Object.fromEntries(((STATUS || {}).suppliers || []).map(s => [s.code, (s.name.split(" - ")[1] || "").trim()]));
  const offers = h.rates.flatMap(r => r.offers), top = offers.slice().sort((a, b) => b.score - a.score)[0];
  const RT = Object.fromEntries(h.room_types.map(r => [r.id, r]));
  const cols = [...new Set(offers.map(o => o.supplier))].sort();
  const sups = [...new Set([...h.listed_by, ...cols])].sort();
  const ph = h.photos, k = Math.min(5, ph.length), extra = ph.length - k;
  const from = h.source === "catalogue" ? ["TBO's catalogue"] : [];
  const built = from.concat(h.listed_by.map(c => "supplier " + c));
  const list = a => a.length < 2 ? a.join("") : a.slice(0, -1).join(", ") + " and " + a[a.length - 1];
  const osm = h.lat != null ? `https://www.openstreetmap.org/?mlat=${h.lat}&mlon=${h.lon}#map=17/${h.lat}/${h.lon}` : "";
  const coord = h.lat != null ? `${Math.abs(h.lat).toFixed(4)}° ${h.lat >= 0 ? "N" : "S"}, ${Math.abs(h.lon).toFixed(4)}° ${h.lon >= 0 ? "E" : "W"}` : "";
  const fromSup = h.amenities.filter(a => a.source !== "catalogue").length;

  const cell = (r, i, c) => {
    const o = r.offers.find(x => x.supplier === c); if (!o) return `<td><span class="na">Not offered</span></td>`;
    const j = r.offers.indexOf(o), lo = Math.min(...r.offers.map(x => x.total)), many = r.offers.length > 1;
    const isTop = many && j === 0, isLow = many && o.total === lo && j !== 0;
    return `<td><button class="cell ${isTop ? "top" : ""}" type="button" data-r="${i}" data-o="${j}" aria-label="Check supplier ${esc(c)}'s price for ${esc(r.room)}, ${esc(BOARD[r.board] || r.board)}: ${inr(o.total)}">
      ${isTop || isLow || o.old ? `<span class="marks">${isTop ? `<span class="tag s">Top score</span>` : ""}${isLow ? `<span class="tag">Lowest</span>` : ""}${o.old ? `<span class="flag">Last known</span>` : ""}</span>` : ""}
      <span class="pl"><span class="p price">${inr(o.total)}</span><span class="sc" title="Ranking score">${Math.round(o.score)}<small>/100</small></span></span><span class="t">${cancelS(o.cancel_h)}<br>${o.pay_later ? "Pay later" : "Pay now"}${o.left ? ` · ${o.left} left` : ""}</span><span class="go">Check price →</span></button></td>`;
  };
  const spread = r => {
    if (r.offers.length < 2) return "";
    const t = r.offers.map(o => o.total), lo = Math.min(...t), hi = Math.max(...t);
    return `<div class="spread"><span class="eyebrow">Spread ${inr(hi - lo)}</span><div class="trk" aria-hidden="true">${r.offers.slice().sort((a, b) => b.total - a.total).map(o => `<i class="${o.total === lo ? "lo" : ""}" style="left:${hi > lo ? (o.total - lo) / (hi - lo) * 100 : 50}%" title="Supplier ${esc(o.supplier)}: ${inr(o.total)}">${esc(o.supplier)}</i>`).join("")}</div></div>`;
  };
  const terms = c => {
    const os = offers.filter(o => o.supplier === c); if (!os.length) return "";
    const can = [...new Set(os.map(o => o.cancel_h))].sort((a, b) => (b ?? -1) - (a ?? -1)).map(cancel);
    const pl = os.filter(o => o.pay_later).length;
    return `<tr><th scope="row"><span class="code">${esc(c)}</span>Supplier ${esc(c)}</th><td>${can.map(esc).join("<br>")}</td><td>${pl === os.length ? "Pay later" : pl ? `Pay later on ${pl} of ${os.length} offers` : "Pay when booking"}</td><td>${os.length} offer${os.length > 1 ? "s" : ""}</td></tr>`;
  };

  V.innerHTML = `<div class="band" id="band">
      <nav class="crumbs" aria-label="Breadcrumb"><a href="#/" data-go-city="${esc(h.city)}">Hotels</a><span aria-hidden="true">/</span><a href="#/" data-go-city="${esc(h.city)}">${esc(h.city)}</a>${h.locality ? `<span aria-hidden="true">/</span><span>${esc(h.locality)}</span>` : ""}</nav>
      <header class="hhead">
        <div><p class="eyebrow">${esc([starTxt(h.stars), h.chain].filter(Boolean).join(" · "))}</p><h1>${esc(h.name)}</h1><p class="addr">${esc(h.address || [h.locality, h.city].filter(Boolean).join(", "))}</p></div>
        ${top ? `<aside class="ticket" id="ticket" aria-label="Best offer">
          <div class="tk-a"><p class="eyebrow">Best offer · ${Math.round(top.score)} of 100 points</p><p class="price">${inr(top.total)}<small>${h.stay ? h.stay.nights : nights} nights, taxes included</small></p></div>
          <div class="tk-b"><p>${esc(top.room)} · ${esc(BOARD[top.board] || top.board)}</p><p class="tk-s">Supplier ${esc(top.supplier)} · ${esc(cancelS(top.cancel_h))} · ${top.pay_later ? "pay later" : "pay now"}</p>
            <div class="tk-act"><button class="btn" type="button" data-top>Check this price</button><button class="btn ghost" type="button" data-jump="rooms">All ${offers.length} offers</button></div></div></aside>`
        : `<aside class="ticket none" id="ticket"><div class="tk-a" style="height:auto"><p class="eyebrow">No price for this stay</p><p style="margin-top:10px;color:var(--ink-2)">None of the suppliers has a room here for these dates.</p></div></aside>`}
      </header>
      ${k ? `<div class="gal n${k}">${ph.slice(0, k).map((p, i) => `<figure><button type="button" data-ph="${i}" aria-label="Open photo ${i + 1} of ${ph.length}, from ${esc(srcName(p.source))}">${img(p.url, `${h.name}, photo ${i + 1}`, i === 0 ? 'id="hero" loading="eager"' : "")}</button><figcaption>Photo from ${esc(srcName(p.source))}</figcaption>${i === k - 1 && extra > 0 ? `<button class="all" type="button" data-ph="${k}">+${extra} more</button>` : ""}</figure>`).join("")}</div>`
        : `<div class="gal n1" style="height:280px">${img("", h.name)}</div>`}
    </div>
    <nav class="subnav" aria-label="On this page">
      <button type="button" data-jump="rooms">Rooms and prices</button><button type="button" data-jump="amen">Amenities</button><button type="button" data-jump="where">Location</button><button type="button" data-jump="terms">Policies</button>
      <a class="sn-ext" href="#/compare/${encodeURIComponent(h.id)}">How this listing was built →</a>
      ${top ? `<div class="sn-price" id="snp"><span class="price"><small>Best offer</small>${inr(top.total)}</span><button class="btn sm" type="button" data-top tabindex="-1">Check price</button></div>` : ""}
    </nav>
    <section class="sec" id="rooms"><div class="sec-h"><span class="sn">01</span><h2>Rooms and prices</h2><div class="live" aria-label="Supplier answers">${live(h.suppliers)}</div></div>
          ${h.rates.length ? `<p class="sec-lede">${offers.length} offer${offers.length > 1 ? "s" : ""} for ${h.rates.length} room${h.rates.length > 1 ? "s" : ""} from ${cols.length} supplier${cols.length > 1 ? "s" : ""}, for the whole stay with taxes. Pick a price to ask the supplier whether it still holds.</p>
          <table class="mx"><thead><tr><th scope="col">Room</th>${cols.map(c => `<th scope="col"><b>Supplier ${esc(c)}</b>${esc(KIND[c] || "")}</th>`).join("")}</tr></thead>
            <tbody>${h.rates.map((r, i) => { const t = RT[r.room_type] || {}; return `<tr><th scope="row"><div class="rname">${esc(r.room)}</div><div class="rmeta">${esc([t.size && `${Math.round(t.size)} m²`, t.guests && `Up to ${t.guests} guests`, BOARD[r.board] || r.board].filter(Boolean).join(" · "))}</div>${spread(r)}</th>${cols.map(c => cell(r, i, c)).join("")}</tr>`; }).join("")}</tbody></table>`
          : `<div class="empty" style="padding:24px 0 8px"><h2 style="font-size:34px">No room for these dates.</h2><p>None of the suppliers has a room here for this stay.</p></div>`}
    </section>
    <div class="hbody">
      <div>
        <section class="sec" id="amen"><div class="sec-h"><span class="sn">02</span><h2>Amenities</h2><span class="eyebrow">${h.amenities.length} listed</span></div>
          ${h.amenities.length ? `<ul class="amen">${h.amenities.map(a => `<li>${esc(nice(a.name))}${a.source !== "catalogue" ? `<span title="Filled in from supplier ${esc(a.source)}">via ${esc(a.source)}</span>` : ""}</li>`).join("")}</ul>
            ${fromSup ? `<p class="note">“via” marks the ${fromSup} amenit${fromSup > 1 ? "ies" : "y"} that a supplier added. TBO's own details are never replaced.</p>` : ""}` : `<p class="muted">No amenities are listed for this hotel.</p>`}
        </section>
        <section class="sec" id="where"><div class="sec-h"><span class="sn">03</span><h2>Location</h2></div>
          <div class="loc"><div><p class="where">${esc(h.address || "Address not listed")}</p>${osm ? `<a class="btn ghost sm ext" href="${esc(osm)}" target="_blank" rel="noopener">Open in OpenStreetMap ↗</a>` : ""}</div>
            <dl class="facts">${h.locality ? `<div><dt>Area</dt><dd>${esc(h.locality)}</dd></div>` : ""}<div><dt>City</dt><dd>${esc(h.city)}</dd></div>${coord ? `<div><dt>Coordinates</dt><dd class="mono">${coord}</dd></div>` : ""}<div><dt>Phone</dt><dd>${h.phone ? `<a href="tel:${esc(h.phone.replace(/\s/g, ""))}">${esc(h.phone)}</a>` : `<span class="muted">Not listed</span>`}</dd></div></dl></div>
        </section>
        <section class="sec" id="terms"><div class="sec-h"><span class="sn">04</span><h2>Policies</h2></div>
          <p class="sec-lede">Check-in ${h.stay ? new Date(h.stay.check_in + "T00:00:00").toLocaleDateString("en-GB", {day: "numeric", month: "long", year: "numeric"}) : ""}, ${h.stay ? h.stay.nights : nights} nights, ${h.stay ? h.stay.adults : 2} adults. Every price includes taxes. Terms differ between suppliers, even for the same room.</p>
          ${cols.length ? `<table class="pol"><thead><tr><th scope="col">Supplier</th><th scope="col">Cancellation</th><th scope="col">Payment</th><th scope="col">Offers</th></tr></thead><tbody>${cols.map(terms).join("")}</tbody></table>` : ""}
        </section>
      </div>
      <aside class="side">
        ${top ? `<div class="blk"><p class="eyebrow">Why supplier ${esc(top.supplier)} ranks first</p><h3>${Math.round(top.score)} of 100 points</h3>
          <div class="brk">${PARTS.map(([key, l, w]) => `<div><span>${l}</span><b><i style="width:${top.parts[key] * 100}%"></i></b><em>${+(top.parts[key] * w).toFixed(1)}<small>/${w}</small></em></div>`).join("")}</div></div>` : ""}
        <div class="blk"><p class="eyebrow">Supplier record</p><table class="rec"><tbody>${sups.map(c => { const r = h.reliability[c] || {}; return `<tr><th scope="row"><span class="code ${top && c === top.supplier ? "best" : ""}">${esc(c)}</span>Supplier ${esc(c)}<small>${esc(KIND[c] || "")}</small></th><td>${r.n ? `${pct(r.confirmed)} confirmed<small>of ${num(r.n)} bookings</small>` : `<span class="muted">No record</span>`}</td><td>${r.ms ? `${(r.ms / 1000).toFixed(1)} s<small>to answer</small>` : ""}</td></tr>`; }).join("")}</tbody></table></div>
        <div class="blk"><p class="eyebrow">One listing, ${built.length} source${built.length > 1 ? "s" : ""}</p><p>Merged from ${esc(list(built))}. <a class="link" href="#/compare/${encodeURIComponent(h.id)}">See how</a></p></div>
      </aside>
    </div>`;

  const hero = $("hero");
  if (hero) { const t = () => tint(hero); hero.complete ? t() : hero.addEventListener("load", t, {once: true}); }
  V.querySelectorAll("[data-r]").forEach(b => b.onclick = () => check(h, h.rates[b.dataset.r].offers[b.dataset.o]));
  V.querySelectorAll("[data-top]").forEach(b => b.onclick = () => check(h, top));
  V.querySelectorAll("[data-ph]").forEach(b => b.onclick = () => lightbox(ph, +b.dataset.ph, h.name));
  V.querySelectorAll("[data-jump]").forEach(b => b.onclick = () => $(b.dataset.jump).scrollIntoView({behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth"}));
  V.querySelectorAll("[data-go-city]").forEach(a => a.onclick = () => { F.city = a.dataset.goCity; backY = null; });
  // Section highlight in the sub-nav, and the price that appears once the ticket scrolls away.
  const secs = ["rooms", "amen", "where", "terms"].map($), nav = V.querySelectorAll(".subnav [data-jump]");
  const spy = new IntersectionObserver(() => {
    let cur = secs[0]; secs.forEach(s => { if (s.getBoundingClientRect().top < 140) cur = s; });
    nav.forEach(b => b.classList.toggle("on", b.dataset.jump === cur.id));
  }, {rootMargin: "-120px 0px -55% 0px", threshold: [0, 1]});
  secs.forEach(s => spy.observe(s));
  const snp = $("snp");
  if (snp) new IntersectionObserver(([e]) => { const on = !e.isIntersecting && e.boundingClientRect.top < 0; snp.classList.toggle("show", on); snp.querySelector("button").tabIndex = on ? 0 : -1; }).observe($("ticket"));
}
function tint(im) {
  try {
    const c = document.createElement("canvas"); c.width = c.height = 24;
    const x = c.getContext("2d", {willReadFrequently: true}), w = im.naturalWidth, hh = im.naturalHeight;
    x.drawImage(im, w * .28, hh * .2, w * .44, hh * .55, 0, 0, 24, 24);
    const d = x.getImageData(0, 0, 24, 24).data; let r = 0, g = 0, b = 0, n = 0;
    for (let i = 0; i < d.length; i += 4) { const R = d[i], G = d[i + 1], B = d[i + 2]; if (Math.max(R, G, B) - Math.min(R, G, B) < 28) continue; r += R; g += G; b += B; n++; }
    if (n > 30) V.style.setProperty("--tint", `rgb(${r / n | 0} ${g / n | 0} ${b / n | 0})`);
  } catch (e) { /* the page keeps its neutral band */ }
}

// ------------------------------------------------------------------ photos, full screen
function lightbox(ps, i, name) {
  const back = document.activeElement;
  const show = () => {
    const p = ps[i];
    LB.innerHTML = `<div class="lb-stage"><img src="${esc(p.url)}" alt="${esc(name)}, photo ${i + 1} of ${ps.length}"></div>
      <div class="lb-bar"><button type="button" data-d="-1" aria-label="Previous photo">←</button><span>${i + 1} / ${ps.length} · Photo from ${esc(srcName(p.source))}</span><button type="button" data-d="1" aria-label="Next photo">→</button><button class="x" type="button" data-close aria-label="Close photos">✕</button></div>`;
    LB.querySelectorAll("[data-d]").forEach(b => b.onclick = () => { i = (i + +b.dataset.d + ps.length) % ps.length; show(); LB.querySelector(`[data-d="${b.dataset.d}"]`).focus(); });
    LB.querySelector("[data-close]").onclick = shut;
  };
  const shut = () => { LB.hidden = true; LB.innerHTML = ""; LB.onkeydown = null; if (back) back.focus(); };
  LB.hidden = false; LB.setAttribute("role", "dialog"); LB.setAttribute("aria-modal", "true"); LB.setAttribute("aria-label", `Photos of ${name}`);
  show(); LB.querySelector("[data-close]").focus();
  LB.onclick = e => { if (e.target === LB || e.target.classList.contains("lb-stage")) shut(); };
  LB.onkeydown = e => {
    if (e.key === "Escape") shut();
    else if (e.key === "ArrowRight" || e.key === "ArrowLeft") { i = (i + (e.key === "ArrowRight" ? 1 : -1) + ps.length) % ps.length; show(); LB.querySelector("[data-close]").focus(); }
    else trap(e, LB);
  };
}
function trap(e, root) {
  if (e.key !== "Tab") return;
  const f = [...root.querySelectorAll("button, a[href], input, select")].filter(x => !x.disabled && x.offsetParent !== null); if (!f.length) return;
  if (e.shiftKey && document.activeElement === f[0]) { e.preventDefault(); f[f.length - 1].focus(); }
  else if (!e.shiftKey && document.activeElement === f[f.length - 1]) { e.preventDefault(); f[0].focus(); }
}

// ------------------------------------------------------------------ live price check
let lastFocus = null;
function box(html) {
  if (M.hidden) lastFocus = document.activeElement;
  M.hidden = false; M.innerHTML = `<div class="box" role="dialog" aria-modal="true" aria-labelledby="bx-t" tabindex="-1">${html}</div>`;
  M.querySelectorAll("[data-x]").forEach(b => b.onclick = close);
  (M.querySelector("[data-focus]") || M.querySelector(".box")).focus();
}
function close() { M.hidden = true; M.innerHTML = ""; if (lastFocus && lastFocus.focus) lastFocus.focus(); lastFocus = null; }
M.onclick = e => { if (e.target === M && !M.dataset.busy) close(); };
document.addEventListener("keydown", e => {
  if (!LB.hidden) return;
  if (!M.hidden) { if (e.key === "Escape" && !M.dataset.busy) close(); else trap(e, M); }
});
const what = (o, label) => `<div class="ocard">${label ? `<p class="eyebrow">${label}</p>` : ""}<div class="ocard-r"><div><b>${esc(o.room)}</b><span>${esc(BOARD[o.board] || o.board || "")} · Supplier ${esc(o.supplier)}</span><span>${esc(cancel(o.cancel_h))} · ${o.pay_later ? "pay later" : "pay now"}</span></div><div class="price">${inr(o.total)}</div></div></div>`;
const demo = (go, label) => go ? `<button class="link" type="button" id="go">${label} for ${inr(go.total)}</button>` : "";
const FINE = `<p class="fine">Prices are for the whole stay with taxes. A demo booking goes to a mock supplier, and nothing is charged.</p>`;

async function check(h, o) {
  box(`<p class="eyebrow">Supplier ${esc(o.supplier)} · ${esc(o.room)}</p><h2 id="bx-t">Checking the price…</h2><div class="prog" role="progressbar" aria-label="Waiting for the supplier"><i></i></div><p>The supplier is asked for this exact room and stay. It has up to 8 seconds to answer.</p><div class="bx-act"><button class="btn ghost" type="button" data-x data-focus>Cancel</button></div>`);
  const mine = M.firstChild;
  let d; try { d = await api("/api/check", {hotel: h.id, offer: o}); } catch (e) { if (M.firstChild !== mine) return; return box(`<p class="eyebrow">Supplier ${esc(o.supplier)}</p><h2 id="bx-t">Not possible right now</h2><p>${esc(e.message)}</p><div class="bx-act"><button class="btn" type="button" data-x data-focus>Close</button></div>`); }
  if (M.hidden || M.firstChild !== mine) return;
  const secs = `Checked with supplier ${esc(o.supplier)} in ${(d.ms / 1000).toFixed(1)} s`, go = d.offer || d.next;
  const body = {
    same: () => `<p class="eyebrow">${secs}</p><h2 id="bx-t">The price holds.</h2>${what(d.offer)}`,
    changed: () => `<p class="eyebrow">${secs}</p><h2 id="bx-t">The price has changed.</h2><p class="was">Was <s>${inr(o.total)}</s> · now ${inr(d.offer.total)}</p>${what(d.offer)}`,
    sold_out: () => `<p class="eyebrow">${secs}</p><h2 id="bx-t">Just sold out at supplier ${esc(o.supplier)}.</h2>${d.next ? what(d.next, `Next best for the same room · supplier ${esc(d.next.supplier)}`) : "<p>No other supplier has this room now.</p>"}`,
    no_answer: () => `<p class="eyebrow">Supplier ${esc(o.supplier)} · no answer in time</p><h2 id="bx-t">Supplier ${esc(o.supplier)} did not answer.</h2>${d.next ? what(d.next, `Next best for the same room · supplier ${esc(d.next.supplier)}`) : "<p>No other supplier has this room now.</p>"}`,
  }[d.state];
  box((body ? body() : `<h2 id="bx-t">No answer</h2>`) + `<div class="bx-act"><button class="btn" type="button" data-x data-focus>Done</button>${demo(go, "Try a demo booking")}</div>${FINE}`);
  if (go) $("go").onclick = () => book(h, go);
}
async function book(h, o) {
  const key = Date.now().toString(36) + Math.random().toString(36).slice(2, 10);
  M.dataset.busy = 1; box(`<p class="eyebrow">Demo booking · supplier ${esc(o.supplier)}</p><h2 id="bx-t">Waiting for the supplier…</h2><div class="prog"><i></i></div><p>Waiting for supplier ${esc(o.supplier)} to confirm.</p>`);
  let d; try { d = await api("/api/book", {key, hotel: h.id, offer: o}); } catch (e) { d = {state: "error", msg: e.message}; }
  delete M.dataset.busy;
  const n = d.next, ok = `<div class="bx-act"><button class="btn" type="button" data-x data-focus>Close</button></div>`;
  box(d.state === "confirmed" ? `<p class="eyebrow">Demo booking · mock supplier</p><h2 id="bx-t">Confirmed.</h2><p>Supplier ${esc(d.supplier)} confirmed. Reference <b class="mono">${esc(d.ref)}</b>.</p>${what(o)}${ok}`
    : d.state === "unknown" ? `<p class="eyebrow">Demo booking</p><h2 id="bx-t">Not confirmed yet.</h2><p>Supplier ${esc(d.supplier)} did not answer in time. Nothing is booked elsewhere, so there can never be two rooms.</p>${ok}`
    : d.state === "error" ? `<p class="eyebrow">Demo booking</p><h2 id="bx-t">Not booked.</h2><p>${esc(d.msg)}</p>${ok}`
    : `<p class="eyebrow">Demo booking · nothing was booked</p><h2 id="bx-t">${{failed: "The supplier declined.", sold_out: "Just sold out.", changed: "The price has just changed."}[d.state] || "Not booked."}</h2>${n ? what(n, `Next best for the same room · supplier ${esc(n.supplier)}`) : "<p>No other supplier has this room now.</p>"}<div class="bx-act"><button class="btn" type="button" data-x data-focus>Done</button>${demo(n, "Try it")}</div>`);
  if (n && $("go")) $("go").onclick = () => book(h, n);
}

// ------------------------------------------------------------------ sightseeing
const TF = {city: "Agra", place: "", inc: new Set(), private: false};
async function tours() {
  const me = ++run, d = await api("/api/tours?city=" + encodeURIComponent(TF.city)); if (me !== run) return;
  setStay(d.stay); document.title = "Sightseeing · TBO Voyage";
  if (!d.cities.length) { V.innerHTML = `<div class="empty page"><h2>No tours yet.</h2><p>Merge a tour supplier in the console under Sightseeing, then come back.</p></div>`; return; }
  if (!d.cities.some(c => c.city === TF.city)) { TF.city = d.cities[0].city; return tours(); }
  const used = d.places.filter(p => p.tours);
  const show = () => {
    const ts = d.tours.filter(t => (!TF.place || t.attraction_ids.includes(TF.place)) && [...TF.inc].every(i => t.inclusions.includes(i)) && (!TF.private || t.private));
    $("tn").innerHTML = `<b>${ts.length}</b> tours · ${ts.reduce((a, t) => a + t.offers.length, 0)} supplier offers`;
    $("tl").innerHTML = ts.slice(0, 60).map((t, n) => `<li class="trow"><div>
        <div class="meta"><span class="rank">${String(n + 1).padStart(2, "0")}</span><span>${time(t.minutes)}</span><span>${t.private ? "Private" : "Shared"}</span>${t.access === "premium" ? "<span>Premium access</span>" : ""}</div>
        <h2>${esc(t.title)}</h2>${t.places && t.places.length ? `<p class="am">${esc(t.places.join(" / "))}</p>` : ""}
        <ul class="why">${t.reasons.map(r => `<li>${esc(r)}</li>`).join("")}</ul>
        <div class="chips">${t.inclusions.map(i => `<span class="tag">${esc(INC[i] || i)}</span>`).join("")}</div></div>
      <div class="toffers">${t.offers.map((o, i) => `<div class="to" title="${esc(o.title)}"><span class="code ${i === 0 && t.offers.length > 1 ? "best" : ""}">${esc(o.supplier)}</span><span class="t">${i === 0 && t.offers.length > 1 ? "<b>Best choice</b>" : ""}${esc(cancelS(o.cancel_h))} · ${o.pay_later ? "pay later" : "pay now"}</span><span class="price">${inr(o.total)}</span></div>`).join("")}</div></li>`).join("")
      || `<li class="empty"><h2>Nothing fits.</h2><p>No tour in ${esc(TF.city)} matches these filters.</p></li>`;
  };
  V.innerHTML = `<section class="lhead"><p class="eyebrow">Sightseeing · ${d.cities.length} cities</p>
      <div class="lhead-row"><h1 class="big">${esc(TF.city)}</h1><p class="lede">${d.tours.length} tours to ${used.length} places, each compared across tour suppliers. Prices for 2 adults, taxes included.</p></div></section>
    <div class="tools" style="margin-top:30px">
      <label class="sel">City<select id="tc">${d.cities.map(c => `<option ${c.city === TF.city ? "selected" : ""}>${esc(c.city)}</option>`).join("")}</select></label>
      <label class="sel">Place<select id="tp"><option value="">All places</option>${used.map(p => `<option value="${esc(p.id)}" ${TF.place === p.id ? "selected" : ""}>${esc(p.name)} (${p.tours})</option>`).join("")}</select></label>
      <span class="count" id="tn" aria-live="polite"></span></div>
    <div class="lgrid"><aside class="rail" aria-label="Filters">
        <div class="fsec" style="border-top:0;padding-top:0"><h3>Must include</h3>${Object.entries(INC).filter(([k]) => k !== "ticket").map(([k, l]) => `<label class="ck"><input type="checkbox" data-i="${k}" ${TF.inc.has(k) ? "checked" : ""}><span>${l}</span></label>`).join("")}</div>
        <div class="fsec"><h3>Group</h3><label class="ck"><input type="checkbox" id="pv" ${TF.private ? "checked" : ""}><span>Private tours only</span></label></div></aside>
      <section aria-label="Tours"><ol class="ledger" id="tl"></ol><p class="credit">Places: Wikidata, and data © OpenStreetMap contributors.</p></section></div>`;
  $("tc").onchange = e => { TF.city = e.target.value; TF.place = ""; tours(); };
  $("tp").onchange = e => { TF.place = e.target.value; show(); };
  $("pv").onchange = e => { TF.private = e.target.checked; show(); };
  V.querySelectorAll("[data-i]").forEach(b => b.onchange = () => { b.checked ? TF.inc.add(b.dataset.i) : TF.inc.delete(b.dataset.i); show(); });
  show();
}

// ------------------------------------------------------------------ before and after
async function compare() {
  const me = ++run, d = await api("/api/compare"); if (me !== run) return;
  document.title = "Before and after · TBO Voyage";
  const S = d.steps, a = S[0], z = S[S.length - 1], p = (x, k) => x.hotels ? Math.round(100 * x[k] / x.hotels) : 0, pc = (x, k) => p(x, k) + "%";
  const cols = [["hotels", "Hotels", num], ["bookable", "With prices", num], ["several", "At 2+ suppliers", num], ["phone", "Phone", null], ["stars", "Stars", null], ["with_photos", "Photos", null], ["with_amenities", "Amenities", null], ["photos", "All photos", num], ["rooms", "Room types", num]];
  V.innerHTML = `<section class="lhead"><p class="eyebrow">Before and after merging</p>
      <div class="lhead-row"><h1 class="big md">What merging added</h1><p class="lede">TBO's catalogue on its own, then after each supplier was merged in. The same hotels, counted the same way.</p></div></section>
    ${S.length > 1 ? `<div class="kp">${[["Hotels", num(a.hotels), num(z.hotels)], ["Hotels with prices", num(a.bookable), num(z.bookable)], ["Hotels with a photo", pc(a, "with_photos"), pc(z, "with_photos")], ["Hotels with a phone number", pc(a, "phone"), pc(z, "phone")]]
      .map(([l, x, y]) => `<div><p class="eyebrow">${l}</p><p class="v num">${y}</p><p class="was">Before: ${x}</p></div>`).join("")}</div>`
      : `<div class="empty page"><h2>Nothing merged yet.</h2><p>This is TBO's catalogue alone. Press Merge in the console and come back.</p></div>`}
    <div class="tblw"><table class="tbl"><thead><tr><th scope="col">Step</th>${cols.map(c => `<th scope="col">${c[1]}</th>`).join("")}</tr></thead>
      <tbody>${S.map((s, i) => `<tr class="${i === S.length - 1 && S.length > 1 ? "now" : ""}"><th scope="row">${esc(s.label)}</th>${cols.map(([k, , f]) => f ? `<td>${f(s[k])}</td>` : `<td><span class="pc">${pc(s, k)}<i style="--w:${p(s, k)}%"></i></span></td>`).join("")}</tr>`).join("")}</tbody></table></div>
    <section class="sec" style="padding-bottom:104px"><div class="sec-h" style="border-top:0"><h2>See it on one hotel</h2><span class="eyebrow">${d.hotels.length ? `${d.hotels.length} hotels where suppliers filled gaps` : ""}</span></div>
      ${d.hotels.length ? `<ol class="picks">${d.hotels.map(h => `<li><a href="#/compare/${encodeURIComponent(h.id)}"><span class="pk-n">${esc(h.name)}</span><span class="pk-c">${esc(h.city)} · TBO and ${h.suppliers} supplier${h.suppliers > 1 ? "s" : ""}</span>
        <span class="pk-d">Photos ${h.photos_before} → <b>${h.photos_now}</b></span><span class="pk-d">Amenities ${h.amenities_before} → <b>${h.amenities_now}</b></span><span class="arr" aria-hidden="true">→</span></a></li>`).join("")}</ol>` : `<p class="muted">Shown after the first merge.</p>`}</section>`;
}
async function compareOne(id) {
  const me = ++run, d = await api("/api/compare/" + encodeURIComponent(id)); if (me !== run) return;
  const strip = ps => `<div class="strip">${ps.length ? ps.map(p => `<img src="${esc(p.url || p)}" alt="" loading="lazy" ${p.source ? `title="Photo from ${esc(srcName(p.source))}"` : ""}>`).join("") : `<div class="nopic"><small>No photo</small></div>`}</div>`;
  const val = v => v == null || v === "" ? `<span class="miss">Missing</span>` : esc(v);
  const line = (k, v) => `<div><dt>${k}</dt><dd>${val(v)}</dd></div>`;
  const src = s => s === "TBO" || s === "catalogue" ? `<span class="tag">TBO</span>` : s ? `<span class="tag s">Supplier ${esc(s)}</span>` : "";
  const part = (t, x, extra = "") => `<article class="lst"><header><b>${t}</b><span class="eyebrow">${extra}</span></header>${strip(x.photos)}<dl class="kv">${line("Name", x.name)}${line("Address", x.address)}${line("Phone", x.phone)}${line("Stars", x.stars)}${line("Amenities", x.amenities.join(", "))}${line("Rooms", x.rooms.join(" · "))}</dl></article>`;
  const A = d.after.fields, n = d.suppliers.length + (d.before ? 1 : 0);
  document.title = `${A.name.value} · Before and after · TBO Voyage`;
  V.innerHTML = `<nav class="crumbs" aria-label="Breadcrumb"><a href="#/compare">Before and after</a><span aria-hidden="true">/</span><span>${esc(d.city)}</span></nav>
    <header class="chead"><div><p class="eyebrow" style="margin-top:14px">${n} listing${n > 1 ? "s" : ""} became one hotel</p><h1 class="big md" style="margin-top:14px">${esc(A.name.value)}</h1></div><a class="btn ghost" href="#/hotel/${encodeURIComponent(d.id)}">Rooms and prices →</a></header>
    <div class="merge">
      <section><div class="sec-h"><span class="sn">Before</span><h2>${n} separate listing${n > 1 ? "s" : ""}</h2></div>
        ${d.before ? part("TBO's catalogue", d.before) : ""}${d.suppliers.map(s => part(`Supplier ${esc(s.supplier)}`, {...s.hotel, photos: s.photos, amenities: s.amenities, rooms: s.rooms}, s.prob ? `${Math.round(s.prob * 1000) / 10}% match` : "")).join("")}</section>
      <section class="after"><div class="sec-h"><span class="sn">After</span><h2>One hotel</h2></div><div class="card">${strip(d.after.photos)}
        <dl class="kv">${Object.entries({Name: A.name, Address: A.address, Phone: A.phone, Stars: A.stars}).map(([k, f]) => `<div><dt>${k}</dt><dd>${val(f.value)} ${src(f.source)}</dd></div>`).join("")}</dl>
        <h3>Amenities</h3><div class="chips" style="margin-top:0">${d.after.amenities.map(a => `<span class="tag ${a.source === "catalogue" ? "" : "s"}" title="From ${esc(srcName(a.source))}">${esc(a.name)}</span>`).join("")}</div>
        <h3>Room types</h3><dl class="kv" style="margin-top:0">${d.after.rooms.map(r => `<div style="grid-template-columns:1fr auto"><dd>${esc(r.name)}</dd><dd>${src(r.source)}</dd></div>`).join("")}</dl>
        <p class="legend">Blue marks what a supplier filled in. TBO's own details are never replaced.</p></div></section>
    </div>`;
}

// ------------------------------------------------------------------ theme and routing
const setMode = t => { document.documentElement.dataset.theme = t; localStorage.setItem("tv-theme", t); $("mode-l").textContent = t === "dark" ? "Light" : "Dark"; $("mode").setAttribute("aria-label", `Switch to ${t === "dark" ? "light" : "dark"} theme`); };
setMode(document.documentElement.dataset.theme || "light");
$("mode").onclick = () => setMode(document.documentElement.dataset.theme === "dark" ? "light" : "dark");

async function route(first) {
  const [, a, b] = location.hash.slice(1).split("/");
  const next = a === "hotel" ? "hotel" : a === "tours" ? "tours" : a === "compare" ? (b ? "compareOne" : "compare") : "list";
  if (view === "list" && next === "hotel") backY = scrollY;
  else if (next !== "list") backY = null;
  const tab = a === "tours" || a === "compare" ? a : "hotels";
  document.querySelectorAll("nav.main a").forEach(x => { x.classList.toggle("on", x.dataset.tab === tab); x.toggleAttribute("aria-current", x.dataset.tab === tab); });
  if (!(next === "list" && backY != null)) scrollTo(0, 0);
  if (!M.hidden) close();
  if (!LB.hidden) { LB.hidden = true; LB.innerHTML = ""; }
  V.style.removeProperty("--tint"); V.onclick = null;
  if (next !== "list" || view !== "list") V.innerHTML = "";
  view = next;
  try { await (next === "hotel" ? hotel(decodeURIComponent(b)) : next === "tours" ? tours() : next === "compare" ? compare() : next === "compareOne" ? compareOne(decodeURIComponent(b)) : hotels()); }
  catch (e) {
    const gone = /^unknown/i.test(e.message);
    V.innerHTML = gone ? `<div class="empty page"><h2>No such ${next === "hotel" || next === "compareOne" ? "hotel" : "page"}.</h2><p>It may have been merged into another listing, or the link is wrong.</p><a class="btn" href="#/">See all hotels</a></div>`
      : `<div class="empty page"><h2>Not available right now.</h2><p>${esc(e.message)}</p><button class="btn" type="button" id="again">Try again</button></div>`;
    if (!gone) $("again").onclick = () => route();
  }
  if (!first) V.focus({preventScroll: true});
}
addEventListener("hashchange", () => route()); route(true);
