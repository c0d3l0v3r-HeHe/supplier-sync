const V = document.getElementById("view"), M = document.getElementById("modal");
const esc = s => s == null ? "" : String(s).replace(/[&<>"']/g, c => "&#" + c.charCodeAt(0) + ";");
const inr = n => "₹" + Math.round(n).toLocaleString("en-IN"), num = n => Number(n || 0).toLocaleString("en-IN");
const nice = a => a.replace("Ev ", "EV ");
const BOARD = {RO: "Room only", BB: "Breakfast included", HB: "Half board"};
const INC = {ticket: "Entry ticket", guide: "Guide", audio_guide: "Audio guide", transfer: "Hotel transfers", lunch: "Lunch", dinner: "Dinner", skip_line: "Fast-track entry"};
const PARTS = {price: "Price", cancellation: "Cancellation", payment: "Pay later", reliability: "Supplier", listing: "Listing"};
const cancel = h => h == null ? "Non-refundable" : `Free cancellation until ${h} h before`;
const stars = n => n ? `<span class="stars" title="${n} stars" aria-label="${n} stars">${"★".repeat(Math.floor(n))}${n % 1 ? "½" : ""}</span>` : `<span class="muted small">Not rated</span>`;
const pic = (u, alt = "") => u ? `<img class="ph" loading="lazy" src="${esc(u)}" alt="${esc(alt)}">` : `<div class="ph none">No photo yet</div>`;
const time = m => !m ? "Duration not stated" : m % 60 ? m + " min" : m / 60 + (m === 60 ? " hour" : " hours");
let stay = "15 to 17 January 2027 · 2 nights · 2 adults", run = 0;

async function api(path, body) {
  const r = await fetch(path, body ? {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body)} : {});
  const d = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(d.error || "The server did not answer");
  return d;
}
function suppliers(s) {
  const T = {cache: () => ["", "prices from the cache"], live: x => ["", `answered in ${(x.ms / 1000).toFixed(1)} s`], asking: () => ["wait", "asking…"], late: () => ["bad", "no answer in 8 s, showing its last prices"],
    failed: () => ["bad", "not reachable, showing its last prices"], resting: () => ["bad", "not reachable, showing its last prices"]};
  return Object.entries(s).sort().map(([c, x]) => { const [k, t] = T[x.state](x); return `<span class="sup ${k}"><i></i><b>Supplier ${esc(c)}</b> ${t}</span>`; }).join("");
}
const bars = p => `<div class="bars">${Object.entries(PARTS).map(([k, l]) => `<div>${l}<b><i style="width:${p[k] * 100}%"></i></b><span>${Math.round(p[k] * 100)}</span></div>`).join("")}</div>`;

// ------------------------------------------------------------------ results
const F = {city: "Mumbai", stars: new Set(), amenity: new Set(), cancel: false, later: false, breakfast: false, max: 0, sort: ""};
let shownN = 20;
async function hotels() {
  const st = await api("/api/status"), me = ++run;
  if (!st.cities.some(c => c.city === F.city) && st.cities.length) F.city = st.cities[0].city;
  V.innerHTML = `<div class="head"><h1>Hotels in</h1><select id="city" aria-label="City">${st.cities.map(c => `<option ${c.city === F.city ? "selected" : ""}>${esc(c.city)}</option>`).join("")}</select><span class="muted push">${stay}</span></div>
    <div class="layout"><details class="card filt" ${innerWidth > 980 ? "open" : ""}><summary>Filters</summary><div class="filters">
      <div><h3>Price for the stay, up to <span id="mx"></span></h3><input type="range" id="max" min="5000" max="100000" step="2500" value="${F.max || 100000}" aria-label="Highest price"></div>
      <div><h3>Stars</h3><div class="chips">${[5, 4, 3, 2].map(n => `<button class="chip ${F.stars.has(n) ? "on" : ""}" data-star="${n}">${n} ★</button>`).join("")}</div></div>
      <div><h3>Terms</h3>${[["cancel", "Free cancellation"], ["later", "Pay later"], ["breakfast", "Breakfast included"]].map(([k, l]) => `<label><input type="checkbox" data-k="${k}" ${F[k] ? "checked" : ""}>${l}</label>`).join("")}</div>
      <div><h3>Amenities</h3><div id="am"></div></div></div></details>
    <section><div class="row" style="margin-bottom:14px"><b id="n"></b><span class="push"></span>${[["", "Recommended"], ["price", "Lowest price"], ["stars", "Most stars"]].map(([k, l]) => `<button class="chip ${F.sort === k ? "on" : ""}" data-sort="${k}">${l}</button>`).join("")}</div>
      <div class="row" id="sups" style="margin-bottom:14px"></div><div class="list" id="list"></div></section></div>`;
  const $ = id => document.getElementById(id), mx = () => $("mx").textContent = $("max").value >= 100000 ? "any" : inr($("max").value);
  mx();
  $("city").onchange = e => { F.city = e.target.value; F.amenity.clear(); shownN = 20; load(); };
  $("max").oninput = mx; $("max").onchange = e => { F.max = e.target.value >= 100000 ? 0 : +e.target.value; load(); };
  V.querySelectorAll("[data-star]").forEach(b => b.onclick = () => { const n = +b.dataset.star; F.stars.has(n) ? F.stars.delete(n) : F.stars.add(n); b.classList.toggle("on"); load(); });
  V.querySelectorAll("[data-k]").forEach(b => b.onchange = () => { F[b.dataset.k] = b.checked; load(); });
  V.querySelectorAll("[data-sort]").forEach(b => b.onclick = () => { F.sort = b.dataset.sort; V.querySelectorAll("[data-sort]").forEach(x => x.classList.toggle("on", x === b)); load(); });
  $("am").onchange = e => { const a = e.target.dataset.a; e.target.checked ? F.amenity.add(a) : F.amenity.delete(a); load(); };

  let turn = 0;
  async function load() {
    const my = ++turn, q = new URLSearchParams({city: F.city, stream: 1, sort: F.sort, max: F.max || "", stars: [...F.stars].join(), amenity: [...F.amenity].join(), cancel: +F.cancel, later: +F.later, breakfast: +F.breakfast});
    if (!$("list").children.length) $("list").innerHTML = `<div class="card empty muted">Asking the suppliers…</div>`;
    try {
      const r = await fetch("/api/search?" + q), rd = r.body.getReader(), dec = new TextDecoder(); let buf = "";
      if (!r.ok) throw new Error((await new Response(new ReadableStream({start(c) { rd.read().then(x => { c.enqueue(x.value); c.close(); }); }})).json()).error);
      for (;;) {
        const {done, value} = await rd.read(); if (done) break;
        buf += dec.decode(value, {stream: true}); const lines = buf.split("\n"); buf = lines.pop();
        if (my !== turn || me !== run) return rd.cancel();
        if (lines.length) paint(JSON.parse(lines[lines.length - 1]));
      }
    } catch (e) { if (my === turn && me === run) $("list").innerHTML = `<div class="card empty">${esc(e.message)}</div>`; }
  }
  function paint(d) {
    $("n").textContent = `${d.hotels.length} of ${d.total} hotels`; $("sups").innerHTML = suppliers(d.suppliers);
    $("am").innerHTML = d.amenities.slice(0, 40).map(a => `<label><input type="checkbox" data-a="${esc(a)}" ${F.amenity.has(a) ? "checked" : ""}>${esc(nice(a))}</label>`).join("");
    $("list").innerHTML = d.hotels.slice(0, shownN).map(h => `<a class="card hotel" href="#/hotel/${esc(h.id)}">${pic(h.photo, h.name)}
      <div class="mid"><div class="row">${stars(h.stars)}<span class="muted small">${esc([h.locality, h.city].filter(Boolean).join(", "))}</span></div><h2>${esc(h.name)}</h2>
        <div class="muted small">${esc(h.amenities.slice(0, 5).map(nice).join(" · "))}</div><ul class="why small">${h.reasons.map(r => `<li>${esc(r)}</li>`).join("")}</ul></div>
      <div class="end"><div class="row"><span class="muted small">${h.suppliers.length > 1 ? h.suppliers.length + " suppliers compared" : "1 supplier"}</span><span class="score" title="Score out of 100">${Math.round(h.score)}</span></div>
        <div><div class="price">${inr(h.offer.total)}</div><div class="muted small">2 nights, taxes included</div><div class="small">${esc(h.offer.room)}<br>${BOARD[h.offer.board] || ""}</div>${h.offer.old ? '<span class="tag r">Last known price</span>' : ""}</div></div></a>`).join("")
      + (d.hotels.length > shownN ? `<button class="btn soft" id="more">Show more</button>` : "") || `<div class="card empty">${d.done ? "No hotel fits these filters." : "Asking the suppliers…"}</div>`;
    const more = $("more"); if (more) more.onclick = () => { shownN += 20; paint(d); };
  }
  load();
}

// ------------------------------------------------------------------ one hotel
async function hotel(id) {
  V.innerHTML = `<div class="card empty muted">Asking the suppliers…</div>`;
  const me = ++run, h = await api("/api/hotel/" + encodeURIComponent(id)); if (me !== run) return;
  const top = h.rates.flatMap(r => r.offers).sort((a, b) => b.score - a.score)[0], ph = h.photos.slice(0, 5);
  const filled = [...new Set([...h.photos, ...h.amenities].map(x => x.source).filter(x => x !== "catalogue"))].sort();
  V.innerHTML = `<div class="head"><div><div class="row">${stars(h.stars)}<span class="muted">${esc(h.address)}</span></div><h1 style="margin-top:6px">${esc(h.name)}</h1></div><a class="btn soft push" href="#/compare/${esc(h.id)}">How this listing was built</a></div>
    <div class="gallery n${ph.length}">${(ph.length ? ph : [{}]).map(p => pic(p.url, h.name)).join("")}</div>
    <div class="two"><section><div class="row" style="margin-bottom:14px"><h2 style="font-size:26px">Rooms</h2><span class="muted push">${stay}</span></div><div class="row" style="margin-bottom:14px">${suppliers(h.suppliers)}</div>
      ${h.rates.map((r, i) => `<div class="card room"><div class="row"><h3>${esc(r.room)}</h3><span class="tag">${BOARD[r.board] || esc(r.board)}</span>${r.offers.length > 1 ? `<span class="muted small push">same room at ${r.offers.length} suppliers</span>` : ""}</div>
        ${r.offers.map((o, j) => `<div class="offer"><span class="code" title="Supplier ${esc(o.supplier)}">${esc(o.supplier)}</span><div>${j === 0 && r.offers.length > 1 ? '<span class="tag b">Best of these</span> ' : ""}<span class="small">${cancel(o.cancel_h)} · ${o.pay_later ? "pay later" : "pay now"}${o.left ? ` · ${o.left} left` : ""}</span>
          <div class="muted small">${o.old ? "Last known price, checked again before booking" : esc(o.reasons.filter(x => !/cancellation|Pay later/.test(x)).join(" · "))}</div></div><div class="price">${inr(o.total)}</div><button class="btn ${j ? "soft" : ""}" data-r="${i}" data-o="${j}">Book</button></div>`).join("")}</div>`).join("") || `<div class="card empty">No room is available for these dates.</div>`}</section>
    <aside class="list">${top ? `<div class="card"><h3 style="font-size:19px;margin-bottom:12px">Why we suggest supplier ${esc(top.supplier)}</h3>${bars(top.parts)}<p class="muted small" style="margin:12px 0 0">${esc(top.room)}, ${inr(top.total)}. Supplier ${esc(top.supplier)} confirmed ${Math.round((h.reliability[top.supplier] || {}).confirmed * 100)}% of ${num((h.reliability[top.supplier] || {}).n)} earlier bookings.</p></div>` : ""}
      <div class="card"><h3 style="font-size:19px;margin-bottom:12px">Amenities</h3><div class="chips">${h.amenities.map(a => `<span class="tag">${esc(nice(a.name))}</span>`).join("") || '<span class="muted">None listed</span>'}</div></div>
      <div class="card"><h3 style="font-size:19px;margin-bottom:8px">Contact</h3>${esc(h.phone) || '<span class="muted">No phone listed</span>'}<p class="muted small" style="margin:10px 0 0">${filled.length ? `Photos and details from TBO and supplier${filled.length > 1 ? "s" : ""} ${filled.join(", ")}.` : "Photos and details from TBO."}</p></div></aside></div>`;
  V.querySelectorAll("[data-r]").forEach(b => b.onclick = () => check(h, h.rates[b.dataset.r].offers[b.dataset.o]));
}

// ------------------------------------------------------------------ live check, then booking
function box(html) { M.hidden = false; M.innerHTML = `<div class="box" role="dialog" aria-modal="true">${html}</div>`; const c = M.querySelector("[data-x]"); if (c) c.onclick = close; }
function close() { M.hidden = true; }
M.onclick = e => { if (e.target === M && !M.dataset.busy) close(); };
document.addEventListener("keydown", e => { if (e.key === "Escape" && !M.dataset.busy) close(); });
const what = o => `<div class="card" style="background:var(--bg)"><b>${esc(o.room)}</b>, ${BOARD[o.board] || ""}<br><span class="muted">Supplier ${esc(o.supplier)} · ${cancel(o.cancel_h)}</span><div class="price" style="margin-top:6px">${inr(o.total)}</div></div>`;
const offerNext = (n, intro) => n ? `<p style="margin:0">${intro} The next best supplier for the same room:</p>${what(n)}` : `<p style="margin:0">${intro} No other supplier has this room now.</p>`;

async function check(h, o) {
  box(`<h2>Asking supplier ${esc(o.supplier)}</h2><p class="muted" style="margin:0">Checking that the room and the price still hold.</p>`);
  let d; try { d = await api("/api/check", {hotel: h.id, offer: o}); } catch (e) { return box(`<h2>Not possible right now</h2><p>${esc(e.message)}</p><button class="btn soft" data-x>Close</button>`); }
  const secs = ` <span class="muted small">Checked in ${(d.ms / 1000).toFixed(1)} s.</span>`;
  const go = d.offer || d.next;
  box({same: () => `<h2>Still available</h2><p style="margin:0">The price has not changed.${secs}</p>${what(d.offer)}`,
    changed: () => `<h2>The price has changed</h2><p style="margin:0">It was ${inr(o.total)}.${secs}</p>${what(d.offer)}`,
    sold_out: () => `<h2>Just sold out</h2>${offerNext(d.next, `Supplier ${esc(o.supplier)} has no more of these.`)}`,
    no_answer: () => `<h2>No answer</h2>${offerNext(d.next, `Supplier ${esc(o.supplier)} did not answer.`)}`}[d.state]()
    + `<div class="row">${go ? `<button class="btn" id="go">Book for ${inr(go.total)}</button>` : ""}<button class="btn soft" data-x>Not now</button></div><p class="muted small" style="margin:0">Demo booking at a mock supplier. Nothing is charged.</p>`);
  if (go) document.getElementById("go").onclick = () => book(h, go);
}
async function book(h, o) {
  const key = Date.now().toString(36) + Math.random().toString(36).slice(2, 10);
  M.dataset.busy = 1; box(`<h2>Booking</h2><p class="muted" style="margin:0">Waiting for supplier ${esc(o.supplier)} to confirm.</p>`);
  let d; try { d = await api("/api/book", {key, hotel: h.id, offer: o}); } catch (e) { d = {state: "error", msg: e.message}; }
  delete M.dataset.busy;
  const n = d.next;
  box(d.state === "confirmed" ? `<h2>Booked</h2><p style="margin:0">Supplier ${esc(d.supplier)} confirmed. Reference <b>${esc(d.ref)}</b>.</p>${what(o)}<button class="btn soft" data-x>Close</button>`
    : d.state === "unknown" ? `<h2>Not confirmed yet</h2><p style="margin:0">Supplier ${esc(d.supplier)} did not answer in time. We do not book elsewhere, so you cannot end up with two rooms.</p><button class="btn soft" data-x>Close</button>`
    : d.state === "error" ? `<h2>Not booked</h2><p style="margin:0">${esc(d.msg)}</p><button class="btn soft" data-x>Close</button>`
    : `<h2>${{failed: "The supplier declined", sold_out: "Just sold out", changed: "The price has just changed"}[d.state]}</h2>${offerNext(n, "Nothing was booked.")}<div class="row">${n ? `<button class="btn" id="go">Book for ${inr(n.total)}</button>` : ""}<button class="btn soft" data-x>Not now</button></div>`);
  if (n) document.getElementById("go").onclick = () => book(h, n);
}

// ------------------------------------------------------------------ sightseeing
const TF = {city: "Agra", place: "", inc: new Set(), private: false};
async function tours() {
  const me = ++run, d = await api("/api/tours?city=" + encodeURIComponent(TF.city)); if (me !== run) return;
  const has = d.cities.some(c => c.city === TF.city);
  if (!has && d.cities.length) { TF.city = d.cities[0].city; return tours(); }
  if (!d.cities.length) { V.innerHTML = `<div class="head"><h1>Sightseeing</h1></div><div class="card empty">No tours yet. Merge a tour supplier in the console under Sightseeing.</div>`; return; }
  const show = () => {
    const list = d.tours.filter(t => (!TF.place || t.attraction_ids.includes(TF.place)) && [...TF.inc].every(i => t.inclusions.includes(i)) && (!TF.private || t.private));
    document.getElementById("tl").innerHTML = list.slice(0, 60).map(t => `<article class="card tour"><div><h2>${esc(t.title)}</h2><div class="chips" style="margin:11px 0"><span class="tag b">${time(t.minutes)}</span><span class="tag">${t.private ? "Private" : "Shared"}</span>${t.access === "premium" ? '<span class="tag">Premium access</span>' : ""}${t.inclusions.map(i => `<span class="tag g">${INC[i] || esc(i)}</span>`).join("")}</div>
        <ul class="why small">${t.reasons.map(r => `<li>${esc(r)}</li>`).join("")}</ul></div>
      <div class="offers">${t.offers.map((o, i) => `<div title="${esc(o.title)}"><span class="code">${esc(o.supplier)}</span><span class="small">${i === 0 && t.offers.length > 1 ? "<b>Best choice</b><br>" : ""}${cancel(o.cancel_h)} · ${o.pay_later ? "pay later" : "pay now"}</span><span class="price" style="font-size:20px">${inr(o.total)}</span></div>`).join("")}</div></article>`).join("") || `<div class="card empty">No tour fits these filters.</div>`;
    document.getElementById("tn").textContent = `${list.length} different tours, ${list.reduce((a, t) => a + t.offers.length, 0)} supplier offers`;
  };
  const used = d.places.filter(p => p.tours);
  V.innerHTML = `<div class="head"><h1>Sightseeing in</h1><select id="tc" aria-label="City">${d.cities.map(c => `<option ${c.city === TF.city ? "selected" : ""}>${esc(c.city)}</option>`).join("")}</select><span class="muted push">Prices for 2 adults, taxes included</span></div>
    <div class="layout"><details class="card filt" ${innerWidth > 980 ? "open" : ""}><summary>Filters</summary><div class="filters"><div><h3>Place</h3><select id="tp" style="width:100%;border:0;background:var(--soft);border-radius:12px;padding:10px" aria-label="Place"><option value="">All places</option>${used.map(p => `<option value="${esc(p.id)}" ${TF.place === p.id ? "selected" : ""}>${esc(p.name)} (${p.tours})</option>`).join("")}</select></div>
      <div><h3>Must include</h3>${Object.entries(INC).filter(([k]) => k !== "ticket").map(([k, l]) => `<label><input type="checkbox" data-i="${k}" ${TF.inc.has(k) ? "checked" : ""}>${l}</label>`).join("")}</div>
      <div><h3>Group</h3><label><input type="checkbox" id="pv" ${TF.private ? "checked" : ""}>Private only</label></div></div></details>
    <section><b id="tn"></b><div class="list" id="tl" style="margin-top:14px"></div><p class="muted small">Places: Wikidata, and data © OpenStreetMap contributors.</p></section></div>`;
  document.getElementById("tc").onchange = e => { TF.city = e.target.value; TF.place = ""; tours(); };
  document.getElementById("tp").onchange = e => { TF.place = e.target.value; show(); };
  document.getElementById("pv").onchange = e => { TF.private = e.target.checked; show(); };
  V.querySelectorAll("[data-i]").forEach(b => b.onchange = () => { b.checked ? TF.inc.add(b.dataset.i) : TF.inc.delete(b.dataset.i); show(); });
  show();
}

// ------------------------------------------------------------------ before and after
async function compare() {
  const me = ++run, d = await api("/api/compare"); if (me !== run) return;
  const S = d.steps, a = S[0], z = S[S.length - 1], pct = (x, k) => Math.round(100 * x[k] / x.hotels) + "%";
  const cols = [["hotels", "Hotels", num], ["bookable", "With prices", num], ["several", "At 2+ suppliers", num], ["phone", "Phone", null], ["stars", "Stars", null], ["with_photos", "Photos", null], ["with_amenities", "Amenities", null], ["photos", "All photos", num], ["rooms", "Room types", num]];
  V.innerHTML = `<div class="head"><h1>Before and after merging</h1></div>
    ${S.length > 1 ? `<div class="kpis">${[["Hotels", num(a.hotels), num(z.hotels)], ["Hotels with prices", num(a.bookable), num(z.bookable)], ["Hotels with a photo", pct(a, "with_photos"), pct(z, "with_photos")], ["Hotels with a phone number", pct(a, "phone"), pct(z, "phone")]].map(([l, x, y]) => `<div class="card kpi"><div class="v"><s>${x}</s>${y}</div><div class="muted">${l}</div></div>`).join("")}</div>`
      : `<div class="card" style="margin-bottom:18px">Nothing has been merged yet. This is TBO's catalogue alone. Press Merge in the console and come back.</div>`}
    <div class="card wide"><table><thead><tr><th></th>${cols.map(c => `<th>${c[1]}</th>`).join("")}</tr></thead><tbody>${S.map(s => `<tr><td>${esc(s.label)}</td>${cols.map(([k, , f]) => `<td>${f ? f(s[k]) : pct(s, k)}</td>`).join("")}</tr>`).join("")}</tbody></table></div>
    <h2 style="margin:34px 0 14px;font-size:27px">See it on one hotel</h2><div class="pick">${d.hotels.map(h => `<a href="#/compare/${esc(h.id)}"><b>${esc(h.name)}</b><div class="muted small">${esc(h.city)} · TBO and ${h.suppliers} supplier${h.suppliers > 1 ? "s" : ""}</div><div class="small" style="margin-top:7px">Photos ${h.photos_before} → ${h.photos_now} · Amenities ${h.amenities_before} → ${h.amenities_now}</div></a>`).join("") || '<span class="muted">Shown after the first merge.</span>'}</div>`;
}
async function compareOne(id) {
  const me = ++run, d = await api("/api/compare/" + encodeURIComponent(id)); if (me !== run) return;
  const strip = ps => `<div class="strip">${ps.length ? ps.map(p => `<img src="${esc(p.url || p)}" alt="" loading="lazy" ${p.source ? `title="${p.source === "catalogue" ? "TBO" : "Supplier " + esc(p.source)}"` : ""}>`).join("") : '<div class="none">No photo</div>'}</div>`;
  const line = (k, v) => `<div class="f"><dt>${k}</dt><dd>${v == null || v === "" ? '<span class="miss">missing</span>' : esc(v)}</dd></div>`;
  const src = s => s === "TBO" || s === "catalogue" ? '<span class="tag">TBO</span>' : s ? `<span class="tag b">Supplier ${esc(s)}</span>` : "";
  const part = (t, x, extra = "") => `<div class="card"><div class="row"><b>${t}</b><span class="muted small push">${extra}</span></div>${strip(x.photos)}<dl>${line("Name", x.name)}${line("Address", x.address)}${line("Phone", x.phone)}${line("Stars", x.stars)}${line("Amenities", x.amenities.join(", "))}${line("Rooms", x.rooms.join(" · "))}</dl></div>`;
  const F_ = d.after.fields, n = d.suppliers.length;
  V.innerHTML = `<div class="head"><h1>${esc(F_.name.value)}</h1><a class="btn soft push" href="#/hotel/${esc(d.id)}">See rooms and prices</a></div>
    <div class="merge"><div class="frag"><h2 style="font-size:24px">Before: ${n + (d.before ? 1 : 0)} separate listing${n + (d.before ? 1 : 0) > 1 ? "s" : ""}</h2>${d.before ? part("TBO's catalogue", d.before) : ""}${d.suppliers.map(s => part(`Supplier ${esc(s.supplier)}`, {...s.hotel, photos: s.photos, amenities: s.amenities, rooms: s.rooms}, s.prob ? `${Math.round(s.prob * 1000) / 10}% match` : "")).join("")}</div>
    <div class="frag"><h2 style="font-size:24px">After: one hotel</h2><div class="card after">${strip(d.after.photos)}<dl>${Object.entries({Name: F_.name, Address: F_.address, Phone: F_.phone, Stars: F_.stars}).map(([k, f]) => `<div class="f"><dt>${k}</dt><dd>${f.value == null || f.value === "" ? '<span class="miss">missing</span>' : esc(f.value)} ${src(f.source)}</dd></div>`).join("")}</dl>
      <h3 style="font-size:18px;margin:14px 0 9px">Amenities</h3><div class="chips">${d.after.amenities.map(a => `<span class="tag ${a.source === "catalogue" ? "" : "b"}" title="${a.source === "catalogue" ? "TBO" : "Supplier " + esc(a.source)}">${esc(a.name)}</span>`).join("")}</div>
      <h3 style="font-size:18px;margin:16px 0 4px">Room types</h3>${d.after.rooms.map(r => `<div class="row" style="padding:5px 0">${esc(r.name)}<span class="push">${src(r.source)}</span></div>`).join("")}<p class="muted small" style="margin:14px 0 0">Blue: filled in by a supplier. TBO's own details are never replaced.</p></div></div></div>`;
}

// ------------------------------------------------------------------ start
async function route() {
  const [, a, b] = location.hash.slice(1).split("/");
  const tab = a === "tours" || a === "compare" ? a : "hotels";
  document.querySelectorAll("nav a").forEach(x => x.classList.toggle("on", x.dataset.tab === tab));
  scrollTo(0, 0); close();
  try { await (a === "hotel" ? hotel(decodeURIComponent(b)) : a === "tours" ? tours() : a === "compare" ? (b ? compareOne(decodeURIComponent(b)) : compare()) : hotels()); }
  catch (e) { V.innerHTML = `<div class="card empty" style="margin-top:20px"><h2>Not available right now</h2><p>${esc(e.message)}</p><button class="btn" onclick="route()">Try again</button></div>`; }
}
addEventListener("hashchange", route); route();
