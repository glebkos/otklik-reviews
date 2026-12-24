"use strict";
const $ = id => document.getElementById(id);
const productPath = () => "/api/products/" + encodeURIComponent(product);
const numbers = new Intl.NumberFormat("ru", {minimumFractionDigits: 1, maximumFractionDigits: 2});
const dates = new Intl.DateTimeFormat("ru", {day:"numeric", month:"long", year:"numeric"});
const pageSize = 5;
let product = "p1", page = 1, rating = 0;
let listVersion = 0, statsVersion = 0, summaryVersion = 0;
let pendingReview = null, searchTimer, catalogVersion = 0, submission;
const votes = new Map();

function el(tag, text, cls) {
  const e = document.createElement(tag);
  if (text != null) e.textContent = String(text);
  if (cls) e.className = cls;
  return e;
}
function button(text, handler, cls="") {
  const b = el("button", text, cls);
  b.type = "button";
  b.onclick = handler;
  return b;
}
function empty(target, text, retry) {
  const block = el("div", text, "empty");
  if (retry) block.append(button("Повторить", retry));
  target.replaceChildren(block);
}
function message(text = "", error = false) {
  $("message").textContent = text;
  $("message").hidden = !text;
  $("message").classList.toggle("error", error);
}
function user() {
  return $("uid").reportValidity() ? "u" + $("uid").valueAsNumber : null;
}

async function request(url, body, key) {
  const headers = {Accept:"application/json"};
  if (key) headers["Idempotency-Key"] = key;
  if (body) headers["Content-Type"] = "application/json";
  let response;
  try {
    response = await fetch(url, {method:body ? "POST" : "GET", headers, cache:"no-store",
      body:body ? JSON.stringify(body) : undefined, signal:AbortSignal.timeout(15000)});
  } catch {
    throw new Error("Нет ответа от сервера. Повторите запрос.");
  }
  const data = await response.json().catch(() => null);
  if (!response.ok || !data) {
    const errors = {
      404:"Товар, отзыв или автор не найден.",
      409:"Запрос конфликтует с предыдущим. Проверьте данные.",
      422:"Проверьте введённые значения.",
      429:"Слишком много запросов. Повторите позже."
    };
    throw new Error(errors[response.status] || "Сервис временно недоступен (" + response.status + ").");
  }
  return {data, headers:response.headers};
}

function stars(value) {
  const span = el("div", null, "stars");
  span.setAttribute("aria-label", numbers.format(value) + " из 5");
  span.setAttribute("role","img");
  span.textContent = "★★★★★";
  span.style.setProperty("--fill",value * 20 + "%");
  return span;
}

async function summary() {
  const version = ++summaryVersion;
  $("update").disabled = true;
  try {
    const {data,headers} = await request(productPath() + "/summary?cache=" + !$("bypass").checked);
    if (version !== summaryVersion) return;
    $("productName").textContent = data.name;
    $("write").disabled = false;
    $("node").textContent = headers.get("X-Node-ID") || "—";
    $("cache").textContent = $("cache").dataset.state = headers.get("X-Cache") || "—";
    const box = el("div",null,"rating");
    if (data.average_rating == null) box.textContent = "Оценок пока нет";
    else {
      const meta = el("div");
      meta.append(stars(data.average_rating), el("div","Отзывов · " + data.review_count.toLocaleString("ru")));
      box.append(el("strong",numbers.format(data.average_rating)),meta);
    }
    $("summary").replaceChildren(box);
  } catch (e) {
    if (version !== summaryVersion) return;
    $("productName").textContent = "Товар " + product;
    $("node").textContent = $("cache").textContent = "—";
    $("cache").dataset.state = "";
    $("summary").textContent = e.message;
  } finally {
    if (version === summaryVersion) $("update").disabled = false;
  }
}

function feedbackButtons(review) {
  const row = el("div",null,"votes");
  row.append(el("span","Отзыв полезен?"));
  function render(counts) {
    [true,false].forEach((helpful,i) => {
      const b = row.children[i+1];
      const count = helpful ? counts.helpful : counts.unhelpful;
      b.lastElementChild.textContent = count;
      b.setAttribute("aria-label", (helpful ? "Полезно, " : "Бесполезно, ") + count);
      b.setAttribute("aria-pressed",votes.get($("uid").valueAsNumber + ":" + review.id) === helpful);
    });
  }
  for (const helpful of [true,false]) {
    const b = button("",async () => {
      const name = user();
      if (!name) return;
      const buttons = row.querySelectorAll("button");
      buttons.forEach(btn => btn.disabled = true);
      try {
        const {data} = await request("/api/reviews/" + encodeURIComponent(review.id) + "/feedback",
          {user_id:name,helpful});
        votes.set(name.slice(1) + ":" + review.id,helpful);
        render(data);
        if (row.isConnected && !$("reviewsPanel").hidden && !pendingReview) message();
      } catch(e) {
        if (row.isConnected) message(e.message,true);
      } finally {buttons.forEach(btn => btn.disabled = false);}
    });
    b.title = helpful ? "Полезно" : "Бесполезно";
    const svg = document.createElementNS("http://www.w3.org/2000/svg","svg");
    const icon = document.createElementNS(svg.namespaceURI,"use");
    svg.classList.add("icon");
    svg.setAttribute("aria-hidden","true");
    icon.setAttribute("href","#like");
    svg.append(icon);
    b.append(svg,el("span"));
    row.append(b);
  }
  render(review);
  return row;
}

function entry(r) {
  const article = el("article");
  const meta = el("div",null,"row"), author = el("div",null,"author"), name = el("div");
  const time = el("time",dates.format(new Date(r.created_at)));
  time.dateTime = r.created_at;
  name.append(el("strong","Покупатель " + r.user_id),time);
  author.append(el("span",r.user_id.slice(-2).toUpperCase(),"avatar"),name);
  meta.append(author,stars(r.rating));
  article.append(meta,el("h3",r.title),el("p",r.text),feedbackButtons(r));
  return article;
}
function resetFilters() {
  $("filters").reset();
  page = 1;
}
function filterChanged() {
  clearTimeout(searchTimer);
  page = 1;
  loadReviews();
}
function reset() {
  resetFilters();
  filterChanged();
}

// Повторяем чтение до появления нового отзыва в индексе.
// При смене фильтра или товара прежний ответ нельзя показывать.
async function loadReviews() {
  const version = ++listVersion;
  const query = $("q").value.trim(), selected = $("rating").value;
  const params = new URLSearchParams({page,size:pageSize,sort:$("sort").value});
  if (query) params.set("q",query);
  if (selected.includes("-")) {
    const [lo,hi] = selected.split("-");
    params.set("min_rating",lo);
    params.set("max_rating",hi);
  } else if (selected) params.set("rating",selected);
  $("reset").hidden = !selected && !query && $("sort").value === "newest";
  $("found").textContent = "Ищем отзывы…";
  $("paging").hidden = true;
  try {
    const {data} = await request(productPath() + "/reviews?" + params);
    if (version !== listVersion) return;
    const pages = Math.max(1,Math.min(Math.floor(10000/pageSize),Math.ceil(data.total/pageSize)));
    if (page > pages) {page = pages; return loadReviews();}
    $("found").textContent = "Найдено · " + data.total.toLocaleString("ru")
      + (data.total > pages * pageSize ? " · Уточните фильтр для остальных отзывов" : "");
    $("feed").replaceChildren(...data.items.map(entry));
    if (!data.total) empty($("feed"),selected || query ? "Совпадений нет. Попробуйте другие условия." : "В поиске пока нет отзывов об этом товаре.");
    $("paging").hidden = pages < 2;
    $("prev").disabled = page === 1;
    $("next").disabled = page === pages;
    $("page").textContent = page + " из " + pages;
    if (pendingReview) {
      if (data.items.some(r => r.id === pendingReview.id)) {
        pendingReview = null;
        message("Отзыв опубликован.");
      } else if ($("reset").hidden && page === 1 && Date.now() < pendingReview.until) {
        setTimeout(() => {if (version === listVersion && pendingReview) loadReviews();},900);
      } else {
        pendingReview = null;
        message("Отзыв сохранён. Через некоторое время обновите список.");
      }
    }
  } catch(e) {
    if (version !== listVersion) return;
    $("found").textContent = "";
    empty($("feed"),"Список недоступен. " + e.message, loadReviews);
    if (pendingReview) message("Отзыв сохранён. Поиск обновится после восстановления.");
  }
}

function analyticsCard(title,desc,rows,maximum) {
  const card = el("div",null,"card"), body = el("div",null,"data");
  card.append(el("h3",title),el("p",desc),body);
  if (!rows.length) body.textContent = "Нет данных за выбранный период.";
  for (const [name,value,label] of rows) {
    const row = el("div",null,"row"), meter = el("meter");
    meter.min = 0;
    meter.max = maximum;
    meter.value = value;
    meter.setAttribute("aria-label", name);
    row.append(el("span",name),meter,el("strong",label));
    body.append(row);
  }
  return card;
}
async function loadStats() {
  const version = ++statsVersion;
  const start = $("start").value, end = $("end").value;
  if (start && end && start > end) {
    empty($("analytics"),"Дата начала должна быть не позже даты окончания.");
    return;
  }
  const params = new URLSearchParams();
  if (start) params.set("start",start);
  if (end) params.set("end",end);
  $("analytics").textContent = "Загружаем сводку…";
  try {
    const {data} = await request(productPath() + "/analytics?" + params);
    if (version !== statsVersion) return;
    const daily = data.days.slice().reverse().map(d => [
      d.date.split("-").reverse().join("."),d.average_rating,
      (d.average_rating == null ? "—" : numbers.format(d.average_rating)) + " ★ · " + d.count
    ]);
    const words = data.words.map(w => [w.word,w.count,w.count]);
    $("analytics").replaceChildren(
      analyticsCard("Оценки по дням","Средняя оценка из 5 и число отзывов за день по UTC",daily,5),
      analyticsCard("Частые слова в негативных отзывах","Число отзывов с оценкой 1–2, содержащих слово",words,Math.max(1,...data.words.map(w => w.count)))
    );
  } catch(e) {
    if (version === statsVersion) empty($("analytics"),e.message,loadStats);
  }
}
function tab(analytics) {
  $("reviewsPanel").hidden = analytics;
  $("analyticsPanel").hidden = !analytics;
  $(analytics ? "reviewsTab" : "analyticsTab").removeAttribute("aria-current");
  $(analytics ? "analyticsTab" : "reviewsTab").setAttribute("aria-current","page");
  if (analytics) loadStats();
  else loadReviews();
}
function choose(id) {
  if ($("picker").open) $("picker").close();
  clearTimeout(searchTimer);
  product = id;
  message();
  pendingReview = null;
  $("write").disabled = true;
  $("headphones").style.display = id === "p1" ? "" : "none";
  $("box").style.display = id === "p1" ? "none" : "";
  $("sku").textContent = id;
  $("productName").textContent = "Товар " + id;
  $("node").textContent = $("cache").textContent = "—";
  $("summary").textContent = "";
  $("feed").replaceChildren();
  $("analytics").replaceChildren();
  resetFilters();
  ++listVersion;
  ++statsVersion;
  summary();
  tab(!$("analyticsPanel").hidden);
}
async function showProducts() {
  const version = ++catalogVersion;
  $("pid").value = "";
  $("catalog").textContent = "Загружаем каталог…";
  if (!$("picker").open) $("picker").showModal();
  try {
    const {data} = await request("/api/products?limit=30");
    if (version !== catalogVersion) return;
    $("catalog").replaceChildren(...data.items.map(p => {
      const b = button(p.id + " · " + p.name,() => choose(p.id));
      if (p.id === product) b.setAttribute("aria-current","true");
      return b;
    }));
    if (!data.items.length) $("catalog").textContent = "Каталог пуст.";
  } catch(e) {
    if (version === catalogVersion) empty($("catalog"),e.message,showProducts);
  }
}

function setRating(selected) {
  rating = selected;
  Array.from($("stars").children).forEach((b,i) => {
    b.classList.toggle("active",i < selected);
    b.setAttribute("aria-pressed",i + 1 === selected);
  });
  $("error").textContent = "";
}
for (let i = 1; i <= 5; i++) {
  const b = button("★",() => setRating(i));
  b.setAttribute("aria-label","Оценка " + i + " из 5");
  $("stars").append(b);
}
$("write").onclick = () => {
  const id = user();
  if (!id) return;
  $("subject").textContent = $("productName").textContent + " · Автор " + id;
  $("reviewForm").reset();
  setRating(0);
  $("editor").showModal();
};
$("reviewForm").onsubmit = async event => {
  event.preventDefault();
  const body = {user_id:user(),rating,title:$("title").value.trim(),text:$("text").value.trim()};
  if (!body.user_id || !rating || !body.title || !body.text) {
    $("error").textContent = "Выберите оценку и заполните оба поля.";
    return;
  }
  const signature = product + JSON.stringify(body);
  // Один ключ сохраняется при повторной отправке после потери ответа.
  if (submission?.signature !== signature) {
    const key = Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2,"0")).join("");
    submission = {signature,key};
  }
  $("submit").disabled = true;
  $("editor").querySelector(".close").disabled = true;
  $("error").textContent = "";
  try {
    const {data} = await request(productPath() + "/reviews",body,submission.key);
    submission = null;
    $("editor").close();
    pendingReview = {id:data.id,until:Date.now()+6000};
    message("Отзыв сохранён. Ждём обновления поиска…");
    resetFilters();
    summary();
    tab(false);
  } catch (e) {
    $("error").textContent = e.message;
  } finally {
    $("submit").disabled = false;
    $("editor").querySelector(".close").disabled = false;
  }
};
$("editor").oncancel = e => {if ($("submit").disabled) e.preventDefault();};
document.querySelectorAll(".close").forEach(b => b.onclick = () => b.closest("dialog").close());
$("reviewsTab").onclick = () => tab(false);
$("analyticsTab").onclick = () => tab(true);
$("switch").onclick = showProducts;
$("choose").onsubmit = e => {e.preventDefault();choose("p" + $("pid").valueAsNumber);};
$("update").onclick = summary;
$("bypass").onchange = summary;
$("uid").onchange = () => {if (user() && !$("reviewsPanel").hidden) loadReviews();};
$("filters").onsubmit = e => {e.preventDefault();filterChanged();};
$("q").oninput = () => {clearTimeout(searchTimer);searchTimer = setTimeout(filterChanged,350);};
$("rating").onchange = $("sort").onchange = filterChanged;
$("reset").onclick = reset;
$("reload").onclick = loadReviews;
$("period").onsubmit = e => {e.preventDefault();loadStats();};
$("period").onreset = () => setTimeout(loadStats,0);
for (const [id,step] of [["prev",-1],["next",1]]) {
  $(id).onclick = () => {
    page += step;
    loadReviews();
    $("reviewsPanel").scrollIntoView({block:"start"});
  };
}
choose(product);
