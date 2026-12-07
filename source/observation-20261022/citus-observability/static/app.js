"use strict";

const byId = (id) => document.getElementById(id);
const dateFormat = new Intl.DateTimeFormat("ru-RU", {dateStyle: "medium", timeStyle: "medium"});
const numberFormat = new Intl.NumberFormat("ru-RU");
const STALE_AFTER_MS = 30000;
let statusBusy = false;
let listBusy = false;

function dateText(value) {
  const date = new Date(value);
  return value && Number.isFinite(date.getTime()) ? dateFormat.format(date) : "нет времени измерения";
}

function message(id, text, kind = "") {
  const element = byId(id);
  element.textContent = text;
  element.className = `message ${kind}`;
}

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

async function api(path, options = {}) {
  let response;
  try {
    response = await fetch(path, {...options, headers: {"Content-Type": "application/json", ...options.headers}, signal: AbortSignal.timeout(15000)});
  } catch (error) {
    if (error.name === "TimeoutError") throw new Error("Служба наблюдения не ответила за 15 секунд. Попробуй обновить страницу.");
    throw new Error("Нет связи со службой наблюдения. Проверь, что она запущена, и повтори запрос.");
  }
  if (!response.ok) {
    let detail;
    try { detail = (await response.json()).detail; } catch { /* Plain server error: use its status below. */ }
    if (typeof detail === "string") throw new Error(detail);
    if (response.status === 422) throw new Error("Проверь название, время и границы промежутка.");
    throw new Error(`Запрос не выполнен (HTTP ${response.status}). Попробуй ещё раз.`);
  }
  return response.json();
}

function localInput(date) {
  const local = new Date(date.getTime() - date.getTimezoneOffset() * 60000);
  return local.toISOString().slice(0, 19);
}

function recentInterval() {
  const end = new Date();
  byId("interval-end").value = localInput(end);
  byId("interval-start").value = localInput(new Date(end.getTime() - 15 * 60000));
}

function isoInput(id) {
  const value = byId(id).value;
  const date = new Date(value);
  if (!value || !Number.isFinite(date.getTime())) throw new Error("Укажи корректные дату и время.");
  return date.toISOString();
}

function renderProbes(latest) {
  const probes = latest.filter((sample) => ["sql_up", "http_up", "collector_up"].includes(sample.metric));
  const fragments = document.createDocumentFragment();
  for (const sample of probes) {
    const age = Date.now() - new Date(sample.observed_at).getTime();
    const stale = !Number.isFinite(age) || age > STALE_AFTER_MS;
    let state = "unknown";
    let label = "Нет результата";
    if (stale) label = "Данные устарели";
    else if (sample.status === "failed" || sample.value === 0) { state = "failed"; label = "Проверка не прошла"; }
    else if (sample.status === "ok" && sample.value === 1) { state = "ok"; label = sample.metric === "collector_up" ? "Цикл выполнен" : "Проверка прошла"; }
    const card = element("article", undefined, `probe ${state}`);
    card.append(element("h3", sample.target), element("p", label, "status"));
    const time = element("time", dateText(sample.observed_at));
    if (sample.observed_at) time.dateTime = sample.observed_at;
    card.append(time);
    fragments.append(card);
  }
  byId("probe-list").replaceChildren(fragments);
}

async function loadStatus() {
  if (statusBusy) return;
  statusBusy = true;
  byId("refresh-status").disabled = true;
  try {
    const status = await api("/api/status");
    renderProbes(status.latest || []);
    const age = Date.now() - new Date(status.last_observed_at).getTime();
    if (!status.last_observed_at) message("status-message", "История пока пуста. Первые результаты появятся после цикла наблюдателя.", "warning");
    else if (!Number.isFinite(age) || age > STALE_AFTER_MS) message("status-message", `Нет свежего цикла. Последний: ${dateText(status.last_observed_at)}.`, "warning");
    else message("status-message", `Последний цикл: ${dateText(status.last_observed_at)}. Обновление страницы — каждые 5 секунд.`, "success");
    const counts = status.counts || {};
    byId("sample-counts").textContent = `Во всей истории: ${numberFormat.format(counts.requests || 0)} записей HTTP, ${numberFormat.format(counts.samples || 0)} измерений, ${numberFormat.format(counts.events || 0)} событий.`;
    byId("queue-note").hidden = status.queue_available === true;
  } catch (error) {
    message("status-message", error.message, "error");
    byId("probe-list").replaceChildren();
    byId("sample-counts").textContent = "Состояние истории сейчас неизвестно.";
  } finally {
    statusBusy = false;
    byId("refresh-status").disabled = false;
  }
}

function grafanaLink(item) {
  const url = new URL("http://127.0.0.1:3005/d/citus-observation");
  url.searchParams.set("from", String(new Date(item.start_at).getTime()));
  url.searchParams.set("to", String(new Date(item.end_at).getTime()));
  url.searchParams.set("refresh", "");
  // Use the server-configured Grafana address when it is an ordinary web URL.
  if (item.grafana_url) {
    try {
      const configured = new URL(item.grafana_url);
      if (["http:", "https:"].includes(configured.protocol)) return configured.href;
    } catch { /* Retain the local dashboard URL. */ }
  }
  return url.href;
}

async function loadIntervals() {
  if (listBusy) return;
  listBusy = true;
  byId("refresh-intervals").disabled = true;
  try {
    const items = await api("/api/intervals");
    const fragments = document.createDocumentFragment();
    for (const item of items) {
      const article = element("article", undefined, "interval");
      const copy = element("div");
      copy.append(element("h3", item.name), element("p", `${dateText(item.start_at)} — ${dateText(item.end_at)}`));
      const links = element("div", undefined, "actions");
      const dashboard = element("a", "Графики ↗", "button");
      dashboard.href = grafanaLink(item);
      dashboard.target = "_blank";
      dashboard.rel = "noopener";
      const download = element("a", "Скачать ZIP", "button");
      download.href = `/api/intervals/${encodeURIComponent(item.id)}/export`;
      download.setAttribute("download", "");
      links.append(dashboard, download);
      article.append(copy, links);
      fragments.append(article);
    }
    byId("interval-list").replaceChildren(fragments);
    message("list-message", items.length ? "" : "Пока нет сохранённых промежутков. Можно пользоваться Grafana без них.");
  } catch (error) {
    message("list-message", error.message, "error");
  } finally {
    listBusy = false;
    byId("refresh-intervals").disabled = false;
  }
}

byId("interval-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.currentTarget.querySelector('[type="submit"]');
  button.disabled = true;
  message("interval-message", "Сохраняем промежуток…");
  try {
    const name = byId("interval-name").value.trim();
    const start_at = isoInput("interval-start");
    const end_at = isoInput("interval-end");
    if (!name) throw new Error("Дай промежутку название.");
    if (new Date(start_at) >= new Date(end_at)) throw new Error("Конец промежутка должен быть позже начала.");
    if (new Date(end_at) > new Date()) throw new Error("Выбери уже прошедший промежуток: конец не может быть в будущем.");
    const item = await api("/api/intervals", {method: "POST", body: JSON.stringify({name, start_at, end_at})});
    message("interval-message", `Сохранено: ${item.name}. Графики и ZIP доступны ниже.`, "success");
    await loadIntervals();
  } catch (error) {
    message("interval-message", error.message, "error");
  } finally { button.disabled = false; }
});

byId("event-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.currentTarget.querySelector('[type="submit"]');
  button.disabled = true;
  message("event-result", "Добавляем отметку…");
  try {
    const text = byId("event-message").value.trim();
    if (!text) throw new Error("Опиши событие.");
    const body = {message: text};
    if (byId("event-time").value) body.occurred_at = isoInput("event-time");
    await api("/api/events", {method: "POST", body: JSON.stringify(body)});
    byId("event-message").value = "";
    byId("event-time").value = "";
    message("event-result", "Отметка добавлена в журнал и появится на графиках.", "success");
    await loadStatus();
  } catch (error) {
    message("event-result", error.message, "error");
  } finally { button.disabled = false; }
});

byId("last-fifteen").addEventListener("click", recentInterval);
byId("refresh-status").addEventListener("click", loadStatus);
byId("refresh-intervals").addEventListener("click", loadIntervals);
byId("timezone-note").textContent = `Время браузера: ${Intl.DateTimeFormat().resolvedOptions().timeZone}. В историю сохраняется UTC.`;
recentInterval();
loadStatus();
loadIntervals();
setInterval(() => { if (!document.hidden) loadStatus(); }, 5000);
document.addEventListener("visibilitychange", () => { if (!document.hidden) loadStatus(); });
