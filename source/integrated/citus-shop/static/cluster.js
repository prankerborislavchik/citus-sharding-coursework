'use strict';

const clusterActions = {start: 'Запуск контейнера', add: 'Подключение узла', rebalance: 'Балансировка', drain: 'Освобождение узла', remove: 'Исключение узла', stop: 'Остановка контейнера'};
const operationStages = {queued: 'Ожидание', preflight: 'Проверка условий', starting: 'Запуск узла', moving: 'Перенос данных', cleaning: 'Очистка прежних копий', stopping: 'Остановка узла', finished: 'Завершено', failed: 'Операция завершилась ошибкой'};
const operationLabels = {queued: 'В очереди', running: 'Выполняется', succeeded: 'Завершена', failed: 'Ошибка'};
let clusterSnapshot = null;
let clusterNode = 'worker-3';
let clusterPending = readLocal('citus-cluster-operation-v1');
let clusterPosting = false;
let clusterRecovered = false;
let clusterRendered = null;
const expandedOperations = new Set();

function operationError(error) { return typeof error === 'object' && error ? error.message || JSON.stringify(error) : String(error || ''); }
function pendingOperation(value) {
  saveLocal('citus-cluster-operation-v1', value);
  clusterPending = value;
}
function clusterRules(node, nodes) {
  const remaining = nodes.filter((item) => item.host !== node.host && item.registered && item.active && item.should_have_shards && item.running).length;
  return [
    {action: 'start', label: 'Запустить', note: 'Запустить контейнер с сохранённым диском.', allowed: node.running === false},
    {action: 'add', label: 'Подключить', note: 'Зарегистрировать работающий узел в Citus.', allowed: node.running && !node.registered},
    {action: 'rebalance', label: 'Распределить данные', note: 'Перенести шарды между узлами онлайн.', allowed: node.running && node.registered && node.active && node.should_have_shards},
    {action: 'drain', label: 'Освободить', note: remaining >= 2 ? 'Перенести распределённые данные, включая пилот.' : 'Нужны ещё два работающих узла, принимающих шарды.', allowed: node.running && node.registered && remaining >= 2 && (node.should_have_shards || Number(node.distributed_shards) > 0)},
    {action: 'remove', label: 'Исключить', note: Number(node.distributed_shards) > 0 ? 'Сначала освободите все распределённые шарды.' : 'Убрать пустой узел из метаданных Citus.', allowed: node.registered && Number(node.distributed_shards) === 0 && remaining >= 2},
    {action: 'stop', label: 'Остановить', note: 'После исключения остановить контейнер; диск сохранить.', allowed: node.running && !node.registered},
  ];
}
function renderCluster() {
  const data = clusterSnapshot;
  if (!data) return;
  const signature = JSON.stringify([data, clusterNode, clusterPending, clusterPosting]);
  if (clusterRendered === signature) return;
  clusterRendered = signature;
  const workers = data.nodes.filter((node) => /^worker-[123]$/.test(node.host));
  if (!workers.some((node) => node.host === clusterNode)) clusterNode = workers[0]?.host;
  const selected = workers.find((node) => node.host === clusterNode);
  const operations = data.operations || [];
  const busy = operations.some((operation) => ['queued', 'running'].includes(operation.status)) || Boolean(clusterPending) || clusterPosting;
  const placementRows = (data.placements || []).map((item) => `<tr><td>${escapeHtml(item.node)}</td><td><code>${escapeHtml(item.table)}</code></td><td><span class="type-pill ${item.kind === 'reference' ? 'reference' : ''}">${item.kind === 'reference' ? 'Справочник' : 'Распределённая'}</span></td><td>${number(item.shard_count)}</td></tr>`).join('');
  $('cluster-content').innerHTML = `<div class="cluster-explanation"><span class="cluster-symbol" aria-hidden="true">↳</span><div><strong>2 → 3 → 2 узла, без сброса данных</strong><p>Каждая кнопка выполняет один шаг. После подключения запустите балансировку. Для вывода сначала освободите узел, затем исключите и остановите. В кластере остаются минимум два рабочих узла. Возврат требует явного подключения.</p></div></div><div class="node-grid">${workers.map((node) => `<article class="node-card ${node.host === clusterNode ? 'selected-node' : ''}"><div class="node-header"><span class="node-role">Рабочий узел</span><span class="node-state ${node.running ? '' : 'inactive'}"><span class="status-dot" aria-hidden="true"></span>${node.running === true ? 'Контейнер работает' : node.running === false ? 'Контейнер остановлен' : 'Состояние неизвестно'}</span></div><h2 class="node-host">${escapeHtml(node.host)}</h2><p class="node-port">${node.registered ? (node.active ? 'Зарегистрирован и активен в Citus' : 'Зарегистрирован, неактивен в Citus') : 'Не подключён к Citus'}<br>${node.should_have_shards ? 'Принимает распределённые шарды' : 'Не принимает новые шарды'}<br>SQL: ${node.healthy === true ? 'доступен' : node.healthy === false ? 'нет связи' : 'ещё не проверен'}</p><div class="node-shards"><strong>${number(node.distributed_shards)}</strong> распределённых шардов</div><p class="quiet">Копии справочников: ${number(node.reference_shards)}</p></article>`).join('')}</div><section class="surface" aria-labelledby="cluster-control-heading"><div class="section-title"><h2 id="cluster-control-heading">Управление узлом</h2><label class="worker-choice" for="worker-select">Узел <select id="worker-select">${workers.map((node) => `<option value="${escapeHtml(node.host)}" ${node.host === clusterNode ? 'selected' : ''}>${escapeHtml(node.host)}</option>`).join('')}</select></label></div><p class="surface-description">Операция сохраняется на сервере и продолжается после закрытия вкладки. Выполняется только одна операция за раз.</p>${clusterPending ? `<div class="notice"><strong>Уточняем принятие операции</strong><p>${escapeHtml(clusterActions[clusterPending.action] || clusterPending.action)}${clusterPending.node ? ` · ${escapeHtml(clusterPending.node)}` : ''}. Ответ ещё не подтверждён; повторная проверка использует тот же ключ.</p><button type="button" class="button secondary small" data-operation-retry ${clusterPosting ? 'disabled' : ''}>${clusterPosting ? 'Проверяем…' : 'Уточнить результат'}</button></div>` : ''}<ol class="operation-steps">${selected ? clusterRules(selected, workers).map((step, index) => `<li><span class="step-number">${index + 1}</span><div><button type="button" class="button secondary small" data-cluster-action="${step.action}" ${!step.allowed || busy ? 'disabled' : ''}>${step.label}</button><p>${escapeHtml(step.note)}</p></div></li>`).join('') : '<li>Подготовленные узлы не найдены.</li>'}</ol>${busy && !clusterPending ? '<p class="quiet">Следующий шаг станет доступен после завершения текущей операции.</p>' : ''}</section><section class="surface" aria-labelledby="operations-heading"><h2 id="operations-heading">Журнал операций</h2><p class="surface-description">Этапы, результаты и ошибки хранятся на сервере. Порядок — от последней операции.</p><div class="operation-log">${operations.length ? operations.map(renderOperation).join('') : '<p class="quiet">Операций пока нет. Выберите узел и первый доступный шаг.</p>'}</div></section><section class="surface"><h2>Размещение данных</h2><p class="surface-description">Учитываются все распределённые таблицы, включая пилот. Копии справочников показаны отдельно и не означают, что на освобождённом узле остались распределённые данные.</p><div class="table-wrap"><table class="data-table"><thead><tr><th>Узел</th><th>Таблица</th><th>Тип</th><th>Шарды / копии</th></tr></thead><tbody>${placementRows || '<tr><td colspan="4">Размещений нет.</td></tr>'}</tbody></table></div></section><p class="quiet">Состояние контейнера и активность в метаданных — разные проверки. Каждая операция дополнительно проверяет допустимость перехода на сервере.</p>`;
  $('cluster-content').hidden = false;
  document.querySelectorAll('[data-operation-details]').forEach((details) => details.addEventListener('toggle', () => {
    if (details.open) expandedOperations.add(details.dataset.operationDetails); else expandedOperations.delete(details.dataset.operationDetails);
  }));
}
function renderOperation(operation) {
  const open = expandedOperations.has(String(operation.id)) || ['queued', 'running'].includes(operation.status);
  return `<details class="operation-entry ${operation.status === 'failed' ? 'failed' : ''}" data-operation-details="${escapeHtml(operation.id)}" ${open ? 'open' : ''}><summary><span><strong>${escapeHtml(clusterActions[operation.action] || operation.action)}</strong><span class="operation-meta">${escapeHtml(operation.node || 'Все рабочие узлы')} · ${date(operation.created_at)}</span></span><span class="operation-status">${escapeHtml(operationLabels[operation.status] || operation.status)}</span></summary><div class="operation-body"><p>Этап: <strong>${escapeHtml(operationStages[operation.stage] || operation.stage || 'Ожидание')}</strong></p>${operation.error ? `<p class="field-error">${escapeHtml(operationError(operation.error))}</p>` : ''}<ol class="operation-events">${(operation.events || []).map((event) => `<li><time>${date(event.time)}</time><span>${escapeHtml(event.message)}</span></li>`).join('') || '<li>Событий пока нет.</li>'}</ol><span class="request-id">Операция ${escapeHtml(operation.id)} · обновлена ${date(operation.updated_at)}</span></div></details>`;
}
async function loadTopology(silent = false) {
  if (requests.has('topology')) return;
  if (!silent) { $('refresh-topology').disabled = true; showStatus('cluster-status', 'Читаем состояние кластера…'); }
  try {
    clusterSnapshot = await request('topology', '/api/cluster');
    $('cluster-status').hidden = true;
    renderCluster();
    if (!clusterRecovered) {
      clusterRecovered = true;
      if (clusterPending) await sendClusterOperation();
    }
  } catch (error) {
    if (!isAbort(error)) showStatus('cluster-status', `${clusterSnapshot ? 'Показано последнее известное состояние. ' : ''}${error.message}`, () => loadTopology(), true);
    clusterRendered = null;
    // Mutations are disabled until the state can be read again.
    document.querySelectorAll('[data-cluster-action]').forEach((button) => { button.disabled = true; });
  } finally { $('refresh-topology').disabled = false; }
}
async function sendClusterOperation() {
  if (!clusterPending || clusterPosting) return;
  clusterPosting = true; renderCluster();
  try {
    const result = await request('cluster-operation', '/api/cluster/operations', {method: 'POST', body: JSON.stringify(clusterPending)});
    const operation = result.operation || result;
    if (!operation.id) throw new Error('Сервер не подтвердил сохранение операции. Уточните результат с тем же ключом.');
    pendingOperation(null);
    if (clusterSnapshot) clusterSnapshot.operations = [operation, ...(clusterSnapshot.operations || []).filter((item) => item.id !== operation.id)];
    expandedOperations.add(String(operation.id));
    announce(`Операция принята: ${clusterActions[operation.action] || operation.action}.`);
    await loadTopology(true);
  } catch (error) {
    if (error.status >= 400 && error.status < 500) pendingOperation(null);
    showStatus('cluster-status', clusterPending ? `Принятие операции пока не подтверждено. ${error.message}` : `Операция не принята: ${error.message}`, null, true);
  } finally { clusterPosting = false; renderCluster(); }
}
async function handleClusterClick(event) {
  if (event.target.closest('[data-operation-retry]')) { await sendClusterOperation(); return; }
  const button = event.target.closest('[data-cluster-action]');
  if (!button || button.disabled || clusterPending || clusterPosting) return;
  try {
    const action = button.dataset.clusterAction;
    pendingOperation({action, node: action === 'rebalance' ? null : clusterNode, idempotency_key: crypto.randomUUID()});
    await sendClusterOperation();
  } catch (error) { showStatus('cluster-status', error.message, null, true); }
}
function handleClusterSelection(event) {
  if (event.target.id === 'worker-select') { clusterNode = event.target.value; renderCluster(); }
}
