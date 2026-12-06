// Живое обновление: числа и время переписываются на месте, страница перезагружается
// только когда изменилась её структура — баннеры, таблица расхождений, признаки состояния.
const reloadKey = document.body.dataset.reloadKey;
const pollInterval = 5000;

function pick(source, path) {
  return path.split('.').reduce((value, key) => (value == null ? undefined : value[key]), source);
}

function formatAge(status, path) {
  if (path === 'file.ageMinutes') return `${status.file.ageMinutes} мин`;
  if (path === 'limiter.pausedForMs') {
    return status.limiter.paused ? `${status.limiter.pausedForMs} мс` : 'нет';
  }
  return undefined;
}

function apply(status) {
  for (const node of document.querySelectorAll('[data-field]')) {
    const path = node.dataset.field;
    const value = formatAge(status, path) ?? pick(status, path);
    if (value === undefined || value === null) continue;
    const text = String(value);
    if (node.textContent !== text) node.textContent = text;
  }
}

async function refresh() {
  try {
    const response = await fetch('/api/status', { cache: 'no-store' });
    if (!response.ok) return;
    const status = await response.json();
    // во время своей операции перезагрузкой управляет actions.js: иначе пропадёт тост
    if (status.reloadKey && status.reloadKey !== reloadKey && !document.body.classList.contains('busy')) {
      location.reload();
      return;
    }
    apply(status);
  } catch (error) {
    // сервис перезапускается или сеть недоступна: следующий опрос попробует снова
  }
}

setInterval(refresh, pollInterval);
