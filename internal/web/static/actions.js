// Кнопки: запрос возвращает идентификатор сразу, дальше страница ждёт завершения
// операции и показывает тост с результатом.
const buttons = document.querySelectorAll('[data-action]');
const toasts = document.getElementById('toasts');

const actionTitles = {
  check: 'Проверка доступа',
  pass: 'Проход по кнопке',
  confirm: 'Подтверждение записи',
  retry: 'Повтор неуспешных',
  catalog: 'Обновление каталога',
};

// текст для человека живёт в интерфейсе, английский error в ответе — технический
const errorTexts = {
  404: 'неизвестное действие',
  409: 'другая операция уже выполняется',
  503: 'действия недоступны',
};

const confirmQuestion = {
  confirm: 'Включить запись остатков в WB? Дальше сервис будет менять остатки на складе.',
};

function setBusy(busy) {
  for (const button of buttons) {
    // кнопка, запрещённая настройкой, остаётся выключенной и после операции
    if (button.dataset.locked) continue;
    button.disabled = busy;
  }
  document.body.classList.toggle('busy', busy);
}

function toast(level, title, text) {
  if (!toasts) return;
  const node = document.createElement('div');
  node.className = `toast toast-${level}`;
  const heading = document.createElement('strong');
  heading.textContent = title;
  node.append(heading);
  if (text) {
    const body = document.createElement('span');
    body.textContent = text;
    node.append(body);
  }
  toasts.append(node);
  setTimeout(() => node.remove(), 8000);
}

async function start(kind) {
  if (confirmQuestion[kind] && !window.confirm(confirmQuestion[kind])) return;

  setBusy(true);
  try {
    const response = await fetch(`/actions/${kind}`, { method: 'POST' });
    const body = await response.json().catch(() => ({}));
    if (!response.ok) {
      const text = errorTexts[response.status] || body.error || `HTTP ${response.status}`;
      toast('error', actionTitles[kind] || kind, text);
      setBusy(false);
      return;
    }
    await waitFor(body.id);
  } catch (error) {
    toast('error', actionTitles[kind] || kind, 'запрос не ушёл: ' + error.message);
    setBusy(false);
  }
}

// ждём завершения именно своей операции: чужая не должна разблокировать кнопки
async function waitFor(id) {
  for (let attempt = 0; attempt < 200; attempt++) {
    await new Promise((resolve) => setTimeout(resolve, 1500));
    const response = await fetch('/api/ops', { cache: 'no-store' });
    if (!response.ok) continue;
    const data = await response.json();
    const op = (data.ops || []).find((item) => item.id === id);
    if (!op || op.state === 'running') continue;

    // тост переживает перезагрузку: журнал обновляется сразу, а сообщение читается после
    setBusy(false);
    sessionStorage.setItem('toast', JSON.stringify({ level: op.state === 'ok' ? 'ok' : 'error', title: op.title, text: op.message }));
    location.reload();
    return;
  }
  setBusy(false);
  toast('error', 'Операция не завершилась', 'сервис не ответил за отведённое время');
}

for (const button of buttons) {
  button.addEventListener('click', () => start(button.dataset.action));
}

const pending = sessionStorage.getItem('toast');
if (pending) {
  sessionStorage.removeItem('toast');
  try {
    const saved = JSON.parse(pending);
    toast(saved.level, saved.title, saved.text);
  } catch (error) {
    // испорченное сообщение просто не показываем
  }
}

if (buttons.length > 0 && document.body.classList.contains('busy')) setBusy(true);
