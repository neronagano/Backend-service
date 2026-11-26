const taskForm = document.querySelector('#task-form');
const titleInput = document.querySelector('#title');
const message = document.querySelector('#message');
const tasksList = document.querySelector('#tasks');
const empty = document.querySelector('#empty');
const editor = document.querySelector('#editor');
const editForm = document.querySelector('#edit-form');
const editTitle = document.querySelector('#edit-title');
const editError = document.querySelector('#edit-error');
const filterForm = document.querySelector('#filter-form');
const searchInput = document.querySelector('#search');
const statusInput = document.querySelector('#status-filter');
const pageSize = document.querySelector('#page-size');
const previous = document.querySelector('#previous');
const next = document.querySelector('#next');
const pageNumber = document.querySelector('#page-number');
let editingTask = null;
let busy = false;
let search = '';
let statusFilter = 'all';
let page = 1;
let limit = 10;
let totalPages = 0;

function showMessage(text, error = false) {
  message.textContent = text;
  message.classList.toggle('error', error);
}

function setEditError(text) {
  editError.textContent = text;
  editError.hidden = !text;
}

async function request(path, { method = 'GET', body } = {}) {
  const options = { method };
  if (body !== undefined) {
    options.headers = { 'Content-Type': 'application/json' };
    options.body = JSON.stringify(body);
  }
  const response = await fetch(path, options);
  if (!response.ok) {
    const payload = await response.json().catch(() => null);
    throw new Error(payload?.error || `Запрос завершился с ошибкой HTTP ${response.status}`);
  }
  if (response.status !== 204) return response.json();
}

function taskPath(task) {
  return `/api/tasks/${task.id}`;
}

function createButton(text, action, title) {
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'secondary-button';
  button.textContent = text;
  button.setAttribute('aria-label', `${text} задачу «${title}»`);
  button.addEventListener('click', action);
  return button;
}

function renderTask(task) {
  const item = document.createElement('li');
  const title = document.createElement('span');
  title.className = task.completed ? 'task-title completed' : 'task-title';
  title.textContent = task.title;

  const completed = document.createElement('input');
  completed.type = 'checkbox';
  completed.checked = task.completed;
  completed.setAttribute('aria-label', `Выполнено: ${task.title}`);
  completed.addEventListener('change', async () => {
    const value = completed.checked;
    completed.checked = task.completed;
    await runAction(async () => {
      await request(taskPath(task), { method: 'PATCH', body: { completed: value } });
      task.completed = value;
      completed.checked = value;
      title.classList.toggle('completed', value);
      await refreshAfterChange('Статус задачи изменён');
    });
  });
  const label = document.createElement('label');
  label.className = 'task-completed';
  label.append(completed, 'Выполнено');

  const edit = createButton('Изменить', () => {
    editingTask = task;
    editTitle.value = task.title;
    setEditError('');
    editor.showModal();
  }, task.title);
  edit.dataset.editTask = task.id;
  const remove = createButton('Удалить', () => runAction(async () => {
    await request(taskPath(task), { method: 'DELETE' });
    item.remove();
    await refreshAfterChange('Задача удалена');
  }), task.title);

  const actions = document.createElement('div');
  actions.className = 'task-actions';
  actions.append(label, edit, remove);
  item.append(title, actions);
  return item;
}

function requestPage(requestedPage) {
  const params = new URLSearchParams({ q: search, status: statusFilter, page: requestedPage, limit });
  return request(`/api/tasks?${params}`);
}

async function loadTasks(requestedPage = page) {
  let result = await requestPage(requestedPage);
  const lastPage = Math.max(1, result.total_pages);
  if (result.page > lastPage) {
    result = await requestPage(lastPage);
  }

  page = result.page;
  totalPages = result.total_pages;
  tasksList.start = (page - 1) * result.limit + 1;
  tasksList.replaceChildren(...result.items.map(renderTask));
  document.querySelector('#count').textContent = result.total;
  empty.textContent = 'Задачи не найдены';
  empty.hidden = result.items.length !== 0;
  pageNumber.textContent = totalPages > 0 ? `Страница ${page} из ${totalPages}` : 'Страница 1';
}

async function loadStats() {
  const stats = await request('/api/tasks/stats');
  document.querySelector('#stat-total').textContent = stats.total;
  document.querySelector('#stat-completed').textContent = stats.completed;
  document.querySelector('#stat-active').textContent = stats.active;
  document.querySelector('#stat-percent').textContent = `${stats.completion_percent}%`;
}

async function loadOverview() {
  const results = await Promise.allSettled([loadTasks(), loadStats()]);
  const errors = results.filter((result) => result.status === 'rejected');
  if (errors.length) {
    throw new Error(errors.map((result) => result.reason.message).join('. '));
  }
}

function updateControls() {
  for (const control of document.querySelectorAll('button, input, select')) {
    control.disabled = busy;
  }
  previous.disabled = busy || page <= 1;
  next.disabled = busy || page >= totalPages;
}

async function runAction(action) {
  if (busy) return;
  showMessage('');
  busy = true;
  updateControls();
  try {
    await action();
  } catch (error) {
    if (editor.open) {
      setEditError(error.message);
    } else {
      showMessage(error.message, true);
    }
  } finally {
    busy = false;
    updateControls();
  }
}

async function refreshAfterChange(successMessage) {
  try {
    await loadOverview();
    showMessage(successMessage);
  } catch (error) {
    showMessage(`${successMessage}. ${error.message}`, true);
  }
}

taskForm.addEventListener('submit', async (event) => {
  event.preventDefault();
  await runAction(async () => {
    await request('/api/tasks', { method: 'POST', body: { title: titleInput.value.trim() } });
    taskForm.reset();
    await refreshAfterChange('Задача добавлена');
  });
  titleInput.focus();
});

editForm.addEventListener('submit', async (event) => {
  event.preventDefault();
  const taskId = editingTask.id;
  await runAction(async () => {
    setEditError('');
    await request(taskPath(editingTask), { method: 'PATCH', body: { title: editTitle.value.trim() } });
    editor.close();
    await refreshAfterChange('Название изменено');
  });
  if (editor.open) {
    editTitle.focus();
  } else {
    document.querySelector(`[data-edit-task="${taskId}"]`)?.focus();
  }
});
document.querySelector('#cancel-edit').addEventListener('click', () => editor.close());
editor.addEventListener('cancel', (event) => {
  if (busy) event.preventDefault();
});
document.querySelector('#refresh').addEventListener('click', () => runAction(loadOverview));
filterForm.addEventListener('submit', (event) => {
  event.preventDefault();
  return runAction(async () => {
    search = searchInput.value.trim();
    statusFilter = statusInput.value;
    await loadTasks(1);
  });
});
previous.addEventListener('click', () => runAction(() => loadTasks(page - 1)));
next.addEventListener('click', () => runAction(() => loadTasks(page + 1)));
pageSize.addEventListener('change', () => runAction(async () => {
  limit = Number(pageSize.value);
  await loadTasks(1);
}));

async function checkHealth() {
  const health = document.querySelector('#health');
  try {
    const response = await request('/apihealth');
    health.textContent = response.status === 'ok' ? 'Сервер доступен' : 'Сервер недоступен';
  } catch {
    health.textContent = 'Нет соединения с сервером';
  }
}

checkHealth();
runAction(loadOverview);
