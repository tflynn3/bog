(() => {
  const form = document.getElementById('event-search-form');
  const eventClass = form.elements.class_uid;
  const identityFilters = document.getElementById('event-identity-filters');
  const httpFilters = document.getElementById('event-http-filters');
  const identityFields = identityFilters.querySelectorAll('[data-event-classes]');
  const userLabel = document.getElementById('event-user-label');
  const status = document.getElementById('event-status');
  const table = document.getElementById('event-results-table');
  const results = document.getElementById('event-results');
  const detail = document.getElementById('event-detail');
  const fields = document.getElementById('event-fields');
  const rawLine = document.getElementById('event-raw-line');
  const limit = 10;
  const classNames = new Map(Array.from(eventClass.options, option => [option.value, option.textContent]));
  const fieldLabels = new Map([
    ['class_uid', 'Class UID'],
    ['activity_id', 'Action'],
    ['actor.user.uid', 'Audit actor UID'],
    ['process.cmd_line', 'Command'],
    ['user.uid', 'Target UID'],
    ['user.name', 'User'],
    ['src_endpoint.ip', 'Source IP'],
    ['status_id', 'Status'],
    ['http_request.http_method', 'Method'],
    ['http_request.url.path', 'Path'],
    ['http_response.code', 'Status code'],
  ]);
  let request = null;
  let openButton = null;

  function closeDetail() {
    if (openButton) openButton.setAttribute('aria-expanded', 'false');
    openButton = null;
    detail.hidden = true;
    fields.replaceChildren();
    rawLine.textContent = '';
  }

  function reset() {
    if (request) request.abort();
    request = null;
    closeDetail();
    table.hidden = true;
    results.replaceChildren();
    status.textContent = '';
  }

  function updateFilters() {
    identityFilters.hidden = identityFilters.disabled = eventClass.value === '4002';
    httpFilters.hidden = httpFilters.disabled = eventClass.value !== '4002';
    for (const field of identityFields) {
      field.hidden = field.querySelector('input, select').disabled =
        !field.dataset.eventClasses.split(' ').includes(eventClass.value);
    }
    if (eventClass.value === '3001' || eventClass.value === '3002') {
      const label = eventClass.value === '3001' ? 'Target account' : 'User';
      if (userLabel.textContent !== label) {
        form.elements.namedItem('user.name').value = '';
        userLabel.textContent = label;
      }
    }
  }

  function addFields(parent, object, classUID, prefix = '') {
    for (const [key, value] of Object.entries(object)) {
      const name = prefix + key;
      if (value !== null && typeof value === 'object' && !Array.isArray(value) && Object.keys(value).length) {
        addFields(parent, value, classUID, name + '.');
        continue;
      }
      const label = document.createElement('dt');
      label.textContent = name === 'user.name' && classUID === 3001 ? 'Target account' : fieldLabels.get(name) || name;
      const field = document.createElement('dd');
      let display = typeof value === 'string' ? value : JSON.stringify(value);
      if (name === 'status_id' && value === 1) display = 'Success (1)';
      if (name === 'status_id' && value === 2) display = 'Failure (2)';
      if (name === 'activity_id') {
        if (classUID === 1007 && value === 1) display = 'Launch (1)';
        if (classUID === 3001 && value === 1) display = 'Create (1)';
        if (classUID === 3001 && value === 6) display = 'Delete (6)';
      }
      field.textContent = display;
      parent.append(label, field);
    }
  }

  function showDetail(row, button) {
    const wasOpen = openButton === button;
    closeDetail();
    if (wasOpen) return;
    addFields(fields, row.event, row.event.class_uid);
    rawLine.textContent = row.line;
    detail.hidden = false;
    openButton = button;
    button.setAttribute('aria-expanded', 'true');
  }

  function readRows(body) {
    return body.split('\n').filter(line => line !== '').map(line => {
      const row = JSON.parse(line);
      if (typeof row?.ts !== 'string' || typeof row.line !== 'string' ||
          !Number.isInteger(row.event?.class_uid)) {
        throw new Error('Invalid event response');
      }
      return row;
    });
  }

  function renderResults(rows) {
    for (const row of rows) {
      const tr = results.insertRow();
      const button = document.createElement('button');
      button.type = 'button';
      button.textContent = row.ts;
      button.setAttribute('aria-label', `Inspect event ${row.ts}`);
      button.setAttribute('aria-controls', detail.id);
      button.setAttribute('aria-expanded', 'false');
      button.addEventListener('click', () => showDetail(row, button));
      tr.insertCell().append(button);
      const uid = String(row.event.class_uid);
      tr.insertCell().textContent = classNames.get(uid) || uid;
    }
    table.hidden = rows.length === 0;
    if (rows.length === 0) {
      status.textContent = 'No events found.';
    } else {
      status.textContent = rows.length === 1 ? 'Showing 1 event.' : `Showing ${rows.length} events.`;
    }
  }

  eventClass.addEventListener('change', () => {
    updateFilters();
    reset();
  });
  updateFilters();

  form.addEventListener('submit', async event => {
    event.preventDefault();
    // Disabled fieldsets are excluded from FormData. Preserve exact filter values.
    const params = new URLSearchParams();
    for (const [name, value] of new FormData(form)) {
      if (value !== '') params.set(name, value);
    }
    params.set('limit', String(limit));

    reset();
    const controller = new AbortController();
    request = controller;
    status.textContent = 'Searching events…';
    try {
      const prefix = document.body.dataset.projectPrefix || '';
      const response = await (prefix
        ? fetch(prefix + '/events?' + params, {signal: controller.signal})
        : fetch('/events?' + params, {signal: controller.signal}));
      if (!response.ok) {
        const reason = (await response.text()).trim();
        throw new Error(`HTTP ${response.status}${reason ? ` (${reason})` : ''}`);
      }
      const body = await response.text();
      if (!controller.signal.aborted) renderResults(readRows(body));
    } catch (error) {
      if (!controller.signal.aborted) status.textContent = `Event search failed: ${error.message}`;
    } finally {
      if (request === controller) request = null;
    }
  });
})();
