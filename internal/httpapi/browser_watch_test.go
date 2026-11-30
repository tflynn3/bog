package httpapi

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestTimelineWatchBrowser(t *testing.T) {
	chromium := browserChromium(t)
	t.Run("standalone", func(t *testing.T) {
		testTimelineWatchBrowser(t, chromium, "", "123456789012345678901234567890ab")
	})
	t.Run("project", func(t *testing.T) {
		testTimelineWatchBrowser(t, chromium, "/projects/a", strings.Repeat("aZ09_-qx", 8))
	})
}

func testTimelineWatchBrowser(t *testing.T, chromium, prefix, token string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	mux := http.NewServeMux()
	mux.Handle("/", NewBrowserHandler(nil))
	mux.HandleFunc("GET "+prefix+"/timeline", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, err := fmt.Fprintf(w, `<!doctype html><script defer src="/ui/timeline-watch.js"></script><script defer src="/driver.js"></script>
<body data-project-prefix=%q data-test-token=%q>
<section id="timeline-results"><h2>Results</h2><article data-row-id="1"><details><summary>1</summary><pre>&lt;safe&gt;</pre></details></article></section>`, prefix, token)
		if err != nil {
			t.Error(err)
		}
	})
	done := make(chan struct{})
	mux.HandleFunc("GET /wait", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-done:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		case <-ctx.Done():
		}
	})
	mux.HandleFunc("POST /done", func(w http.ResponseWriter, r *http.Request) {
		close(done)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /driver.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		if _, err := io.WriteString(w, watchDriver); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	runBrowserScenario(t, ctx, chromium, server.URL+prefix+"/timeline?start=2026-01-02T00%3A00%3A00Z&end=2026-01-03T00%3A00%3A00Z&key=request&value=r-7")
}

func TestTimelineWatchAsset(t *testing.T) {
	for _, endpoint := range []struct {
		name    string
		handler http.Handler
	}{
		{"browser", NewBrowserHandler(nil)},
		{"api", New(nil, nil)},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			const asset = "/ui/timeline-watch.js"
			for _, tc := range []struct {
				method string
				code   int
			}{
				{http.MethodGet, http.StatusOK},
				{http.MethodHead, http.StatusMethodNotAllowed},
				{http.MethodPost, http.StatusMethodNotAllowed},
			} {
				t.Run(tc.method, func(t *testing.T) {
					w := httptest.NewRecorder()
					endpoint.handler.ServeHTTP(w, httptest.NewRequest(tc.method, asset, nil))
					if w.Code != tc.code {
						t.Fatalf("status = %d, want %d", w.Code, tc.code)
					}
					if tc.method == http.MethodGet {
						if w.Header().Get("Content-Type") != "text/javascript; charset=utf-8" ||
							w.Header().Get("X-Content-Type-Options") != "nosniff" ||
							!strings.Contains(w.Body.String(), "timeline-results") {
							t.Fatalf("unexpected asset headers or body: %v %s", w.Header(), w.Body.String())
						}
					} else if w.Header().Get("Allow") != "GET" || w.Body.Len() != 0 {
						t.Fatalf("unexpected method refusal: %v %q", w.Header(), w.Body.String())
					}
				})
			}
		})
	}
}

const watchDriver = `
const frame = document.createElement('iframe');
frame.hidden = true;
frame.src = '/wait';
document.body.append(frame);

const originalFetch = window.fetch;
const requests = [];
window.fetch = (url, options) => new Promise(resolve => requests.push({url, options, resolve}));
const token = document.body.dataset.testToken;
const protocolHeaders = revision => ({
  'Content-Type': 'text/html; charset=utf-8',
  'Bog-Timeline-Watch': token,
  'Bog-Timeline-Revision': String(revision),
});
const snapshot = (ids, context = '', notice = '') =>
  '<section id="timeline-results"><h2>Results</h2>' + notice + ids.map(id =>
    '<article data-row-id="' + id + '"><details><summary>' + id + '</summary><pre>&lt;safe&gt;</pre>' +
    (id === '1' ? context : '') + '</details></article>').join('') + '</section>';
const answer = (i, html, revision, status = 200) =>
  requests[i].resolve(new Response(html, {status, headers: protocolHeaders(revision)}));
const assert = (value, message) => { if (!value) throw Error(message); };
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const wait = async (condition, message) => {
  const end = Date.now() + 4000;
  while (!condition()) {
    assert(Date.now() < end, message);
    await sleep(20);
  }
};

async function run() {
  const button = document.querySelector('button');
  const status = document.querySelector('[role=status]');
  const results = document.querySelector('#timeline-results');
  const ids = () => Array.from(results.querySelectorAll('article'), row => row.dataset.rowId).join(',');
  const row = id => results.querySelector('article[data-row-id="' + id + '"]');
  const firstRow = row('1');

  button.click();
  await wait(() => requests.length === 1, 'first poll missing');
  assert(status.textContent === 'Watching', 'watch status');
  await sleep(1100);
  assert(requests.length === 1, 'overlapping poll');
  answer(0, snapshot(['1', '3']), 0);
  await wait(() => ids() === '1,3', 'first refresh did not apply');
  assert(row('1') === firstRow, 'unchanged first row was replaced');

  row('1').querySelector('details').open = true;
  const lastRow = row('3');
  const lastSummary = lastRow.querySelector('summary');
  lastSummary.focus();
  await wait(() => requests.length === 2, 'second poll missing');
  assert(requests[1].options.headers['Bog-Timeline-Watch'] === token, 'missing session token');
  answer(1, null, 0, 202);
  await wait(() => requests.length === 3, 'no continuation after partial scan');
  assert(ids() === '1,3' && requests[2].options.headers['Bog-Timeline-Revision'] === '0', 'partial scan changed the view');
  answer(2, snapshot(['1', '2', '3'], '<p>new context</p>', '<p>Older matches omitted</p>'), 1);
  await wait(() => ids() === '1,2,3', 'late row did not insert in order');
  assert(row('1').querySelector('p').textContent === 'new context', 'changed context stayed stale');
  assert(row('1').querySelector('details').open, 'changed row lost its open detail');
  assert(row('3') === lastRow && document.activeElement === lastSummary, 'unchanged row or focus lost');
  assert(row('2').querySelector('pre').textContent === '<safe>' && !row('2').querySelector('pre').children.length, 'unsafe content');
  assert(results.querySelector(':scope > p').textContent === 'Older matches omitted', 'notice missing');

  await wait(() => requests.length === 4, 'third poll missing');
  answer(3, snapshot([]), 1, 503);
  await wait(() => status.textContent.includes('failed'), 'no refusal status');
  assert(ids() === '1,2,3', 'refusal replaced results');
  await wait(() => requests.length === 5, 'no retry after refusal');
  answer(4, snapshot(['2', '2']), 2);
  await wait(() => requests.length === 6, 'no retry after duplicate IDs');
  assert(ids() === '1,2,3', 'duplicate snapshot changed results');

  let finishBody;
  requests[5].resolve({
    status: 200, headers: new Headers(protocolHeaders(2)),
    text: () => new Promise(resolve => { finishBody = resolve; })
  });
  await wait(() => finishBody, 'pending response body missing');
  button.click();
  assert(requests[5].options.signal.aborted && status.textContent === 'Stopped', 'stop did not abort');
  button.click();
  await wait(() => requests.length === 7, 'resume poll missing');
  assert(requests[6].options.headers['Bog-Timeline-Revision'] === '1', 'canceled request advanced revision');
  answer(6, snapshot(['2', '3', '4']), 2);
  await wait(() => ids() === '2,3,4', 'resumed response did not apply');
  finishBody(snapshot(['stale']));
  await wait(() => requests.length === 8, 'resumed session did not poll again');
  assert(ids() === '2,3,4' && status.textContent === 'Watching', 'stale body changed resumed results or status');
  assert(row('3') === lastRow && !results.querySelector(':scope > p'), 'stale notice or replaced row');
  window.dispatchEvent(new Event('pagehide'));
  assert(requests[7].options.signal.aborted, 'pagehide did not abort');
  assert(requests[8].options.method === 'DELETE' && requests[8].options.keepalive, 'pagehide did not retire the session');
  assert(requests.every(request => request.url === location.pathname + '/watch' + location.search), 'Watch URL changed');
  assert(requests[8].options.headers['Bog-Timeline-Watch'] === token, 'retirement lost session token');
}
run().then(() => {
  document.documentElement.dataset.browserTest = 'passed';
}, error => {
  document.documentElement.dataset.browserTest = error.message;
}).finally(() => originalFetch('/done', {method: 'POST'}));
`
