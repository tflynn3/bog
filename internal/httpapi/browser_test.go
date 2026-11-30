package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBrowserRoutes(t *testing.T) {
	tests := []struct {
		method, path          string
		status                int
		contentType, contains string
	}{
		{"GET", "/", 200, "text/html", `<script defer src="/ui/events.js"></script>`},
		{"GET", "/ui/search.js", 200, "text/javascript", "Bog-Next-Cursor"},
		{"GET", "/ui/events.js", 200, "text/javascript", "/events?'"},
		{"GET", "/ui/status.js", 404, "", ""},
		{"GET", "/ui/style.css", 200, "text/css", "white-space"},
		{"GET", "/missing", 404, "", ""},
		{"GET", "/ui/index.html", 404, "", ""},
		{"POST", "/", 405, "", ""},
		{"POST", "/ui/events.js", 405, "", ""},
		{"POST", "/missing", 404, "", ""},
		{"HEAD", "/", 200, "text/html", ""},
		{"HEAD", "/ui/events.js", 200, "text/javascript", ""},
	}
	for _, tc := range tests {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			NewBrowserHandler(nil).ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d", w.Code, tc.status)
			}
			if tc.contentType != "" && !strings.HasPrefix(w.Header().Get("Content-Type"), tc.contentType) {
				t.Errorf("content type = %q", w.Header().Get("Content-Type"))
			}
			if !strings.Contains(w.Body.String(), tc.contains) {
				t.Errorf("body missing %q", tc.contains)
			}
			if tc.method == "HEAD" && w.Body.Len() != 0 {
				t.Error("HEAD returned a body")
			}
			if tc.status == 200 && w.Header().Get("X-Content-Type-Options") != "nosniff" {
				t.Error("asset missing nosniff header")
			}
			if tc.status == 405 && w.Header().Get("Allow") != "GET, HEAD" {
				t.Errorf("Allow = %q", w.Header().Get("Allow"))
			}
		})
	}
}

const browserAuthLine = `Jan 2 00:00:01 host sshd[42]: Accepted password for ana from 192.0.2.10 port 4242 ssh2`
const browserHTTPLine = `192.0.2.20 - - [02/Jan/2026:00:00:03 +0000] "GET /health HTTP/1.1" 200 12`
const browserLiteralLine = " \t<img src=x> café & \"raw\"\nsecond line\r\n "
const browserProcessLine = `type=USER_CMD msg=audit(1:4): auid=1000 msg='cmd="echo <b> + &" addr=2001:db8::7 res=success'`
const browserAccountLine = `type=DEL_USER msg=audit(1:5): auid=1000 msg='acct="Bob" id=1005 addr=2001:db8::7 res=failed'`

// The fixture supplies only the /events wire contract. The page and all UI
// assets are served by the production browser handler.
func TestBrowserEventSearch(t *testing.T) {
	chromium := browserChromium(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	page := httptest.NewRecorder()
	NewBrowserHandler(nil).ServeHTTP(page, httptest.NewRequest(http.MethodGet, "/", nil))
	if page.Code != http.StatusOK {
		t.Fatalf("browser page: HTTP %d", page.Code)
	}
	var doneOnce, slowOnce, canceledOnce sync.Once
	done, slowStarted, slowCanceled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	const start = "2026-01-02T00:00:00Z"
	const end = "2026-01-02T00:01:00Z"
	authRow := browserEventRow(t, "01", browserAuthLine, `{"class_uid":3002,"user":{"name":"ana"},"src_endpoint":{"ip":"192.0.2.10"},"status_id":1}`)
	literalRow := browserEventRow(t, "02", browserLiteralLine, `{"class_uid":3002,"user":{"name":"literal + & <b>"},"src_endpoint":{"ip":"192.0.2.10"},"status_id":2}`)
	httpRow := browserEventRow(t, "03", browserHTTPLine, `{"class_uid":4002,"src_endpoint":{"ip":"192.0.2.20"},"http_request":{"http_method":"GET","url":{"path":"/health"}},"http_response":{"code":200}}`)
	processRow := browserEventRow(t, "04", browserProcessLine, `{"class_uid":1007,"activity_id":1,"actor":{"user":{"uid":"1000"}},"process":{"cmd_line":"echo <b> + &"},"src_endpoint":{"ip":"2001:db8::7"},"status_id":1}`)
	accountRow := browserEventRow(t, "05", browserAccountLine, `{"class_uid":3001,"activity_id":6,"actor":{"user":{"uid":"1000"}},"user":{"uid":"1005","name":"Bob"},"src_endpoint":{"ip":"2001:db8::7"},"status_id":2}`)
	type response struct {
		filters url.Values
		body    string
		status  int
	}
	authResponses := map[string]response{
		"":                {body: authRow + literalRow},
		"ana":             {filters: url.Values{"user.name": {"ana"}}, body: authRow},
		"nobody":          {filters: url.Values{"user.name": {"nobody"}}},
		"literal + & <b>": {filters: url.Values{"user.name": {"literal + & <b>"}, "status_id": {"2"}}, body: literalRow},
		"slow":            {filters: url.Values{"user.name": {"slow"}}},
	}
	httpResponses := map[string]response{
		"":             {body: httpRow},
		"/health":      {filters: url.Values{"http_request.url.path": {"/health"}, "http_response.code": {"200"}}, body: httpRow},
		"/malformed":   {filters: url.Values{"http_request.url.path": {"/malformed"}}, body: httpRow + `{"ts":"bad","event":{}}` + "\n"},
		"/unavailable": {filters: url.Values{"http_request.url.path": {"/unavailable"}, "http_response.code": {"200"}}, status: http.StatusServiceUnavailable},
	}
	mux := http.NewServeMux()
	mux.Handle("/", NewBrowserHandler(nil))
	mux.HandleFunc("/{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		doc := strings.Replace(page.Body.String(), "</head>", `<script defer src="/test/drive.js"></script></head>`, 1)
		if _, err := io.WriteString(w, doc); err != nil {
			t.Errorf("serve browser page: %v", err)
		}
	})
	mux.HandleFunc("/test/drive.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
		lines, err := json.Marshal([]string{browserAuthLine, browserHTTPLine, browserLiteralLine, browserProcessLine, browserAccountLine})
		if err != nil {
			t.Error(err)
			http.Error(w, "fixture encoding failed", http.StatusInternalServerError)
			return
		}
		if _, err := io.WriteString(w, "const lines = "+string(lines)+";\n"+browserEventDriver); err != nil {
			t.Errorf("serve browser driver: %v", err)
		}
	})
	// Delay the frame's load so --dump-dom waits for the asynchronous scenario.
	waitFor := func(signal <-chan struct{}) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-signal:
				w.WriteHeader(http.StatusNoContent)
			case <-r.Context().Done():
			case <-ctx.Done():
			}
		}
	}
	mux.HandleFunc("/test/wait", waitFor(done))
	mux.HandleFunc("/test/slow-started", waitFor(slowStarted))
	mux.HandleFunc("/test/slow-canceled", waitFor(slowCanceled))
	mux.HandleFunc("POST /test/done", func(w http.ResponseWriter, r *http.Request) {
		doneOnce.Do(func() { close(done) })
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		class := q.Get("class_uid")
		want := url.Values{
			"start": {start}, "end": {end}, "limit": {"10"}, "class_uid": {class},
		}
		var fixture response
		var ok bool
		switch class {
		case "3002":
			fixture, ok = authResponses[q.Get("user.name")]
		case "4002":
			fixture, ok = httpResponses[q.Get("http_request.url.path")]
		case "1007":
			fixture, ok = response{
				filters: url.Values{
					"actor.user.uid": {"1000"}, "process.cmd_line": {"echo <b> + &"},
					"src_endpoint.ip": {"2001:0DB8::7"}, "status_id": {"1"},
				},
				body: processRow,
			}, true
		case "3001":
			fixture, ok = response{
				filters: url.Values{
					"activity_id": {"6"}, "actor.user.uid": {"1000"}, "user.uid": {"1005"},
					"user.name": {"Bob"}, "src_endpoint.ip": {"2001:0DB8::7"}, "status_id": {"2"},
				},
				body: accountRow,
			}, true
		}
		if !ok {
			t.Errorf("unexpected event request: %v", q)
			http.Error(w, "unexpected event request", http.StatusBadRequest)
			return
		}
		for key, values := range fixture.filters {
			want[key] = values
		}
		if r.Method != http.MethodGet || !reflect.DeepEqual(q, want) {
			t.Errorf("event request = %s %v, want GET %v", r.Method, q, want)
			http.Error(w, "unexpected event filters", http.StatusBadRequest)
			return
		}
		if q.Get("user.name") == "slow" {
			slowOnce.Do(func() { close(slowStarted) })
			select {
			case <-r.Context().Done():
				canceledOnce.Do(func() { close(slowCanceled) })
			case <-ctx.Done():
			}
			return
		}
		if fixture.status != 0 {
			http.Error(w, "query capacity exhausted", fixture.status)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		if _, err := io.WriteString(w, fixture.body); err != nil {
			t.Errorf("serve events fixture: %v", err)
		}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	runBrowserScenario(t, ctx, chromium, server.URL)
}

func browserChromium(t *testing.T) string {
	t.Helper()
	if chromium := os.Getenv("BOG_TEST_CHROMIUM"); chromium != "" {
		return chromium
	}
	chromium, err := exec.LookPath("chromium")
	if err != nil {
		t.Skip("Chromium unavailable. Set BOG_TEST_CHROMIUM to its executable path.")
	}
	return chromium
}

func runBrowserScenario(t *testing.T, ctx context.Context, chromium, page string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, chromium,
		"--headless", "--no-sandbox", "--disable-dev-shm-usage", "--disable-background-networking",
		"--no-first-run", "--no-proxy-server", "--window-size=1024,768", "--user-data-dir="+t.TempDir(), "--dump-dom", page)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	cmd.WaitDelay = 2 * time.Second
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("Chromium: %v (context: %v)\n%s", err, ctx.Err(), stderr.String())
	}
	if !strings.Contains(string(out), `data-browser-test="passed"`) {
		t.Fatalf("browser scenario failed:\n%s", out)
	}
}

func browserEventRow(t *testing.T, second, line, event string) string {
	t.Helper()
	row, err := json.Marshal(struct {
		TS    string          `json:"ts"`
		Line  string          `json:"line"`
		Event json.RawMessage `json:"event"`
	}{"2026-01-02T00:00:" + second + "Z", line, json.RawMessage(event)})
	if err != nil {
		t.Fatalf("encode event fixture: %v", err)
	}
	return string(row) + "\n"
}

const browserEventDriver = `
const frame = document.createElement('iframe');
frame.hidden = true;
frame.src = '/test/wait';
document.body.append(frame);

async function run() {
  const get = id => document.getElementById(id);
  const form = get('event-search-form');
  const status = get('event-status');
  const results = get('event-results');
  const detail = get('event-detail');
  const fields = get('event-fields');
  const raw = get('event-raw-line');
  const visible = element => element.getClientRects().length > 0;
  const assert = (ok, message) => { if (!ok) throw new Error(message); };
  const waitFor = async (condition, message) => {
    const deadline = performance.now() + 3000;
    while (!condition()) {
      assert(performance.now() < deadline, message + ' (status: ' + status.textContent + ')');
      await new Promise(resolve => setTimeout(resolve, 20));
    }
  };
  const search = () => {
    form.requestSubmit();
    assert(visible(status) && status.textContent === 'Searching events…', 'missing loading state');
    assert(!visible(detail) && results.rows.length === 0, 'results or detail left over from a previous search');
  };
  const inspect = async (second, expectedLine, expectedFields) => {
    await waitFor(() => results.rows.length === 1, 'expected one result');
    const button = results.rows[0].querySelector('button');
    assert(button && visible(button) && button.textContent === '2026-01-02T00:00:' + second + 'Z', 'unexpected result');
    button.focus();
    assert(document.activeElement === button && button.tabIndex === 0, 'inspect button is not keyboard focusable');
    button.click();
    assert(visible(detail) && button.getAttribute('aria-expanded') === 'true', 'detail did not open');
    assert(raw.textContent === expectedLine && raw.children.length === 0, 'raw line changed or became markup');
    for (const field of expectedFields) {
      assert(Array.from(fields.querySelectorAll('dd')).some(value => value.textContent === field), 'missing detail field ' + field);
    }
    assert(!fields.querySelector('b'), 'event field became markup');
    assert(raw.getBoundingClientRect().left > fields.getBoundingClientRect().left, 'raw line is not beside the fields');
    button.click();
    assert(!visible(detail) && button.getAttribute('aria-expanded') === 'false', 'detail did not close');
    button.click();
  };
  const changeClass = uid => {
    get('event-class').value = uid;
    get('event-class').dispatchEvent(new Event('change', {bubbles: true}));
  };

  assert(visible(get('search-form')) && visible(get('live-tail').querySelector('button')), 'missing history or live tail');
  assert(visible(get('event-user')) && !visible(get('event-path')), 'initial class filters');
  assert(visible(get('event-source-ip')) && !form.elements.namedItem('http_request.http_method'), 'shared IP or HTTP controls are incorrect');
  get('event-start').value = '2026-01-02T00:00:00Z';
  get('event-end').value = '2026-01-02T00:01:00Z';
  search();
  await waitFor(() => results.rows.length === 2, 'expected both Authentication events with blank filters');

  get('event-user').value = 'ana';
  search();
  await inspect('01', lines[0], ['3002', 'ana', '192.0.2.10', 'Success (1)']);

  get('event-user').value = 'nobody';
  search();
  await waitFor(() => visible(status) && status.textContent === 'No events found.', 'missing empty state');
  assert(results.rows.length === 0 && !visible(detail), 'empty search left a result');

  get('event-user').value = 'literal + & <b>';
  get('event-auth-status').value = '2';
  search();
  await inspect('02', lines[2], ['literal + & <b>', 'Failure (2)']);

  changeClass('4002');
  assert(visible(get('event-path')) && !visible(get('event-user')), 'HTTP Activity filters did not replace Authentication filters');
  assert(results.rows.length === 0 && !visible(detail) && !fields.childElementCount && raw.textContent === '', 'class switch left results or details');
  assert(status.textContent === '', 'class switch left the previous status');
  search();
  await waitFor(() => results.rows.length === 1, 'expected HTTP Activity with blank filters');
  get('event-path').value = '/health';
  get('event-status-code').value = '200';
  search();
  await inspect('03', lines[1], ['4002', '192.0.2.20', 'GET', '/health', '200']);

  changeClass('3002');
  get('event-user').value = 'slow';
  get('event-auth-status').value = '';
  search();
  assert((await fetch('/test/slow-started')).status === 204, 'slow request did not start');
  changeClass('4002');
  assert((await fetch('/test/slow-canceled')).status === 204, 'class switch did not cancel the previous search');

  for (const [path, code, error] of [['/malformed', '', 'Invalid event response'], ['/unavailable', '200', 'HTTP 503 (query capacity exhausted)']]) {
    get('event-path').value = path;
    get('event-status-code').value = code;
    search();
    await waitFor(() => visible(status) && status.textContent.includes('Event search failed: ' + error), 'missing request error');
    assert(results.rows.length === 0 && !visible(detail), 'request error left a result');
  }

  changeClass('1007');
  assert(visible(get('event-source-ip')) && visible(get('event-command')) && visible(get('event-actor-uid')), 'missing process controls');
  assert(!visible(get('event-path')) && !visible(get('event-account-uid')) && !visible(get('event-user')), 'foreign process controls');
  get('event-source-ip').value = '2001:0DB8::7';
  get('event-command').value = 'echo <b> + &';
  get('event-actor-uid').value = '1000';
  get('event-auth-status').value = '1';
  search();
  await inspect('04', lines[3], ['1007', 'Launch (1)', '1000', 'echo <b> + &', '2001:db8::7', 'Success (1)']);
  assert(results.rows[0].cells[1].textContent === 'Process Activity', 'missing Process Activity label');

  changeClass('3001');
  assert(!visible(get('event-command')) && visible(get('event-user')) && visible(get('event-account-uid')), 'incorrect account controls');
  assert(get('event-user-label').textContent === 'Target account' && get('event-user').value === '', 'incorrect target account field');
  assert(get('event-source-ip').value === '2001:0DB8::7', 'class switch lost shared IP');
  get('event-account-activity').value = '6';
  get('event-account-uid').value = '1005';
  get('event-user').value = 'Bob';
  get('event-auth-status').value = '2';
  search();
  await inspect('05', lines[4], ['3001', 'Delete (6)', '1000', '1005', 'Bob', '2001:db8::7', 'Failure (2)']);
  assert(results.rows[0].cells[1].textContent === 'Account Change', 'missing Account Change label');
}

run().then(() => {
  document.documentElement.dataset.browserTest = 'passed';
}, error => {
  document.documentElement.dataset.browserTest = error.message;
}).finally(() => fetch('/test/done', {method: 'POST'}));
`

func TestBrowserOptionalLiveAsset(t *testing.T) {
	w := httptest.NewRecorder()
	NewBrowserHandler(nil).ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	_, err := browserAssets.ReadFile("browser/live.js")
	if got := strings.Contains(w.Body.String(), `<script defer src="/ui/live.js"></script>`); got != (err == nil) {
		t.Fatalf("live script present = %v, asset error = %v", got, err)
	}
}

func TestBrowserDatabaseStatus(t *testing.T) {
	const full = "Disk full. Free space to resume writes."
	const recovery = "Event index recovering. Raw search is available."
	const na = "Unavailable"
	db := DatabaseStatus{
		Health: "online", WriteStatus: WriteReady, EventSearchStatus: EventSearchReady, ResidentMemoryBudgetBytes: 268435456,
		ResidentMemoryBytes: new(uint64(15728640)), DataDirectoryAllocatedBytes: new(uint64(16384)),
		FilesystemAvailableBytes: new(uint64(1048576)),
	}
	diskFull := db
	diskFull.WriteStatus = WriteDiskFull
	diskFull.FilesystemAvailableBytes = new(uint64)
	recoveringFull := diskFull
	recoveringFull.EventSearchStatus = EventSearchRecovering
	recovering := recoveringFull
	recovering.WriteStatus = WriteNotReady
	recovering.FilesystemAvailableBytes = new(uint64(8192))
	rollback := db
	rollback.WriteStatus = WriteDiskFull
	failed := DatabaseStatus{Health: "online", WriteStatus: WriteNotReady, ResidentMemoryBudgetBytes: 268435456}
	for _, tc := range []struct {
		name   string
		status *BrowserStatus
		values []string
		warn   bool
	}{
		{"empty", &BrowserStatus{Database: db}, []string{"Online", "Ready", "Ready", "No checkpoint yet", "15728640", "268435456", "16384", "1048576"}, false},
		{"compressed", &BrowserStatus{db, 176, 100}, []string{"Online", "Ready", "Ready", "1.76", "15728640", "268435456", "16384", "1048576"}, false},
		{"disk full", &BrowserStatus{Database: diskFull}, []string{"Online", full, "Ready", "No checkpoint yet", "15728640", "268435456", "16384", "0"}, true},
		{"recovering on full disk", &BrowserStatus{Database: recoveringFull}, []string{"Online", full, recovery, "No checkpoint yet", "15728640", "268435456", "16384", "0"}, true},
		{"recovering with headroom", &BrowserStatus{Database: recovering}, []string{"Online", "Not ready", recovery, "No checkpoint yet", "15728640", "268435456", "16384", "8192"}, false},
		{"last write rolled back", &BrowserStatus{Database: rollback}, []string{"Online", full, "Ready", "No checkpoint yet", "15728640", "268435456", "16384", "1048576"}, true},
		{"unavailable measurements", &BrowserStatus{failed, 123, 0}, []string{"Online", "Not ready", na, na, na, "268435456", na, na}, false},
		{"no provider", nil, []string{na, na, na, na, na, na, na, na}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var provider BrowserStatusProvider
			calls := 0
			if tc.status != nil {
				provider = func(context.Context) (BrowserStatus, error) {
					calls++
					return *tc.status, nil
				}
			}
			h := NewBrowserHandler(provider)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
			page := w.Body.String()
			if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" ||
				!strings.Contains(page, `<h2 id="database-status-heading">Database status</h2>`) ||
				strings.Contains(page, "Loading…") || strings.Contains(page, "/ui/status.js") {
				t.Fatalf("GET / = %d %v: %s", w.Code, w.Header(), page)
			}
			fields := []struct{ label, id string }{
				{"Database health", "database-health"},
				{"Write status", "write-status"},
				{"Event search", "event-search-status"},
				{"Checkpoint compression ratio", "checkpoint-compression-ratio"},
				{"Resident memory (bytes)", "resident-memory-bytes"},
				{"Resident memory budget (bytes)", "resident-memory-budget-bytes"},
				{"Data directory allocated (bytes)", "data-directory-allocated-bytes"},
				{"Filesystem available (bytes)", "filesystem-available-bytes"},
			}
			for i, field := range fields {
				attrs := `id="` + field.id + `"`
				if field.id == "write-status" && tc.warn {
					attrs += ` data-warning=""`
				}
				want := "<dt>" + field.label + "</dt><dd " + attrs + ">" + tc.values[i] + "</dd>"
				if !strings.Contains(page, want) {
					t.Errorf("initial page missing %s", want)
				}
			}
			if tc.status == nil {
				return
			}
			if calls != 1 {
				t.Fatalf("GET / made %d status observations", calls)
			}
			w = httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/statusz", nil))
			var got DatabaseStatus
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" ||
				w.Header().Get("Content-Type") != "application/json" ||
				!reflect.DeepEqual(got, tc.status.Database) || calls != 2 {
				t.Fatalf("GET /statusz = %d %v: %s, calls=%d", w.Code, w.Header(), w.Body, calls)
			}
		})
	}
}

func TestBrowserStatusRunsOnlyForSupportedGETs(t *testing.T) {
	for _, tc := range []struct {
		method, path string
		code, calls  int
	}{
		{http.MethodGet, "/", http.StatusServiceUnavailable, 1},
		{http.MethodGet, "/statusz", http.StatusServiceUnavailable, 1},
		{http.MethodHead, "/", http.StatusOK, 0},
		{http.MethodHead, "/statusz", http.StatusMethodNotAllowed, 0},
		{http.MethodPost, "/", http.StatusMethodNotAllowed, 0},
		{http.MethodPost, "/statusz", http.StatusMethodNotAllowed, 0},
		{http.MethodGet, "/ui/style.css", http.StatusOK, 0},
		{http.MethodGet, "/statusz/extra", http.StatusNotFound, 0},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			calls := 0
			h := NewBrowserHandler(func(context.Context) (BrowserStatus, error) {
				calls++
				return BrowserStatus{}, errors.New("status canceled")
			})
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
			if w.Code != tc.code || calls != tc.calls {
				t.Fatalf("HTTP %d with %d status calls, want %d with %d calls", w.Code, calls, tc.code, tc.calls)
			}
		})
	}
}

func TestProjectBrowserPage(t *testing.T) {
	ctx := context.WithValue(t.Context(), projectCursorScopeKey{}, projectCursorScope{account: "reader", project: "a"})
	req := httptest.NewRequest(http.MethodGet, "/projects/a/", nil).WithContext(ctx)
	w := httptest.NewRecorder()
	NewBrowserHandler(func(context.Context) (BrowserStatus, error) {
		t.Error("project requested standalone status")
		return BrowserStatus{}, nil
	}).ServeHTTP(w, req)
	body := w.Body.String()
	for _, want := range []string{`data-project-prefix="/projects/a"`, `href="/projects/a/timeline"`, `src="/ui/search.js"`} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q", want)
		}
	}
	if w.Code != http.StatusOK || strings.Contains(body, `id="database-status"`) {
		t.Fatalf("unexpected project page: %d %s", w.Code, body)
	}
	for file, want := range map[string]string{"search.js": "/query?", "events.js": "/events?", "live.js": "/tail", "timeline-watch.js": "/timeline/watch"} {
		asset, err := browserAssets.ReadFile("browser/" + file)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(asset), "document.body.dataset.projectPrefix") || !strings.Contains(string(asset), want) {
			t.Errorf("%s does not use project prefix", file)
		}
	}
}
