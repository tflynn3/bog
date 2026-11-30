package httpapi

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestTimelineWatchBrowser(t *testing.T) {
	chromium := browserChromium(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	mux := http.NewServeMux()
	mux.HandleFunc("/timeline", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, err := io.WriteString(w, `<!doctype html><script defer src="/ui/timeline-watch.js"></script><script defer src="/driver.js"></script><section id="timeline-results"><article data-row-id="1"><details><summary>one</summary></details></article></section>`)
		if err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("/ui/timeline-watch.js", func(w http.ResponseWriter, r *http.Request) {
		b, err := browserAssets.ReadFile("browser/timeline-watch.js")
		if err != nil {
			t.Error(err)
			http.Error(w, "missing", 500)
			return
		}
		w.Header().Set("Content-Type", "text/javascript")
		if _, err := w.Write(b); err != nil {
			t.Error(err)
		}
	})
	done := make(chan struct{})
	mux.HandleFunc("/wait", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-done:
			w.WriteHeader(204)
		case <-r.Context().Done():
		case <-ctx.Done():
		}
	})
	mux.HandleFunc("POST /done", func(w http.ResponseWriter, r *http.Request) { close(done); w.WriteHeader(204) })
	mux.HandleFunc("/driver.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		if _, err := io.WriteString(w, watchDriver); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	runBrowserScenario(t, ctx, chromium, server.URL+"/timeline?start=2026-01-02T00%3A00%3A00Z&end=2026-01-03T00%3A00%3A00Z&key=request&value=r-7")
}

func TestTimelineWatchAsset(t *testing.T) {
	w := httptest.NewRecorder()
	// The production API owns this asset route.
	New(nil, nil).ServeHTTP(w, httptest.NewRequest("GET", "/ui/timeline-watch.js", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "timeline-results") {
		t.Fatalf("asset: %d %s", w.Code, w.Body.String())
	}
}

const watchDriver = `
const frame = document.createElement('iframe'); frame.hidden = true; frame.src = '/wait'; document.body.append(frame);
const originalFetch = window.fetch;
const requests = [];
window.fetch = (url, options) => new Promise(resolve => requests.push({url, options, resolve}));
const snapshot = ids => '<section id="timeline-results">' + ids.map(id => '<article data-row-id="'+id+'"><details><summary>'+id+'</summary><pre>&lt;safe&gt;</pre></details></article>').join('') + '</section>';
const answer = (i, ids, status = 200) => requests[i].resolve(new Response(snapshot(ids), {status, headers: {'Content-Type':'text/html'}}));
const assert = (v, m) => { if (!v) throw Error(m); };
const wait = async f => { const end = Date.now()+4000; while (!f()) { assert(Date.now()<end, 'timeout'); await new Promise(r=>setTimeout(r,20)); } };
async function run() {
 const button = document.querySelector('button');
 const results = document.querySelector('#timeline-results');
 const ids = () => Array.from(results.querySelectorAll('article')).map(x=>x.dataset.rowId).join(',');
 button.click(); await wait(()=>requests.length===1); assert(document.querySelector('[role=status]').textContent.includes('Watching'), 'status');
 answer(0,['1','3']); await wait(()=>ids()==='1,3');
 results.querySelector('details').open = true;
 await wait(()=>requests.length===2); answer(1,['1','2','3']); await wait(()=>ids()==='1,2,3');
 assert(results.querySelector('details').open, 'open detail lost');
 assert(results.querySelector('pre').textContent === '<safe>' && !results.querySelector('pre').children.length, 'unsafe content');
 await wait(()=>requests.length===3); answer(2,[],503); await wait(()=>document.querySelector('[role=status]').textContent.includes('failed')); assert(ids()==='1,2,3','failure replaced results');
 await wait(()=>requests.length===4); button.click(); assert(requests[3].options.signal.aborted, 'request not aborted');
 answer(3,['stale']); await new Promise(r=>setTimeout(r,50)); assert(ids()==='1,2,3','stale update');
 button.click(); await wait(()=>requests.length===5); assert(requests.every(r=>r.url===location.pathname+location.search), 'bounds changed');
 answer(4,['1','2','3','4']); await wait(()=>ids()==='1,2,3,4'); button.click();
}
run().then(()=>document.documentElement.dataset.browserTest='passed', e=>document.documentElement.dataset.browserTest=e.message).finally(()=>originalFetch('/done',{method:'POST'}));
`
