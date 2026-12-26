package http_server

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/new-kafka/broker/internal/broker"
	"github.com/prometheus/client_golang/prometheus"
)

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	gin.DefaultWriter = io.Discard
	os.Exit(m.Run())
}

// fakeStore returns canned results. err applies to every mutating call.
type fakeStore struct {
	pingErr      error
	err          error
	keys         []broker.KeyInfo
	count        int
	popValue     []byte
	popFound     bool
	frontKey     string
	frontValue   []byte
	frontFound   bool
	exportValues [][]byte
}

var _ broker.Store = (*fakeStore)(nil)

func (f *fakeStore) Ping(ctx context.Context) error { return f.pingErr }
func (f *fakeStore) AddKey(ctx context.Context, key string, isMaster bool) error {
	return f.err
}
func (f *fakeStore) DeleteKey(ctx context.Context, key string) error { return f.err }
func (f *fakeStore) ListKeys(ctx context.Context) ([]broker.KeyInfo, error) {
	return f.keys, f.err
}
func (f *fakeStore) SetKeyMaster(ctx context.Context, key string, isMaster bool) error {
	return f.err
}
func (f *fakeStore) Push(ctx context.Context, key string, value []byte) error { return f.err }
func (f *fakeStore) PushBatch(ctx context.Context, key string, values [][]byte) (int, error) {
	return f.count, f.err
}
func (f *fakeStore) Pop(ctx context.Context, key string) ([]byte, bool, error) {
	return f.popValue, f.popFound, f.err
}
func (f *fakeStore) Ack(ctx context.Context, key string, value []byte) error { return f.err }
func (f *fakeStore) Export(ctx context.Context, key string) ([][]byte, error) {
	return f.exportValues, f.err
}
func (f *fakeStore) Import(ctx context.Context, key string, isMaster bool, values [][]byte) error {
	return f.err
}
func (f *fakeStore) Front(ctx context.Context) (string, []byte, bool, error) {
	return f.frontKey, f.frontValue, f.frontFound, f.err
}

type routerCase struct {
	name      string
	method    string
	path      string
	body      string
	headers   map[string]string
	store     fakeStore
	opts      Options
	wantCode  int
	wantBody  string // substring, checked when non-empty
	wantEmpty bool
	notWant   string // substring that must not appear
}

func serve(engine http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, req)
	return rec
}

func TestRouter(t *testing.T) {
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	storageDown := errors.New("dial tcp 10.0.0.5:5432: secret host detail")

	tests := []routerCase{
		// POST /key
		{name: "add key", method: "POST", path: "/key", body: `{"key":"orders","isMaster":true}`, wantCode: 200, wantBody: `"key":"orders"`},
		{name: "add numeric key", method: "POST", path: "/key", body: `{"key":"0"}`, wantCode: 200},
		{name: "add key without isMaster", method: "POST", path: "/key", body: `{"key":"q"}`, wantCode: 200},
		{name: "add invalid key name", method: "POST", path: "/key", body: `{"key":"x (id int); DROP TABLE queues; --"}`, wantCode: 400, wantBody: "invalid key name"},
		{name: "add malformed json", method: "POST", path: "/key", body: `{"key":`, wantCode: 400, wantBody: "invalid JSON body"},
		{name: "add existing key", method: "POST", path: "/key", body: `{"key":"a"}`, store: fakeStore{err: broker.ErrKeyExists}, wantCode: 409, wantBody: "key already exists"},
		{name: "add storage down hides details", method: "POST", path: "/key", body: `{"key":"a"}`, store: fakeStore{err: storageDown}, wantCode: 503, wantBody: "storage unavailable", notWant: "secret host"},

		// DELETE /key/:key and GET /keys
		{name: "delete key", method: "DELETE", path: "/key/a", wantCode: 200},
		{name: "delete missing key", method: "DELETE", path: "/key/a", store: fakeStore{err: broker.ErrKeyNotFound}, wantCode: 404},
		{name: "delete invalid key", method: "DELETE", path: "/key/bad.key", wantCode: 400},
		{name: "list keys", method: "GET", path: "/keys", store: fakeStore{keys: []broker.KeyInfo{{Key: "a", IsMaster: true, Depth: 3}}}, wantCode: 200, wantBody: `{"key":"a","isMaster":true,"depth":3}`},
		{name: "list keys empty is array", method: "GET", path: "/keys", wantCode: 200, wantBody: `{"keys":[]}`},

		// set_master
		{name: "set master", method: "POST", path: "/key/a/set_master", body: `{"masterStatus":true}`, wantCode: 200},
		{name: "set master missing field", method: "POST", path: "/key/a/set_master", body: `{}`, wantCode: 400},
		{name: "set master unknown key", method: "POST", path: "/key/a/set_master", body: `{"masterStatus":false}`, store: fakeStore{err: broker.ErrKeyNotFound}, wantCode: 404},

		// push
		{name: "push", method: "POST", path: "/key/a/push", body: `{"value":"` + b64("hello") + `"}`, wantCode: 200},
		{name: "push empty payload", method: "POST", path: "/key/a/push", body: `{"value":""}`, wantCode: 200},
		{name: "push missing value", method: "POST", path: "/key/a/push", body: `{}`, wantCode: 400, wantBody: "value is required"},
		{name: "push bad base64", method: "POST", path: "/key/a/push", body: `{"value":"!!!"}`, wantCode: 400},
		{name: "push unknown key", method: "POST", path: "/key/a/push", body: `{"value":"YQ=="}`, store: fakeStore{err: broker.ErrKeyNotFound}, wantCode: 404},
		{name: "push invalid key in path", method: "POST", path: "/key/a%20b/push", body: `{"value":"YQ=="}`, wantCode: 400},

		// push_batch
		{name: "push batch", method: "POST", path: "/key/a/push_batch", body: `{"values":["YQ==","Yg=="]}`, store: fakeStore{count: 2}, wantCode: 200, wantBody: `{"count":2}`},
		{name: "push batch empty", method: "POST", path: "/key/a/push_batch", body: `{"values":[]}`, wantCode: 400},
		{name: "push batch null element", method: "POST", path: "/key/a/push_batch", body: `{"values":["YQ==",null]}`, wantCode: 400},
		{name: "push batch unknown key", method: "POST", path: "/key/a/push_batch", body: `{"values":["YQ=="]}`, store: fakeStore{err: broker.ErrKeyNotFound}, wantCode: 404},

		// pop
		{name: "pop value", method: "POST", path: "/key/a/pop", store: fakeStore{popValue: []byte("hello"), popFound: true}, wantCode: 200, wantBody: `"value":"aGVsbG8="`},
		{name: "pop empty is 204 without body", method: "POST", path: "/key/a/pop", wantCode: 204, wantEmpty: true},
		{name: "pop unknown key", method: "POST", path: "/key/a/pop", store: fakeStore{err: broker.ErrKeyNotFound}, wantCode: 404},

		// ack
		{name: "ack", method: "POST", path: "/key/a/ack", body: `{"value":"YQ=="}`, wantCode: 200},
		{name: "ack conflict", method: "POST", path: "/key/a/ack", body: `{"value":"YQ=="}`, store: fakeStore{err: broker.ErrAckConflict}, wantCode: 409},
		{name: "ack missing value", method: "POST", path: "/key/a/ack", body: `{}`, wantCode: 400},
		{name: "ack unknown key", method: "POST", path: "/key/a/ack", body: `{"value":"YQ=="}`, store: fakeStore{err: broker.ErrKeyNotFound}, wantCode: 404},

		// export (POST, non-destructive)
		{name: "export", method: "POST", path: "/key/a/export", store: fakeStore{exportValues: [][]byte{[]byte("a")}}, wantCode: 200, wantBody: `{"values":["YQ=="]}`},
		{name: "export empty is array", method: "POST", path: "/key/a/export", wantCode: 200, wantBody: `{"values":[]}`},
		{name: "export unknown key", method: "POST", path: "/key/a/export", store: fakeStore{err: broker.ErrKeyNotFound}, wantCode: 404},
		{name: "old GET export removed", method: "GET", path: "/export", wantCode: 404},

		// import
		{name: "import replica", method: "POST", path: "/import", body: `{"key":"r","isMaster":false,"values":["YQ=="]}`, wantCode: 200},
		{name: "import exists", method: "POST", path: "/import", body: `{"key":"r","values":[]}`, store: fakeStore{err: broker.ErrKeyExists}, wantCode: 409},
		{name: "import null value", method: "POST", path: "/import", body: `{"key":"r","values":["YQ==",null]}`, wantCode: 400},
		{name: "import invalid key", method: "POST", path: "/import", body: `{"key":"no good","values":[]}`, wantCode: 400},

		// front
		{name: "front", method: "GET", path: "/front", store: fakeStore{frontKey: "orders", frontValue: []byte("hi"), frontFound: true}, wantCode: 200, wantBody: `{"key":"orders","value":"aGk="}`},
		{name: "front empty is 204", method: "GET", path: "/front", wantCode: 204, wantEmpty: true},
		{name: "front storage error", method: "GET", path: "/front", store: fakeStore{err: storageDown}, wantCode: 503},

		// health
		{name: "healthz ok", method: "GET", path: "/healthz", wantCode: 200, wantBody: `{"message":"ok"}`},
		{name: "healthz down", method: "GET", path: "/healthz", store: fakeStore{pingErr: errors.New("db down")}, wantCode: 503, wantBody: `{"error":"db down"}`},
		{name: "custom health path", method: "GET", path: "/health", opts: Options{HealthCheckPath: "/health"}, wantCode: 200},

		// body limit
		{name: "body too large", method: "POST", path: "/key", body: `{"key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`, opts: Options{MaxBodyBytes: 16}, wantCode: 413, wantBody: "too large"},

		// auth
		{name: "auth missing key", method: "GET", path: "/keys", opts: Options{APIKey: "s3cret"}, wantCode: 401},
		{name: "auth wrong key", method: "GET", path: "/keys", headers: map[string]string{"X-API-Key": "nope"}, opts: Options{APIKey: "s3cret"}, wantCode: 401},
		{name: "auth correct key", method: "GET", path: "/keys", headers: map[string]string{"X-API-Key": "s3cret"}, opts: Options{APIKey: "s3cret"}, wantCode: 200},
		{name: "healthz skips auth", method: "GET", path: "/healthz", opts: Options{APIKey: "s3cret"}, wantCode: 200},
		{name: "auth applies to writes", method: "POST", path: "/key", body: `{"key":"a"}`, opts: Options{APIKey: "s3cret"}, wantCode: 401},

		// routing
		{name: "unknown route is JSON 404", method: "GET", path: "/nope", wantCode: 404, wantBody: `"error"`},
		{name: "wrong method is JSON 405", method: "GET", path: "/key", wantCode: 405, wantBody: `"error"`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := tc.store
			opts := tc.opts
			if opts.HealthCheckPath == "" {
				opts.HealthCheckPath = "/healthz"
			}
			if opts.MaxBodyBytes == 0 {
				opts.MaxBodyBytes = 1 << 20
			}
			metrics, err := NewMetrics("test", prometheus.NewRegistry())
			if err != nil {
				t.Fatalf("NewMetrics: %v", err)
			}
			engine := NewRouter(&store, metrics, nil, opts)

			rec := serve(engine, tc.method, tc.path, tc.body, tc.headers)
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d; body=%q", rec.Code, tc.wantCode, rec.Body.String())
			}
			if tc.wantEmpty && rec.Body.Len() != 0 {
				t.Fatalf("body = %q, want empty", rec.Body.String())
			}
			if tc.wantBody != "" && !strings.Contains(rec.Body.String(), tc.wantBody) {
				t.Fatalf("body = %q, want it to contain %q", rec.Body.String(), tc.wantBody)
			}
			if tc.notWant != "" && strings.Contains(rec.Body.String(), tc.notWant) {
				t.Fatalf("body = %q leaks %q", rec.Body.String(), tc.notWant)
			}
		})
	}
}

func TestPopReturnsBase64Value(t *testing.T) {
	store := &fakeStore{popValue: []byte{0x00, 0xff, 'x'}, popFound: true}
	metrics, _ := NewMetrics("test", prometheus.NewRegistry())
	engine := NewRouter(store, metrics, nil, Options{HealthCheckPath: "/healthz", MaxBodyBytes: 1 << 20})

	rec := serve(engine, "POST", "/key/a/pop", "", nil)
	want := `"value":"AP94"` // base64 of 00 ff 78
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), want) {
		t.Fatalf("status=%d body=%q, want %s", rec.Code, rec.Body.String(), want)
	}
}

func TestMetricsCountersIncrement(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics, err := NewMetrics("test", reg)
	if err != nil {
		t.Fatalf("NewMetrics: %v", err)
	}
	store := &fakeStore{popValue: []byte("v"), popFound: true, count: 2}
	engine := NewRouter(store, metrics, nil, Options{HealthCheckPath: "/healthz", MaxBodyBytes: 1 << 20})

	serve(engine, "POST", "/key/a/push", `{"value":"YQ=="}`, nil)
	serve(engine, "POST", "/key/a/push_batch", `{"values":["YQ==","Yg=="]}`, nil)
	serve(engine, "POST", "/key/a/pop", "", nil)
	serve(engine, "POST", "/key/a/ack", `{"value":"YQ=="}`, nil)

	got := map[string]float64{}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			got[f.GetName()] = m.GetCounter().GetValue()
		}
	}
	want := map[string]float64{
		"test_messages_pushed_total": 3,
		"test_messages_popped_total": 1,
		"test_messages_acked_total":  1,
	}
	for name, v := range want {
		if got[name] != v {
			t.Errorf("%s = %v, want %v", name, got[name], v)
		}
	}
}
