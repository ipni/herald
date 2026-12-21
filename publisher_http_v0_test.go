package herald

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-datastore"
	"github.com/multiformats/go-multihash"
)

func TestHTTPPublisherGetContentRoute(t *testing.T) {
	ds := datastore.NewMapDatastore()
	defer ds.Close()

	h := &Herald{
		options: &options{
			store: ds,
		},
	}
	dspub, err := newDsPublisher(h)
	if err != nil {
		t.Fatalf("newDsPublisher: %v", err)
	}
	pub, err := newHttpPublisher(h, dspub)
	if err != nil {
		t.Fatalf("newHttpPublisher: %v", err)
	}

	payload := []byte(`{"hello":"world"}`)
	mh, err := multihash.Sum(payload, multihash.SHA2_256, -1)
	if err != nil {
		t.Fatalf("multihash.Sum: %v", err)
	}
	id := cid.NewCidV1(cid.DagJSON, mh)
	if err := ds.Put(context.Background(), datastore.NewKey(id.String()), payload); err != nil {
		t.Fatalf("ds.Put: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/"+id.String(), nil)
	rec := httptest.NewRecorder()
	pub.serveMux().ServeHTTP(rec, req)

	res := rec.Result()
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("expected 200 OK for /%s, got %d (%q)", id.String(), res.StatusCode, string(body))
	}
	if ct := res.Header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("expected Content-Type application/json, got %q", ct)
	}
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(body) != string(payload) {
		t.Fatalf("expected body %q, got %q", string(payload), string(body))
	}
}
