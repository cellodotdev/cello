package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestFetchProducts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") != "application/json" {
			http.Error(w, "bad accept", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`{"products":[{"title":"Tee","body_html":"<p>big</p>","variants":[{"title":"S","price":"25.00","available":true,"sku":"x"}]}]}`))
	}))
	defer srv.Close()

	out, err := fetchProducts(srv.Client(), srv.URL)(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	want := `[{"title":"Tee","variants":[{"title":"S","price":"25.00","available":true}]}]`
	if string(got) != want {
		t.Fatalf("output = %s\nwant     %s", got, want)
	}
}

func TestFetchProductsStatusError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	_, err := fetchProducts(srv.Client(), srv.URL)(t.Context(), nil)
	if err == nil || err.Error() != "fetch products: status 429" {
		t.Fatalf("err = %v, want status 429", err)
	}
}

func TestExtractPricesDropsUnavailableVariants(t *testing.T) {
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	input := []product{{Title: "Tee", Variants: []variant{
		{Title: "S", Price: "25.00", Available: true},
		{Title: "M", Price: "26.00", Available: false},
	}}}

	out, err := extractPrices(log)(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if want := `[{"title":"Tee","prices":[{"variant":"S","price":"25.00"}]}]`; string(got) != want {
		t.Fatalf("output = %s\nwant     %s", got, want)
	}
	if !strings.Contains(logs.String(), `"title":"Tee"`) || strings.Contains(logs.String(), "26.00") {
		t.Fatalf("log = %s", logs.String())
	}
}
