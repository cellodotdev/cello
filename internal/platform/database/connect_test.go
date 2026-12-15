package database

import (
	"testing"
	"time"
)

func TestConnConfigBoundsTheConnectAttempt(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want time.Duration
	}{
		{"default", "postgres://u:p@localhost:5432/db", connectTimeout},
		{"the URL's connect_timeout wins", "postgres://u:p@localhost:5432/db?connect_timeout=2", 2 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := connConfig(tt.url)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ConnectTimeout != tt.want {
				t.Errorf("ConnectTimeout = %v, want %v", cfg.ConnectTimeout, tt.want)
			}
		})
	}
	if _, err := connConfig("://bad"); err == nil {
		t.Error("connConfig accepted a malformed URL")
	}
}
