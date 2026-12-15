package httpx

import (
	"net/http"
	"time"
)

// MaxHeaderBytes bounds the request line and headers; net/http's default is 1 MiB. Go accepts up to 4096 bytes
// more, and answers 431 beyond.
const MaxHeaderBytes = 64 << 10

// readHeaderTimeout is how long a client may take to send its headers.
const readHeaderTimeout = 10 * time.Second

// ServerLimits are the connection timeouts of the API server.
type ServerLimits struct {
	// ReadTimeout runs from accepting the request to the end of its body, so it bounds payload uploads.
	ReadTimeout time.Duration
	// WriteTimeout runs from the end of the request headers to the end of the response, so it bounds held
	// polls and payload downloads: it must exceed the poll timeout.
	WriteTimeout time.Duration
	IdleTimeout  time.Duration
}

// NewServer returns the API server for addr with the limits applied to every connection.
func NewServer(addr string, h http.Handler, l ServerLimits) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       l.ReadTimeout,
		WriteTimeout:      l.WriteTimeout,
		IdleTimeout:       l.IdleTimeout,
		MaxHeaderBytes:    MaxHeaderBytes,
	}
}
