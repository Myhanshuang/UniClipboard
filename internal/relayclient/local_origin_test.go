package relayclient

import (
	"context"
	"errors"
	"net"
	"testing"
)

func TestStorageDialAllowsOnlyConfiguredLocalOrigin(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	addr := net.JoinHostPort("localhost", port)

	for _, tc := range []struct {
		name, origin, target string
		allowed              bool
	}{
		{"default", "", addr, false},
		{"exact", addr, addr, true},
		{"wrong port", "localhost:443", addr, false},
		{"raw loopback", addr, listener.Addr().String(), false},
		{"private address", addr, "192.168.1.1:443", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := safeStorageDialContext(false, tc.origin)(context.Background(), "tcp4", tc.target)
			if tc.allowed {
				if err != nil {
					t.Fatal(err)
				}
				conn.Close()
				return
			}
			var blocked *Error
			if !errors.As(err, &blocked) || blocked.diagnosticCode != "address_blocked" {
				t.Fatalf("got %v, want address_blocked", err)
			}
		})
	}
}
