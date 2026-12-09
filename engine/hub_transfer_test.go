package engine

import "testing"

func TestHubTransferID(t *testing.T) {
	const id = "0123456789abcdef0123456789abcdef"
	for _, request := range []string{"hub-" + id + "-0", "hub-" + id + "-104"} {
		if got := hubTransferID(RequestID(request)); got != id {
			t.Fatalf("got %q for %q, want %q", got, request, id)
		}
	}
	for _, request := range []string{id, "hub-" + id, "hub-" + id + "-x", "hub-short-0"} {
		if got := hubTransferID(RequestID(request)); got != "" {
			t.Fatalf("ordinary or invalid request %q produced a hub ID", request)
		}
	}
}
