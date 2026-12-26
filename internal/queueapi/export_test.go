package queueapi

import "net/http"

// InFlight is the number of slots h holds now.
func InFlight(h http.Handler) int {
	s := h.(*server)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.total
}
