package harness

import (
	"net"
	"slices"
	"sync"

	"runnel.stream/runnel/internal/wire"
)

// frameFilter is a TCP proxy between the shims and the first coordinator
// that drops chosen frame types the shims send (Options.DropShimFrames),
// as when they are lost on the way. It reads frames, so it works only
// without TLS. A REDIRECT to another coordinator bypasses it.
type frameFilter struct {
	l      net.Listener
	target string
	drop   []wire.Type

	mu      sync.Mutex
	dropped int
	conns   []net.Conn
}

func startFrameFilter(target string, drop []wire.Type) (*frameFilter, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	f := &frameFilter{l: l, target: target, drop: drop}
	go f.serve()
	return f, nil
}

func (f *frameFilter) addr() string { return f.l.Addr().String() }

func (f *frameFilter) serve() {
	for {
		c, err := f.l.Accept()
		if err != nil {
			return
		}
		go f.forward(c)
	}
}

func (f *frameFilter) track(c net.Conn) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.conns = append(f.conns, c)
}

func (f *frameFilter) forward(c net.Conn) {
	defer c.Close()
	s, err := net.Dial("tcp", f.target)
	if err != nil {
		return
	}
	defer s.Close()
	f.track(c)
	f.track(s)
	go func() {
		defer c.Close()
		buf := make([]byte, 64<<10)
		for {
			n, err := s.Read(buf)
			if n > 0 {
				if _, werr := c.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	for {
		fr, err := wire.ReadFrame(c)
		if err != nil {
			if tc, ok := s.(*net.TCPConn); ok {
				_ = tc.CloseWrite()
			}
			_, _ = s.Read(make([]byte, 1)) // wait for the coordinator's close
			return
		}
		if slices.Contains(f.drop, fr.Type) {
			f.mu.Lock()
			f.dropped++
			f.mu.Unlock()
			continue
		}
		if wire.WriteFrame(s, fr) != nil {
			return
		}
	}
}

// droppedFrames is how many frames were dropped so far.
func (f *frameFilter) droppedFrames() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dropped
}

func (f *frameFilter) close() {
	_ = f.l.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.conns {
		_ = c.Close()
	}
}
