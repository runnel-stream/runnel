package shim

import (
	"time"

	"runnel.stream/runnel/internal/wire"
)

// finish sends, once all output is durable, the EOS of every output port
// not yet echoed and of the input, followed by a PING whose reply confirms
// the input EOS was recorded. It reports whether every EOS was echoed.
func (s *shim) finish() bool {
	for _, p := range s.ports {
		if !p.done() {
			return false
		}
	}
	if s.in != nil && s.in.inflight != nil {
		return false // the input position is not final yet
	}
	if s.eosGen != s.conn.gen {
		s.eosGen = s.conn.gen
		s.closeHistory(historyExitBound)
		s.sendStats()
		for _, p := range s.ports {
			if !p.eosEchoed {
				s.conn.send(&wire.EOS{Port: p.id, Bytes: p.end()})
			}
		}
		if s.in != nil && !s.in.eosEchoed {
			s.credit(true)
			s.conn.send(&wire.EOS{Port: wire.InputPort, Bytes: s.in.consumed()})
			s.conn.send(&wire.Ping{})
			s.in.eosSent, s.pingPending = true, true
		}
	}
	for _, p := range s.ports {
		if !p.eosEchoed {
			return false
		}
	}
	return s.in == nil || s.in.eosEchoed
}

// terminate ends Run with x: it kills the process's group (the process if
// it still runs, and what it left), sends x's ERROR if any (reconnecting
// for up to closeBound if need be) and closes the connection.
func (s *shim) terminate(x *exitErr) int {
	s.logf("%v", x.err)
	if finalExit(x.code) {
		s.final = x.err.Error()
	}
	if s.child != nil {
		killGroup(s.child)
	}
	s.closePipes()
	if x.msg == nil {
		if s.conn != nil {
			s.conn.abort()
		}
		return x.code
	}
	bound := s.closeBound()
	deadline := time.NewTimer(bound)
	defer deadline.Stop()
	if s.conn == nil {
		s.redial()
	wait:
		for s.conn == nil {
			select {
			case ev := <-s.events:
				switch ev := ev.(type) {
				case dialed:
					s.dialing = false
					s.redirects = ev.redirects
					s.attach(ev.nc, ev.ack)
				case dialFailed:
					s.dialing = false
					break wait
				}
			case <-deadline.C:
				break wait
			case <-s.ctx.Done():
				break wait
			}
		}
		if s.dialStop != nil {
			s.dialStop()
		}
	}
	if s.conn != nil {
		bound -= s.closeHistory(bound / 2)
		s.sendStats()
		s.conn.send(x.msg)
		s.conn.shutdown(bound)
	}
	return x.code
}

// closeBound bounds delivering the closing frames and closing the
// session: finalTimeout, or sessionClose for a replica told to stop, whose
// end must fit into its pod's termination grace period.
func (s *shim) closeBound() time.Duration {
	if s.rep != nil && s.rep.stopSig != nil {
		return sessionClose
	}
	return finalTimeout
}

// abandon is the end when ctx ends: kill and drop everything, reporting
// nothing.
func (s *shim) abandon() {
	if s.child != nil {
		killGroup(s.child)
	}
	if s.conn != nil {
		s.conn.abort()
	}
	if s.dialStop != nil {
		s.dialStop()
	}
}
