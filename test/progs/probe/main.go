// Command probe sends one HELLO to a coordinator and prints what came back,
// for the isolation tests:
//
//	probe -addr HOST:PORT -token-file F [-ca-file F -server-name N]
//
// It prints exactly one line:
//
//	ack               the coordinator accepted the token (HELLO_ACK)
//	error <kind>      it answered with an ERROR of that kind
//	redirect <addr>   it answered with a REDIRECT (never followed)
//	tls <message>     the TLS handshake failed
//	send <message>    the HELLO could not be encoded or written
//	dial <message>    the connection failed, or broke before an answer
//
// Without -ca-file the connection is plain TCP. With it, the server is
// verified with that bundle under -server-name (default
// names.CoordinatorServerName), whatever address was dialled. It exits 0
// whenever it printed a line, 2 on bad flags.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/tlsutil"
	"runnel.stream/runnel/internal/wire"
)

func main() {
	addr := flag.String("addr", "", "coordinator address HOST:PORT")
	tokenFile := flag.String("token-file", "", "file holding the token sent in HELLO")
	caFile := flag.String("ca-file", "", "CA bundle; empty for plain TCP")
	serverName := flag.String("server-name", names.CoordinatorServerName, "name the server is verified under")
	timeout := flag.Duration("timeout", 10*time.Second, "bound on the whole exchange")
	flag.Parse()
	if *addr == "" || *tokenFile == "" {
		fmt.Fprintln(os.Stderr, "probe: -addr and -token-file are required")
		os.Exit(2)
	}
	token, err := os.ReadFile(*tokenFile)
	if err != nil {
		fmt.Fprintln(os.Stderr, "probe:", err)
		os.Exit(2)
	}
	fmt.Println(probe(*addr, strings.TrimSpace(string(token)), *caFile, *serverName, *timeout))
}

// probe sends one HELLO carrying token to addr and returns the line to
// print.
func probe(addr, token, caFile, serverName string, timeout time.Duration) string {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return "dial " + oneLine(err)
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline)
	if caFile != "" {
		cfg, err := tlsutil.ClientConfig(caFile, serverName)()
		if err != nil {
			return "tls " + oneLine(err)
		}
		tc := tls.Client(conn, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			return "tls " + oneLine(err)
		}
		conn = tc
	}
	f, err := wire.Encode(&wire.Hello{Token: token})
	if err != nil {
		return "send " + oneLine(err)
	}
	if err := wire.WriteFrame(conn, f); err != nil {
		return "send " + oneLine(err)
	}
	f, err = wire.ReadFrame(conn)
	if err == io.EOF {
		return "dial closed before an answer"
	}
	if err != nil {
		return "dial reading the answer: " + oneLine(err)
	}
	m, err := wire.Decode(f)
	if err != nil {
		return "dial " + oneLine(err)
	}
	switch m := m.(type) {
	case *wire.HelloAck:
		return "ack"
	case *wire.ErrorMsg:
		return "error " + m.Kind
	case *wire.Redirect:
		return "redirect " + m.Addr
	default:
		return fmt.Sprintf("dial unexpected answer %T", m)
	}
}

func oneLine(err error) string {
	return strings.ReplaceAll(err.Error(), "\n", " ")
}
