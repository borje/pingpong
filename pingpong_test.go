package main

import (
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"testing"
	"time"
)

func TestGenerateSizes(t *testing.T) {
	cases := []struct {
		min, max, step int
		want           []int
	}{
		{1, 8, 0, []int{1, 2, 4, 8}},
		{1000, 1500, 0, []int{1000}},
		{3, 3, 0, []int{3}},
		{3, 13, 5, []int{3, 8, 13}},
		{1, 65535, math.MaxInt, []int{1}},
	}
	for _, c := range cases {
		if got := generateSizes(c.min, c.max, c.step); !slices.Equal(got, c.want) {
			t.Errorf("generateSizes(%d, %d, %d) = %v, want %v", c.min, c.max, c.step, got, c.want)
		}
	}
}

// pingUDP must skip a late echo (wrong sequence number) and accept the
// next matching one. Without a peer, the packet counts as dropped.
func TestPingUDP(t *testing.T) {
	peer, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	// The first packet gets only a stale echo, the second a stale echo and
	// then the real one.
	go func() {
		buf := make([]byte, 100)
		for i := range 2 {
			n, from, err := peer.ReadFromUDP(buf)
			if err != nil {
				return
			}
			stale := slices.Clone(buf[:n])
			stale[0]-- // the echo of the previous packet
			peer.WriteToUDP(stale, from)
			if i == 1 {
				peer.WriteToUDP(buf[:n], from)
			}
		}
	}()

	ping := func(addr *net.UDPAddr) bool {
		conn, err := net.DialUDP("udp", nil, addr)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		pkt := []byte{7, 0, 0, 0, 0, 0, 0, 0, 'x', 'y'}
		ok, err := pingUDP(conn, pkt, pkt[:8], make([]byte, 100))
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}

	if ping(peer.LocalAddr().(*net.UDPAddr)) {
		t.Error("only a stale echo: got ok, want dropped")
	}
	if !ping(peer.LocalAddr().(*net.UDPAddr)) {
		t.Error("matching echo after a stale one: got dropped, want ok")
	}
	closed := peer.LocalAddr().(*net.UDPAddr)
	peer.Close()
	if ping(closed) {
		t.Error("no peer: got ok, want dropped")
	}
}

// The server must close a connection that sends a length over the limit,
// and keep echoing on other connections.
func TestServerRejectsBigLength(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	go runServer("127.0.0.1", port) // ponytail: runs until the test process exits
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))

	dial := func() net.Conn {
		for range 50 {
			if c, err := net.Dial("tcp", addr); err == nil {
				c.SetDeadline(time.Now().Add(2 * time.Second))
				return c
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("server did not start")
		return nil
	}

	bad := dial()
	defer bad.Close()
	bad.Write([]byte{0xff, 0xff, 0xff, 0xff})
	if _, err := bad.Read(make([]byte, 1)); err != io.EOF {
		t.Errorf("after an oversized length: got %v, want EOF", err)
	}

	good := dial()
	defer good.Close()
	msg := []byte{0, 0, 0, 3, 'a', 'b', 'c'}
	good.Write(msg)
	echo := make([]byte, len(msg))
	if _, err := io.ReadFull(good, echo); err != nil || !slices.Equal(echo, msg) {
		t.Errorf("echo: got %q, %v, want %q", echo, err, msg)
	}
}
