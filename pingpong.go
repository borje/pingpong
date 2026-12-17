package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Originally reconstructed from pingpong-linux-arm (go1.25.0, linux/arm64).
// Line numbers no longer match the binary.
//
// Protocol: over TCP, each message is a 4-byte big-endian length followed
// by that many payload bytes, and the server echoes the length and the
// payload back. Over UDP, the server sends every datagram back unchanged.
// The UDP client puts a sequence number in the first bytes of each
// datagram, so that it can ignore late echoes.
//
// Usage:
//
//	pingpong -mode server -port 9000
//	pingpong -mode client -proto udp -addr host:9000

// Command-line flags.
var (
	mode       = flag.String("mode", "", "run mode: 'server' or 'client'")
	bind       = flag.String("bind", "0.0.0.0", "IP address the server listens on")
	port       = flag.Int("port", 9000, "TCP/UDP port for the server (must be > 1024), and the client's default port")
	proto      = flag.String("proto", "tcp", "protocol for client: 'tcp' or 'udp'")
	addr       = flag.String("addr", "", "IP or hostname (with optional :port) of the server")
	minSize    = flag.Int("minsize", 1, "minimum packet size (bytes)")
	maxSize    = flag.Int("maxsize", 32768, "maximum packet size (bytes): at most 65535 for TCP, 65507 for UDP")
	count      = flag.Int("count", 3000, "number of packets to send per size")
	timeoutSec = flag.Int("timeout", 5, "per‑packet timeout in seconds (client only)")
	stepSize   = flag.Int("step", 0, "step size in bytes for packet size increment; 0 means exponential (doubling) from minsize")
)

const (
	maxTCPPayload = 65535 // the server's limit for one TCP message
	maxUDPPayload = 65507 // the largest UDP payload over IPv4
	maxConns      = 100   // concurrent TCP connections on the server
	idleTimeout   = 30 * time.Second
)

// rttStats holds the results for one packet size.
type rttStats struct {
	Size    int
	Count   int
	Dropped int
	Min     time.Duration
	Max     time.Duration
	Mean    time.Duration
	Median  time.Duration
	StdDev  time.Duration
	DropPct float64
}

var headerPrinted bool

// runServer echoes TCP and UDP traffic on the same port. It returns only
// when a listener cannot be opened: the accept loop runs until the
// process exits.
func runServer(bind string, port int) error {
	if port <= 1024 || port > 65535 {
		return fmt.Errorf("port must be in range 1025‑65535")
	}
	listenAddr := net.JoinHostPort(bind, strconv.Itoa(port))

	// TCP
	tcpListener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("tcp listen: %w", err)
	}
	defer tcpListener.Close()
	log.Printf("[SERVER] TCP listening on %s", listenAddr)

	// UDP
	udpConn, err := net.ListenPacket("udp", listenAddr)
	if err != nil {
		return fmt.Errorf("udp listen: %w", err)
	}
	defer udpConn.Close()
	log.Printf("[SERVER] UDP listening on %s", listenAddr)

	// UDP echo loop. One read error does not stop the server.
	go func() {
		buf := make([]byte, 65535)
		for {
			n, clientAddr, err := udpConn.ReadFrom(buf)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return
				}
				log.Printf("[SERVER][UDP] read error: %v", err)
				continue
			}
			// Never echo to a privileged port or to our own port. This stops a
			// spoofed datagram from starting an echo loop with another
			// pingpong server, echo (7), chargen (19), DNS and other services.
			// ponytail: no rate limit, use -bind to limit who can reach the server.
			if ua, ok := clientAddr.(*net.UDPAddr); ok && (ua.Port < 1024 || ua.Port == port) {
				continue
			}
			if _, err = udpConn.WriteTo(buf[:n], clientAddr); err != nil {
				log.Printf("[SERVER][UDP] write error: %v", err)
			}
		}
	}()

	// Buffers for TCP payloads up to the maximum packet size.
	bufPool := sync.Pool{
		New: func() any { b := make([]byte, maxTCPPayload); return &b },
	}

	// TCP accept loop. The semaphore limits the open connections, so that
	// the process does not run out of file descriptors.
	sem := make(chan struct{}, maxConns)
	for {
		sem <- struct{}{}
		conn, err := tcpListener.Accept()
		if err != nil {
			<-sem
			log.Printf("[SERVER][TCP] accept error: %v", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		go func(c net.Conn) {
			defer func() { c.Close(); <-sem }()
			lenBuf := make([]byte, 4)
			for {
				// A connection that sends nothing for idleTimeout is closed.
				if err := c.SetDeadline(time.Now().Add(idleTimeout)); err != nil {
					log.Printf("[SERVER][TCP] set deadline error: %v", err)
					return
				}
				// Read the 4-byte length prefix.
				if _, err := io.ReadFull(c, lenBuf); err != nil {
					if err != io.EOF {
						log.Printf("[SERVER][TCP] read length error: %v", err)
					}
					return
				}
				// Check as uint32: on a 32-bit build, int(n) can be negative.
				n := binary.BigEndian.Uint32(lenBuf)
				if n > maxTCPPayload {
					log.Printf("[SERVER][TCP] illegal packet size %d, closing connection", n)
					return
				}
				pl := int(n)
				bufPtr := bufPool.Get().(*[]byte)
				err := echoTCP(c, lenBuf, (*bufPtr)[:pl])
				bufPool.Put(bufPtr)
				if err != nil {
					log.Printf("[SERVER][TCP] %v", err)
					return
				}
			}
		}(conn)
	}
}

// echoTCP reads the payload and sends the length and the payload back.
func echoTCP(c net.Conn, lenBuf, payload []byte) error {
	if _, err := io.ReadFull(c, payload); err != nil {
		return fmt.Errorf("read payload error: %w", err)
	}
	if _, err := c.Write(lenBuf); err != nil {
		return fmt.Errorf("write length error: %w", err)
	}
	if _, err := c.Write(payload); err != nil {
		return fmt.Errorf("write payload error: %w", err)
	}
	return nil
}

// runClient checks the arguments, builds the list of packet sizes and
// runs the TCP or UDP test against address.
func runClient(proto, address string, minSize, maxSize, count, timeoutSec, step int) error {
	if minSize <= 0 || maxSize < minSize {
		return fmt.Errorf("invalid size range")
	}
	limit := maxTCPPayload
	if proto == "udp" {
		limit = maxUDPPayload
	}
	if maxSize > limit {
		return fmt.Errorf("maxsize must be <= %d for %s", limit, proto)
	}
	if count <= 0 {
		return fmt.Errorf("count must be positive")
	}
	if timeoutSec <= 0 {
		return fmt.Errorf("timeout must be positive")
	}
	if step < 0 {
		return fmt.Errorf("step must be >= 0")
	}
	timeout := time.Duration(timeoutSec) * time.Second
	sizes := generateSizes(minSize, maxSize, step)

	switch proto {
	case "tcp":
		return clientTCP(address, sizes, count, timeout)
	case "udp":
		return clientUDP(address, sizes, count, timeout)
	default:
		return fmt.Errorf("unsupported protocol %q", proto)
	}
}

// generateSizes returns the packet sizes to test: min, 2*min, 4*min, ...
// when step is 0, otherwise min, min+step, ... up to max. The caller
// makes sure that 0 < min <= max.
func generateSizes(min, max, step int) []int {
	var res []int
	for v := min; ; {
		res = append(res, v)
		inc := step
		if step == 0 {
			inc = v
		}
		if inc > max-v { // also stops an overflow of v
			return res
		}
		v += inc
	}
}

// clientTCP sends count length-prefixed packets per size and times each
// echo. A packet that gets no echo within timeout stops the test, because
// the stream cannot be read in step after that.
func clientTCP(address string, sizes []int, count int, timeout time.Duration) error {
	tcpAddr, err := net.ResolveTCPAddr("tcp", address)
	if err != nil {
		return fmt.Errorf("resolve tcp address: %w", err)
	}
	conn, err := net.DialTCP("tcp", nil, tcpAddr)
	if err != nil {
		return fmt.Errorf("dial tcp: %w", err)
	}
	defer conn.Close()
	if err = conn.SetNoDelay(true); err != nil {
		return fmt.Errorf("set no delay: %w", err)
	}

	for _, sz := range sizes {
		var rtts []time.Duration
		// The length prefix and the payload go out in one write.
		msg := make([]byte, 4+sz)
		binary.BigEndian.PutUint32(msg, uint32(sz))

		for i := 0; i < count; i++ {
			if err = conn.SetDeadline(time.Now().Add(timeout)); err != nil {
				return fmt.Errorf("set deadline: %w", err)
			}
			start := time.Now()
			if _, err = conn.Write(msg); err != nil {
				return fmt.Errorf("write: %w", err)
			}
			if _, err = io.ReadFull(conn, msg); err != nil {
				return fmt.Errorf("read echo of %d bytes: %w", sz, err)
			}
			if pl := int(binary.BigEndian.Uint32(msg)); pl != sz {
				return fmt.Errorf("size mismatch: sent %d, got %d", sz, pl)
			}
			rtts = append(rtts, time.Since(start))
		}
		stats := calculateStats(sz, rtts)
		printHeader()
		printStats(stats, count)
	}
	return nil
}

// clientUDP sends count datagrams per size. The first bytes of each
// datagram hold a sequence number. A reply with the wrong size or number
// is a late echo and is ignored. No matching reply within timeout, or an
// ICMP error (connection refused), counts as a dropped packet.
func clientUDP(address string, sizes []int, count int, timeout time.Duration) error {
	udpAddr, err := net.ResolveUDPAddr("udp", address)
	if err != nil {
		return fmt.Errorf("resolve udp address: %w", err)
	}
	conn, err := net.DialUDP("udp", nil, udpAddr)
	if err != nil {
		return fmt.Errorf("dial udp: %w", err)
	}
	defer conn.Close()

	// Socket buffers large enough for the biggest datagram.
	if err = conn.SetReadBuffer(65535); err != nil {
		return fmt.Errorf("set read buffer: %w", err)
	}
	if err = conn.SetWriteBuffer(65535); err != nil {
		return fmt.Errorf("set write buffer: %w", err)
	}
	sendBuf := make([]byte, maxUDPPayload)
	recvBuf := make([]byte, 65535)
	var seq uint64

	for _, sz := range sizes {
		var rtts []time.Duration
		dropped := 0
		pkt := sendBuf[:sz]
		// ponytail: packets under 8 bytes carry only the low bytes of seq,
		// so an echo that is 256 packets late can match a 1-byte packet.
		id := pkt[:min(sz, 8)]

		for i := 0; i < count; i++ {
			seq++
			var seqBytes [8]byte
			binary.LittleEndian.PutUint64(seqBytes[:], seq)
			copy(id, seqBytes[:])

			if err = conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
				return fmt.Errorf("set deadline: %w", err)
			}
			start := time.Now()
			ok, err := pingUDP(conn, pkt, id, recvBuf)
			if err != nil {
				return err
			}
			if !ok {
				dropped++
				continue
			}
			rtts = append(rtts, time.Since(start))
		}

		stats := calculateStats(sz, rtts)
		stats.Dropped = dropped
		stats.DropPct = float64(dropped) / float64(count) * 100
		printHeader()
		printStats(stats, count)
	}
	return nil
}

// pingUDP sends pkt and waits for an echo of the same size that starts
// with id. It returns false when the packet counts as dropped.
func pingUDP(conn *net.UDPConn, pkt, id, recvBuf []byte) (bool, error) {
	if _, err := conn.Write(pkt); err != nil {
		if errors.Is(err, syscall.ECONNREFUSED) {
			return false, nil
		}
		return false, fmt.Errorf("udp write: %w", err)
	}
	for {
		n, err := conn.Read(recvBuf)
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, syscall.ECONNREFUSED) {
				return false, nil
			}
			return false, fmt.Errorf("udp read: %w", err)
		}
		if n == len(pkt) && bytes.Equal(recvBuf[:len(id)], id) {
			return true, nil
		}
	}
}

// calculateStats sorts rtts in place and returns min, max, mean, median
// and standard deviation. Dropped and DropPct stay zero: the caller
// sets them.
func calculateStats(size int, rtts []time.Duration) rttStats {
	if len(rtts) == 0 {
		return rttStats{Size: size}
	}
	sort.Slice(rtts, func(i, j int) bool { return rtts[i] < rtts[j] })
	min := rtts[0]
	max := rtts[len(rtts)-1]

	var sum, sumSq float64
	for _, d := range rtts {
		ns := float64(d)
		sum += ns
		sumSq += ns * ns
	}
	meanNs := sum / float64(len(rtts))
	mean := time.Duration(meanNs)

	median := rtts[len(rtts)/2]
	if len(rtts)%2 == 0 {
		median = (rtts[len(rtts)/2-1] + rtts[len(rtts)/2]) / 2
	}
	variance := sumSq/float64(len(rtts)) - meanNs*meanNs
	if variance < 0 {
		variance = 0
	}
	stddev := time.Duration(math.Sqrt(variance))

	return rttStats{
		Size:   size,
		Count:  len(rtts),
		Min:    min,
		Max:    max,
		Mean:   mean,
		Median: median,
		StdDev: stddev,
	}
}

// printHeader prints the table header once, before the first row.
// The clients call it for every packet size, so the global flag
// headerPrinted makes the later calls do nothing.
// Columns: packet size, packets sent, echoes received, drop percentage,
// then min, mean, median, max and standard deviation in milliseconds.
func printHeader() {
	if headerPrinted {
		return
	}
	fmt.Printf("%-8s %-8s %-8s %-7s %-10s %-10s %-10s %-10s %-8s\n",
		"SIZE", "SEND", "OK", "DROP%", "MIN(ms)", "MEAN(ms)", "MEDIAN(ms)", "MAX(ms)", "STDDEV(ms)")
	headerPrinted = true
}

// printStats prints one table row. Durations are cut to whole
// microseconds and shown in milliseconds.
func printStats(s rttStats, totalSent int) {
	fmt.Printf("%-8d %-8d %-8d %-6.2f%% %-10.2f %-10.2f %-10.2f %-10.2f %-8.2f\n",
		s.Size,
		totalSent,
		s.Count,
		s.DropPct,
		float64(s.Min.Microseconds())/1000,
		float64(s.Mean.Microseconds())/1000,
		float64(s.Median.Microseconds())/1000,
		float64(s.Max.Microseconds())/1000,
		float64(s.StdDev.Microseconds())/1000,
	)
}

// main parses the flags and runs the server or the client.
// A wrong -mode or a missing -addr prints the usage and exits with
// status 1.
func main() {
	flag.Parse()

	if *mode != "server" && *mode != "client" {
		fmt.Fprintln(os.Stderr, "Error: -mode must be 'server' or 'client'")
		flag.Usage()
		os.Exit(1)
	}

	if *mode == "server" {
		if err := runServer(*bind, *port); err != nil {
			log.Fatalf("[SERVER] %v", err)
		}
		return
	}

	// Client mode.
	if *addr == "" {
		fmt.Fprintln(os.Stderr, "Error: -addr is required for client mode")
		flag.Usage()
		os.Exit(1)
	}
	address := *addr
	if _, _, err := net.SplitHostPort(address); err != nil {
		// No port given: use -port. Brackets around a bare IPv6 address go.
		address = net.JoinHostPort(strings.Trim(address, "[]"), strconv.Itoa(*port))
	}
	if err := runClient(*proto, address, *minSize, *maxSize, *count, *timeoutSec, *stepSize); err != nil {
		log.Fatalf("[CLIENT] %v", err)
	}
}
