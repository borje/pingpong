package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"sort"
	"sync"
	"time"
)

// Reconstructed from pingpong-linux-arm (go1.25.0, linux/arm64) using its
// DWARF line table, so every statement sits on its original line number.
// Comments and blank lines are not in the binary: they are filler.
//
// Protocol: over TCP, each message is a 4-byte big-endian length followed
// by that many payload bytes, and the server echoes the length and the
// payload back. Over UDP, the server sends every datagram back unchanged.
//
// Usage:
//
//	pingpong -mode server -port 9000
//	pingpong -mode client -proto udp -addr host:9000

// Command-line flags.
var (
	mode       = flag.String("mode", "", "run mode: 'server' or 'client'")
	port       = flag.Int("port", 9000, "TCP/UDP port for the server (must be > 1024)")
	proto      = flag.String("proto", "tcp", "protocol for client: 'tcp' or 'udp'")
	addr       = flag.String("addr", "", "IP or hostname (with optional :port) of the server")
	minSize    = flag.Int("minsize", 1, "minimum packet size (bytes)")
	maxSize    = flag.Int("maxsize", 32768, "maximum packet size (bytes)")
	count      = flag.Int("count", 3000, "number of packets to send per size")
	timeoutSec = flag.Int("timeout", 5, "per‑packet timeout in seconds (client only)")
	stepSize   = flag.Int("step", 0, "step size in bytes for packet size increment; 0 means exponential (doubling) – 1,2,4,8,…")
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
func runServer(port int) error {
	if port <= 1024 || port > 65535 {
		return fmt.Errorf("port must be in range 1025‑65535")
	}
	listenAddr := fmt.Sprintf("0.0.0.0:%d", port)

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

	// Buffers for payloads up to the maximum packet size, shared by the
	// UDP loop and all TCP connections.
	bufPool := sync.Pool{
		New: func() any { b := make([]byte, 65535); return &b },
	}

	// UDP echo loop.
	go func() {
		for {
			bufPtr := bufPool.Get().(*[]byte)
			n, clientAddr, err := udpConn.ReadFrom(*bufPtr)
			if err != nil {
				log.Fatalf("[SERVER][UDP] read error: %v", err)
			}
			if _, err = udpConn.WriteTo((*bufPtr)[:n], clientAddr); err != nil {
				log.Printf("[SERVER][UDP] write error: %v", err)
			}
			bufPool.Put(bufPtr)
		}
	}()

	// TCP accept loop.
	var wg sync.WaitGroup
	for {
		conn, err := tcpListener.Accept()
		if err != nil {
			log.Printf("[SERVER][TCP] accept error: %v", err)
			continue
		}
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			defer c.Close()
			for {
				// Read the 4-byte length prefix.
				lenBuf := make([]byte, 4)
				if _, err = io.ReadFull(c, lenBuf); err != nil {
					if err != net.ErrClosed {
						log.Printf("[SERVER][TCP] read length error: %v", err)
					}
					return
				}
				pl := int(binary.BigEndian.Uint32(lenBuf))
				if pl > 65535 {
					log.Printf("[SERVER][TCP] illegal packet size %d, closing connection", pl)
					return
				}
				bufPtr := bufPool.Get().(*[]byte)
				payload := (*bufPtr)[:pl]
				if _, err = io.ReadFull(c, payload); err != nil {
					log.Printf("[SERVER][TCP] read payload error: %v", err)
					bufPool.Put(bufPtr)
					return
				}
				// Echo the length and the payload back.
				if _, err = c.Write(lenBuf); err != nil {
					log.Printf("[SERVER][TCP] write length error: %v", err)
					bufPool.Put(bufPtr)
					return
				}
				if _, err = c.Write(payload); err != nil {
					log.Printf("[SERVER][TCP] write payload error: %v", err)
				}
				bufPool.Put(bufPtr)
			}
		}(conn)
	}
}

// runClient checks the arguments, builds the list of packet sizes and
// runs the TCP or UDP test against address. The address must include
// the port, because nothing adds a default one.
func runClient(proto, address string, minSize, maxSize, count, timeoutSec, step int) error {
	if minSize <= 0 || maxSize < minSize {
		return fmt.Errorf("invalid size range")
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

	sizes, err := generateSizes(minSize, maxSize, step)
	if err != nil {
		return err
	}

	switch proto {
	case "tcp":
		return clientTCP(address, sizes, count, timeout)
	case "udp":
		return clientUDP(address, sizes, count, timeout)
	default:
		return fmt.Errorf("unsupported protocol %q", proto)
	}
}

// generateSizes returns the packet sizes to test: powers of two when
// step is 0, otherwise min, min+step, ... up to max. It fails when the
// range produces no sizes.
func generateSizes(min, max, step int) ([]int, error) {
	if step == 0 {
		// Exponential: start at the first power of two >= min.
		if !isPowerOfTwo(min) {
			// Round min up to the next power of two.
			p := 1
			for p < min {
				p *= 2
			}
			min = p
		}
		var res []int
		for v := min; v <= max; v *= 2 {
			res = append(res, v)
		}
		if len(res) == 0 {
			return nil, fmt.Errorf("no packet sizes generated")
		}
		return res, nil
	}

	// Linear: every step bytes from min to max.
	// A step larger than max-min gives only min.
	// The same error as above covers an empty result.
	var res []int
	for v := min; v <= max; v += step {
		res = append(res, v)
	}
	if len(res) == 0 {
		return nil, fmt.Errorf("no packet sizes generated")
	}
	return res, nil
}

func isPowerOfTwo(x int) bool {
	return x > 0 && x&(x-1) == 0
}

// clientTCP sends count length-prefixed packets per size and times each
// echo. The timeout parameter is not used: TCP reads have no deadline.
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
	conn.SetNoDelay(true)
	conn.SetReadBuffer(0)
	conn.SetWriteBuffer(0)

	for _, sz := range sizes {
		var rtts []time.Duration
		payload := make([]byte, sz)
		lenPrefix := make([]byte, 4)
		binary.BigEndian.PutUint32(lenPrefix, uint32(sz))

		for i := 0; i < count; i++ {
			start := time.Now()
			// Send the length prefix, then the payload.
			if _, err = conn.Write(lenPrefix); err != nil {
				return fmt.Errorf("write length: %w", err)
			}
			if sz > 0 {
				if _, err = conn.Write(payload); err != nil {
					return fmt.Errorf("write payload: %w", err)
				}
			}
			if _, err = io.ReadFull(conn, lenPrefix); err != nil {
				return fmt.Errorf("read echo length: %w", err)
			}
			pl := int(binary.BigEndian.Uint32(lenPrefix))
			if pl != sz {
				return fmt.Errorf("size mismatch: sent %d, got %d", sz, pl)
			}
			if pl > 0 {
				if _, err = io.ReadFull(conn, payload[:pl]); err != nil {
					return fmt.Errorf("read echo payload: %w", err)
				}
			}
			rtts = append(rtts, time.Since(start))
		}
		stats := calculateStats(sz, rtts)
		printHeader()
		printStats(stats, count)
	}
	return nil
}

// clientUDP sends count datagrams per size. A read timeout or a reply of
// the wrong size counts as a dropped packet. Every datagram has the same
// content and no sequence number.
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
	recvBuf := make([]byte, 65535)

	for _, sz := range sizes {
		var rtts []time.Duration
		dropped := 0
		// The send buffer is the receive buffer: the content does not matter.
		sendPkt := recvBuf[:sz]

		for i := 0; i < count; i++ {
			start := time.Now()
			if _, err = conn.Write(sendPkt); err != nil {
				return fmt.Errorf("udp write: %w", err)
			}
			if err = conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
				return fmt.Errorf("set deadline: %w", err)
			}
			n, _, err := conn.ReadFrom(recvBuf)
			if err != nil {
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					dropped++
					continue
				}
				return fmt.Errorf("udp read: %w", err)
			}
			if n != sz {
				dropped++
				continue
			}
			rtts = append(rtts, time.Since(start))
		}

		stats := calculateStats(sz, rtts)
		stats.Dropped = dropped
		if count > 0 {
			stats.DropPct = float64(dropped) / float64(count) * 100
		}
		printHeader()
		printStats(stats, count)
	}
	return nil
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
		if err := runServer(*port); err != nil {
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
	if err := runClient(*proto, *addr, *minSize, *maxSize, *count, *timeoutSec, *stepSize); err != nil {
		log.Fatalf("[CLIENT] %v", err)
	}
}
