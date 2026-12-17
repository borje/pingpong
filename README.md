# pingpong

pingpong measures the round-trip time (RTT) between two hosts over TCP or UDP. One host runs the server, which sends each message back unchanged. The other host runs the client, which sends packets of increasing size and prints RTT and loss statistics for each size.

## Build

You need Go 1.27.5 or newer.

```sh
go build
```

To build for a 64-bit ARM Linux host:

```sh
GOOS=linux GOARCH=arm64 go build -o pingpong-linux-arm
```

## Usage

On the server host, start the server. It listens for TCP and UDP on the same port.

```sh
./pingpong -mode server -port 9000
```

On the client host, run the test against the server.

```sh
./pingpong -mode client -addr server.example.com:9000
./pingpong -mode client -proto udp -addr server.example.com -port 9000
```

The client prints one row for each packet size:

```
SIZE     SEND     OK       DROP%   MIN(ms)    MEAN(ms)   MEDIAN(ms) MAX(ms)    STDDEV(ms)
1        3000     3000     0.00  % 0.02       0.05       0.04       0.10       0.02
```

SEND is the number of packets sent and OK is the number of echoes received. The time columns are in milliseconds.

## Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-mode` | none | `server` or `client`. Required. |
| `-bind` | `0.0.0.0` | IP address that the server listens on. |
| `-port` | `9000` | Server port, 1025 to 65535. If `-addr` has no port, the client uses this port. |
| `-proto` | `tcp` | Client protocol: `tcp` or `udp`. |
| `-addr` | none | Server host name or IP, with an optional port. Required in client mode. |
| `-minsize` | `1` | Smallest packet size in bytes. |
| `-maxsize` | `32768` | Largest packet size in bytes. At most 65535 for TCP and 65507 for UDP. |
| `-count` | `3000` | Number of timed packets for each size. |
| `-step` | `0` | Size increment in bytes. With 0, the size doubles from `-minsize`. |
| `-timeout` | `5s` | Time to wait for each echo, for example `500ms` or `2s`. |

## Behavior

The client sends one untimed warm-up packet before the timed packets of each size.

Over TCP, each message is a 4-byte big-endian length followed by the payload. If an echo does not arrive within the timeout, the TCP test stops, because the stream is then out of step.

Over UDP, each datagram starts with a sequence number, so the client ignores late echoes. A datagram without a matching echo within the timeout counts as dropped. Datagrams smaller than 8 bytes carry only part of the sequence number. A very late echo can then match the wrong packet.

## Server limits

The server accepts at most 100 TCP connections at the same time. It closes a TCP connection that sends nothing for 30 seconds.

The UDP server does not send echoes to ports below 1024 or to its own port. This stops a spoofed datagram from starting an echo loop with another service. The server has no rate limit. Use `-bind` or a firewall to control who can reach it.

## Test

```sh
go test ./...
```
