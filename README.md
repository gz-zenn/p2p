# Building a Simple P2P / Multi-Node Service with LAN Auto-Discovery in Go

Peer-to-peer systems need a way for nodes to find each other before they can talk. On a local network, the cleanest way to do this without a central registry is **UDP multicast discovery**: every node periodically announces itself on a well-known multicast address, and every node listens on that same address to build a live peer list. Once peers are known, ordinary TCP connections handle the actual messaging.

This article walks through that pattern in Go and ends with a complete, runnable example.

## Why multicast instead of broadcast?

A common first instinct is to send UDP packets to `255.255.255.255`. That works, but on most operating systems it requires the `SO_BROADCAST` socket option to be set explicitly, which Go's standard `net` package doesn't do for you — you'd need to drop into raw syscalls to enable it.

Multicast avoids that friction entirely. Sending to a multicast address (in the reserved `239.0.0.0/8` range for local use) works with a plain `net.DialUDP`, and receiving just requires joining the group with `net.ListenMulticastUDP`. No elevated privileges, no socket-option plumbing — which is exactly what you want for a "sudo not required" discovery mechanism.

## The design

Each node has two responsibilities:

1. **Discovery (UDP multicast)** — broadcast a small `HELLO:<id>:<tcp-port>` beacon every couple of seconds, and listen for the same beacons from other nodes. Peers that haven't been heard from in a while get dropped (a simple heartbeat/TTL scheme).
2. **Messaging (TCP)** — once a peer's address is known, open a normal TCP connection to send it data.

This separation keeps discovery lightweight and unreliable-tolerant (UDP is fine for "I'm alive" pings) while keeping actual data transfer reliable (TCP).

```
        UDP multicast 239.255.42.99:9999
   Node A  <----- HELLO:A:7001 ----->  Node B
      |         (both directions)         |
      |                                    |
      +------- TCP :7001 <-> :7002 -------+
                (direct messaging)
```

## Working example

Save this as `node.go`. It's a single self-contained file — no external dependencies.

```go
package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	multicastAddr  = "239.255.42.99:9999"
	beaconInterval = 2 * time.Second
	peerTimeout    = 6 * time.Second
)

// Peer represents a node discovered on the network.
type Peer struct {
	ID       string
	Addr     string
	LastSeen time.Time
}

// Node is a single participant in the P2P mesh.
type Node struct {
	ID      string
	TCPPort int

	mu    sync.Mutex
	peers map[string]*Peer
}

func NewNode(id string, tcpPort int) *Node {
	return &Node{ID: id, TCPPort: tcpPort, peers: make(map[string]*Peer)}
}

// StartDiscovery kicks off beaconing, listening, and peer expiry.
func (n *Node) StartDiscovery() {
	go n.broadcastPresence()
	go n.listenForPeers()
	go n.reapStalePeers()
}

func (n *Node) broadcastPresence() {
	addr, err := net.ResolveUDPAddr("udp4", multicastAddr)
	if err != nil {
		log.Fatal(err)
	}
	conn, err := net.DialUDP("udp4", nil, addr)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	msg := fmt.Sprintf("HELLO:%s:%d", n.ID, n.TCPPort)
	for {
		conn.Write([]byte(msg))
		time.Sleep(beaconInterval)
	}
}

func (n *Node) listenForPeers() {
	addr, err := net.ResolveUDPAddr("udp4", multicastAddr)
	if err != nil {
		log.Fatal(err)
	}
	// nil interface = let the OS pick the default multicast-capable interface
	conn, err := net.ListenMulticastUDP("udp4", nil, addr)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	conn.SetReadBuffer(1024)

	buf := make([]byte, 1024)
	for {
		nRead, remote, err := conn.ReadFromUDP(buf)
		if err != nil {
			continue
		}
		parts := strings.Split(string(buf[:nRead]), ":")
		if len(parts) != 3 || parts[0] != "HELLO" {
			continue
		}
		peerID, tcpPort := parts[1], parts[2]
		if peerID == n.ID {
			continue // ignore our own beacon
		}
		peerAddr := net.JoinHostPort(remote.IP.String(), tcpPort)

		n.mu.Lock()
		_, known := n.peers[peerID]
		n.peers[peerID] = &Peer{ID: peerID, Addr: peerAddr, LastSeen: time.Now()}
		n.mu.Unlock()

		if !known {
			log.Printf("discovered peer %q at %s", peerID, peerAddr)
		}
	}
}

func (n *Node) reapStalePeers() {
	for {
		time.Sleep(peerTimeout)
		n.mu.Lock()
		for id, p := range n.peers {
			if time.Since(p.LastSeen) > peerTimeout {
				delete(n.peers, id)
				log.Printf("peer %q timed out", id)
			}
		}
		n.mu.Unlock()
	}
}

// Peers returns a snapshot of currently known peers.
func (n *Node) Peers() []*Peer {
	n.mu.Lock()
	defer n.mu.Unlock()
	list := make([]*Peer, 0, len(n.peers))
	for _, p := range n.peers {
		list = append(list, p)
	}
	return list
}

// StartTCPServer accepts messages from other nodes.
func (n *Node) StartTCPServer() {
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", n.TCPPort))
	if err != nil {
		log.Fatal(err)
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				continue
			}
			go n.handleConn(conn)
		}
	}()
}

func (n *Node) handleConn(conn net.Conn) {
	defer conn.Close()
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		fmt.Printf("[%s] <- %s\n", n.ID, scanner.Text())
	}
}

// Broadcast sends a line of text to every currently known peer.
func (n *Node) Broadcast(message string) {
	for _, p := range n.Peers() {
		go func(p *Peer) {
			conn, err := net.DialTimeout("tcp", p.Addr, 2*time.Second)
			if err != nil {
				log.Printf("could not reach %s: %v", p.ID, err)
				return
			}
			defer conn.Close()
			fmt.Fprintf(conn, "%s\n", message)
		}(p)
	}
}

func main() {
	if len(os.Args) < 3 {
		fmt.Println("usage: node <id> <tcp-port>")
		os.Exit(1)
	}
	id := os.Args[1]
	port, err := strconv.Atoi(os.Args[2])
	if err != nil {
		log.Fatalf("invalid port: %v", err)
	}

	node := NewNode(id, port)
	node.StartTCPServer()
	node.StartDiscovery()

	fmt.Printf("node %q listening on tcp :%d, discovering peers via %s\n", id, port, multicastAddr)
	fmt.Println("type a message to broadcast it to all peers, or 'peers' to list them")

	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("> ")
		line, _ := reader.ReadString('\n')
		line = strings.TrimSpace(line)
		switch {
		case line == "":
			continue
		case line == "peers":
			for _, p := range node.Peers() {
				fmt.Printf("  %-10s %s (seen %s ago)\n", p.ID, p.Addr, time.Since(p.LastSeen).Round(time.Second))
			}
		default:
			node.Broadcast(line)
		}
	}
}
```

## Running it

Open two or three terminals on machines (or VMs/containers) on the **same subnet**, and start one node per terminal with a unique ID and TCP port:

```bash
go run node.go alice 7001
go run node.go bob   7002
go run node.go carol 7003
```

Within a couple of seconds each node's log will print something like:

```
discovered peer "bob" at 192.168.1.42:7002
discovered peer "carol" at 192.168.1.57:7003
```

Type `peers` in any terminal to see the live list, or type any other text to broadcast it as a message — you'll see `[alice] <- hello` appear in the other terminals.

## Notes and next steps

- **Docker/containers**: multicast often doesn't cross container network namespaces by default. Run nodes with `--network host` (Linux) or on the same bridge network with multicast explicitly enabled if you want to test this in containers.
- **Cloud VMs**: most cloud VPC fabrics (AWS, GCP, Azure) block multicast between instances. This pattern is meant for real LANs, home networks, or on-prem clusters — for cloud environments you'd typically swap discovery for something like a shared registry (Consul, etcd) or a known seed-node list.
- **Reliability**: this example treats discovery as best-effort, which is normal — TCP is what matters for actual delivery. If you need guaranteed message delivery, add acknowledgements or a retry queue on top of the TCP layer.
- **Security**: there's no authentication here — any node that can reach the multicast group can announce itself. For anything beyond a trusted LAN, add a shared secret or TLS handshake before accepting a peer as legitimate.

