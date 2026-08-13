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
