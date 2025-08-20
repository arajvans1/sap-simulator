// enqueue.go
package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

// LockMode
type LockMode int

const (
	SH LockMode = iota
	EX
)

func (m LockMode) String() string {
	if m == SH {
		return "SH"
	}
	return "EX"
}

type WaitReq struct {
	Owner string
	Mode  LockMode
	Ch    chan string // notify channel to unblock waiting client
	When  time.Time
}

type ResourceLockView struct {
	Resource string
	Owners   map[string]LockMode // current owners
	WaitQ    []*WaitReq          // FIFO
}

type EnqueueServer struct {
	   mu   sync.Mutex
	   ResourceLockViews map[string]*ResourceLockView
}

func NewEnqueueServer() *EnqueueServer {
	   return &EnqueueServer{
			   ResourceLockViews: make(map[string]*ResourceLockView),
	   }
}

func (s *EnqueueServer) getEntry(resource string) *ResourceLockView {
	   if e, ok := s.ResourceLockViews[resource]; ok {
			   return e
	   }
	   e := &ResourceLockView{
			   Resource:    resource,
			   Owners: make(map[string]LockMode),
			   WaitQ:  make([]*WaitReq, 0),
	   }
	   s.ResourceLockViews[resource] = e
	   return e
}

// canGrant checks if a lock request of mode 'm' can be granted immediately for entry.
func (s *EnqueueServer) canGrant(e *ResourceLockView, m LockMode, owner string) bool {
	// If no owners -> grant
	if len(e.Owners) == 0 {
		return true
	}
	// If shared request and all existing owners are shared -> grant
	if m == SH {
		for o, mode := range e.Owners {
			// If existing owner is exclusive and not the same requester -> cannot
			if mode == EX && o != owner {
				return false
			}
		}
		return true
	}
	// Exclusive request: only grant if the only owner is the same owner (re-entrant) or none
	if m == EX {
		if len(e.Owners) == 1 {
			if _, ok := e.Owners[owner]; ok {
				// re-entrant exclusive
				return true
			}
		}
		return false
	}
	return false
}

func (s *EnqueueServer) lock(resource, owner string, mode LockMode) (string, error) {
	   s.mu.Lock()
	   e := s.getEntry(resource)

	// If owner already holds lock
	if existing, ok := e.Owners[owner]; ok {
		// If existing is EX, just re-grant
		if existing == EX {
			s.mu.Unlock()
			return "GRANTED", nil
		}
		// existing SH -> if requesting EX and sole owner -> upgrade
		if existing == SH && mode == EX && len(e.Owners) == 1 {
			e.Owners[owner] = EX
			s.mu.Unlock()
			return "GRANTED", nil
		}
		// else already has SH and requested SH -> granted
		if existing == SH && mode == SH {
			s.mu.Unlock()
			return "GRANTED", nil
		}
	}

	// If can grant immediately
	if s.canGrant(e, mode, owner) {
		e.Owners[owner] = mode
		s.mu.Unlock()
		return "GRANTED", nil
	}

	// Otherwise queue and wait
	   wait := &WaitReq{Owner: owner, Mode: mode, Ch: make(chan string, 1), When: time.Now()}
	   e.WaitQ = append(e.WaitQ, wait)
	   s.mu.Unlock()

	// Block until notified (GRANTED or DEADLOCK etc.)
	res := <-wait.Ch
	return res, nil
}

// unlock releases a lock and grants next queued requests if possible.
func (s *EnqueueServer) unlock(resource, owner string) (string, error) {
	   s.mu.Lock()
	   defer s.mu.Unlock()
	   e, ok := s.ResourceLockViews[resource]
	   if !ok {
			   return "ERR", fmt.Errorf("no such lock")
	   }
	   if _, ok := e.Owners[owner]; !ok {
			   return "ERR", fmt.Errorf("owner does not hold lock")
	   }
   delete(e.Owners, owner)

   // Try to grant queued requests in FIFO order, notify and remove granted
   newQ := make([]*WaitReq, 0, len(e.WaitQ))
   i := 0
   for ; i < len(e.WaitQ); i++ {
	   wr := e.WaitQ[i]
	   if s.canGrant(e, wr.Mode, wr.Owner) {
		   e.Owners[wr.Owner] = wr.Mode
		   wr.Ch <- "GRANTED"
		   close(wr.Ch)
		   if wr.Mode == EX {
			   i++ // move past this granted EX
			   break
		   }
	   } else {
		   // Not grantable: keep in queue, stop for fairness
		   break
	   }
   }
   // Append all remaining waiters (including the first ungrantable one)
   newQ = append(newQ, e.WaitQ[i:]...)
   e.WaitQ = newQ
	// If no owners and no waiters, remove the entry to keep map small
	   if len(e.Owners) == 0 && len(e.WaitQ) == 0 {
			   delete(s.ResourceLockViews, resource)
	   }
	return "RELEASED", nil
}

// status returns a snapshot string of lock table
func (s *EnqueueServer) status() string {
	   s.mu.Lock()
	   defer s.mu.Unlock()
	   var sb strings.Builder
	   sb.WriteString("LockTable snapshot:\n")
	   for resource, e := range s.ResourceLockViews {
			   sb.WriteString(fmt.Sprintf("Resource=%s Owners=[", resource))
			   first := true
			   for o, m := range e.Owners {
					   if !first {
							   sb.WriteString(", ")
					   }
					   sb.WriteString(fmt.Sprintf("%s:%s", o, m))
					   first = false
			   }
			   sb.WriteString("]")
			   if len(e.WaitQ) > 0 {
					   sb.WriteString(" WaitQ=[")
					   for i, w := range e.WaitQ {
							   if i > 0 {
									   sb.WriteString(", ")
							   }
							   sb.WriteString(fmt.Sprintf("%s:%s@%s", w.Owner, w.Mode.String(), w.When.Format("15:04:05.000")))
					   }
					   sb.WriteString("]")
			   }
			   sb.WriteString("\n")
	   }
	   return sb.String()
}

// TCP protocol handler
func handleConn(conn net.Conn, s *EnqueueServer) {
	   defer conn.Close()
	   r := bufio.NewReader(conn)
	   for {
			   conn.SetReadDeadline(time.Now().Add(5 * time.Minute))
			   line, err := r.ReadString('\n')
			   if err != nil {
					   return
			   }
			   line = strings.TrimSpace(line)
			   if line == "" {
					   continue
			   }
			   parts := strings.Fields(line)
			   cmd := strings.ToUpper(parts[0])
			   switch cmd {
			   case "LOCK":
					   // format: LOCK <resource> <owner> <mode>
					   if len(parts) < 4 {
							   conn.Write([]byte("ERR usage: LOCK <resource> <owner> <EX|SH>\n\n"))
							   continue
					   }
					   resource := parts[1]
					   owner := parts[2]
					   m := strings.ToUpper(parts[3])
					   var mode LockMode
					   if m == "EX" {
							   mode = EX
					   } else {
							   mode = SH
					   }
					   // This call blocks until GRANTED.
					   res, err := s.lock(resource, owner, mode)
					   if err != nil {
							   conn.Write([]byte("ERR " + err.Error() + "\n\n"))
					   } else {
							   conn.Write([]byte(res + "\n\n"))
					   }
			   case "UNLOCK":
					   // UNLOCK <resource> <owner>
					   if len(parts) < 3 {
							   conn.Write([]byte("ERR usage: UNLOCK <resource> <owner>\n\n"))
							   continue
					   }
					   resource := parts[1]
					   owner := parts[2]
					   res, err := s.unlock(resource, owner)
					   if err != nil {
							   conn.Write([]byte("ERR " + err.Error() + "\n\n"))
					   } else {
							   conn.Write([]byte(res + "\n\n"))
					   }
			   case "STATUS":
					   statusResp := s.status() + "\n"
					   conn.Write([]byte(statusResp))
			   case "QUIT":
					   return
			   default:
					   conn.Write([]byte("ERR unknown command\n\n"))
			   }
	   }
}

func runServer(port string) {
	s := NewEnqueueServer()
	ln, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("listen failed: %v", err)
	}
	log.Printf("Enqueue server listening on :%s", port)
	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept err: %v", err)
			continue
		}
		go handleConn(conn, s)
	}
}

// ---------- simple interactive client mode ----------
func runClient(addr string) {
	   conn, err := net.Dial("tcp", addr)
	   if err != nil {
			   log.Fatalf("dial failed: %v", err)
	   }
	   defer conn.Close()
	   fmt.Printf("Connected to %s — type commands (LOCK/UNLOCK/STATUS). Ctrl-C to quit.\n", addr)
	   sc := bufio.NewScanner(os.Stdin)
	   r := bufio.NewReader(conn)
	   for sc.Scan() {
			   line := sc.Text()
			   if line == "" {
					   continue
			   }
			   _, _ = conn.Write([]byte(line + "\n"))
			   
			   // Read response(s) from server
			   for {
					   resp, err := r.ReadString('\n')
					   if err != nil {
							   fmt.Printf("conn read err: %v\n", err)
							   return
					   }
					   trimmed := strings.TrimSpace(resp)
					   if trimmed == "" {
							   break // Empty line signals end of response
					   }
					   fmt.Println("-> " + trimmed)
			   }
			   
			   // Print a blank line after each command's response for clarity
			   fmt.Println()
	   }
}

func usageAndExit() {
	fmt.Println("Usage:")
	fmt.Println("  enqueue server <port>     # run server (e.g. enqueue server 4000)")
	fmt.Println("  enqueue client <host:port> # run interactive client")
	os.Exit(1)
}

func main() {
	if len(os.Args) < 3 {
		usageAndExit()
	}
	mode := os.Args[1]
	switch mode {
	case "server":
		port := os.Args[2]
		runServer(port)
	case "client":
		addr := os.Args[2]
		runClient(addr)
	default:
		usageAndExit()
	}
}
