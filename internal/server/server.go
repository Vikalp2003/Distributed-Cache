package server

import (
	"bufio"
	"distributed-cache/internal/store"
	"fmt"
	"strconv"
	"strings"
	"time"

	"io"
	"log"
	"net"
)

type Server struct {
	addr  string
	store *store.Store
}

func New(addr string, st *store.Store) *Server {
	return &Server{
		addr:  addr,
		store: st,
	}
}

func (s *Server) Start() error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	defer listener.Close()

	log.Printf("server is listening to: %s", s.addr)

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("accept error: %v", err)
			continue
		}
		go s.handleConnection(conn)
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)

	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if err != io.EOF {
				log.Printf("read error : %v", err)

			}
			return
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		response := s.execute(line)
		_, writeErr := conn.Write([]byte(response + "\n"))
		if writeErr != nil {
			log.Printf("write error: %v", writeErr)
			return
		}

	}
}

func (s *Server) execute(input string) string {
	parts := strings.Fields(input)
	if len(parts) == 0 {
		return "Err empty command"
	}

	cmd := strings.ToUpper(parts[0])

	switch cmd {
	case "PING":
		return "PONG"

	case "SET":
		if len(parts) < 3 {
			return "ERR usage: set key value"
		}
		key := parts[1]
		value := strings.Join(parts[2:], " ")
		s.store.Set(key, value)
		return "OK"

	case "GET":
		if len(parts) != 2 {
			return "ERR usage: GET key"
		}
		key := parts[1]
		value, ok := s.store.Get(key)
		if !ok {
			return "(nil)"
		}
		return value

	case "DEL":
		if len(parts) != 2 {
			return "ERR usage: DEL key"
		}
		key := parts[1]
		if s.store.Del(key) {
			return "1"
		}
		return "0"

	case "EXPIRE":
		if len(parts) != 3 {
			return "ERR usage: EXPIRE key seconds"
		}
		key := parts[1]
		seconds, err := strconv.Atoi(parts[2])
		if err != nil || seconds <= 0 {
			return "ERR invalid ttl"
		}
		ok := s.store.Expire(key, time.Duration(seconds)*time.Second)
		if !ok {
			return "0"
		}
		return "1"

	case "TTL":
		if len(parts) != 2 {
			return "ERR usage: TTL key"
		}

		key := parts[1]
		ttlSeconds, code := s.store.TTL(key)
		switch code {
		case -2:
			return "-2"
		case -1:
			return "-1"
		case 1:
			return fmt.Sprintf("%d", ttlSeconds)
		default:
			return "ERR ttl error"
		}

	case "FLUSHALL":
		s.store.Flush()
		return "OK"

	default:
		return fmt.Sprintf("Error unknown command: %s", cmd)
	}
}
