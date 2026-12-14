package testredis

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"time"
)

var seq atomic.Uint64

// Server is a reachable real Redis instance with Lua scripting support.
type Server struct {
	Addr     string
	name     string
	external bool
}

// Start returns a reachable Redis server. It uses GATEWAY_TEST_REDIS_ADDR or a
// local server when present, otherwise launches an ephemeral Docker container.
func Start() (*Server, error) {
	addr := strings.TrimSpace(os.Getenv("GATEWAY_TEST_REDIS_ADDR"))
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	if ping(addr) {
		return &Server{Addr: addr, external: true}, nil
	}
	if _, err := exec.LookPath("docker"); err != nil {
		return nil, fmt.Errorf("redis unavailable at %s and docker not found", addr)
	}
	image := strings.TrimSpace(os.Getenv("GATEWAY_TEST_REDIS_IMAGE"))
	if image == "" {
		image = "redis:7.4.2-alpine"
	}
	name := fmt.Sprintf("conflux-test-redis-%d-%d", os.Getpid(), seq.Add(1))
	out, err := exec.Command("docker", "run", "--rm", "-d", "--name", name,
		"-p", "127.0.0.1:0:6379", image,
		"redis-server", "--save", "", "--appendonly", "no").CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("start redis container: %v: %s", err, strings.TrimSpace(string(out)))
	}
	portOut, err := exec.Command("docker", "port", name, "6379/tcp").CombinedOutput()
	if err != nil {
		_ = exec.Command("docker", "rm", "-f", name).Run()
		return nil, fmt.Errorf("resolve redis port: %v: %s", err, strings.TrimSpace(string(portOut)))
	}
	mapped := strings.TrimSpace(strings.Split(string(portOut), "\n")[0])
	idx := strings.LastIndex(mapped, ":")
	if idx < 0 {
		_ = exec.Command("docker", "rm", "-f", name).Run()
		return nil, fmt.Errorf("unexpected docker port output %q", mapped)
	}
	hostPort := mapped[idx+1:]
	containerAddr := "127.0.0.1:" + hostPort
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if ping(containerAddr) {
			return &Server{Addr: containerAddr, name: name}, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = exec.Command("docker", "rm", "-f", name).Run()
	return nil, fmt.Errorf("redis container %s did not become ready at %s", name, containerAddr)
}

// Stop removes any container started by Start.
func (s *Server) Stop() {
	if s == nil || s.external || s.name == "" {
		return
	}
	_ = exec.Command("docker", "rm", "-f", s.name).Run()
}

func ping(addr string) bool {
	conn, err := net.DialTimeout("tcp", addr, 300*time.Millisecond)
	if err != nil {
		return false
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(500 * time.Millisecond))
	if _, err := conn.Write([]byte("*1\r\n$4\r\nPING\r\n")); err != nil {
		return false
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	return err == nil && strings.HasPrefix(line, "+PONG")
}
