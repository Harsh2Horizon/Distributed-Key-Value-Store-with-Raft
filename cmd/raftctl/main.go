// Command raftctl is a thin command-line client for the replicated key-value
// store. It targets any set of node URLs, follows leader redirects, and retries
// transient failures. Each invocation stamps its write with a fresh client id
// and sequence number so that retries are applied exactly once.
//
// Usage:
//
//	raftctl -peers http://127.0.0.1:8001,http://127.0.0.1:8002 get  myKey
//	raftctl -peers ...                                          put  myKey myValue
//	raftctl -peers ...                                          del  myKey
//	raftctl -peers ...                                          cas  myKey oldValue newValue
//	raftctl -peers ...                                          status
package main

import (
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

func main() {
	peersFlag := flag.String("peers", "http://127.0.0.1:8001", "comma-separated node base URLs")
	timeout := flag.Duration("timeout", 5*time.Second, "overall retry deadline")
	flag.Parse()

	peers := strings.Split(*peersFlag, ",")
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}

	c := &client{
		peers:    peers,
		clientID: newClientID(),
		http:     &http.Client{Timeout: 2 * time.Second},
		deadline: time.Now().Add(*timeout),
	}

	switch args[0] {
	case "get":
		requireArgs(args, 2)
		body, code := c.do("GET", "/kv/"+url.PathEscape(args[1]), nil)
		switch code {
		case http.StatusOK:
			fmt.Println(body)
		case http.StatusNotFound:
			fmt.Fprintln(os.Stderr, "(key not found)")
			os.Exit(1)
		default:
			fail(code, body)
		}
	case "put":
		requireArgs(args, 3)
		_, code := c.do("PUT", "/kv/"+url.PathEscape(args[1]), strings.NewReader(args[2]))
		expect(code, http.StatusNoContent, "OK")
	case "del":
		requireArgs(args, 2)
		_, code := c.do("DELETE", "/kv/"+url.PathEscape(args[1]), nil)
		expect(code, http.StatusNoContent, "OK")
	case "cas":
		requireArgs(args, 4)
		path := "/kv/" + url.PathEscape(args[1]) + "?cas=" + url.QueryEscape(args[2])
		body, code := c.do("PUT", path, strings.NewReader(args[3]))
		switch code {
		case http.StatusNoContent:
			fmt.Println("OK (swapped)")
		case http.StatusConflict:
			fmt.Fprintln(os.Stderr, "compare failed")
			os.Exit(1)
		default:
			fail(code, body)
		}
	case "status":
		for _, p := range c.peers {
			body, code := c.doOnce(p, "GET", "/status", nil)
			fmt.Printf("%s -> [%d] %s\n", p, code, body)
		}
	default:
		usage()
	}
}

type client struct {
	peers    []string
	clientID string
	seq      uint64
	http     *http.Client
	deadline time.Time
}

// do issues a request against the cluster, rotating through peers, following
// leader redirects, and retrying transient 503s until the deadline. The same
// client id / sequence number is reused across retries so a write that actually
// committed is never applied twice.
func (c *client) do(method, path string, body io.Reader) (string, int) {
	var payload []byte
	if body != nil {
		payload, _ = io.ReadAll(body)
	}
	c.seq++

	backoff := 50 * time.Millisecond
	for time.Now().Before(c.deadline) {
		for _, base := range c.peers {
			var r io.Reader
			if payload != nil {
				r = strings.NewReader(string(payload))
			}
			respBody, code := c.doOnce(base, method, path, r)
			switch code {
			case http.StatusServiceUnavailable, -1:
				continue // dead/uncertain node or no leader; try the next peer
			default:
				return respBody, code
			}
		}
		time.Sleep(backoff)
		if backoff < time.Second {
			backoff *= 2
		}
	}
	return "timed out contacting cluster", -1
}

// doOnce performs a single HTTP attempt against one base URL. A transport error
// is reported as code -1 so callers can fail over. Redirects (to the leader)
// are followed automatically by http.Client, which re-sends the body.
func (c *client) doOnce(base, method, path string, body io.Reader) (string, int) {
	req, err := http.NewRequest(method, base+path, body)
	if err != nil {
		return err.Error(), -1
	}
	req.Header.Set("X-Client-Id", c.clientID)
	req.Header.Set("X-Seq", fmt.Sprintf("%d", c.seq))
	resp, err := c.http.Do(req)
	if err != nil {
		return err.Error(), -1
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return strings.TrimSpace(string(b)), resp.StatusCode
}

func newClientID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func requireArgs(args []string, n int) {
	if len(args) < n {
		usage()
	}
}

func expect(code, want int, okMsg string) {
	if code == want {
		fmt.Println(okMsg)
		return
	}
	fail(code, "")
}

func fail(code int, body string) {
	fmt.Fprintf(os.Stderr, "request failed [%d] %s\n", code, body)
	os.Exit(1)
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: raftctl -peers <urls> <get|put|del|cas|status> [args]
  get KEY
  put KEY VALUE
  del KEY
  cas KEY OLD NEW
  status`)
	os.Exit(2)
}
