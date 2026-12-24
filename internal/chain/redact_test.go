package chain

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	fakeKey  = "FAKEKEY0123456789abcdef"
	fakePath = "/v2/" + fakeKey + "?token=" + fakeKey
	refused  = "127.0.0.1:1"
)

func requireRedacted(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), fakeKey)
	assert.NotContains(t, err.Error(), "/v2/")
}

// upgrade turns r into a websocket connection and waits for the client's first
// message (the eth_subscribe request).
func upgrade(w http.ResponseWriter, r *http.Request) (net.Conn, *bufio.ReadWriter, bool) {
	sum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	conn, buf, err := w.(http.Hijacker).Hijack()
	if err != nil {
		return nil, nil, false
	}
	_, _ = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Accept: "+base64.StdEncoding.EncodeToString(sum[:])+"\r\n\r\n")
	_, err = buf.ReadByte()
	return conn, buf, err == nil
}

// wsServer upgrades to a WebSocket, answers one eth_subscribe, then drops the
// connection with a close reason that echoes the request path, key included.
func wsServer(t *testing.T) string {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, ok := upgrade(w, r)
		if !ok {
			return
		}
		defer conn.Close()
		frame := func(op byte, payload string) {
			_, _ = conn.Write(append([]byte{0x80 | op, byte(len(payload))}, payload...))
		}
		frame(1, `{"jsonrpc":"2.0","id":1,"result":"0x1"}`)
		time.Sleep(100 * time.Millisecond)
		frame(8, "\x03\xf0"+r.URL.Path) // 1008 policy violation
		time.Sleep(100 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http") + fakePath
}

func TestNew_RedactsURLInErrors(t *testing.T) {
	ws := wsServer(t)
	for name, urls := range map[string][2]string{
		"ws refused":             {"ws://user:" + fakeKey + "@" + refused + fakePath, "http://" + refused},
		"ws malformed":           {"wss://example.test/v2/" + fakeKey + "%zz", "http://" + refused},
		"ws no scheme":           {"example.test/v2/" + fakeKey, "http://" + refused},
		"http malformed":         {ws, "https://example.test/v2/" + fakeKey + "%zz"},
		"http no scheme":         {ws, "example.test/v2/" + fakeKey},
		"http userinfo and port": {ws, "https://u:" + fakeKey + "@example.test:port/v2/" + fakeKey},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := New(context.Background(), urls[0], urls[1])
			requireRedacted(t, err)
		})
	}
}

func TestClient_HTTPErrorsAreRedacted(t *testing.T) {
	c, err := New(context.Background(), wsServer(t), "http://"+refused+fakePath)
	require.NoError(t, err)
	defer c.Close()
	ctx := context.Background()

	for name, call := range map[string]func() error{
		"LatestBlock":   func() error { _, err := c.LatestBlock(ctx); return err },
		"BlockByNumber": func() error { _, err := c.BlockByNumber(ctx, 1); return err },
		"BlockByHash":   func() error { _, err := c.BlockByHash(ctx, "0x01"); return err },
		"Logs":          func() error { _, err := c.Logs(ctx, "0x01", "0x01"); return err },
		"BlockByTag":    func() error { _, err := c.BlockByTag(ctx, SafeTag); return err },
		"ChainID":       func() error { _, err := c.ChainID(ctx); return err },
	} {
		t.Run(name, func(t *testing.T) {
			err := call()
			requireRedacted(t, err)
			assert.Contains(t, err.Error(), "http://"+refused, "scheme and host stay, for debugging")
			var urlErr *url.Error
			assert.True(t, errors.As(err, &urlErr), "errors.As must reach the cause")
		})
	}
}

// A provider's error body can echo the request path without any scheme.
func TestClient_ResponseBodyEchoingThePathIsRedacted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unknown key "+r.URL.RequestURI(), http.StatusForbidden)
	}))
	defer srv.Close()
	c, err := New(context.Background(), wsServer(t), srv.URL+fakePath)
	require.NoError(t, err)
	defer c.Close()

	_, err = c.ChainID(context.Background())
	requireRedacted(t, err)
	var httpErr rpc.HTTPError
	assert.True(t, errors.As(err, &httpErr), "retry classification must still see the status")
}

func TestClient_SubscriptionErrorsAreRedacted(t *testing.T) {
	c, err := New(context.Background(), wsServer(t), "http://"+refused)
	require.NoError(t, err)
	defer c.Close()

	sub, err := c.SubscribeNewHeads(context.Background())
	require.NoError(t, err)
	select {
	case err := <-sub.Err():
		requireRedacted(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("subscription never failed")
	}

	_, err = c.SubscribeNewHeads(context.Background()) // on the now-dead connection
	require.Error(t, err)
	assert.NotContains(t, err.Error(), fakeKey)
}

// The websocket path is registered first and is a suffix of the HTTP path.
func TestClient_LongestPathIsRedactedFirst(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unknown key "+r.URL.Path, http.StatusForbidden)
	}))
	defer srv.Close()
	ws := strings.TrimSuffix(wsServer(t), fakePath) + "/v3/FAKE"
	c, err := New(context.Background(), ws, srv.URL+"/ws/v3/FAKE")
	require.NoError(t, err)
	defer c.Close()

	_, err = c.ChainID(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown key REDACTED")
}

func TestClient_BlockByTag_NullAnswerIsStillErrTagUnsupported(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ ID json.RawMessage }
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":null}`, req.ID)
	}))
	defer srv.Close()
	c, err := New(context.Background(), wsServer(t), srv.URL+fakePath)
	require.NoError(t, err)
	defer c.Close()

	_, err = c.BlockByTag(context.Background(), FinalizedTag)
	assert.ErrorIs(t, err, ErrTagUnsupported)
}
