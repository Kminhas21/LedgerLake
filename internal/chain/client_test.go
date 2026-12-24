package chain

import (
	"context"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNew_RequiresURLs(t *testing.T) {
	_, err := New(context.Background(), "", "")
	assert.Error(t, err)
}

// TestNew_Succeeds exercises a real Base RPC endpoint. It is skipped unless
// TEST_BASE_WS_URL and TEST_BASE_HTTP_URL are set, so it never fails CI for
// lack of network access.
func TestNew_Succeeds(t *testing.T) {
	ws := os.Getenv("TEST_BASE_WS_URL")
	http := os.Getenv("TEST_BASE_HTTP_URL")
	if ws == "" || http == "" {
		t.Skip("TEST_BASE_WS_URL/TEST_BASE_HTTP_URL not set")
	}
	c, err := New(context.Background(), ws, http)
	require.NoError(t, err)
	require.NotNil(t, c)
	defer c.Close()

	b, err := c.LatestBlock(context.Background())
	require.NoError(t, err)
	assert.Greater(t, b.Number, uint64(0))
}

// TestHeaderToBlock verifies the pure conversion from a go-ethereum header
// to our own Block type, without needing any network connection.
func TestHeaderToBlock(t *testing.T) {
	parent := common.HexToHash("0xaaaa") // short hex is left-padded to a full 32-byte hash
	h := &types.Header{
		Number:     big.NewInt(12345),
		ParentHash: parent,
		Time:       1700000000,
	}

	b, err := headerToBlock(h)
	require.NoError(t, err)

	assert.Equal(t, uint64(12345), b.Number)
	assert.Equal(t, parent.Hex(), b.ParentHash)
	assert.Equal(t, h.Hash().Hex(), b.Hash)
	assert.Equal(t, time.Unix(1700000000, 0), b.Timestamp)
}

func TestHeaderToBlock_NilHeader(t *testing.T) {
	_, err := headerToBlock(nil)
	assert.Error(t, err)
}

// TestBlockByTag_RejectsUnknownTag exercises the one branch of BlockByTag
// that needs no live RPC connection at all: the map lookup that validates
// tag before ever touching c.http. A zero-value *Client is safe here
// specifically because that lookup runs first and returns before c.http
// (nil on a zero-value Client) is ever dereferenced — proven by this test
// not panicking. The safe/finalized round trip against a real node is
// covered by internal/chain/promote_test.go's fakes, and against a real
// Base node it is NOT verified anywhere in this repo (no RPC credentials
// in this environment — see the README's Limitations).
func TestBlockByTag_RejectsUnknownTag(t *testing.T) {
	c := &Client{}
	_, err := c.BlockByTag(context.Background(), BlockTag("bogus"))
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrTagUnsupported,
		"an unrecognized tag is a caller bug, distinct from a node that legitimately can't answer safe/finalized")
}

// TestConvertLog verifies the conversion from go-ethereum's types.Log into
// our own Log type, including the topic-padding behavior when an event has
// fewer than 4 topics (Swap has 1: the event signature hash; it has no
// further indexed arguments).
func TestConvertLog(t *testing.T) {
	topic0 := common.HexToHash(SwapEventTopic)
	l := types.Log{
		Address:     common.HexToAddress("0xd0b53d9277642d899df5c87a3966a349a798f224"),
		Topics:      []common.Hash{topic0},
		Data:        []byte{0x01, 0x02},
		BlockNumber: 999,
		TxHash:      common.HexToHash("0xbeef"),
		BlockHash:   common.HexToHash("0xfeed"),
		Index:       7,
	}

	out := convertLog(l)

	assert.Equal(t, uint64(999), out.BlockNumber)
	assert.Equal(t, l.BlockHash.Hex(), out.BlockHash)
	assert.Equal(t, l.TxHash.Hex(), out.TxHash)
	assert.Equal(t, uint(7), out.LogIndex)
	assert.Equal(t, l.Address.Hex(), out.Address)
	assert.Equal(t, topic0.Hex(), out.Topics[0])
	assert.Equal(t, "", out.Topics[1], "unset topics must stay empty, not panic")
	assert.Equal(t, []byte{0x01, 0x02}, out.Data)
}

// Logs must name the block by hash, not by height: a height can belong to
// another fork on the backend that answers. A node that does not know the hash
// answers with an error, which must not turn into an empty block.
func TestClient_Logs_QueriesByBlockHash(t *testing.T) {
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"unknown block"}}`)
	}))
	defer srv.Close()
	httpClient, err := ethclient.Dial(srv.URL)
	require.NoError(t, err)
	defer httpClient.Close()
	hash := common.HexToHash("0xfeed").Hex()

	logs, err := (&Client{http: httpClient}).Logs(context.Background(), hash, "0x01")

	require.ErrorContains(t, err, "unknown block")
	assert.Nil(t, logs)
	assert.Contains(t, string(body), `"blockHash":"`+hash+`"`)
	assert.NotContains(t, string(body), "fromBlock")
}

// silentWS upgrades to a WebSocket and reads forever. With answerSubscribe it
// confirms the first eth_subscribe and nothing after that.
func silentWS(t *testing.T, answerSubscribe bool) string {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, buf, ok := upgrade(w, r)
		if !ok {
			return
		}
		defer conn.Close()
		if answerSubscribe {
			const reply = `{"jsonrpc":"2.0","id":1,"result":"0x1"}`
			_, _ = conn.Write(append([]byte{0x81, byte(len(reply))}, reply...))
		}
		_, _ = io.Copy(io.Discard, buf)
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func TestClient_SubscribeNewHeads_IsBounded(t *testing.T) {
	c, err := New(context.Background(), silentWS(t, false), "http://"+refused)
	require.NoError(t, err)
	defer c.Close()
	c.retry.attemptTimeout = 100 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err = c.SubscribeNewHeads(ctx)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NoError(t, ctx.Err())
}

func TestNew_WebsocketDialIsBounded(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	defer func(d time.Duration) { dialTimeout = d }(dialTimeout)
	dialTimeout = 100 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err := New(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+fakePath, srv.URL)

	require.Error(t, err)
	assert.NoError(t, ctx.Err())
	requireRedacted(t, err)
}
