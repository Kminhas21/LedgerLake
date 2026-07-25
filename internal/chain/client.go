// Package chain wraps the go-ethereum RPC client so the rest of this
// project never has to talk JSON-RPC directly. It knows how to fetch
// block headers and Uniswap V3 Swap event logs from a Base L2 node.
package chain

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

// Block is our own, minimal view of a chain block header. We keep hashes
// as hex strings (rather than go-ethereum's common.Hash) so this package's
// public API has no go-ethereum types leaking into callers like the
// ingestor or the Postgres writer.
type Block struct {
	Number     uint64
	Hash       string
	ParentHash string
	Timestamp  time.Time
}

// Log is our own view of a single Uniswap V3 Swap event log entry.
//
// Topics is fixed at 4 slots because that is the maximum an EVM log can
// have (1 event signature + up to 3 indexed arguments). The Swap event
// only uses topic[0] (the event signature hash) plus two indexed
// addresses (sender, recipient), so topics[3] is normally empty.
//
// Data holds the ABI-encoded non-indexed fields: amount0, amount1,
// sqrtPriceX96, liquidity, and tick. sqrtPriceX96 is the pool's price
// encoded as sqrt(price) * 2^96 — a fixed-point representation Uniswap
// V3 uses to keep price math precise without floating point. Decoding
// that payload is a later task's job; this package only fetches the raw
// bytes.
type Log struct {
	BlockNumber uint64
	BlockHash   string
	TxHash      string
	LogIndex    uint
	Address     string
	Topics      [4]string
	Data        []byte
}

// Client talks to a Base node over two transports:
//   - ws, a persistent WebSocket connection, needed later for subscribing
//     to new blocks/logs as they arrive (a plain HTTP request/response
//     cycle can't push events to us).
//   - http, a plain JSON-RPC-over-HTTP client, used for one-off request
//     calls like "give me block N" or "give me the logs between blocks
//     X and Y". HTTP is simpler and more widely supported by RPC
//     providers for this kind of call, so we use it even though we also
//     hold a WebSocket connection open.
type Client struct {
	ws   *rpc.Client
	http *ethclient.Client
}

// New connects to a Base node's WebSocket and HTTP RPC endpoints and
// returns a ready-to-use Client. Both URLs are required: an empty URL
// means the caller forgot to configure it, so we fail fast instead of
// silently limping along with half a client.
func New(ctx context.Context, wsURL, httpURL string) (*Client, error) {
	if wsURL == "" || httpURL == "" {
		return nil, fmt.Errorf("chain: empty RPC URL")
	}

	ws, err := rpc.DialWebsocket(ctx, wsURL, "")
	if err != nil {
		return nil, fmt.Errorf("chain: dial ws: %w", err)
	}

	httpClient, err := ethclient.DialContext(ctx, httpURL)
	if err != nil {
		ws.Close()
		return nil, fmt.Errorf("chain: dial http: %w", err)
	}

	return &Client{ws: ws, http: httpClient}, nil
}

// Close releases both underlying RPC connections. Safe to call once; not
// safe to call twice (matches the underlying go-ethereum clients).
func (c *Client) Close() {
	if c.ws != nil {
		c.ws.Close()
	}
	if c.http != nil {
		c.http.Close()
	}
}

// LatestBlock returns the chain's current head block.
func (c *Client) LatestBlock(ctx context.Context) (*Block, error) {
	h, err := c.http.HeaderByNumber(ctx, nil) // nil block number means "latest" in ethclient
	if err != nil {
		return nil, fmt.Errorf("chain: latest header: %w", err)
	}
	return headerToBlock(h)
}

// BlockByNumber returns the block header at height n.
func (c *Client) BlockByNumber(ctx context.Context, n uint64) (*Block, error) {
	h, err := c.http.HeaderByNumber(ctx, new(big.Int).SetUint64(n))
	if err != nil {
		return nil, fmt.Errorf("chain: block %d: %w", n, err)
	}
	return headerToBlock(h)
}

// Logs fetches Uniswap V3 Swap event logs emitted by the pool at addr
// between fromBlock and toBlock (both inclusive). It filters at the RPC
// level using SwapEventTopic so the node only returns Swap logs, not
// every event the pool contract emits.
//
// This uses ethclient's typed FilterLogs rather than hand-building the
// eth_getLogs JSON arguments: FilterLogs takes care of encoding block
// numbers, the address, and the topic filter correctly, which is easy to
// get subtly wrong by hand (e.g. block numbers must be hex-encoded
// strings, and topics is a nested array matching each topic position).
func (c *Client) Logs(ctx context.Context, fromBlock, toBlock uint64, addr string) ([]Log, error) {
	query := ethereum.FilterQuery{
		FromBlock: new(big.Int).SetUint64(fromBlock),
		ToBlock:   new(big.Int).SetUint64(toBlock),
		Addresses: []common.Address{common.HexToAddress(addr)},
		Topics:    [][]common.Hash{{common.HexToHash(SwapEventTopic)}},
	}

	raw, err := c.http.FilterLogs(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("chain: getLogs %d-%d: %w", fromBlock, toBlock, err)
	}

	out := make([]Log, 0, len(raw))
	for _, l := range raw {
		out = append(out, convertLog(l))
	}
	return out, nil
}

// SwapEventTopic is the keccak256 hash of the Uniswap V3 pool's Swap
// event signature:
//
//	Swap(address,address,int256,int256,uint160,uint128,int24)
//
// Every EVM log's first topic is this kind of signature hash, so
// filtering eth_getLogs on this fixed constant is how we ask the node
// for "only Swap events" instead of every log a pool contract emits.
// It never changes for a given event signature, so it's safe to hardcode.
var SwapEventTopic = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"

// headerToBlock converts a go-ethereum block header into our Block type.
func headerToBlock(h *types.Header) (*Block, error) {
	if h == nil {
		return nil, fmt.Errorf("chain: nil header")
	}
	return &Block{
		Number:     h.Number.Uint64(),
		Hash:       h.Hash().Hex(),
		ParentHash: h.ParentHash.Hex(),
		Timestamp:  time.Unix(int64(h.Time), 0),
	}, nil
}

// convertLog converts a go-ethereum log into our Log type. Topics shorter
// than 4 entries (the common case) leave the remaining slots as empty
// strings rather than panicking on an out-of-range index.
func convertLog(l types.Log) Log {
	var topics [4]string
	for i := 0; i < len(l.Topics) && i < len(topics); i++ {
		topics[i] = l.Topics[i].Hex()
	}
	return Log{
		BlockNumber: l.BlockNumber,
		BlockHash:   l.BlockHash.Hex(),
		TxHash:      l.TxHash.Hex(),
		LogIndex:    uint(l.Index),
		Address:     l.Address.Hex(),
		Topics:      topics,
		Data:        l.Data,
	}
}
