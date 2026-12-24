// Package chain wraps the go-ethereum RPC client so the rest of this
// project never has to talk JSON-RPC directly. It knows how to fetch
// block headers and Uniswap V3 Swap event logs from a Base L2 node.
package chain

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"slices"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

// BaseMainnetChainID is Base L2's chain id. The ingestor checks this at
// startup (see Ingestor.verifyChainID) so a misconfigured RPC URL — e.g.
// pointed at a testnet, or an entirely different chain — fails loudly
// instead of quietly ingesting data that looks plausible but isn't Base.
const BaseMainnetChainID = 8453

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
	Removed     bool // the node reports the log as dropped by a reorg
}

// dialTimeout bounds New's websocket dial. A variable so tests can shorten it.
var dialTimeout = rpcAttemptTimeout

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

	// retry wraps every HTTP RPC call below in exponential backoff with
	// jitter, retrying only 429/5xx responses (see retry.go). It is the
	// fix for the 2026-08-12 production incident: without it, a rate-limited
	// provider was retried immediately on every new head -- about every two
	// seconds -- forever, which guarantees the limit never clears. It lives
	// here rather than in the ingestor's loop so every caller of this
	// client (backfill, the reorg detector's ancestor walk, the confidence
	// promoter) is covered by one implementation instead of each needing
	// its own retry logic layered on top. The zero value is safe -- see
	// retrier.effective -- so a *Client built without New (as
	// client_test.go's TestBlockByTag_RejectsUnknownTag does) still works.
	retry retrier

	// redact strips the RPC URLs' secrets from every error (see redact.go).
	redact redactor
}

// New connects to a Base node's WebSocket and HTTP RPC endpoints and
// returns a ready-to-use Client. Both URLs are required: an empty URL
// means the caller forgot to configure it, so we fail fast instead of
// silently limping along with half a client.
//
// Errors from New and from every Client method keep at most the scheme and host
// of an RPC URL, so they are safe to log.
func New(ctx context.Context, wsURL, httpURL string) (*Client, error) {
	if wsURL == "" || httpURL == "" {
		return nil, fmt.Errorf("chain: empty RPC URL")
	}

	var redact redactor
	for _, u := range []struct{ name, raw string }{{"ws", wsURL}, {"http", httpURL}} {
		// The parse error is dropped on purpose: it quotes pieces of the URL.
		if _, err := url.Parse(u.raw); err != nil {
			return nil, fmt.Errorf("chain: malformed %s URL", u.name)
		}
		redact.add(u.raw)
	}
	// Longest first across both URLs: a shorter part must not split a longer one.
	slices.SortFunc(redact, func(a, b string) int { return len(b) - len(a) })

	// The deadline covers the handshake only; the connection outlives dialCtx.
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	ws, err := rpc.DialWebsocket(dialCtx, wsURL, "")
	if err != nil {
		return nil, redact.wrap(fmt.Errorf("chain: dial ws: %w", err))
	}

	httpClient, err := ethclient.DialContext(ctx, httpURL)
	if err != nil {
		ws.Close()
		return nil, redact.wrap(fmt.Errorf("chain: dial http: %w", err))
	}

	return &Client{ws: ws, http: httpClient, retry: newRetrier(), redact: redact}, nil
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
	var h *types.Header
	err := c.retry.do(ctx, func(ctx context.Context) error {
		var err error
		h, err = c.http.HeaderByNumber(ctx, nil) // nil block number means "latest" in ethclient
		return err
	})
	if err != nil {
		return nil, c.redact.wrap(fmt.Errorf("chain: latest header: %w", err))
	}
	return headerToBlock(h)
}

// BlockByNumber returns the block header at height n.
func (c *Client) BlockByNumber(ctx context.Context, n uint64) (*Block, error) {
	var h *types.Header
	err := c.retry.do(ctx, func(ctx context.Context) error {
		var err error
		h, err = c.http.HeaderByNumber(ctx, new(big.Int).SetUint64(n))
		return err
	})
	if err != nil {
		return nil, c.redact.wrap(fmt.Errorf("chain: block %d: %w", n, err))
	}
	return headerToBlock(h)
}

// BlockByHash returns the block header with the given hash.
//
// Unlike BlockByNumber, this is a stable question: a height near the chain
// tip can point at a different block from one moment to the next, but a
// hash names exactly one block on exactly one fork. That is what makes it
// the right primitive for walking back through a reorg (see
// ReorgDetector.findCommonAncestor). A node that has never seen the fork
// we are asking about answers "not found" — a loud, honest failure —
// rather than handing back whatever it currently has at that height.
func (c *Client) BlockByHash(ctx context.Context, hash string) (*Block, error) {
	var h *types.Header
	err := c.retry.do(ctx, func(ctx context.Context) error {
		var err error
		h, err = c.http.HeaderByHash(ctx, common.HexToHash(hash))
		return err
	})
	if err != nil {
		return nil, c.redact.wrap(fmt.Errorf("chain: block %s: %w", hash, err))
	}
	return headerToBlock(h)
}

// Logs fetches Uniswap V3 Swap event logs emitted by the pool at addr in the
// block with hash blockHash. It filters at the RPC level using SwapEventTopic
// so the node only returns Swap logs, not every event the pool contract emits.
//
// The block is named by hash, not height (see BlockByHash): a backend that is
// lagging or on another fork answers "unknown block" instead of returning some
// other block's logs, or none.
//
// This uses ethclient's typed FilterLogs rather than hand-building the
// eth_getLogs JSON arguments: FilterLogs takes care of encoding the block
// hash, the address, and the topic filter correctly, which is easy to get
// subtly wrong by hand (e.g. topics is a nested array matching each topic
// position).
func (c *Client) Logs(ctx context.Context, blockHash, addr string) ([]Log, error) {
	hash := common.HexToHash(blockHash)
	query := ethereum.FilterQuery{
		BlockHash: &hash,
		Addresses: []common.Address{common.HexToAddress(addr)},
		Topics:    [][]common.Hash{{common.HexToHash(SwapEventTopic)}},
	}

	var raw []types.Log
	err := c.retry.do(ctx, func(ctx context.Context) error {
		var err error
		raw, err = c.http.FilterLogs(ctx, query)
		return err
	})
	if err != nil {
		return nil, c.redact.wrap(fmt.Errorf("chain: getLogs %s: %w", blockHash, err))
	}

	out := make([]Log, 0, len(raw))
	for _, l := range raw {
		out = append(out, convertLog(l))
	}
	return out, nil
}

// BlockTag names one of the two chain-finality tags this project's
// confidence-tier promoter (internal/chain/promote.go) uses, rather than an
// arbitrary eth_getBlockByNumber tag string. "latest"/"earliest"/"pending"
// have no promoter use here and are deliberately not modeled.
type BlockTag string

const (
	// SafeTag names the node's "safe" head: the block it considers
	// unlikely to be reorganized out, short of an unusual event.
	SafeTag BlockTag = "safe"
	// FinalizedTag names the node's "finalized" head: the block it
	// guarantees will never be reorganized out.
	FinalizedTag BlockTag = "finalized"
)

// ErrTagUnsupported is BlockByTag's answer when the connected node reports
// nothing for the requested tag — either because it does not implement the
// tag at all, or because the chain has not produced a block that tag names
// yet (e.g. very early in a fresh chain's life). Both cases mean the
// caller has no real watermark to act on.
//
// This project's confidence promoter treats that as fatal to the promotion
// pass, not as a signal to fall back to a confirmation-count heuristic —
// see promote.go's package doc comment for the reasoning. A distinct
// sentinel (rather than a generic wrapped error) is what lets that decision
// be made with errors.Is instead of by matching message text.
var ErrTagUnsupported = errors.New("chain: block tag unsupported by node, or chain has no block for it yet")

// blockTagNumbers maps BlockTag to go-ethereum's own special negative
// rpc.BlockNumber sentinels. Passing one of these through
// ethclient.Client.HeaderByNumber makes it request the literal JSON-RPC
// strings "safe"/"finalized" that eth_getBlockByNumber's spec defines (see
// ethclient's own toBlockNumArg) — reusing the exact request go-ethereum
// already knows how to build, rather than hand-rolling a raw JSON-RPC call
// through the client's underlying *rpc.Client.
var blockTagNumbers = map[BlockTag]int64{
	SafeTag:      int64(rpc.SafeBlockNumber),
	FinalizedTag: int64(rpc.FinalizedBlockNumber),
}

// BlockByTag returns the block currently named by tag ("safe" or
// "finalized") — the connected node's own statement about how far back it
// guarantees never to reorg. This is the primitive the confidence
// promoter is built on: it drives tier promotion from these tags rather
// than a hardcoded confirmation count, because the tags are the upstream's
// own watermark and a fixed N-block heuristic would be this codebase
// guessing at someone else's consensus.
//
// Base is an OP-Stack chain and both tags are documented as supported by
// op-geth/op-node. That has since been confirmed against a live Base
// mainnet node: one pass returned latest 49694169, safe 49694144 (25
// blocks behind) and finalized 49693581 (588 blocks behind) — both tags
// answered, and in the order this whole design depends on. What remains
// unexercised live is the failure branch below, which needs a node that
// lacks a tag. If a node does not support a tag, or has not
// produced a block for it yet, eth_getBlockByNumber answers with a null
// result; go-ethereum's HeaderByNumber turns that into ethereum.NotFound,
// which this method turns into ErrTagUnsupported. It deliberately does not
// catch that error and substitute any other value — see ErrTagUnsupported's
// doc comment.
func (c *Client) BlockByTag(ctx context.Context, tag BlockTag) (*Block, error) {
	num, ok := blockTagNumbers[tag]
	if !ok {
		return nil, fmt.Errorf("chain: block tag %q is not one of %q/%q", tag, SafeTag, FinalizedTag)
	}
	var h *types.Header
	err := c.retry.do(ctx, func(ctx context.Context) error {
		var err error
		h, err = c.http.HeaderByNumber(ctx, big.NewInt(num))
		return err
	})
	if err != nil {
		if errors.Is(err, ethereum.NotFound) {
			return nil, c.redact.wrap(fmt.Errorf("chain: tag %q: %w", tag, ErrTagUnsupported))
		}
		return nil, c.redact.wrap(fmt.Errorf("chain: block tag %q: %w", tag, err))
	}
	return headerToBlock(h)
}

// ChainID returns the chain id the connected node reports via eth_chainId.
// Every EVM chain has a distinct id (1 for Ethereum mainnet, 8453 for
// Base, etc.), so this is the standard way to confirm an RPC endpoint is
// actually the network the caller thinks it is.
func (c *Client) ChainID(ctx context.Context) (uint64, error) {
	var id *big.Int
	err := c.retry.do(ctx, func(ctx context.Context) error {
		var err error
		id, err = c.http.ChainID(ctx)
		return err
	})
	if err != nil {
		return 0, c.redact.wrap(fmt.Errorf("chain: chain id: %w", err))
	}
	return id.Uint64(), nil
}

// HeadSubscription streams newly mined block headers from a "newHeads"
// WebSocket subscription, already decoded into our own Block type so
// callers never need to import go-ethereum's types.Header.
//
// Blocks delivers one entry per new head. Err delivers at most one value —
// go-ethereum subscriptions send a single error (nil on a clean
// Unsubscribe, non-nil on a dropped connection) and then stop sending
// anything else — after which the subscription is dead and the caller
// must resubscribe to keep receiving new heads.
type HeadSubscription struct {
	Blocks <-chan *Block
	errCh  <-chan error
	raw    ethereum.Subscription
}

// Err returns the subscription's error channel. See HeadSubscription's
// doc comment for how it behaves.
func (s *HeadSubscription) Err() <-chan error { return s.errCh }

// Unsubscribe cancels the subscription and stops its background decode
// goroutine. Safe to call even on a HeadSubscription built by a test
// fake (raw may be nil there).
func (s *HeadSubscription) Unsubscribe() {
	if s.raw != nil {
		s.raw.Unsubscribe()
	}
}

// SubscribeNewHeads opens a newHeads subscription over the client's
// WebSocket connection. This has to go over ws rather than the plain HTTP
// client: HTTP is request/response only, so there is no way for the node
// to push new-block events to us as they happen — only a persistent
// connection like a WebSocket can do that.
func (c *Client) SubscribeNewHeads(ctx context.Context) (*HeadSubscription, error) {
	rawHeaders := make(chan *types.Header, 16)
	// The ws *rpc.Client has no ChainID/FilterLogs/etc. convenience
	// methods of its own; wrapping it in an ethclient.Client just for
	// this call reuses go-ethereum's tested SubscribeNewHead logic
	// instead of hand-building the "eth_subscribe"/"newHeads" RPC call.
	wsClient := ethclient.NewClient(c.ws)
	// The deadline covers the eth_subscribe call only, not the subscription.
	subCtx, cancel := context.WithTimeout(ctx, c.retry.effective().attemptTimeout)
	defer cancel()
	sub, err := wsClient.SubscribeNewHead(subCtx, rawHeaders)
	if err != nil {
		return nil, c.redact.wrap(fmt.Errorf("chain: subscribe newHeads: %w", err))
	}

	blocks := make(chan *Block, 16)
	errCh := make(chan error, 1)
	go func() {
		defer close(blocks)
		for {
			select {
			case <-ctx.Done():
				return
			case err := <-sub.Err():
				errCh <- c.redact.wrap(err)
				return
			case h := <-rawHeaders:
				b, err := headerToBlock(h)
				if err != nil {
					errCh <- c.redact.wrap(err)
					return
				}
				blocks <- b
			}
		}
	}()

	return &HeadSubscription{Blocks: blocks, errCh: errCh, raw: sub}, nil
}

// SwapEventTopic is the keccak256 hash of the Uniswap V3 pool's Swap
// event signature:
//
//	Swap(address,address,int256,int256,uint160,uint128,int24)
//
// Every EVM log's first topic is this kind of signature hash, so
// filtering eth_getLogs on this fixed constant is how we ask the node
// for "only Swap events" instead of every log a pool contract emits.
// It never changes for a given event signature, so it's safe to hardcode —
// and a const rather than a var precisely because of that: an exported
// mutable package-level string is reassignable from any package in the
// binary, and a filter topic silently pointed at some other event would
// make the indexer ingest nothing while reporting perfect health. The
// compiler enforces here what the comment above only asserts.
//
// Confirmed against a live Base log during the mainnet smoke run: this
// topic matched a real Swap emitted by the configured pool.
const SwapEventTopic = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"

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
		Removed:     l.Removed,
	}
}
