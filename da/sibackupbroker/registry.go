package sibackupbroker

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"

	"github.com/sentioxyz/da-store/da/internal/es256k"
)

// Registry answers the IndexerRegistry checks of D2 step 2 at the latest
// block of the network's L2. An error means the registry could not be read
// (CodeRegistryUnavailable), never a negative answer.
type Registry interface {
	IsActiveIndexer(ctx context.Context, indexerID uint64) (bool, error)
	IsIndexerSigner(ctx context.Context, indexerID uint64, signer string) (bool, error)
	// Ping reports whether the L2 RPC answers (readiness).
	Ping(ctx context.Context) error
}

// Function selectors of IIndexerRegistry (compute-network-contracts
// src/interfaces/IIndexerRegistry.sol).
var (
	selectorIsActiveIndexer = es256k.Keccak256([]byte("isActiveIndexer(uint256)"))[:4]
	selectorIsIndexerSigner = es256k.Keccak256([]byte("isIndexerSigner(uint256,address)"))[:4]
)

// AddressPattern is a lowercase 0x-prefixed Ethereum address.
var AddressPattern = regexp.MustCompile(`^0x[0-9a-f]{40}$`)

// RPCRegistry reads IndexerRegistry with eth_call over JSON-RPC.
type RPCRegistry struct {
	url     string
	address string
	client  *http.Client
	id      atomic.Uint64
}

// NewRPCRegistry returns a registry reader for the contract at address
// (0x + 40 hex, any case) through the JSON-RPC endpoint rpcURL.
func NewRPCRegistry(rpcURL, address string, client *http.Client) (*RPCRegistry, error) {
	address = strings.ToLower(address)
	if !AddressPattern.MatchString(address) {
		return nil, fmt.Errorf("sibackupbroker: registry address %q is not 0x + 40 hex", address)
	}
	if rpcURL == "" {
		return nil, errors.New("sibackupbroker: registry RPC URL is empty")
	}
	if client == nil {
		client = http.DefaultClient
	}
	return &RPCRegistry{url: rpcURL, address: address, client: client}, nil
}

// IsActiveIndexer calls isActiveIndexer(indexerID).
func (r *RPCRegistry) IsActiveIndexer(ctx context.Context, indexerID uint64) (bool, error) {
	return r.callBool(ctx, encodeCall(selectorIsActiveIndexer, uint256Word(indexerID)))
}

// IsIndexerSigner calls isIndexerSigner(indexerID, signer).
func (r *RPCRegistry) IsIndexerSigner(ctx context.Context, indexerID uint64, signer string) (bool, error) {
	word, err := addressWord(signer)
	if err != nil {
		return false, err
	}
	return r.callBool(ctx, encodeCall(selectorIsIndexerSigner, uint256Word(indexerID), word))
}

// Ping calls eth_blockNumber.
func (r *RPCRegistry) Ping(ctx context.Context) error {
	var result string
	if err := r.rpc(ctx, "eth_blockNumber", []any{}, &result); err != nil {
		return err
	}
	if !strings.HasPrefix(result, "0x") {
		return fmt.Errorf("eth_blockNumber: unexpected result %q", result)
	}
	return nil
}

func (r *RPCRegistry) callBool(ctx context.Context, data []byte) (bool, error) {
	call := map[string]string{"to": r.address, "data": "0x" + hex.EncodeToString(data)}
	var result string
	if err := r.rpc(ctx, "eth_call", []any{call, "latest"}, &result); err != nil {
		return false, err
	}
	return decodeBool(result)
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id"`
	Method  string `json:"method"`
	Params  []any  `json:"params"`
}

type rpcResponse struct {
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (r *RPCRegistry) rpc(ctx context.Context, method string, params []any, result any) error {
	body, err := json.Marshal(rpcRequest{JSONRPC: "2.0", ID: r.id.Add(1), Method: method, Params: params})
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, r.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := r.client.Do(request)
	if err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("%s: read response: %w", method, err)
	}
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d", method, response.StatusCode)
	}
	var decoded rpcResponse
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return fmt.Errorf("%s: decode response: %w", method, err)
	}
	if decoded.Error != nil {
		return fmt.Errorf("%s: RPC error %d: %s", method, decoded.Error.Code, decoded.Error.Message)
	}
	if len(decoded.Result) == 0 {
		return fmt.Errorf("%s: no result", method)
	}
	if err := json.Unmarshal(decoded.Result, result); err != nil {
		return fmt.Errorf("%s: decode result: %w", method, err)
	}
	return nil
}

func encodeCall(selector []byte, words ...[]byte) []byte {
	out := append([]byte(nil), selector...)
	for _, word := range words {
		out = append(out, word...)
	}
	return out
}

func uint256Word(value uint64) []byte {
	return new(big.Int).SetUint64(value).FillBytes(make([]byte, 32))
}

func addressWord(address string) ([]byte, error) {
	if !AddressPattern.MatchString(address) {
		return nil, fmt.Errorf("signer %q is not a lowercase 0x + 40 hex address", address)
	}
	raw, err := hex.DecodeString(address[2:])
	if err != nil {
		return nil, err
	}
	word := make([]byte, 32)
	copy(word[12:], raw)
	return word, nil
}

// decodeBool decodes an ABI-encoded bool return value. Anything else (an
// empty result from an address without code, a longer or non-canonical
// word) is an error, not false.
func decodeBool(result string) (bool, error) {
	raw, err := hex.DecodeString(strings.TrimPrefix(result, "0x"))
	if err != nil || !strings.HasPrefix(result, "0x") {
		return false, fmt.Errorf("eth_call: result %q is not hex", result)
	}
	if len(raw) != 32 {
		return false, fmt.Errorf("eth_call: result is %d bytes, want one 32-byte bool (is the registry address right?)", len(raw))
	}
	for _, b := range raw[:31] {
		if b != 0 {
			return false, errors.New("eth_call: result is not an ABI bool")
		}
	}
	switch raw[31] {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		return false, errors.New("eth_call: result is not an ABI bool")
	}
}
