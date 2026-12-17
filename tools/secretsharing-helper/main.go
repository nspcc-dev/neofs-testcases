package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/encoding/address"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/actor"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/invoker"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/unwrap"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/wallet"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	"github.com/nspcc-dev/neofs-node/pkg/services/secretsharing"
)

var expiredRe = regexp.MustCompile(`share request expired: (\d+) of (\d+) valid shares`)

type cliOpts struct {
	rpcURL     string
	contract   string
	timeout    time.Duration
	walletPath string
	password   string
	addrStr    string
	group      string
	secretB64  string
	deadlineMs int64
	ttlMs      int64
	recordHex  string
	issuerStr  string
	reqIDHex   string
	size       int
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("subcommand required: dkg, committee, publish, recover, shares, authorize, request-share, prune-request")
	}
	cmd := args[0]
	var o cliOpts
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.StringVar(&o.rpcURL, "rpc", "", "FS-chain HTTP RPC endpoint")
	fs.StringVar(&o.contract, "contract", "", "secretsharing contract hash (LE hex)")
	fs.DurationVar(&o.timeout, "timeout", 90*time.Second, "command timeout")
	fs.StringVar(&o.walletPath, "wallet", "", "NEP-6 wallet path")
	fs.StringVar(&o.password, "password", "", "wallet password")
	fs.StringVar(&o.addrStr, "address", "", "optional account address in wallet")
	fs.StringVar(&o.group, "group", "", "NNS group domain")
	fs.StringVar(&o.secretB64, "secret-b64", "", "base64-encoded secret plaintext")
	fs.Int64Var(&o.deadlineMs, "deadline-ms", 0, "absolute record deadline in unix ms")
	fs.Int64Var(&o.ttlMs, "ttl-ms", 0, "relative record TTL from tip block timestamp in ms")
	fs.StringVar(&o.recordHex, "record-id", "", "16-byte record ID hex")
	fs.StringVar(&o.issuerStr, "issuer", "", "issuer Neo address or LE hash160")
	fs.StringVar(&o.reqIDHex, "request-id", "", "share request ID (LE hex)")
	fs.IntVar(&o.size, "size", 0, "committee size")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if o.rpcURL == "" || o.contract == "" {
		return errors.New("--rpc and --contract are required")
	}
	contractHash, err := util.Uint160DecodeStringLE(strings.TrimPrefix(o.contract, "0x"))
	if err != nil {
		return fmt.Errorf("parse --contract: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), o.timeout)
	defer cancel()

	if cmd == "recover" {
		return runRecover(ctx, o, contractHash)
	}
	client, err := rpcclient.New(ctx, o.rpcURL, rpcclient.Options{})
	if err != nil {
		return err
	}
	defer client.Close()
	reader := contractrpc.NewReader(invoker.New(client, nil), contractHash)

	switch cmd {
	case "dkg":
		return runDKG(reader)
	case "committee":
		return runCommittee(reader)
	case "publish":
		return runPublish(ctx, client, reader, o, contractHash)
	case "shares":
		return runShares(reader, o)
	case "authorize":
		return runAuthorize(ctx, client, o, contractHash)
	case "request-share":
		return runRequestShare(ctx, client, o, contractHash)
	case "prune-request":
		return runPruneRequest(ctx, client, o, contractHash)
	default:
		return fmt.Errorf("unknown subcommand %q", cmd)
	}
}

func runDKG(reader *contractrpc.ContractReader) error {
	state, err := reader.GetDKG()
	if err != nil {
		return err
	}
	members := make([]string, len(state.Members))
	for i, m := range state.Members {
		members[i] = address.Uint160ToString(m)
	}
	return writeJSON(map[string]any{
		"id":        state.ID.StringLE(),
		"phase":     state.Phase.Int64(),
		"deadline":  state.Deadline.Int64(),
		"submitted": state.Submitted.Uint64(),
		"members":   members,
	})
}

func runCommittee(reader *contractrpc.ContractReader) error {
	c, err := secretsharing.ReadActiveCommittee(reader)
	if err != nil {
		if _, ok := errors.AsType[unwrap.Exception](err); ok {
			return writeJSON(map[string]any{"active": false, "error": err.Error()})
		}
		return err
	}
	commitment := c.Commitment()
	return writeJSON(map[string]any{
		"active":         true,
		"epoch":          c.Epoch,
		"threshold":      c.Threshold,
		"size":           c.Size,
		"commitment":     hex.EncodeToString(commitment[:]),
		"public_key_b64": base64.StdEncoding.EncodeToString(c.PublicKey),
	})
}

func runPublish(ctx context.Context, client *rpcclient.Client, reader *contractrpc.ContractReader, o cliOpts, contractHash util.Uint160) error {
	if o.group == "" || o.secretB64 == "" {
		return errors.New("--group and --secret-b64 are required")
	}
	if (o.deadlineMs > 0) == (o.ttlMs > 0) {
		return errors.New("specify exactly one of --deadline-ms or --ttl-ms")
	}
	secret, err := base64.StdEncoding.DecodeString(o.secretB64)
	if err != nil {
		return fmt.Errorf("decode --secret-b64: %w", err)
	}
	acc, a, contract, err := newContractActor(client, o, contractHash)
	if err != nil {
		return err
	}
	c, err := secretsharing.ReadActiveCommittee(reader)
	if err != nil {
		return err
	}
	deadlineMs := o.deadlineMs
	if o.ttlMs > 0 {
		count, err := client.GetBlockCount()
		if err != nil {
			return err
		}
		header, err := client.GetBlockHeaderByIndex(count - 1)
		if err != nil {
			return err
		}
		deadlineMs = int64(header.Timestamp) + o.ttlMs
	}
	issuer := acc.ScriptHash()
	nonce, id := secretsharing.NewRecordID(issuer)
	key, ciphertext, err := secretsharing.Encrypt(id, secret)
	if err != nil {
		return err
	}
	capsule, err := secretsharing.MakeCapsule(c, id, key)
	if err != nil {
		return err
	}
	commitment := c.Commitment()
	txHash, vub, err := contract.CreateThreshold(nonce[:], issuer, o.group, big.NewInt(deadlineMs), ciphertext, capsule, commitment[:])
	if _, err := a.WaitSuccess(ctx, txHash, vub, err); err != nil {
		return fmt.Errorf("create threshold record: %w", err)
	}
	return writeJSON(map[string]any{
		"record_id":  hex.EncodeToString(id[:]),
		"issuer":     address.Uint160ToString(issuer),
		"group":      o.group,
		"deadline":   deadlineMs,
		"commitment": hex.EncodeToString(commitment[:]),
		"tx_hash":    txHash.StringLE(),
	})
}

func runRecover(ctx context.Context, o cliOpts, contractHash util.Uint160) error {
	recordID, err := parseRecordID(o.recordHex)
	if err != nil {
		return err
	}
	issuer, err := parseUint160(o.issuerStr)
	if err != nil {
		return fmt.Errorf("parse --issuer: %w", err)
	}
	acc, err := loadAccount(o.walletPath, o.password, o.addrStr)
	if err != nil {
		return err
	}
	ws, err := rpcclient.NewWS(ctx, wsEndpoint(o.rpcURL), rpcclient.WSOptions{})
	if err != nil {
		return err
	}
	defer ws.Close()
	if err := ws.Init(); err != nil {
		return err
	}
	genesis, err := ws.GetBlockHash(0)
	if err != nil {
		return err
	}
	reader := contractrpc.NewReader(invoker.New(ws, nil), contractHash)
	c, err := secretsharing.ReadActiveCommittee(reader)
	if err != nil {
		return err
	}
	rc, err := secretsharing.NewRecoveryClient(ws)
	if err != nil {
		return err
	}
	defer func() { _ = rc.UnsubscribeAll() }()

	startCount, err := ws.GetBlockCount()
	if err != nil {
		return err
	}
	plaintext, recoverErr := secretsharing.RecoverOnChain(
		ctx, rc, genesis, contractHash, c, recordID, &acc.PrivateKey().PrivateKey, issuer, o.group,
	)
	if errors.Is(recoverErr, secretsharing.ErrRecordAccessDenied) {
		return writeJSON(map[string]any{"status": "denied", "error": recoverErr.Error()})
	}
	out := map[string]any{}
	if recoverErr == nil {
		out["status"] = "recovered"
		out["plaintext_b64"] = base64.StdEncoding.EncodeToString(plaintext)
	} else if valid, threshold, ok := parseExpiredError(recoverErr); ok {
		out["status"] = "expired"
		out["error"] = recoverErr.Error()
		out["valid_shares"] = valid
		out["threshold"] = threshold
	} else {
		return recoverErr
	}

	endCount, err := ws.GetBlockCount()
	if err != nil {
		return err
	}
	reqID, reqDeadline, err := findShareRequest(&ws.Client, reader, startCount, endCount, acc.ScriptHash(), recordID)
	if err != nil {
		return err
	}
	rawCount, responders, err := readShares(reader, reqID, int(c.Size))
	if err != nil {
		return err
	}
	out["request_id"] = reqID.StringLE()
	out["request_deadline"] = reqDeadline
	out["raw_shares_count"] = rawCount
	out["responder_indices"] = responders
	return writeJSON(out)
}

func runShares(reader *contractrpc.ContractReader, o cliOpts) error {
	if o.size <= 0 {
		return errors.New("--size must be > 0")
	}
	reqID, err := util.Uint256DecodeStringLE(strings.TrimPrefix(o.reqIDHex, "0x"))
	if err != nil {
		return fmt.Errorf("parse --request-id: %w", err)
	}
	rawCount, responders, err := readShares(reader, reqID, o.size)
	if err != nil {
		return err
	}
	return writeJSON(map[string]any{
		"request_id":        reqID.StringLE(),
		"raw_shares_count":  rawCount,
		"responder_indices": responders,
	})
}

func runAuthorize(ctx context.Context, client *rpcclient.Client, o cliOpts, contractHash util.Uint160) error {
	recordID, err := parseRecordID(o.recordHex)
	if err != nil {
		return err
	}
	issuer, err := parseUint160(o.issuerStr)
	if err != nil {
		return fmt.Errorf("parse --issuer: %w", err)
	}
	acc, err := loadAccount(o.walletPath, o.password, o.addrStr)
	if err != nil {
		return err
	}
	err = secretsharing.AuthorizeOnChain(ctx, client, contractHash, recordID, acc.PrivateKey().PublicKey(), issuer, o.group)
	if err == nil {
		return writeJSON(map[string]any{"status": "authorized"})
	}
	if errors.Is(err, secretsharing.ErrRecordAccessDenied) {
		return writeJSON(map[string]any{"status": "denied", "error": err.Error()})
	}
	return err
}

func runRequestShare(ctx context.Context, client *rpcclient.Client, o cliOpts, contractHash util.Uint160) error {
	recordID, err := parseRecordID(o.recordHex)
	if err != nil {
		return err
	}
	acc, a, contract, err := newContractActor(client, o, contractHash)
	if err != nil {
		return err
	}
	pub := acc.PrivateKey().PublicKey()
	reqID, vub, err := contract.RequestShare(recordID[:], pub.GetScriptHash(), pub)
	if _, err := a.WaitSuccess(ctx, reqID, vub, err); err != nil {
		return err
	}
	return writeJSON(map[string]any{"request_id": reqID.StringLE()})
}

func runPruneRequest(ctx context.Context, client *rpcclient.Client, o cliOpts, contractHash util.Uint160) error {
	reqID, err := util.Uint256DecodeStringLE(strings.TrimPrefix(o.reqIDHex, "0x"))
	if err != nil {
		return fmt.Errorf("parse --request-id: %w", err)
	}
	_, a, contract, err := newContractActor(client, o, contractHash)
	if err != nil {
		return err
	}
	txHash, vub, err := contract.PruneShareRequest(reqID)
	if _, err := a.WaitSuccess(ctx, txHash, vub, err); err != nil {
		return fmt.Errorf("prune share request: %w", err)
	}
	return writeJSON(map[string]any{"tx_hash": txHash.StringLE()})
}

func newContractActor(client *rpcclient.Client, o cliOpts, contractHash util.Uint160) (*wallet.Account, *actor.Actor, *contractrpc.Contract, error) {
	acc, err := loadAccount(o.walletPath, o.password, o.addrStr)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := client.Init(); err != nil {
		return nil, nil, nil, err
	}
	a, err := actor.NewSimple(client, acc)
	if err != nil {
		return nil, nil, nil, err
	}
	return acc, a, contractrpc.New(a, contractHash), nil
}

func loadAccount(path, password, addrStr string) (*wallet.Account, error) {
	if path == "" {
		return nil, errors.New("--wallet is required")
	}
	w, err := wallet.NewWalletFromFile(path)
	if err != nil {
		return nil, fmt.Errorf("open wallet %s: %w", path, err)
	}
	if len(w.Accounts) == 0 {
		return nil, fmt.Errorf("wallet %s has no accounts", path)
	}
	var acc *wallet.Account
	if addrStr != "" {
		h, err := address.StringToUint160(addrStr)
		if err != nil {
			return nil, fmt.Errorf("parse --address: %w", err)
		}
		acc = w.GetAccount(h)
		if acc == nil {
			return nil, fmt.Errorf("address %s not found in wallet %s", addrStr, path)
		}
	} else {
		acc = w.Accounts[len(w.Accounts)-1]
	}
	if err := acc.Decrypt(password, w.Scrypt); err != nil {
		return nil, fmt.Errorf("decrypt wallet account: %w", err)
	}
	return acc, nil
}

func findShareRequest(
	client *rpcclient.Client,
	reader *contractrpc.ContractReader,
	startCount, endCount uint32,
	recipient util.Uint160,
	recordID secretsharing.ID,
) (util.Uint256, uint64, error) {
	for h := startCount; h < endCount; h++ {
		blk, err := client.GetBlockByIndex(h)
		if err != nil {
			return util.Uint256{}, 0, fmt.Errorf("get block %d: %w", h, err)
		}
		for _, tx := range blk.Transactions {
			if tx.Sender() != recipient {
				continue
			}
			req, err := reader.GetShareRequest(tx.Hash())
			if err != nil {
				continue
			}
			if bytes.Equal(req.RecordID, recordID[:]) {
				return tx.Hash(), req.Deadline.Uint64(), nil
			}
		}
	}
	return util.Uint256{}, 0, fmt.Errorf("share request tx not found in blocks [%d, %d)", startCount, endCount)
}

func readShares(reader *contractrpc.ContractReader, reqID util.Uint256, size int) (int, []int, error) {
	raw, err := reader.GetShares(reqID)
	if err != nil {
		return 0, nil, err
	}
	responders := make([]int, 0, size)
	for i := range size {
		has, err := reader.HasShare(reqID, big.NewInt(int64(i)))
		if err != nil {
			return 0, nil, err
		}
		if has {
			responders = append(responders, i)
		}
	}
	return len(raw), responders, nil
}

func parseExpiredError(err error) (int, int, bool) {
	if err == nil {
		return 0, 0, false
	}
	m := expiredRe.FindStringSubmatch(err.Error())
	if len(m) != 3 {
		return 0, 0, false
	}
	valid, err1 := strconv.Atoi(m[1])
	threshold, err2 := strconv.Atoi(m[2])
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return valid, threshold, true
}

func parseRecordID(hexStr string) (secretsharing.ID, error) {
	var id secretsharing.ID
	raw, err := hex.DecodeString(strings.TrimPrefix(hexStr, "0x"))
	if err != nil {
		return id, fmt.Errorf("decode --record-id: %w", err)
	}
	if len(raw) != len(id) {
		return id, fmt.Errorf("--record-id must be %d bytes, got %d", len(id), len(raw))
	}
	copy(id[:], raw)
	return id, nil
}

func parseUint160(s string) (util.Uint160, error) {
	if h, err := address.StringToUint160(s); err == nil {
		return h, nil
	}
	return util.Uint160DecodeStringLE(strings.TrimPrefix(s, "0x"))
}

func wsEndpoint(rpcURL string) string {
	u := strings.TrimRight(rpcURL, "/")
	switch {
	case strings.HasPrefix(u, "https://"):
		u = "wss://" + strings.TrimPrefix(u, "https://")
	case strings.HasPrefix(u, "http://"):
		u = "ws://" + strings.TrimPrefix(u, "http://")
	}
	if !strings.HasSuffix(u, "/ws") {
		u += "/ws"
	}
	return u
}

func writeJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}
