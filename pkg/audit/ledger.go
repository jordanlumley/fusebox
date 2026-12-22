package audit

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// GenesisHash is the prev_hash of the first entry in a Fusebox audit ledger.
const GenesisHash = "0000000000000000000000000000000000000000000000000000000000000000"

// Entry represents a single tamper-evident hash-chained audit record.
type Entry struct {
	Seq       int64   `json:"seq"`
	Timestamp string  `json:"timestamp"`
	RunID     string  `json:"run_id,omitempty"`
	Tenant    string  `json:"tenant,omitempty"`
	Agent     string  `json:"agent,omitempty"`
	Kind      string  `json:"kind"`
	Action    string  `json:"action,omitempty"`
	Fuse      string  `json:"fuse,omitempty"`
	Rule      string  `json:"rule,omitempty"`
	ToolName  string  `json:"tool_name,omitempty"`
	Model     string  `json:"model,omitempty"`
	CostUSD   float64 `json:"cost_usd,omitempty"`
	Detail    string  `json:"detail,omitempty"`
	PrevHash  string  `json:"prev_hash"`
	EntryHash string  `json:"entry_hash"`
}

type hashPayload struct {
	Seq       int64   `json:"seq"`
	Timestamp string  `json:"timestamp"`
	RunID     string  `json:"run_id,omitempty"`
	Tenant    string  `json:"tenant,omitempty"`
	Agent     string  `json:"agent,omitempty"`
	Kind      string  `json:"kind"`
	Action    string  `json:"action,omitempty"`
	Fuse      string  `json:"fuse,omitempty"`
	Rule      string  `json:"rule,omitempty"`
	ToolName  string  `json:"tool_name,omitempty"`
	Model     string  `json:"model,omitempty"`
	CostUSD   float64 `json:"cost_usd,omitempty"`
	Detail    string  `json:"detail,omitempty"`
	PrevHash  string  `json:"prev_hash"`
}

// ComputeHash calculates sha256(prev_hash + canonical_json).
func ComputeHash(e Entry) string {
	p := hashPayload{
		Seq:       e.Seq,
		Timestamp: e.Timestamp,
		RunID:     e.RunID,
		Tenant:    e.Tenant,
		Agent:     e.Agent,
		Kind:      e.Kind,
		Action:    e.Action,
		Fuse:      e.Fuse,
		Rule:      e.Rule,
		ToolName:  e.ToolName,
		Model:     e.Model,
		CostUSD:   e.CostUSD,
		Detail:    e.Detail,
		PrevHash:  e.PrevHash,
	}
	canonical, _ := json.Marshal(p)
	h := sha256.New()
	h.Write([]byte(e.PrevHash))
	h.Write(canonical)
	return hex.EncodeToString(h.Sum(nil))
}

// Ledger maintains an in-memory and optional append-only JSONL SHA-256 hash chain.
type Ledger struct {
	mu       sync.RWMutex
	entries  []Entry
	headHash string
	filePath string
}

// NewLedger creates a new Ledger, loading and appending JSONL entries when filePath is set.
func NewLedger(filePath string) (*Ledger, error) {
	l := &Ledger{
		headHash: GenesisHash,
		filePath: strings.TrimSpace(filePath),
	}
	if l.filePath != "" {
		if err := l.loadFromDisk(); err != nil {
			return nil, err
		}
	}
	return l, nil
}

func (l *Ledger) loadFromDisk() error {
	f, err := os.Open(l.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("open audit ledger %s: %w", l.filePath, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var e Entry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			return fmt.Errorf("decode audit ledger line: %w", err)
		}
		l.entries = append(l.entries, e)
		l.headHash = e.EntryHash
	}
	return scanner.Err()
}

// Append adds a new entry to the hash chain and persists it if AUDIT_FILE is configured.
func (l *Ledger) Append(e Entry) (Entry, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	e.Seq = int64(len(l.entries) + 1)
	if e.Timestamp == "" {
		e.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	}
	e.PrevHash = l.headHash
	e.EntryHash = ComputeHash(e)

	if l.filePath != "" {
		if dir := filepath.Dir(l.filePath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return Entry{}, fmt.Errorf("mkdir audit dir: %w", err)
			}
		}
		f, err := os.OpenFile(l.filePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return Entry{}, fmt.Errorf("open audit file for append: %w", err)
		}
		raw, err := json.Marshal(e)
		if err != nil {
			f.Close()
			return Entry{}, err
		}
		_, writeErr := f.Write(append(raw, '\n'))
		closeErr := f.Close()
		if writeErr != nil {
			return Entry{}, writeErr
		}
		if closeErr != nil {
			return Entry{}, closeErr
		}
	}

	l.entries = append(l.entries, e)
	l.headHash = e.EntryHash
	return e, nil
}

// VerifyChain validates the entire hash chain from genesis to the current head.
func (l *Ledger) VerifyChain() (valid bool, count int, headHash string) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if len(l.entries) == 0 {
		return true, 0, GenesisHash
	}
	prev := GenesisHash
	for _, e := range l.entries {
		if e.PrevHash != prev {
			return false, len(l.entries), l.headHash
		}
		expected := ComputeHash(e)
		if e.EntryHash != expected {
			return false, len(l.entries), l.headHash
		}
		prev = e.EntryHash
	}
	return true, len(l.entries), prev
}

// Entries returns a shallow copy of all ledger entries.
func (l *Ledger) Entries() []Entry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]Entry, len(l.entries))
	copy(out, l.entries)
	return out
}

// EntriesForRun returns all ledger entries associated with a specific run ID.
func (l *Ledger) EntriesForRun(runID string) []Entry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var out []Entry
	for _, e := range l.entries {
		if e.RunID == runID {
			out = append(out, e)
		}
	}
	return out
}

// HeadHash returns the latest entry hash (or GenesisHash if empty).
func (l *Ledger) HeadHash() string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.headHash
}

// TamperEntryForTest mutates an entry in-memory at index idx for tamper-detection tests.
func (l *Ledger) TamperEntryForTest(idx int, detail string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if idx >= 0 && idx < len(l.entries) {
		l.entries[idx].Detail = detail
	}
}
