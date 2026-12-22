package audit

import (
	"path/filepath"
	"testing"
)

func TestLedgerChainPersistenceAndTamperDetection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	l, err := NewLedger(path)
	if err != nil {
		t.Fatalf("NewLedger failed: %v", err)
	}

	e1, err := l.Append(Entry{RunID: "run-1", Tenant: "acme-corp", Kind: "llm_response", CostUSD: 0.012, Detail: "turn 1"})
	if err != nil {
		t.Fatalf("Append 1 failed: %v", err)
	}
	if e1.PrevHash != GenesisHash {
		t.Fatalf("expected genesis prev hash, got %s", e1.PrevHash)
	}

	e2, err := l.Append(Entry{RunID: "run-1", Tenant: "acme-corp", Kind: "fuse_trip", Fuse: "loop_detector", Detail: "tripped"})
	if err != nil {
		t.Fatalf("Append 2 failed: %v", err)
	}
	if e2.PrevHash != e1.EntryHash {
		t.Fatalf("expected prev_hash=%s, got %s", e1.EntryHash, e2.PrevHash)
	}

	valid, count, head := l.VerifyChain()
	if !valid || count != 2 || head != e2.EntryHash {
		t.Fatalf("expected valid chain with 2 entries, got valid=%v count=%d head=%s", valid, count, head)
	}

	reloaded, err := NewLedger(path)
	if err != nil {
		t.Fatalf("reload NewLedger failed: %v", err)
	}
	valid, count, head = reloaded.VerifyChain()
	if !valid || count != 2 || head != e2.EntryHash {
		t.Fatalf("reloaded chain verification failed: valid=%v count=%d", valid, count)
	}

	reloaded.TamperEntryForTest(0, "tampered detail")
	valid, _, _ = reloaded.VerifyChain()
	if valid {
		t.Fatalf("expected VerifyChain() to detect tampered entry, but returned valid=true")
	}
}
