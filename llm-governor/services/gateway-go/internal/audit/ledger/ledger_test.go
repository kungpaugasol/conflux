package ledger

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMerkleInclusionProofs(t *testing.T) {
	leaves := []string{
		LeafHash("tenant-a", strings.Repeat("a", 64)),
		LeafHash("tenant-b", strings.Repeat("b", 64)),
		LeafHash("tenant-c", strings.Repeat("c", 64)),
		LeafHash("tenant-d", strings.Repeat("d", 64)),
		LeafHash("tenant-e", strings.Repeat("e", 64)),
	}
	root, err := BuildMerkleRoot(leaves)
	if err != nil {
		t.Fatal(err)
	}
	for i, leaf := range leaves {
		proof, err := BuildMerkleProof(leaves, i)
		if err != nil {
			t.Fatal(err)
		}
		if proof.LeafHash != leaf {
			t.Fatalf("proof %d leaf hash mismatch", i)
		}
		if err := VerifyMerkleProof(root, proof); err != nil {
			t.Fatalf("proof %d verify: %v", i, err)
		}
		bad := proof
		bad.LeafHash = strings.Repeat("f", 64)
		if err := VerifyMerkleProof(root, bad); err == nil {
			t.Fatalf("forged proof %d passed", i)
		}
	}
}

func TestCheckpointSigningKeyRotationAndUnknownKey(t *testing.T) {
	oldSigner, err := GenerateSigner("key-old")
	if err != nil {
		t.Fatal(err)
	}
	newSigner, err := GenerateSigner("key-new")
	if err != nil {
		t.Fatal(err)
	}
	cpOld, err := SignCheckpoint(oldSigner, Checkpoint{
		TenantID: "tenant-a", Seq: 1, HeadHash: strings.Repeat("a", 64), Timestamp: time.Now(), Kind: KindPeriodic,
	})
	if err != nil {
		t.Fatal(err)
	}
	cpNew, err := SignCheckpoint(newSigner, Checkpoint{
		TenantID: "tenant-a", Seq: 2, HeadHash: strings.Repeat("b", 64), Timestamp: time.Now(), Kind: KindPeriodic,
	})
	if err != nil {
		t.Fatal(err)
	}
	keyring := NewKeyring()
	if err := keyring.AddSigner(oldSigner); err != nil {
		t.Fatal(err)
	}
	if err := keyring.AddSigner(newSigner); err != nil {
		t.Fatal(err)
	}
	if err := VerifyCheckpoint(keyring, cpOld); err != nil {
		t.Fatalf("old key checkpoint: %v", err)
	}
	if err := VerifyCheckpoint(keyring, cpNew); err != nil {
		t.Fatalf("new key checkpoint: %v", err)
	}
	onlyNew := NewKeyring()
	if err := onlyNew.AddSigner(newSigner); err != nil {
		t.Fatal(err)
	}
	if err := VerifyCheckpoint(onlyNew, cpOld); err == nil || !strings.Contains(err.Error(), "unknown key_id") {
		t.Fatalf("expected unknown key_id error, got %v", err)
	}
}

func TestAnchorSinksAndTamperDetection(t *testing.T) {
	signer, err := GenerateSigner("key-1")
	if err != nil {
		t.Fatal(err)
	}
	keyring := NewKeyring()
	if err := keyring.AddSigner(signer); err != nil {
		t.Fatal(err)
	}
	rec, err := SignAnchor(signer, AnchorRecord{
		AnchorSeq: 1, Timestamp: time.Now(), Root: strings.Repeat("a", 64), TenantCount: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	cp, err := SignCheckpoint(signer, Checkpoint{
		TenantID: "tenant-a", Seq: 5, HeadHash: strings.Repeat("b", 64), Timestamp: time.Now(), Kind: KindRetention,
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	filePath := filepath.Join(dir, "anchors.jsonl")
	fileSink, err := NewFileAnchorSink(filePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := fileSink.AppendAnchor(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	if err := fileSink.AppendRetentionCheckpoint(context.Background(), cp); err != nil {
		t.Fatal(err)
	}
	if err := fileSink.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := ParseAnchorFile(filePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(data.Anchors) != 1 || len(data.RetentionCheckpoints) != 1 {
		t.Fatalf("parsed anchor file = %+v", data)
	}
	if err := VerifyAnchorFile(data, keyring); err != nil {
		t.Fatalf("verify clean anchor file: %v", err)
	}
	raw, err := os.ReadFile(filePath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := bytes.Replace(raw, []byte(strings.Repeat("a", 64)), []byte(strings.Repeat("f", 64)), 1)
	tamperedPath := filepath.Join(dir, "tampered.jsonl")
	if err := os.WriteFile(tamperedPath, tampered, 0o644); err != nil {
		t.Fatal(err)
	}
	badData, err := ParseAnchorFile(tamperedPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyAnchorFile(badData, keyring); err == nil {
		t.Fatal("tampered anchor file passed signature verification")
	}

	var buf bytes.Buffer
	stdoutSink := NewWriterAnchorSink(&buf)
	if err := stdoutSink.AppendAnchor(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), `"anchor_seq":1`) {
		t.Fatalf("stdout anchor = %q", buf.String())
	}
}

func TestSignerFileRoundTrip(t *testing.T) {
	signer, err := GenerateSigner("")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "signing.key")
	if err := SaveSignerFile(path, signer); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadSignerFromFile(path, "")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.KeyID != signer.KeyID {
		t.Fatalf("key id = %q want %q", loaded.KeyID, signer.KeyID)
	}
	kr := NewKeyring()
	if err := kr.AddSigner(signer); err != nil {
		t.Fatal(err)
	}
	krPath := filepath.Join(t.TempDir(), "keyring.json")
	if err := SaveKeyring(krPath, kr); err != nil {
		t.Fatal(err)
	}
	loadedKR, err := LoadKeyring(krPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(loadedKR.KeyIDs()) != 1 || loadedKR.KeyIDs()[0] != signer.KeyID {
		t.Fatalf("loaded keyring ids = %v", loadedKR.KeyIDs())
	}
}
