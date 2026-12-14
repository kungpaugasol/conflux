// Command auditverify verifies the tamper-evident audit ledger, checkpoint
// signatures, external anchors, and optionally replays routing decisions.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/integrity"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/ledger"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/persistence"
)

const defaultDSN = "postgres://conflux:conflux@127.0.0.1:5432/conflux?sslmode=disable"

func main() {
	os.Exit(run())
}

func run() int {
	var (
		dsn             = flag.String("dsn", "", "Postgres DSN (defaults to AUDIT_POSTGRES_DSN or SEMANTIC_POSTGRES_DSN)")
		tenant          = flag.String("tenant", "", "verify a single tenant")
		sinceCheckpoint = flag.Bool("since-checkpoint", false, "start verification from the latest signed checkpoint")
		anchorFile      = flag.String("anchor-file", "", "external anchor file to verify against")
		keyringPath     = flag.String("keyring", "", "Ed25519 public keyring file or directory (defaults to AUDIT_KEYRING_PATH)")
		replayDecisions = flag.Bool("replay-decisions", false, "replay recorded routing decisions")
		since           = flag.String("since", "", "replay events at or after RFC3339 timestamp")
		allowUnreplay   = flag.Bool("allow-unreplayable", false, "do not fail when replay events are unreplayable")
	)
	flag.Parse()

	dsnValue := strings.TrimSpace(*dsn)
	if dsnValue == "" {
		dsnValue = strings.TrimSpace(os.Getenv("AUDIT_POSTGRES_DSN"))
	}
	if dsnValue == "" {
		dsnValue = strings.TrimSpace(os.Getenv("SEMANTIC_POSTGRES_DSN"))
	}
	if dsnValue == "" {
		dsnValue = defaultDSN
	}
	store, err := persistence.NewPostgresStore(dsnValue)
	if err != nil {
		fmt.Fprintln(os.Stderr, "auditverify:", err)
		return 1
	}
	defer store.Close()
	ctx := context.Background()
	if err := store.Pool().Ping(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "auditverify: connect postgres:", err)
		return 1
	}

	if *replayDecisions {
		var sinceTime *time.Time
		if strings.TrimSpace(*since) != "" {
			t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(*since))
			if err != nil {
				t, err = time.Parse(time.RFC3339, strings.TrimSpace(*since))
			}
			if err != nil {
				fmt.Fprintf(os.Stderr, "auditverify: invalid --since %q: %v\n", *since, err)
				return 1
			}
			sinceTime = &t
		}
		report, err := integrity.ReplayDecisions(ctx, store, integrity.ReplayOptions{Tenant: *tenant, Since: sinceTime})
		if err != nil {
			fmt.Fprintln(os.Stderr, "auditverify: replay:", err)
			return 1
		}
		fmt.Printf("replay matched=%d mismatched=%d unreplayable=%d\n", report.Matched, report.Mismatched, report.Unreplayable)
		if report.FirstMismatch != "" {
			fmt.Printf("first_mismatch=%s\n", report.FirstMismatch)
		}
		if report.FirstUnreplay != "" {
			fmt.Printf("first_unreplayable=%s\n", report.FirstUnreplay)
		}
		if report.Mismatched > 0 || (report.Unreplayable > 0 && !*allowUnreplay) {
			return 1
		}
		return 0
	}

	anchorPath := strings.TrimSpace(*anchorFile)
	if anchorPath == "" {
		anchorPath = strings.TrimSpace(os.Getenv("ANCHOR_FILE_PATH"))
	}
	keyring, err := loadKeyring(strings.TrimSpace(*keyringPath))
	if err != nil {
		fmt.Fprintln(os.Stderr, "auditverify:", err)
		return 1
	}
	report, err := integrity.Verify(ctx, store, integrity.VerifyOptions{
		Tenant:          *tenant,
		SinceCheckpoint: *sinceCheckpoint,
		AnchorFile:      anchorPath,
		Keyring:         keyring,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "auditverify:", err)
		return 1
	}
	now := time.Now()
	for _, tr := range report.Tenants {
		status := "PASS"
		if !tr.Passed {
			status = "FAIL"
		}
		fmt.Printf("tenant=%s %s head_seq=%d entries=%d first_bad_seq=%d reason=%q\n",
			tr.Tenant, status, tr.HeadSeq, tr.Entries, tr.FirstBadSeq, tr.Reason)
		_ = store.RecordVerificationResult(ctx, tr.Tenant, tr.Passed, tr.FirstBadSeq, tr.Reason, now)
	}
	if report.AnchorError != "" {
		fmt.Printf("anchor FAIL reason=%q\n", report.AnchorError)
	}
	if !report.Passed {
		return 1
	}
	return 0
}

func loadKeyring(flagPath string) (*ledger.Keyring, error) {
	path := flagPath
	if path == "" {
		path = strings.TrimSpace(os.Getenv("AUDIT_KEYRING_PATH"))
	}
	if path != "" {
		return ledger.LoadKeyring(path)
	}
	keyring := ledger.NewKeyring()
	signingPath := strings.TrimSpace(os.Getenv("AUDIT_SIGNING_KEY_PATH"))
	if signingPath != "" {
		signer, err := ledger.LoadSignerFromFile(signingPath, "")
		if err != nil {
			return nil, err
		}
		if err := keyring.AddSigner(signer); err != nil {
			return nil, err
		}
	}
	return keyring, nil
}
