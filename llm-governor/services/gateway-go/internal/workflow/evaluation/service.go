package evaluation

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"
)

var ErrNotFound = errors.New("workflow evaluation not found")
var ErrTenantRequired = errors.New("workflow evaluation: tenant_id is required")

type Options struct {
	Now        func() time.Time
	Persistent PersistentStore
}

type Service struct {
	mu         sync.Mutex
	now        func() time.Time
	persistent PersistentStore
	records    map[string]Record
}

func NewService(opts Options) *Service {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Service{
		now:        now,
		persistent: opts.Persistent,
		records:    make(map[string]Record),
	}
}

func (s *Service) SetPersistentStore(store PersistentStore) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.persistent = store
	s.mu.Unlock()
}

func key(tenantID, evaluationID string) string {
	return tenantID + "\x00" + evaluationID
}

func cloneRecord(record Record) Record {
	out := record
	out.RegressionSignals = append([]string(nil), record.RegressionSignals...)
	out.EvidenceLinks = append([]string(nil), record.EvidenceLinks...)
	out.Evidence = append([]string(nil), record.Evidence...)
	out.Predicted = append([]byte(nil), record.Predicted...)
	out.Measured = append([]byte(nil), record.Measured...)
	out.PairedComparison = append([]byte(nil), record.PairedComparison...)
	out.Metadata = append([]byte(nil), record.Metadata...)
	out.Rollback = append([]byte(nil), record.Rollback...)
	return out
}

func (s *Service) Save(ctx context.Context, record Record) (Record, error) {
	if s == nil {
		return Record{}, errors.New("workflow evaluation service unavailable")
	}
	record.TenantID = strings.TrimSpace(record.TenantID)
	record.WorkflowID = strings.TrimSpace(record.WorkflowID)
	record.EvaluationID = strings.TrimSpace(record.EvaluationID)
	if record.TenantID == "" {
		return Record{}, ErrTenantRequired
	}
	now := s.now().UTC()
	if record.CreatedAt.IsZero() {
		record.CreatedAt = now
	}
	record.RegressionFlag = record.Regression
	record.Evidence = append([]string(nil), record.EvidenceLinks...)
	s.mu.Lock()
	s.records[key(record.TenantID, record.EvaluationID)] = cloneRecord(record)
	store := s.persistent
	s.mu.Unlock()
	if store != nil {
		if err := store.SaveEvaluationRecord(ctx, record); err != nil {
			return Record{}, err
		}
	}
	return cloneRecord(record), nil
}

func (s *Service) List(ctx context.Context, tenantID, workflowID, recommendationID string) ([]Record, error) {
	if s == nil {
		return nil, nil
	}
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return nil, ErrTenantRequired
	}
	workflowID = strings.TrimSpace(workflowID)
	recommendationID = strings.TrimSpace(recommendationID)
	merged := make(map[string]Record)
	s.mu.Lock()
	store := s.persistent
	for _, record := range s.records {
		if record.TenantID != tenantID || record.WorkflowID != workflowID {
			continue
		}
		if recommendationID != "" && record.RecommendationID != recommendationID {
			continue
		}
		merged[record.EvaluationID] = cloneRecord(record)
	}
	s.mu.Unlock()
	if store != nil {
		persisted, err := store.ListEvaluationRecords(ctx, tenantID, workflowID, recommendationID)
		if err != nil {
			return nil, err
		}
		for _, record := range persisted {
			if _, exists := merged[record.EvaluationID]; !exists {
				merged[record.EvaluationID] = cloneRecord(record)
			}
		}
	}
	out := make([]Record, 0, len(merged))
	for _, record := range merged {
		out = append(out, record)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].EvaluationID < out[j].EvaluationID
	})
	return out, nil
}
