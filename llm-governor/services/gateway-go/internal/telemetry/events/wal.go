package events

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	walPrefix      = "wal-"
	walSuffix      = ".log"
	ackFileName    = "ack.offset"
	recordHeaderSz = 8
)

// ErrWALFull indicates the configured WAL byte bound has been reached.
var ErrWALFull = errors.New("events: wal max bytes reached")

// WALOptions configures the local segmented WAL.
type WALOptions struct {
	Dir          string
	MaxBytes     int64
	SegmentBytes int64
}

// WALRecord is one decoded WAL record.
type WALRecord struct {
	StartOffset uint64
	EndOffset   uint64
	EventID     string
	Payload     []byte
	Event       Event
}

type segmentInfo struct {
	base uint64
	path string
	size int64
}

// WAL is a local segmented write-ahead log with length-prefixed CRC32 records.
type WAL struct {
	mu           sync.Mutex
	dir          string
	maxBytes     int64
	segmentBytes int64
	file         *os.File
	activeBase   uint64
	activeSize   int64
	nextOffset   uint64
	totalBytes   int64
	closed       bool
	dirSynced    bool
}

// OpenWAL opens or creates a WAL directory and recovers any torn tail.
func OpenWAL(opts WALOptions) (*WAL, error) {
	if strings.TrimSpace(opts.Dir) == "" {
		return nil, fmt.Errorf("events: wal dir is required")
	}
	if opts.MaxBytes <= 0 {
		opts.MaxBytes = 256 << 20
	}
	if opts.SegmentBytes <= 0 {
		if opts.MaxBytes < 32<<20 {
			opts.SegmentBytes = opts.MaxBytes / 4
			if opts.SegmentBytes < 1 {
				opts.SegmentBytes = opts.MaxBytes
			}
		} else {
			opts.SegmentBytes = 8 << 20
		}
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("events: create wal dir: %w", err)
	}
	if _, err := TruncateTorn(opts.Dir); err != nil {
		return nil, err
	}
	segs, err := listSegments(opts.Dir)
	if err != nil {
		return nil, err
	}
	w := &WAL{
		dir:          opts.Dir,
		maxBytes:     opts.MaxBytes,
		segmentBytes: opts.SegmentBytes,
	}
	for _, seg := range segs {
		w.totalBytes += seg.size
		w.nextOffset = seg.base + uint64(seg.size)
		w.activeBase = seg.base
		w.activeSize = seg.size
	}
	if len(segs) > 0 {
		last := segs[len(segs)-1]
		f, err := os.OpenFile(last.path, os.O_RDWR|os.O_APPEND, 0o644)
		if err != nil {
			return nil, fmt.Errorf("events: open active wal segment: %w", err)
		}
		w.file = f
	}
	return w, nil
}

// Dir returns the WAL directory path.
func (w *WAL) Dir() string {
	if w == nil {
		return ""
	}
	return w.dir
}

// MaxBytes returns the configured WAL byte bound.
func (w *WAL) MaxBytes() int64 {
	if w == nil {
		return 0
	}
	return w.maxBytes
}

// Bytes returns the current total WAL bytes across segments.
func (w *WAL) Bytes() int64 {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.totalBytes
}

// AtLimit reports whether appending another payload would exceed the bound.
func (w *WAL) AtLimit() bool {
	if w == nil {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.totalBytes >= w.maxBytes
}

// AppendEvent encodes an event as JSON and appends it to the WAL.
func (w *WAL) AppendEvent(ev Event) (uint64, error) {
	payload, err := json.Marshal(ev)
	if err != nil {
		return 0, fmt.Errorf("events: encode wal event: %w", err)
	}
	return w.Append(payload)
}

// Append writes a length-prefixed CRC32-framed record and returns its end offset.
func (w *WAL) Append(payload []byte) (uint64, error) {
	if len(payload) == 0 {
		return 0, fmt.Errorf("events: empty wal payload")
	}
	frameSize := int64(recordHeaderSz + len(payload))
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, errors.New("events: wal closed")
	}
	if w.totalBytes+frameSize > w.maxBytes {
		return 0, ErrWALFull
	}
	if w.file != nil && w.activeSize > 0 && w.activeSize+frameSize > w.segmentBytes {
		if err := w.rotateLocked(); err != nil {
			return 0, err
		}
	}
	if w.file == nil {
		if err := w.openSegmentLocked(w.nextOffset); err != nil {
			return 0, err
		}
	}
	frame := make([]byte, frameSize)
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(payload))
	copy(frame[recordHeaderSz:], payload)
	n, err := w.file.Write(frame)
	if err != nil {
		return 0, fmt.Errorf("events: wal write: %w", err)
	}
	if n != len(frame) {
		return 0, fmt.Errorf("events: short wal write: %d/%d", n, len(frame))
	}
	w.activeSize += frameSize
	w.totalBytes += frameSize
	w.nextOffset += uint64(frameSize)
	w.dirSynced = false
	return w.nextOffset, nil
}

func (w *WAL) rotateLocked() error {
	if w.file != nil {
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("events: sync wal before rotate: %w", err)
		}
		if err := w.file.Close(); err != nil {
			return fmt.Errorf("events: close wal segment: %w", err)
		}
		w.file = nil
	}
	w.activeSize = 0
	if err := w.openSegmentLocked(w.nextOffset); err != nil {
		return err
	}
	return nil
}

func (w *WAL) openSegmentLocked(base uint64) error {
	path := filepath.Join(w.dir, segmentName(base))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("events: open wal segment: %w", err)
	}
	w.file = f
	w.activeBase = base
	w.activeSize = 0
	w.dirSynced = false
	_ = syncDir(w.dir)
	return nil
}

// Sync flushes and fsyncs the active WAL segment.
func (w *WAL) Sync() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.file == nil {
		return nil
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("events: sync wal: %w", err)
	}
	if !w.dirSynced {
		if err := syncDir(w.dir); err != nil {
			return err
		}
		w.dirSynced = true
	}
	return nil
}

// Close syncs and closes the WAL.
func (w *WAL) Close() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.file != nil {
		_ = w.file.Sync()
		err := w.file.Close()
		w.file = nil
		return err
	}
	return nil
}

// PruneBefore deletes fully-acked segments whose end offset is <= ackOffset.
// The currently active segment is never deleted.
func (w *WAL) PruneBefore(ackOffset uint64) error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	segs, err := listSegments(w.dir)
	if err != nil {
		return err
	}
	for _, seg := range segs {
		isActive := seg.base == w.activeBase && w.file != nil
		if isActive {
			if ackOffset < w.nextOffset {
				continue
			}
			if w.file != nil {
				_ = w.file.Sync()
				_ = w.file.Close()
				w.file = nil
			}
			w.activeSize = 0
			w.activeBase = w.nextOffset
		}
		if seg.base+uint64(seg.size) <= ackOffset {
			if err := os.Remove(seg.path); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("events: prune wal segment: %w", err)
			}
			if w.totalBytes >= seg.size {
				w.totalBytes -= seg.size
			} else {
				w.totalBytes = 0
			}
		}
	}
	return nil
}

// TruncateTorn scans WAL segments and truncates a torn or CRC-invalid tail.
// It returns the number of bytes removed.
func TruncateTorn(dir string) (int64, error) {
	segs, err := listSegments(dir)
	if err != nil {
		return 0, err
	}
	var removed int64
	for i := 0; i < len(segs); i++ {
		seg := segs[i]
		valid, err := scanSegmentFile(seg.path, seg.base, func(WALRecord) error { return nil })
		if err != nil {
			return removed, err
		}
		if valid < seg.size {
			removed += seg.size - valid
			if err := os.Truncate(seg.path, valid); err != nil {
				return removed, fmt.Errorf("events: truncate torn wal: %w", err)
			}
			for j := i + 1; j < len(segs); j++ {
				removed += segs[j].size
				if err := os.Remove(segs[j].path); err != nil && !os.IsNotExist(err) {
					return removed, fmt.Errorf("events: remove post-torn segment: %w", err)
				}
			}
			break
		}
	}
	return removed, nil
}

// ReadWALRecords scans records whose end offset is greater than fromOffset.
func ReadWALRecords(dir string, fromOffset uint64) ([]WALRecord, error) {
	segs, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	var out []WALRecord
	for _, seg := range segs {
		if seg.base+uint64(seg.size) <= fromOffset {
			continue
		}
		_, err := scanSegmentFile(seg.path, seg.base, func(rec WALRecord) error {
			if rec.EndOffset <= fromOffset {
				return nil
			}
			out = append(out, rec)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// scanSegmentFile invokes fn for each valid record in path and returns the
// length of the valid prefix. A torn or CRC-invalid record terminates the scan.
func scanSegmentFile(path string, base uint64, fn func(WALRecord) error) (int64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("events: read wal segment: %w", err)
	}
	var pos int64
	for pos < int64(len(data)) {
		start := pos
		if int64(len(data))-pos < recordHeaderSz {
			return start, nil
		}
		length := int64(binary.BigEndian.Uint32(data[pos : pos+4]))
		expectedCRC := binary.BigEndian.Uint32(data[pos+4 : pos+8])
		pos += recordHeaderSz
		if length <= 0 || length > int64(len(data))-pos {
			return start, nil
		}
		payload := data[pos : pos+length]
		if crc32.ChecksumIEEE(payload) != expectedCRC {
			return start, nil
		}
		pos += length
		rec := WALRecord{
			StartOffset: base + uint64(start),
			EndOffset:   base + uint64(pos),
			Payload:     append([]byte(nil), payload...),
		}
		var ev Event
		if err := json.Unmarshal(payload, &ev); err == nil {
			rec.Event = ev
			rec.EventID = ev.EventID
		}
		if err := fn(rec); err != nil {
			return start, err
		}
	}
	return pos, nil
}

// LoadAckOffset reads the persisted ack offset, defaulting to zero.
func LoadAckOffset(dir string) (uint64, error) {
	data, err := os.ReadFile(filepath.Join(dir, ackFileName))
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("events: read ack offset: %w", err)
	}
	raw := strings.TrimSpace(string(data))
	if raw == "" {
		return 0, nil
	}
	offset, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("events: parse ack offset: %w", err)
	}
	return offset, nil
}

// SaveAckOffset atomically persists the ack offset in dir.
func SaveAckOffset(dir string, offset uint64) error {
	tmp := filepath.Join(dir, ackFileName+".tmp")
	final := filepath.Join(dir, ackFileName)
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("events: create ack offset: %w", err)
	}
	if _, err := fmt.Fprintf(f, "%d\n", offset); err != nil {
		_ = f.Close()
		return fmt.Errorf("events: write ack offset: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("events: sync ack offset: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("events: close ack offset: %w", err)
	}
	if err := os.Rename(tmp, final); err != nil {
		return fmt.Errorf("events: rename ack offset: %w", err)
	}
	return syncDir(dir)
}

func listSegments(dir string) ([]segmentInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("events: list wal dir: %w", err)
	}
	segs := make([]segmentInfo, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, walPrefix) || !strings.HasSuffix(name, walSuffix) {
			continue
		}
		mid := strings.TrimSuffix(strings.TrimPrefix(name, walPrefix), walSuffix)
		base, err := strconv.ParseUint(mid, 10, 64)
		if err != nil {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, fmt.Errorf("events: stat wal segment: %w", err)
		}
		segs = append(segs, segmentInfo{base: base, path: filepath.Join(dir, name), size: info.Size()})
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].base < segs[j].base })
	return segs, nil
}

func segmentName(base uint64) string {
	return fmt.Sprintf("%s%020d%s", walPrefix, base, walSuffix)
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("events: open wal dir for sync: %w", err)
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return fmt.Errorf("events: sync wal dir: %w", err)
	}
	return nil
}
