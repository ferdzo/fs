package storage

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"fs/metrics"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/reedsolomon"
)

const (
	erasureBackendLabel   = "erasure"
	defaultRequestTimeout = 15 * time.Second
)

// ErasureConfig configures a multi-target Reed-Solomon ChunkStore.
// Callers may provide either local filesystem Paths (constructing
// LocalShardTarget instances) or explicit Targets (for remote HTTP peers or
// mixed local/remote deployments).
type ErasureConfig struct {
	Paths                []string
	Targets              []ShardTarget
	DataShards           int
	ParityShards         int
	ChunkSize            int
	AutoHeal             bool
	StrictWrite          bool
	RequestTimeout       time.Duration
	AllowDegradedStartup bool
}

// ErasureStore implements service.ChunkStore using Reed-Solomon (K data + M
// parity) shards striped deterministically across len(Targets) == K+M targets.
type ErasureStore struct {
	targets      []ShardTarget
	dataShards   int
	parityShards int
	totalShards  int
	chunkSize    int
	autoHeal     bool
	strictWrite  bool
	reqTimeout   time.Duration
	encoder      reedsolomon.Encoder
	autoHealSem  chan struct{}
}

// ChunkHealth summarizes the state of all K+M shards for one chunk.
type ChunkHealth struct {
	ChunkID       string `json:"chunkId"`
	Status        string `json:"status"` // healthy | degraded | unrecoverable | missing
	PresentShards []int  `json:"presentShards,omitempty"`
	MissingShards []int  `json:"missingShards,omitempty"`
	CorruptShards []int  `json:"corruptShards,omitempty"`
	ErrorShards   []int  `json:"errorShards,omitempty"`
}

// HealChunkResult reports the outcome of repairing one chunk's shards.
type HealChunkResult struct {
	ChunkID        string `json:"chunkId"`
	StatusBefore   string `json:"statusBefore"`
	StatusAfter    string `json:"statusAfter"`
	RepairedShards []int  `json:"repairedShards,omitempty"`
	FailedShards   []int  `json:"failedShards,omitempty"`
}

// ScrubReport summarizes a health check (and optional repair pass) across chunks.
type ScrubReport struct {
	DataShards         int           `json:"dataShards"`
	ParityShards       int           `json:"parityShards"`
	Paths              []string      `json:"paths"`
	CheckedChunks      int           `json:"checkedChunks"`
	HealthyChunks      int           `json:"healthyChunks"`
	DegradedChunks     int           `json:"degradedChunks"`
	HealedChunks       int           `json:"healedChunks"`
	UnrecoverableCount int           `json:"unrecoverableCount"`
	MissingCount       int           `json:"missingCount"`
	Issues             []ChunkHealth `json:"issues,omitempty"`
}

type shardStatus uint8

const (
	shardOK shardStatus = iota
	shardMissing
	shardCorrupt
	shardIOError
)

type shardReadResult struct {
	index  int
	status shardStatus
	header erasureShardHeader
	data   []byte
	err    error
}

// NewErasureStore initializes a multi-target Reed-Solomon ChunkStore.
// Up to ParityShards targets may be offline at startup unless StrictWrite is
// true. Existing slot mismatches (ErrSlotMismatch) always fail startup so
// swapped disks or peer URLs are caught immediately.
func NewErasureStore(cfg ErasureConfig) (*ErasureStore, error) {
	if cfg.DataShards < 1 || cfg.ParityShards < 1 || cfg.DataShards+cfg.ParityShards > 255 {
		return nil, fmt.Errorf("invalid erasure geometry K=%d M=%d (require K>=1, M>=1, K+M<=255)",
			cfg.DataShards, cfg.ParityShards)
	}
	if cfg.ChunkSize <= 0 || cfg.ChunkSize > maxChunkSize {
		return nil, fmt.Errorf("chunk size must be between 1 and %d bytes", maxChunkSize)
	}
	if len(cfg.Paths) > 0 && len(cfg.Targets) > 0 {
		return nil, errors.New("specify either erasure Paths or Targets, not both")
	}

	total := cfg.DataShards + cfg.ParityShards
	var targets []ShardTarget
	if len(cfg.Targets) > 0 {
		if len(cfg.Targets) != total {
			return nil, fmt.Errorf("erasure store requires %d targets (%d+%d), got %d",
				total, cfg.DataShards, cfg.ParityShards, len(cfg.Targets))
		}
		targets = make([]ShardTarget, total)
		seen := make(map[string]int, total)
		for i, t := range cfg.Targets {
			if t == nil {
				return nil, fmt.Errorf("erasure target %d is nil", i)
			}
			id := strings.TrimSpace(t.ID())
			if id == "" {
				return nil, fmt.Errorf("erasure target %d has empty ID", i)
			}
			if prev, dup := seen[id]; dup {
				return nil, fmt.Errorf("duplicate erasure target %q at slots %d and %d", id, prev, i)
			}
			seen[id] = i
			targets[i] = t
		}
	} else {
		if len(cfg.Paths) != total {
			return nil, fmt.Errorf("erasure store requires %d paths (%d+%d), got %d",
				total, cfg.DataShards, cfg.ParityShards, len(cfg.Paths))
		}
		targets = make([]ShardTarget, total)
		seen := make(map[string]int, total)
		for i, raw := range cfg.Paths {
			lt, err := NewLocalShardTarget(raw)
			if err != nil {
				return nil, fmt.Errorf("erasure path %d: %w", i, err)
			}
			if prev, dup := seen[lt.ID()]; dup {
				return nil, fmt.Errorf("duplicate erasure path %q at slots %d and %d", lt.ID(), prev, i)
			}
			seen[lt.ID()] = i
			targets[i] = lt
		}
	}

	enc, err := reedsolomon.New(cfg.DataShards, cfg.ParityShards)
	if err != nil {
		return nil, err
	}

	reqTimeout := cfg.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = defaultRequestTimeout
	}

	ctx, cancel := context.WithTimeout(context.Background(), reqTimeout)
	defer cancel()

	prepareErrs := make([]error, total)
	var wg sync.WaitGroup
	for slot, target := range targets {
		wg.Add(1)
		go func(idx int, tgt ShardTarget) {
			defer wg.Done()
			prepareErrs[idx] = tgt.PrepareSlot(ctx, idx, cfg.DataShards, cfg.ParityShards)
		}(slot, target)
	}
	wg.Wait()

	accessible := 0
	for slot, err := range prepareErrs {
		if err == nil {
			accessible++
			continue
		}
		if errors.Is(err, ErrSlotMismatch) {
			// Slot/geometry mismatches fail even in degraded mode to prevent silent swaps.
			return nil, err
		}
		if _, isLocal := targets[slot].(*LocalShardTarget); isLocal && cfg.AllowDegradedStartup {
			return nil, fmt.Errorf("local erasure target %d (%s) unavailable: %w", slot, targets[slot].ID(), err)
		}
		if cfg.StrictWrite && !cfg.AllowDegradedStartup {
			return nil, fmt.Errorf("erasure target %d (%s) unavailable: %w", slot, targets[slot].ID(), err)
		}
		slog.Warn("erasure_target_unavailable", "slot", slot, "target", targets[slot].ID(), "error", err)
	}

	if !cfg.AllowDegradedStartup {
		if cfg.StrictWrite && accessible < total {
			return nil, fmt.Errorf("strict erasure mode requires all %d targets accessible, only %d ready", total, accessible)
		}
		if accessible < cfg.DataShards {
			return nil, fmt.Errorf("erasure store requires at least %d accessible targets to operate, got %d", cfg.DataShards, accessible)
		}
	}

	return &ErasureStore{
		targets:      targets,
		dataShards:   cfg.DataShards,
		parityShards: cfg.ParityShards,
		totalShards:  total,
		chunkSize:    cfg.ChunkSize,
		autoHeal:     cfg.AutoHeal,
		strictWrite:  cfg.StrictWrite,
		reqTimeout:   reqTimeout,
		encoder:      enc,
		autoHealSem:  make(chan struct{}, 8),
	}, nil
}

func (es *ErasureStore) opContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), es.reqTimeout)
}

func (es *ErasureStore) IngestStreamWithSizes(stream io.Reader, onChunk func(chunkID string) error) ([]string, []int64, int64, string, error) {
	start := time.Now()
	fullFileHasher := md5.New()

	bufferSize := es.chunkSize
	if bufferSize > ingestInitialBufferSize {
		bufferSize = ingestInitialBufferSize
	}
	buffer := make([]byte, bufferSize)
	filled := 0

	var totalSize int64
	var chunkIDs []string
	var chunkSizes []int64
	success := false
	defer func() {
		metrics.Default.ObserveBlob("ingest_stream", time.Since(start), 0, success, erasureBackendLabel)
	}()

	emitChunk := func(chunkData []byte) error {
		size := int64(len(chunkData))
		totalSize += size
		fullFileHasher.Write(chunkData)

		chunkHash := sha256.Sum256(chunkData)
		chunkID := hex.EncodeToString(chunkHash[:])

		if onChunk != nil {
			if err := onChunk(chunkID); err != nil {
				return err
			}
		}

		if err := es.saveChunk(chunkID, chunkData); err != nil {
			return err
		}
		chunkIDs = append(chunkIDs, chunkID)
		chunkSizes = append(chunkSizes, size)
		return nil
	}

	for {
		bytesRead, err := io.ReadFull(stream, buffer[filled:])
		filled += bytesRead

		if err == nil {
			if len(buffer) == es.chunkSize {
				if err := emitChunk(buffer[:filled]); err != nil {
					return nil, nil, 0, "", err
				}
				filled = 0
				continue
			}
			grown := make([]byte, es.chunkSize)
			copy(grown, buffer[:filled])
			buffer = grown
			continue
		}
		if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
			if filled > 0 {
				if err := emitChunk(buffer[:filled]); err != nil {
					return nil, nil, 0, "", err
				}
			}
			break
		}
		return nil, nil, 0, "", err
	}

	etag := hex.EncodeToString(fullFileHasher.Sum(nil))
	success = true
	return chunkIDs, chunkSizes, totalSize, etag, nil
}

func (es *ErasureStore) encodeChunkShards(data []byte) ([][]byte, error) {
	if len(data) == 0 {
		shards := make([][]byte, es.totalShards)
		for i := range shards {
			shards[i] = []byte{}
		}
		return shards, nil
	}
	// Clip slice capacity so reedsolomon.Split cannot zero bytes beyond len(data)
	// inside the caller's reusable read buffer.
	clipped := data[:len(data):len(data)]
	shards, err := es.encoder.Split(clipped)
	if err != nil {
		return nil, err
	}
	if err := es.encoder.Encode(shards); err != nil {
		return nil, err
	}
	return shards, nil
}

func (es *ErasureStore) tailGrace() time.Duration {
	grace := min(75*time.Millisecond, es.reqTimeout/4)
	if grace < 5*time.Millisecond && es.reqTimeout >= 5*time.Millisecond {
		return 5 * time.Millisecond
	}
	if grace <= 0 {
		return es.reqTimeout
	}
	return grace
}

func (es *ErasureStore) saveChunk(chunkID string, data []byte) error {
	start := time.Now()
	success := false
	writtenBytes := int64(0)
	defer func() {
		metrics.Default.ObserveBlob("write_chunk", time.Since(start), writtenBytes, success, erasureBackendLabel)
	}()

	if !isValidChunkID(chunkID) {
		return fmt.Errorf("invalid chunk id: %q", chunkID)
	}

	shards, err := es.encodeChunkShards(data)
	if err != nil {
		return err
	}

	origSize := uint64(len(data))
	frames := make([][]byte, es.totalShards)
	for i := 0; i < es.totalShards; i++ {
		frames[i] = encodeShardFrame(es.dataShards, es.parityShards, i, origSize, shards[i])
	}

	writeCtx, writeCancel := es.opContext()

	type writeResult struct {
		idx int
		err error
	}
	doneCh := make(chan writeResult, es.totalShards)
	var remaining atomic.Int32
	remaining.Store(int32(es.totalShards))
	for i := 0; i < es.totalShards; i++ {
		go func(idx int, frame []byte) {
			err := es.targets[idx].PutShard(writeCtx, chunkID, idx, frame)
			if remaining.Add(-1) == 0 {
				writeCancel()
			}
			doneCh <- writeResult{
				idx: idx,
				err: err,
			}
		}(i, frames[i])
	}

	required := es.dataShards
	if es.strictWrite {
		required = es.totalShards
	}

	succeeded := 0
	completed := 0
	var firstErr error
	var tailCh <-chan time.Time
	var tailTimer *time.Timer
	defer func() {
		if tailTimer != nil {
			tailTimer.Stop()
		}
	}()

waitLoop:
	for completed < es.totalShards {
		select {
		case res := <-doneCh:
			completed++
			if res.err == nil {
				succeeded++
				if !es.strictWrite && succeeded >= required && tailTimer == nil && completed < es.totalShards {
					tailTimer = time.NewTimer(es.tailGrace())
					tailCh = tailTimer.C
				}
			} else if firstErr == nil {
				firstErr = res.err
			}
		case <-tailCh:
			// Quorum is durably written; return cleanly without cancelling
			// slower healthy in-flight parity/data writes still finishing under reqTimeout.
			break waitLoop
		}
	}

	if completed == es.totalShards {
		writeCancel()
	}
	if succeeded < required {
		writeCancel()
		return fmt.Errorf("erasure write quorum not met for chunk %s (%d/%d shards available, need %d): %w",
			chunkID, succeeded, es.totalShards, required, firstErr)
	}
	if firstErr != nil {
		slog.Warn("erasure_degraded_write",
			"chunk_id", chunkID,
			"available_shards", succeeded,
			"total_shards", es.totalShards,
			"in_flight", es.totalShards-completed,
			"error", firstErr,
		)
	} else if completed < es.totalShards {
		slog.Debug("erasure_write_tail_background",
			"chunk_id", chunkID,
			"acknowledged_shards", succeeded,
			"in_flight", es.totalShards-completed,
		)
	}
	writtenBytes = int64(len(data))
	success = true
	return nil
}

func (es *ErasureStore) AssembleStream(chunkIDs []string, w *io.PipeWriter) error {
	start := time.Now()
	success := false
	defer func() {
		metrics.Default.ObserveBlob("assemble_stream", time.Since(start), 0, success, erasureBackendLabel)
	}()

	for _, chunkID := range chunkIDs {
		data, err := es.GetBlob(chunkID)
		if err != nil {
			return err
		}
		if _, err := w.Write(data); err != nil {
			return err
		}
	}
	success = true
	return nil
}

func (es *ErasureStore) GetBlob(chunkID string) ([]byte, error) {
	start := time.Now()
	success := false
	var readBytes int64
	defer func() {
		metrics.Default.ObserveBlob("read_chunk", time.Since(start), readBytes, success, erasureBackendLabel)
	}()

	if !isValidChunkID(chunkID) {
		return nil, fmt.Errorf("invalid chunk id: %q", chunkID)
	}

	readCtx, readCancel := es.opContext()
	defer readCancel()

	results := make([]shardReadResult, es.totalShards)
	gotResult := make([]bool, es.totalShards)
	resCh := make(chan shardReadResult, es.totalShards)
	launched := 0
	received := 0
	parityLaunched := false
	parityFromHedge := false
	parityReceived := 0
	validCount := 0

	launchShard := func(idx int) {
		launched++
		go func() {
			resCh <- readAndVerifyShardFromTarget(readCtx, es.targets[idx], chunkID, idx, es.dataShards, es.parityShards)
		}()
	}

	for i := 0; i < es.dataShards; i++ {
		launchShard(i)
	}

	hedgeTimer := time.NewTimer(es.tailGrace())
	defer hedgeTimer.Stop()
	hedgeCh := hedgeTimer.C

	var tailTimer *time.Timer
	var tailCh <-chan time.Time
	defer func() {
		if tailTimer != nil {
			tailTimer.Stop()
		}
	}()

	launchParity := func(fromHedge bool) {
		if parityLaunched {
			return
		}
		parityLaunched = true
		parityFromHedge = fromHedge
		hedgeCh = nil
		hedgeTimer.Stop()
		for i := es.dataShards; i < es.totalShards; i++ {
			launchShard(i)
		}
	}

collectLoop:
	for received < launched {
		select {
		case res := <-resCh:
			received++
			gotResult[res.index] = true
			results[res.index] = res
			if res.index >= es.dataShards {
				parityReceived++
			}
			if res.status == shardOK {
				validCount++
			} else {
				launchParity(false)
			}
			if !parityLaunched && validCount == es.dataShards {
				continue
			}
			if parityLaunched && validCount >= es.dataShards {
				if !es.autoHeal || (parityFromHedge && parityReceived == es.parityShards) {
					readCancel()
					break collectLoop
				}
				if tailTimer == nil && received < launched {
					tailTimer = time.NewTimer(es.tailGrace())
					tailCh = tailTimer.C
				}
			}
		case <-hedgeCh:
			launchParity(true)
		case <-tailCh:
			readCancel()
			break collectLoop
		}
	}

	if !parityLaunched {
		if data, ok := es.tryAssembleDataFastPath(chunkID, results[:es.dataShards]); ok {
			readBytes = int64(len(data))
			success = true
			return data, nil
		}
		launchParity(false)
		for received < launched {
			res := <-resCh
			received++
			gotResult[res.index] = true
			results[res.index] = res
		}
	}

	for i := 0; i < es.totalShards; i++ {
		if !gotResult[i] {
			results[i] = shardReadResult{
				index:  i,
				status: shardIOError,
				err:    context.DeadlineExceeded,
			}
		}
	}

	plaintext, shards, origSize, err := reconstructChunkFromResults(es.encoder, es.dataShards, es.parityShards, chunkID, results)
	if err != nil {
		return nil, err
	}

	if es.autoHeal {
		es.autoHealDamagedShards(chunkID, origSize, shards, results)
	}

	readBytes = int64(len(plaintext))
	success = true
	return plaintext, nil
}

func (es *ErasureStore) readShardRange(ctx context.Context, chunkID string, startIdx, endIdx int, results []shardReadResult) {
	var wg sync.WaitGroup
	for i := startIdx; i < endIdx; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = readAndVerifyShardFromTarget(ctx, es.targets[idx], chunkID, idx, es.dataShards, es.parityShards)
		}(i)
	}
	wg.Wait()
}

func readAndVerifyShardFromTarget(ctx context.Context, target ShardTarget, chunkID string, expectedIdx, expectedK, expectedM int) shardReadResult {
	res := shardReadResult{index: expectedIdx}
	raw, err := target.GetShard(ctx, chunkID, expectedIdx)
	if err != nil {
		if errors.Is(err, ErrShardNotFound) {
			res.status = shardMissing
			res.err = err
			return res
		}
		res.status = shardIOError
		res.err = err
		return res
	}
	hdr, payload, err := decodeAndVerifyShardFrame(raw)
	if err != nil {
		res.status = shardCorrupt
		res.err = err
		return res
	}
	if int(hdr.DataShards) != expectedK || int(hdr.ParityShards) != expectedM || int(hdr.ShardIndex) != expectedIdx {
		res.status = shardCorrupt
		res.err = fmt.Errorf("%w: shard geometry/index mismatch (got idx=%d %d+%d, want idx=%d %d+%d)",
			ErrChunkIntegrity, hdr.ShardIndex, hdr.DataShards, hdr.ParityShards, expectedIdx, expectedK, expectedM)
		return res
	}
	res.status = shardOK
	res.header = hdr
	res.data = payload
	return res
}

func (es *ErasureStore) tryAssembleDataFastPath(chunkID string, dataResults []shardReadResult) ([]byte, bool) {
	if len(dataResults) != es.dataShards {
		return nil, false
	}
	var origSize uint64
	var payloadSize uint32
	for i, res := range dataResults {
		if res.status != shardOK {
			return nil, false
		}
		if i == 0 {
			origSize = res.header.OriginalChunkSize
			payloadSize = res.header.ShardPayloadSize
		} else if res.header.OriginalChunkSize != origSize || res.header.ShardPayloadSize != payloadSize {
			return nil, false
		}
	}
	plaintext := assembleDataShards(dataResults, origSize, es.dataShards)
	if err := verifyChunkData(chunkID, plaintext); err != nil {
		return nil, false
	}
	return plaintext, true
}

func assembleDataShards(dataResults []shardReadResult, origSize uint64, dataShards int) []byte {
	if origSize == 0 {
		return []byte{}
	}
	out := make([]byte, 0, int(origSize))
	remaining := int(origSize)
	for i := 0; i < dataShards && remaining > 0; i++ {
		take := len(dataResults[i].data)
		if take > remaining {
			take = remaining
		}
		out = append(out, dataResults[i].data[:take]...)
		remaining -= take
	}
	return out
}

type shardDims struct {
	origSize    uint64
	payloadSize uint32
}

func reconstructChunkFromResults(enc reedsolomon.Encoder, k, m int, chunkID string, results []shardReadResult) ([]byte, [][]byte, uint64, error) {
	total := k + m
	groups := make(map[shardDims][]shardReadResult)
	hasCorrupt := false
	hasIOErr := false
	var firstIOErr error

	for _, res := range results {
		switch res.status {
		case shardOK:
			dims := shardDims{origSize: res.header.OriginalChunkSize, payloadSize: res.header.ShardPayloadSize}
			groups[dims] = append(groups[dims], res)
		case shardCorrupt:
			hasCorrupt = true
		case shardIOError:
			hasIOErr = true
			if firstIOErr == nil {
				firstIOErr = res.err
			}
		}
	}

	var chosenDims shardDims
	var chosenShards []shardReadResult
	for dims, members := range groups {
		if len(members) >= k && len(members) > len(chosenShards) {
			chosenDims = dims
			chosenShards = members
		}
	}

	if len(chosenShards) < k {
		if hasCorrupt {
			return nil, nil, 0, fmt.Errorf("%w: chunk %s has insufficient valid shards (%d/%d needed)",
				ErrChunkIntegrity, chunkID, len(chosenShards), k)
		}
		if hasIOErr {
			return nil, nil, 0, fmt.Errorf("%w: chunk %s unavailable (%v)", ErrChunkMissing, chunkID, firstIOErr)
		}
		return nil, nil, 0, ErrChunkMissing
	}

	shards := make([][]byte, total)
	for _, res := range chosenShards {
		shards[res.index] = res.data
	}

	if err := enc.Reconstruct(shards); err != nil {
		return nil, nil, 0, fmt.Errorf("%w: reconstruct %s: %v", ErrChunkIntegrity, chunkID, err)
	}

	plaintext := make([]byte, 0, int(chosenDims.origSize))
	remaining := int(chosenDims.origSize)
	for i := 0; i < k && remaining > 0; i++ {
		take := len(shards[i])
		if take > remaining {
			take = remaining
		}
		plaintext = append(plaintext, shards[i][:take]...)
		remaining -= take
	}
	if err := verifyChunkData(chunkID, plaintext); err != nil {
		return nil, nil, 0, err
	}
	return plaintext, shards, chosenDims.origSize, nil
}

// autoHealDamagedShards repairs missing/corrupt shards synchronously (up to
// tailGrace) on reachable peers while dispatching repairs for unreachable/stalled
// peers asynchronously off the read path.
func (es *ErasureStore) autoHealDamagedShards(chunkID string, origSize uint64, shards [][]byte, results []shardReadResult) {
	type healTask struct {
		slot  int
		frame []byte
	}
	var syncTasks []healTask
	var asyncTasks []healTask

	for i := 0; i < es.totalShards; i++ {
		res := results[i]
		if res.status == shardOK && res.header.OriginalChunkSize == origSize {
			continue
		}
		task := healTask{
			slot:  i,
			frame: encodeShardFrame(es.dataShards, es.parityShards, i, origSize, shards[i]),
		}
		if res.status == shardIOError {
			asyncTasks = append(asyncTasks, task)
		} else {
			syncTasks = append(syncTasks, task)
		}
	}

	if len(syncTasks) > 0 {
		healCtx, healCancel := es.opContext()
		var remaining atomic.Int32
		remaining.Store(int32(len(syncTasks)))
		doneCh := make(chan struct{}, len(syncTasks))
		for _, t := range syncTasks {
			go func(task healTask) {
				if err := es.targets[task.slot].PutShard(healCtx, chunkID, task.slot, task.frame); err != nil {
					slog.Warn("erasure_auto_heal_failed", "chunk_id", chunkID, "slot", task.slot, "target", es.targets[task.slot].ID(), "error", err)
				}
				if remaining.Add(-1) == 0 {
					healCancel()
				}
				doneCh <- struct{}{}
			}(t)
		}

		tailTimer := time.NewTimer(es.tailGrace())
		defer tailTimer.Stop()
	syncLoop:
		for completed := 0; completed < len(syncTasks); {
			select {
			case <-doneCh:
				completed++
			case <-tailTimer.C:
				break syncLoop
			}
		}
	}

	if len(asyncTasks) > 0 {
		for _, t := range asyncTasks {
			select {
			case es.autoHealSem <- struct{}{}:
				go func(task healTask) {
					defer func() { <-es.autoHealSem }()
					bgCtx, bgCancel := es.opContext()
					defer bgCancel()
					if err := es.targets[task.slot].PutShard(bgCtx, chunkID, task.slot, task.frame); err != nil {
						slog.Warn("erasure_auto_heal_failed", "chunk_id", chunkID, "slot", task.slot, "target", es.targets[task.slot].ID(), "error", err)
					}
				}(t)
			default:
			}
		}
	}
}

func (es *ErasureStore) healDamagedShards(ctx context.Context, chunkID string, origSize uint64, shards [][]byte, results []shardReadResult) ([]int, []int) {
	var repaired []int
	var failed []int
	var mu sync.Mutex
	var wg sync.WaitGroup

	for i := 0; i < es.totalShards; i++ {
		res := results[i]
		if res.status == shardOK && res.header.OriginalChunkSize == origSize {
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			frame := encodeShardFrame(es.dataShards, es.parityShards, idx, origSize, shards[idx])
			err := es.targets[idx].PutShard(ctx, chunkID, idx, frame)
			mu.Lock()
			if err != nil {
				failed = append(failed, idx)
				slog.Warn("erasure_auto_heal_failed", "chunk_id", chunkID, "slot", idx, "target", es.targets[idx].ID(), "error", err)
			} else {
				repaired = append(repaired, idx)
			}
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	sort.Ints(repaired)
	sort.Ints(failed)
	return repaired, failed
}

func (es *ErasureStore) DeleteBlob(chunkID string) error {
	if !isValidChunkID(chunkID) {
		return fmt.Errorf("invalid chunk id: %q", chunkID)
	}
	ctx, cancel := es.opContext()
	defer cancel()

	errs := make([]error, es.totalShards)
	var wg sync.WaitGroup
	for i, target := range es.targets {
		wg.Add(1)
		go func(idx int, tgt ShardTarget) {
			defer wg.Done()
			errs[idx] = tgt.DeleteShard(ctx, chunkID, idx)
		}(i, target)
	}
	wg.Wait()
	return errors.Join(errs...)
}

// StatChunk returns the newest shard modification time and reports whether at
// least K shards exist on configured targets. Returns early as soon as K shards
// respond (or quorum becomes unreachable) so reads/ranges never block on stalled
// peers during preflight.
func (es *ErasureStore) StatChunk(chunkID string) (time.Time, bool) {
	if !isValidChunkID(chunkID) {
		return time.Time{}, false
	}
	ctx, cancel := es.opContext()
	defer cancel()

	type statResult struct {
		mod time.Time
		ok  bool
	}
	resCh := make(chan statResult, es.totalShards)
	for i, target := range es.targets {
		go func(idx int, tgt ShardTarget) {
			mt, ok, err := tgt.StatShard(ctx, chunkID, idx)
			if err != nil {
				resCh <- statResult{}
				return
			}
			resCh <- statResult{mod: mt, ok: ok}
		}(i, target)
	}

	found := 0
	var newest time.Time
	for remaining := es.totalShards; remaining > 0; remaining-- {
		r := <-resCh
		if r.ok {
			found++
			if r.mod.After(newest) {
				newest = r.mod
			}
			if found >= es.dataShards {
				cancel()
				return newest, true
			}
		} else if found+(remaining-1) < es.dataShards {
			cancel()
			return newest, false
		}
	}
	return newest, found >= es.dataShards
}

// StatChunkForGC inspects all K+M targets for chunkID and distinguishes
// unreachable peers from confirmed missing shards so GC never clears queue
// entries during a peer outage or leaves < K orphaned shards behind.
func (es *ErasureStore) StatChunkForGC(chunkID string) (time.Time, bool, error) {
	if !isValidChunkID(chunkID) {
		return time.Time{}, false, nil
	}
	newest, found, errs := es.statChunkTargets(chunkID)
	if len(errs) > 0 {
		return newest, found > 0, errors.Join(errs...)
	}
	return newest, found > 0, nil
}

func (es *ErasureStore) statChunkTargets(chunkID string) (time.Time, int, []error) {
	ctx, cancel := es.opContext()
	defer cancel()

	type statResult struct {
		mod time.Time
		ok  bool
		err error
	}
	res := make([]statResult, es.totalShards)
	var wg sync.WaitGroup
	for i, target := range es.targets {
		wg.Add(1)
		go func(idx int, tgt ShardTarget) {
			defer wg.Done()
			mt, ok, err := tgt.StatShard(ctx, chunkID, idx)
			res[idx] = statResult{mod: mt, ok: ok, err: err}
		}(i, target)
	}
	wg.Wait()

	found := 0
	var newest time.Time
	var errs []error
	for _, r := range res {
		if r.err != nil {
			errs = append(errs, r.err)
			continue
		}
		if !r.ok {
			continue
		}
		found++
		if r.mod.After(newest) {
			newest = r.mod
		}
	}
	return newest, found, errs
}

func (es *ErasureStore) RemoveStaleTempFiles(olderThan time.Time) (int, error) {
	ctx, cancel := es.opContext()
	defer cancel()

	removed := 0
	var errs []error
	for _, target := range es.targets {
		n, err := target.RemoveStaleTempFiles(ctx, olderThan)
		removed += n
		if err != nil {
			errs = append(errs, err)
		}
	}
	return removed, errors.Join(errs...)
}

// ListChunks returns all unique chunk IDs that have at least one shard
// present on any configured target.
func (es *ErasureStore) ListChunks() ([]string, error) {
	ctx, cancel := es.opContext()
	defer cancel()

	seen := make(map[string]struct{})
	var errs []error
	for _, target := range es.targets {
		ids, err := target.ListChunks(ctx)
		if err != nil {
			errs = append(errs, err)
		}
		for _, id := range ids {
			seen[id] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return out, errors.Join(errs...)
}

func (es *ErasureStore) inspectChunkResults(ctx context.Context, chunkID string) (ChunkHealth, []shardReadResult, error) {
	if !isValidChunkID(chunkID) {
		return ChunkHealth{}, nil, fmt.Errorf("invalid chunk id: %q", chunkID)
	}
	results := make([]shardReadResult, es.totalShards)
	es.readShardRange(ctx, chunkID, 0, es.totalShards, results)

	health := ChunkHealth{ChunkID: chunkID}
	validCount := 0
	for i, res := range results {
		switch res.status {
		case shardOK:
			health.PresentShards = append(health.PresentShards, i)
			validCount++
		case shardMissing:
			health.MissingShards = append(health.MissingShards, i)
		case shardCorrupt:
			health.CorruptShards = append(health.CorruptShards, i)
		case shardIOError:
			health.ErrorShards = append(health.ErrorShards, i)
		}
	}

	switch {
	case validCount == 0 && len(health.CorruptShards) == 0 && len(health.ErrorShards) == 0:
		health.Status = "missing"
	case validCount == es.totalShards:
		health.Status = "healthy"
	case validCount >= es.dataShards:
		// Confirm the whole chunk reconstructs & matches chunkID SHA-256.
		if _, _, _, err := reconstructChunkFromResults(es.encoder, es.dataShards, es.parityShards, chunkID, results); err != nil {
			health.Status = "unrecoverable"
		} else {
			health.Status = "degraded"
		}
	default:
		health.Status = "unrecoverable"
	}
	return health, results, nil
}

// InspectChunk verifies all K+M shards for chunkID without modifying target state.
func (es *ErasureStore) InspectChunk(chunkID string) (ChunkHealth, error) {
	ctx, cancel := es.opContext()
	defer cancel()
	health, _, err := es.inspectChunkResults(ctx, chunkID)
	return health, err
}

// HealChunk reconstructs and rewrites any missing or corrupt shards for chunkID.
func (es *ErasureStore) HealChunk(chunkID string) (HealChunkResult, error) {
	inspectCtx, inspectCancel := es.opContext()
	health, results, err := es.inspectChunkResults(inspectCtx, chunkID)
	inspectCancel()
	if err != nil {
		return HealChunkResult{}, err
	}
	res := HealChunkResult{
		ChunkID:      chunkID,
		StatusBefore: health.Status,
		StatusAfter:  health.Status,
	}
	if health.Status == "healthy" {
		return res, nil
	}
	if health.Status != "degraded" {
		return res, fmt.Errorf("chunk %s is %s and cannot be healed", chunkID, health.Status)
	}

	_, shards, origSize, err := reconstructChunkFromResults(es.encoder, es.dataShards, es.parityShards, chunkID, results)
	if err != nil {
		return res, err
	}
	healCtx, healCancel := es.opContext()
	repaired, failed := es.healDamagedShards(healCtx, chunkID, origSize, shards, results)
	healCancel()
	res.RepairedShards = repaired
	res.FailedShards = failed

	verifyCtx, verifyCancel := es.opContext()
	afterHealth, _, err := es.inspectChunkResults(verifyCtx, chunkID)
	verifyCancel()
	if err == nil {
		res.StatusAfter = afterHealth.Status
	}
	if len(failed) > 0 {
		return res, fmt.Errorf("chunk %s repaired %d shard(s) but failed on slot(s) %v", chunkID, len(repaired), failed)
	}
	return res, nil
}

// LocalSlotHealStatus reports the outcome of checking and optionally repairing
// a single local shard slot.
type LocalSlotHealStatus string

const (
	LocalSlotHealthy       LocalSlotHealStatus = "healthy"
	LocalSlotHealed        LocalSlotHealStatus = "healed"
	LocalSlotUnrecoverable LocalSlotHealStatus = "unrecoverable"
)

// HealLocalSlot inspects only localSlot for chunkID (avoiding peer RPCs when
// the local shard is already intact). If missing or corrupt, it pulls shards
// from the remaining peer targets, reconstructs localSlot via Reed-Solomon,
// and writes the repaired shard frame to localSlot.
func (es *ErasureStore) HealLocalSlot(ctx context.Context, chunkID string, localSlot int, verifyLocal bool) (LocalSlotHealStatus, error) {
	if localSlot < 0 || localSlot >= es.totalShards {
		return "", fmt.Errorf("invalid local slot %d (total shards %d)", localSlot, es.totalShards)
	}
	if !isValidChunkID(chunkID) {
		return "", fmt.Errorf("invalid chunk ID %q", chunkID)
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = es.opContext()
		defer cancel()
	}

	// Fast local check: avoid any peer network traffic when local shard is healthy.
	localTarget := es.targets[localSlot]
	var localRes shardReadResult
	if verifyLocal {
		localRes = readAndVerifyShardFromTarget(ctx, localTarget, chunkID, localSlot, es.dataShards, es.parityShards)
		if localRes.status == shardOK {
			return LocalSlotHealthy, nil
		}
	} else {
		_, exists, err := localTarget.StatShard(ctx, chunkID, localSlot)
		if err == nil && exists {
			return LocalSlotHealthy, nil
		}
		if err != nil {
			localRes = shardReadResult{index: localSlot, status: shardIOError, err: err}
		} else {
			localRes = shardReadResult{index: localSlot, status: shardMissing, err: ErrShardNotFound}
		}
	}

	// Local shard is missing or corrupt: pull remaining slots from peers.
	results := make([]shardReadResult, es.totalShards)
	results[localSlot] = localRes
	var wg sync.WaitGroup
	for i := range es.totalShards {
		if i == localSlot {
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			readCtx, cancel := context.WithTimeout(ctx, es.reqTimeout)
			defer cancel()
			results[idx] = readAndVerifyShardFromTarget(readCtx, es.targets[idx], chunkID, idx, es.dataShards, es.parityShards)
		}(i)
	}
	wg.Wait()

	if ctx.Err() != nil {
		return "", ctx.Err()
	}

	_, shards, origSize, err := reconstructChunkFromResults(es.encoder, es.dataShards, es.parityShards, chunkID, results)
	if err != nil {
		return LocalSlotUnrecoverable, err
	}

	frame := encodeShardFrame(es.dataShards, es.parityShards, localSlot, origSize, shards[localSlot])
	writeCtx, cancel := context.WithTimeout(ctx, es.reqTimeout)
	defer cancel()
	if err := localTarget.PutShard(writeCtx, chunkID, localSlot, frame); err != nil {
		return "", fmt.Errorf("write healed local shard slot %d for %s: %w", localSlot, chunkID, err)
	}
	return LocalSlotHealed, nil
}

// ScrubAndHeal checks chunkIDs (or all discovered chunks when chunkIDs
// is nil/empty), optionally repairs degraded chunks, and returns a summary.
func (es *ErasureStore) ScrubAndHeal(repair bool, chunkIDs []string) (*ScrubReport, error) {
	var listErr error
	if len(chunkIDs) == 0 {
		chunkIDs, listErr = es.ListChunks()
	} else {
		dedup := make(map[string]struct{}, len(chunkIDs))
		unique := make([]string, 0, len(chunkIDs))
		for _, id := range chunkIDs {
			if _, ok := dedup[id]; ok {
				continue
			}
			dedup[id] = struct{}{}
			unique = append(unique, id)
		}
		sort.Strings(unique)
		chunkIDs = unique
	}

	targetIDs := make([]string, len(es.targets))
	for i, target := range es.targets {
		targetIDs[i] = target.ID()
	}

	report := &ScrubReport{
		DataShards:   es.dataShards,
		ParityShards: es.parityShards,
		Paths:        targetIDs,
	}
	for _, chunkID := range chunkIDs {
		ctx, cancel := es.opContext()
		health, results, err := es.inspectChunkResults(ctx, chunkID)
		if err != nil {
			cancel()
			return report, err
		}
		report.CheckedChunks++
		switch health.Status {
		case "healthy":
			report.HealthyChunks++
		case "degraded":
			report.DegradedChunks++
			if repair {
				_, shards, origSize, recErr := reconstructChunkFromResults(es.encoder, es.dataShards, es.parityShards, chunkID, results)
				if recErr == nil {
					_, failed := es.healDamagedShards(ctx, chunkID, origSize, shards, results)
					after, _, afterErr := es.inspectChunkResults(ctx, chunkID)
					if afterErr == nil && after.Status == "healthy" && len(failed) == 0 {
						report.HealedChunks++
						report.HealthyChunks++
						report.DegradedChunks--
						cancel()
						continue
					}
					if afterErr == nil {
						health = after
					}
				}
			}
			report.Issues = append(report.Issues, health)
		case "unrecoverable":
			report.UnrecoverableCount++
			report.Issues = append(report.Issues, health)
		case "missing":
			report.MissingCount++
			report.Issues = append(report.Issues, health)
		}
		cancel()
	}
	return report, listErr
}
