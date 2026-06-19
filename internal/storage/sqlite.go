package storage

import (
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"cnc-gcode-decompiler/internal/ast"

	_ "modernc.org/sqlite"
)

type WriteStats struct {
	Queued        uint64
	Inserted      uint64
	Flushed       uint64
	BusyRetries   uint64
	AvgBatchSize  float64
	PeakQueueLen  int
}

type nodeRingBuffer struct {
	buf     []*ast.Node
	cap     int
	mask    int
	r       int
	w       int
	full    bool
	mu      sync.Mutex
	notFull *sync.Cond
	notEmpty *sync.Cond
	closed  bool
}

func newNodeRingBuffer(capacity int) *nodeRingBuffer {
	if capacity <= 0 {
		capacity = 65536
	}
	c := 1
	for c < capacity {
		c <<= 1
	}
	rb := &nodeRingBuffer{
		buf:  make([]*ast.Node, c),
		cap:  c,
		mask: c - 1,
	}
	rb.notFull = sync.NewCond(&rb.mu)
	rb.notEmpty = sync.NewCond(&rb.mu)
	return rb
}

func (rb *nodeRingBuffer) Push(n *ast.Node) error {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	for rb.full && !rb.closed {
		rb.notFull.Wait()
	}
	if rb.closed {
		return errors.New("ring buffer is closed")
	}

	rb.buf[rb.w] = n
	rb.w = (rb.w + 1) & rb.mask
	if rb.w == rb.r {
		rb.full = true
	}
	rb.notEmpty.Signal()
	return nil
}

func (rb *nodeRingBuffer) PopBatch(dst []*ast.Node, max int, waitTimeout time.Duration) (int, bool) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	empty := rb.r == rb.w && !rb.full
	if empty && !rb.closed {
		if waitTimeout == 0 {
			return 0, true
		}
		timer := time.AfterFunc(waitTimeout, func() {
			rb.mu.Lock()
			rb.notEmpty.Broadcast()
			rb.mu.Unlock()
		})
		for empty && !rb.closed {
			rb.notEmpty.Wait()
			empty = rb.r == rb.w && !rb.full
			if !timer.Stop() {
				break
			}
		}
		timer.Stop()
	}

	empty = rb.r == rb.w && !rb.full
	if empty {
		return 0, rb.closed
	}

	n := 0
	if max > cap(dst) {
		max = cap(dst)
	}
	for n < max {
		if rb.r == rb.w && !rb.full {
			break
		}
		dst[n] = rb.buf[rb.r]
		rb.buf[rb.r] = nil
		rb.r = (rb.r + 1) & rb.mask
		rb.full = false
		n++
	}

	if n > 0 {
		rb.notFull.Broadcast()
	}
	return n, rb.closed && (rb.r == rb.w && !rb.full)
}

func (rb *nodeRingBuffer) Close() {
	rb.mu.Lock()
	rb.closed = true
	rb.notEmpty.Broadcast()
	rb.notFull.Broadcast()
	rb.mu.Unlock()
}

func (rb *nodeRingBuffer) Len() int {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if rb.full {
		return rb.cap
	}
	if rb.w >= rb.r {
		return rb.w - rb.r
	}
	return rb.cap - rb.r + rb.w
}

type SQLiteStore struct {
	db       *sql.DB
	path     string
	rb       *nodeRingBuffer
	batchBuf []*ast.Node

	started    atomic.Bool
	shutdownCh chan struct{}
	writerDone chan struct{}
	writeErr   atomic.Value

	stats   WriteStats
	totalBatchSum uint64
	statsMu sync.Mutex

	batchSize    int
	flushTimeout time.Duration
	peakQueueLen int
	peakMu       sync.Mutex
}

func NewSQLiteStore(dbPath string) (*SQLiteStore, error) {
	return NewSQLiteStoreWithConfig(dbPath, 0, 0, 0)
}

func NewSQLiteStoreWithConfig(dbPath string, batchSize int, ringCap int, flushTimeout time.Duration) (*SQLiteStore, error) {
	if batchSize <= 0 {
		batchSize = 8192
	}
	if ringCap <= 0 {
		ringCap = 65536
	}
	if flushTimeout <= 0 {
		flushTimeout = 200 * time.Millisecond
	}

	db, err := sql.Open("sqlite", dbPath+
		"?_pragma=journal_mode(WAL)"+
		"&_pragma=synchronous(NORMAL)"+
		"&_pragma=busy_timeout(30000)"+
		"&_pragma=cache_size(-64000)"+
		"&_pragma=temp_store(MEMORY)"+
		"&_pragma=mmap_size(1073741824)")
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)

	store := &SQLiteStore{
		db:           db,
		path:         dbPath,
		rb:           newNodeRingBuffer(ringCap),
		batchBuf:     make([]*ast.Node, batchSize),
		shutdownCh:   make(chan struct{}),
		writerDone:   make(chan struct{}),
		batchSize:    batchSize,
		flushTimeout: flushTimeout,
	}

	if err := store.initSchema(); err != nil {
		db.Close()
		return nil, err
	}

	if err := store.startWriter(); err != nil {
		db.Close()
		return nil, err
	}

	return store, nil
}

func (s *SQLiteStore) initSchema() error {
	schema := `
	CREATE TABLE IF NOT EXISTS gcode_nodes (
		id INTEGER PRIMARY KEY,
		line_number INTEGER NOT NULL,
		motion_type TEXT NOT NULL,
		pose_x REAL,
		pose_y REAL,
		pose_z REAL,
		pose_a REAL,
		pose_b REAL,
		pose_c REAL,
		arc_i REAL,
		arc_j REAL,
		arc_k REAL,
		arc_r REAL,
		feed_rate REAL,
		tool_id INTEGER,
		spindle_speed REAL,
		coolant TEXT,
		comment TEXT,
		raw_line TEXT,
		timestamp TEXT,
		chunk_index INTEGER
	);

	CREATE INDEX IF NOT EXISTS idx_motion_type ON gcode_nodes(motion_type);
	CREATE INDEX IF NOT EXISTS idx_line_number ON gcode_nodes(line_number);
	CREATE INDEX IF NOT EXISTS idx_tool_id ON gcode_nodes(tool_id);

	CREATE TABLE IF NOT EXISTS program_info (
		key TEXT PRIMARY KEY,
		value TEXT
	);
	`
	var err error
	for retries := 0; retries < 5; retries++ {
		_, err = s.db.Exec(schema)
		if err == nil {
			return nil
		}
		if !isBusyError(err) {
			return err
		}
		s.statsMu.Lock()
		s.stats.BusyRetries++
		s.statsMu.Unlock()
		time.Sleep(time.Duration(retries+1) * 50 * time.Millisecond)
	}
	return fmt.Errorf("init schema failed after retries: %w", err)
}

func isBusyError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return containsAny(msg, []string{"BUSY", "locked", "is locked"})
}

func containsAny(s string, substrs []string) bool {
	for _, sub := range substrs {
		if len(sub) <= len(s) {
			for i := 0; i+len(sub) <= len(s); i++ {
				match := true
				for j := 0; j < len(sub); j++ {
					a := s[i+j]
					b := sub[j]
					if a >= 'A' && a <= 'Z' {
						a += 32
					}
					if b >= 'A' && b <= 'Z' {
						b += 32
					}
					if a != b {
						match = false
						break
					}
				}
				if match {
					return true
				}
			}
		}
	}
	return false
}

func (s *SQLiteStore) startWriter() error {
	if !s.started.CompareAndSwap(false, true) {
		return errors.New("writer already started")
	}
	go s.writerLoop()
	return nil
}

func (s *SQLiteStore) writerLoop() {
	defer close(s.writerDone)

	const insertSQL = `
		INSERT INTO gcode_nodes (
			id, line_number, motion_type,
			pose_x, pose_y, pose_z, pose_a, pose_b, pose_c,
			arc_i, arc_j, arc_k, arc_r,
			feed_rate, tool_id, spindle_speed, coolant,
			comment, raw_line, timestamp, chunk_index
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`

	beginTx := func() (*sql.Tx, *sql.Stmt, error) {
		for retries := 0; retries < 10; retries++ {
			tx, err := s.db.Begin()
			if err != nil {
				if isBusyError(err) {
					s.statsMu.Lock()
					s.stats.BusyRetries++
					s.statsMu.Unlock()
					time.Sleep(time.Duration(retries+1) * 50 * time.Millisecond)
					continue
				}
				return nil, nil, err
			}
			stmt, err := tx.Prepare(insertSQL)
			if err != nil {
				tx.Rollback()
				if isBusyError(err) {
					s.statsMu.Lock()
					s.stats.BusyRetries++
					s.statsMu.Unlock()
					time.Sleep(time.Duration(retries+1) * 50 * time.Millisecond)
					continue
				}
				return nil, nil, err
			}
			return tx, stmt, nil
		}
		return nil, nil, errors.New("failed to begin transaction after retries")
	}

	commitTx := func(tx *sql.Tx, stmt *sql.Stmt, n int) error {
		if stmt != nil {
			stmt.Close()
		}
		for retries := 0; retries < 10; retries++ {
			err := tx.Commit()
			if err == nil {
				s.statsMu.Lock()
				s.stats.Flushed++
				if n > 0 {
					s.totalBatchSum += uint64(n)
					s.stats.AvgBatchSize = float64(s.totalBatchSum) / float64(s.stats.Flushed)
				}
				s.statsMu.Unlock()
				return nil
			}
			if isBusyError(err) {
				s.statsMu.Lock()
				s.stats.BusyRetries++
				s.statsMu.Unlock()
				time.Sleep(time.Duration(retries+1) * 100 * time.Millisecond)
				continue
			}
			return err
		}
		return errors.New("failed to commit transaction after retries")
	}

	var tx *sql.Tx
	var stmt *sql.Stmt
	var inTx int
	var firstErr error

	openTx := func() {
		if tx == nil {
			var err error
			tx, stmt, err = beginTx()
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
			}
			inTx = 0
		}
	}

	closeTx := func() {
		if tx != nil {
			if err := commitTx(tx, stmt, inTx); err != nil {
				if firstErr == nil {
					firstErr = err
				}
			}
			tx = nil
			stmt = nil
			inTx = 0
		}
	}

	defer closeTx()

	writeNode := func(node *ast.Node) error {
		if tx == nil {
			openTx()
			if tx == nil {
				return firstErr
			}
		}

		var toolID interface{}
		var spindleSpeed interface{}
		var coolant interface{}
		if node.ToolChange != nil {
			toolID = node.ToolChange.ToolID
			if node.ToolChange.SpindleSpeed != 0 {
				spindleSpeed = node.ToolChange.SpindleSpeed
			}
			if node.ToolChange.Coolant != "" {
				coolant = node.ToolChange.Coolant
			}
		}

		for retries := 0; retries < 5; retries++ {
			_, err := stmt.Exec(
				node.ID,
				node.LineNumber,
				node.MotionType.String(),
				node.Pose.X,
				node.Pose.Y,
				node.Pose.Z,
				node.Pose.A,
				node.Pose.B,
				node.Pose.C,
				node.ArcParams.I,
				node.ArcParams.J,
				node.ArcParams.K,
				node.ArcParams.R,
				node.FeedRate,
				toolID,
				spindleSpeed,
				coolant,
				node.Comment,
				node.RawLine,
				node.Timestamp.Format(time.RFC3339Nano),
				node.ChunkIndex,
			)
			if err == nil {
				inTx++
				s.statsMu.Lock()
				s.stats.Inserted++
				s.statsMu.Unlock()
				return nil
			}
			if isBusyError(err) {
				s.statsMu.Lock()
				s.stats.BusyRetries++
				s.statsMu.Unlock()
				time.Sleep(time.Duration(retries+1) * 20 * time.Millisecond)
				continue
			}
			return err
		}
		return errors.New("stmt.Exec failed after retries")
	}

	flushTimer := time.NewTimer(s.flushTimeout)
	defer flushTimer.Stop()
	resetTimer := func() {
		if !flushTimer.Stop() {
			select {
			case <-flushTimer.C:
			default:
			}
		}
		flushTimer.Reset(s.flushTimeout)
	}

	for {
		curLen := s.rb.Len()
		s.peakMu.Lock()
		if curLen > s.peakQueueLen {
			s.peakQueueLen = curLen
		}
		s.peakMu.Unlock()

		n, drained := s.rb.PopBatch(s.batchBuf, s.batchSize, s.flushTimeout)

		if n > 0 {
			for i := 0; i < n; i++ {
				node := s.batchBuf[i]
				s.batchBuf[i] = nil
				if err := writeNode(node); err != nil {
					if firstErr == nil {
						firstErr = err
					}
				}
			}

			if inTx >= s.batchSize {
				closeTx()
			}
			resetTimer()
		}

		select {
		case <-flushTimer.C:
			if inTx > 0 {
				closeTx()
			}
			flushTimer.Reset(s.flushTimeout)
		default:
		}

		if drained {
			if inTx > 0 {
				closeTx()
			}
			if firstErr != nil {
				s.writeErr.Store(firstErr)
			}
			return
		}

		select {
		case <-s.shutdownCh:
			for {
				m, _ := s.rb.PopBatch(s.batchBuf, s.batchSize, 0)
				if m == 0 {
					break
				}
				for i := 0; i < m; i++ {
					node := s.batchBuf[i]
					s.batchBuf[i] = nil
					if err := writeNode(node); err != nil {
						if firstErr == nil {
							firstErr = err
						}
					}
				}
			}
			if inTx > 0 {
				closeTx()
			}
			if firstErr != nil {
				s.writeErr.Store(firstErr)
			}
			return
		default:
		}
	}
}

func (s *SQLiteStore) AsyncInsert(node *ast.Node) error {
	if node == nil {
		return errors.New("nil node")
	}
	if !s.started.Load() {
		return errors.New("writer not started")
	}
	if v := s.writeErr.Load(); v != nil {
		return v.(error)
	}
	s.statsMu.Lock()
	s.stats.Queued++
	s.statsMu.Unlock()
	return s.rb.Push(node)
}

func (s *SQLiteStore) Drain() (WriteStats, error) {
	if !s.started.Load() {
		return WriteStats{}, errors.New("writer not started")
	}

	s.rb.Close()

	select {
	case <-s.writerDone:
	case <-time.After(5 * time.Minute):
		return s.Stats(), errors.New("writer drain timeout (5min)")
	}

	s.peakMu.Lock()
	s.statsMu.Lock()
	s.stats.PeakQueueLen = s.peakQueueLen
	s.statsMu.Unlock()
	s.peakMu.Unlock()

	if v := s.writeErr.Load(); v != nil {
		return s.Stats(), v.(error)
	}
	return s.Stats(), nil
}

func (s *SQLiteStore) Stats() WriteStats {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	s.peakMu.Lock()
	defer s.peakMu.Unlock()
	cp := s.stats
	cp.PeakQueueLen = s.peakQueueLen
	return cp
}

func (s *SQLiteStore) Close() error {
	if s.started.Load() {
		select {
		case <-s.shutdownCh:
		default:
			close(s.shutdownCh)
		}
		select {
		case <-s.writerDone:
		case <-time.After(2 * time.Minute):
		}
	}
	if s.db != nil {
		if _, err := s.db.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err == nil {
		}
		return s.db.Close()
	}
	return nil
}

func (s *SQLiteStore) Path() string {
	return s.path
}

func (s *SQLiteStore) InsertNode(node *ast.Node) error {
	return s.AsyncInsert(node)
}

type BatchInserter struct {
	store *SQLiteStore
}

func (s *SQLiteStore) NewBatchInserter(_ int) (*BatchInserter, error) {
	return &BatchInserter{store: s}, nil
}

func (bi *BatchInserter) Insert(node *ast.Node) error {
	return bi.store.AsyncInsert(node)
}

func (bi *BatchInserter) Flush() error {
	return nil
}

func (bi *BatchInserter) Close() error {
	return nil
}

func (bi *BatchInserter) Count() int {
	st := bi.store.Stats()
	return int(st.Inserted)
}

func (s *SQLiteStore) GetNodeCount() (int64, error) {
	var count int64
	err := s.db.QueryRow("SELECT COUNT(*) FROM gcode_nodes").Scan(&count)
	return count, err
}

func (s *SQLiteStore) GetToolChanges() ([]*ast.Node, error) {
	rows, err := s.db.Query(`
		SELECT id, line_number, motion_type,
			pose_x, pose_y, pose_z, pose_a, pose_b, pose_c,
			arc_i, arc_j, arc_k, arc_r,
			feed_rate, tool_id, spindle_speed, coolant,
			comment, raw_line, timestamp, chunk_index
		FROM gcode_nodes
		WHERE motion_type = 'TOOL_CHANGE'
		ORDER BY line_number
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var nodes []*ast.Node
	for rows.Next() {
		node, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, node)
	}

	return nodes, rows.Err()
}

func (s *SQLiteStore) GetToolChangesSample(limit int) ([]*ast.Node, error) {
	if limit <= 0 {
		return s.GetToolChanges()
	}

	rows, err := s.db.Query(`
		SELECT id, line_number, motion_type,
			pose_x, pose_y, pose_z, pose_a, pose_b, pose_c,
			arc_i, arc_j, arc_k, arc_r,
			feed_rate, tool_id, spindle_speed, coolant,
			comment, raw_line, timestamp, chunk_index
		FROM gcode_nodes
		WHERE motion_type = 'TOOL_CHANGE'
		ORDER BY line_number
		LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var nodes []*ast.Node
	for rows.Next() {
		node, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, node)
	}

	return nodes, rows.Err()
}

type MotionStats struct {
	Type  string
	Count int64
}

func (s *SQLiteStore) GetMotionStats() ([]MotionStats, error) {
	rows, err := s.db.Query(`
		SELECT motion_type, COUNT(*) as cnt
		FROM gcode_nodes
		GROUP BY motion_type
		ORDER BY cnt DESC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var stats []MotionStats
	for rows.Next() {
		var s MotionStats
		if err := rows.Scan(&s.Type, &s.Count); err != nil {
			return nil, err
		}
		stats = append(stats, s)
	}

	return stats, rows.Err()
}

type ToolStats struct {
	ToolID          int
	ChangeCount     int64
	AvgSpindleSpeed float64
}

func (s *SQLiteStore) GetToolStats() ([]ToolStats, error) {
	rows, err := s.db.Query(`
		SELECT tool_id, COUNT(*) as cnt, COALESCE(AVG(spindle_speed), 0) as avg_speed
		FROM gcode_nodes
		WHERE tool_id IS NOT NULL
		GROUP BY tool_id
		ORDER BY tool_id
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var stats []ToolStats
	for rows.Next() {
		var ts ToolStats
		var toolID int
		if err := rows.Scan(&toolID, &ts.ChangeCount, &ts.AvgSpindleSpeed); err != nil {
			return nil, err
		}
		ts.ToolID = toolID
		stats = append(stats, ts)
	}

	return stats, rows.Err()
}

func motionTypeFromString(s string) ast.MotionType {
	switch s {
	case "RAPID":
		return ast.MotionRapid
	case "LINEAR":
		return ast.MotionLinear
	case "CWISE_ARC":
		return ast.MotionClockwiseArc
	case "CCWISE_ARC":
		return ast.MotionCounterClockwiseArc
	case "TOOL_CHANGE":
		return ast.MotionToolChange
	case "COMMENT":
		return ast.MotionComment
	default:
		return ast.MotionUnknown
	}
}

func scanNode(rows *sql.Rows) (*ast.Node, error) {
	node := &ast.Node{
		ToolChange: &ast.ToolChange{},
	}

	var tsStr string
	var motionTypeStr string
	var toolID sql.NullInt64
	var spindleSpeed sql.NullFloat64
	var coolant sql.NullString
	var comment sql.NullString
	var rawLine sql.NullString

	err := rows.Scan(
		&node.ID,
		&node.LineNumber,
		&motionTypeStr,
		&node.Pose.X,
		&node.Pose.Y,
		&node.Pose.Z,
		&node.Pose.A,
		&node.Pose.B,
		&node.Pose.C,
		&node.ArcParams.I,
		&node.ArcParams.J,
		&node.ArcParams.K,
		&node.ArcParams.R,
		&node.FeedRate,
		&toolID,
		&spindleSpeed,
		&coolant,
		&comment,
		&rawLine,
		&tsStr,
		&node.ChunkIndex,
	)
	if err != nil {
		return nil, err
	}

	node.MotionType = motionTypeFromString(motionTypeStr)

	if ts, err := time.Parse(time.RFC3339Nano, tsStr); err == nil {
		node.Timestamp = ts
	}

	if toolID.Valid {
		node.ToolChange.ToolID = int(toolID.Int64)
	} else {
		node.ToolChange = nil
	}

	if spindleSpeed.Valid && node.ToolChange != nil {
		node.ToolChange.SpindleSpeed = spindleSpeed.Float64
	}

	if coolant.Valid && node.ToolChange != nil {
		node.ToolChange.Coolant = coolant.String
	}

	if comment.Valid {
		node.Comment = comment.String
	}

	if rawLine.Valid {
		node.RawLine = rawLine.String
	}

	return node, nil
}

func (s *SQLiteStore) SetProgramInfo(key, value string) error {
	for retries := 0; retries < 8; retries++ {
		_, err := s.db.Exec(`
			INSERT INTO program_info (key, value) VALUES (?, ?)
			ON CONFLICT(key) DO UPDATE SET value = excluded.value
		`, key, value)
		if err == nil {
			return nil
		}
		if !isBusyError(err) {
			return err
		}
		time.Sleep(time.Duration(retries+1) * 50 * time.Millisecond)
	}
	return errors.New("SetProgramInfo failed after retries")
}

func (s *SQLiteStore) GetProgramInfo(key string) (string, error) {
	var value string
	err := s.db.QueryRow("SELECT value FROM program_info WHERE key = ?", key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return value, err
}
