package storage

import (
	"database/sql"
	"fmt"
	"sync"
	"time"

	"cnc-gcode-decompiler/internal/ast"

	_ "modernc.org/sqlite"
)

type SQLiteStore struct {
	db   *sql.DB
	path string
	mu   sync.Mutex
}

func NewSQLiteStore(dbPath string) (*SQLiteStore, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)

	store := &SQLiteStore{
		db:   db,
		path: dbPath,
	}

	if err := store.initSchema(); err != nil {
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

	_, err := s.db.Exec(schema)
	return err
}

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

func (s *SQLiteStore) Path() string {
	return s.path
}

func (s *SQLiteStore) InsertNode(node *ast.Node) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var toolID sql.NullInt64
	var spindleSpeed sql.NullFloat64
	var coolant sql.NullString

	if node.ToolChange != nil {
		toolID = sql.NullInt64{Int64: int64(node.ToolChange.ToolID), Valid: true}
		spindleSpeed = sql.NullFloat64{Float64: node.ToolChange.SpindleSpeed, Valid: node.ToolChange.SpindleSpeed != 0}
		if node.ToolChange.Coolant != "" {
			coolant = sql.NullString{String: node.ToolChange.Coolant, Valid: true}
		}
	}

	_, err := s.db.Exec(`
		INSERT INTO gcode_nodes (
			id, line_number, motion_type,
			pose_x, pose_y, pose_z, pose_a, pose_b, pose_c,
			arc_i, arc_j, arc_k, arc_r,
			feed_rate, tool_id, spindle_speed, coolant,
			comment, raw_line, timestamp, chunk_index
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`,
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

	return err
}

type BatchInserter struct {
	store    *SQLiteStore
	tx       *sql.Tx
	stmt     *sql.Stmt
	count    int
	batchSize int
}

func (s *SQLiteStore) NewBatchInserter(batchSize int) (*BatchInserter, error) {
	if batchSize <= 0 {
		batchSize = 5000
	}

	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}

	stmt, err := tx.Prepare(`
		INSERT INTO gcode_nodes (
			id, line_number, motion_type,
			pose_x, pose_y, pose_z, pose_a, pose_b, pose_c,
			arc_i, arc_j, arc_k, arc_r,
			feed_rate, tool_id, spindle_speed, coolant,
			comment, raw_line, timestamp, chunk_index
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		tx.Rollback()
		return nil, err
	}

	return &BatchInserter{
		store:     s,
		tx:        tx,
		stmt:      stmt,
		batchSize: batchSize,
	}, nil
}

func (bi *BatchInserter) Insert(node *ast.Node) error {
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

	_, err := bi.stmt.Exec(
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
	if err != nil {
		return err
	}

	bi.count++
	return nil
}

func (bi *BatchInserter) Flush() error {
	if bi.stmt != nil {
		if err := bi.stmt.Close(); err != nil {
			return err
		}
		bi.stmt = nil
	}
	if bi.tx != nil {
		if err := bi.tx.Commit(); err != nil {
			return err
		}
		bi.tx = nil
	}
	return nil
}

func (bi *BatchInserter) Close() error {
	if bi.stmt != nil {
		bi.stmt.Close()
	}
	if bi.tx != nil {
		bi.tx.Rollback()
	}
	return nil
}

func (bi *BatchInserter) Count() int {
	return bi.count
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
	ToolID       int
	ChangeCount  int64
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
	_, err := s.db.Exec(`
		INSERT INTO program_info (key, value) VALUES (?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value
	`, key, value)
	return err
}

func (s *SQLiteStore) GetProgramInfo(key string) (string, error) {
	var value string
	err := s.db.QueryRow("SELECT value FROM program_info WHERE key = ?", key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return value, err
}
