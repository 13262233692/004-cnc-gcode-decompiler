package ast

import "time"

type MotionType int

const (
	MotionRapid MotionType = iota
	MotionLinear
	MotionClockwiseArc
	MotionCounterClockwiseArc
	MotionToolChange
	MotionComment
	MotionUnknown
)

type Pose struct {
	X float64
	Y float64
	Z float64
	A float64
	B float64
	C float64
}

type ArcParams struct {
	I float64
	J float64
	K float64
	R float64
}

type ToolChange struct {
	ToolID   int
	SpindleSpeed float64
	Coolant  string
}

type Node struct {
	ID          int64
	LineNumber  int
	MotionType  MotionType
	Pose        Pose
	ArcParams   ArcParams
	FeedRate    float64
	ToolChange  *ToolChange
	Comment     string
	RawLine     string
	Timestamp   time.Time
	ChunkIndex  int
}

type Program struct {
	FileName    string
	TotalLines  int
	Nodes       []*Node
	ToolChanges []*Node
}

func (m MotionType) String() string {
	switch m {
	case MotionRapid:
		return "RAPID"
	case MotionLinear:
		return "LINEAR"
	case MotionClockwiseArc:
		return "CWISE_ARC"
	case MotionCounterClockwiseArc:
		return "CCWISE_ARC"
	case MotionToolChange:
		return "TOOL_CHANGE"
	case MotionComment:
		return "COMMENT"
	default:
		return "UNKNOWN"
	}
}
