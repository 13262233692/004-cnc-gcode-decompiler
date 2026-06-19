package parser

import (
	"bufio"
	"io"
	"os"
	"runtime"
	"sync"
	"time"

	"cnc-gcode-decompiler/internal/ast"
	"cnc-gcode-decompiler/internal/lexer"
)

type Chunk struct {
	Index     int
	StartLine int
	Lines     []string
}

type chunkState struct {
	pose    ast.Pose
	feed    float64
	motion  int
	absMode bool
}

type ParseResult struct {
	ChunkIndex int
	Nodes      []*ast.Node
	FinalState chunkState
	Error      error
}

type Parser struct {
	numWorkers int
	chunkSize  int
}

func NewParser() *Parser {
	return &Parser{
		numWorkers: runtime.NumCPU(),
		chunkSize:  10000,
	}
}

func (p *Parser) WithWorkers(n int) *Parser {
	if n <= 0 {
		n = runtime.NumCPU()
	}
	p.numWorkers = n
	return p
}

func (p *Parser) WithChunkSize(n int) *Parser {
	if n <= 0 {
		n = 10000
	}
	p.chunkSize = n
	return p
}

func (p *Parser) ParseFile(filename string, nodeChan chan<- *ast.Node) (int, error) {
	file, err := os.Open(filename)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	return p.Parse(file, nodeChan)
}

func (p *Parser) Parse(reader io.Reader, nodeChan chan<- *ast.Node) (int, error) {
	chunks := make(chan Chunk, p.numWorkers*2)
	results := make(chan ParseResult, p.numWorkers*2)

	workerWg := sync.WaitGroup{}
	for i := 0; i < p.numWorkers; i++ {
		workerWg.Add(1)
		go p.worker(chunks, results, &workerWg)
	}

	totalLines := 0
	var readerErr error
	var readerWg sync.WaitGroup
	readerWg.Add(1)

	go func() {
		defer readerWg.Done()
		defer close(chunks)

		scanner := bufio.NewScanner(reader)
		buf := make([]byte, 0, 1024*1024)
		scanner.Buffer(buf, 10*1024*1024)

		chunkIndex := 0
		currentChunk := Chunk{
			Index:     0,
			StartLine: 1,
			Lines:     make([]string, 0, p.chunkSize),
		}

		for scanner.Scan() {
			line := scanner.Text()
			currentChunk.Lines = append(currentChunk.Lines, line)
			totalLines++

			if len(currentChunk.Lines) >= p.chunkSize {
				chunks <- currentChunk
				chunkIndex++
				nextStart := currentChunk.StartLine + len(currentChunk.Lines)
				currentChunk = Chunk{
					Index:     chunkIndex,
					StartLine: nextStart,
					Lines:     make([]string, 0, p.chunkSize),
				}
			}
		}

		if err := scanner.Err(); err != nil {
			readerErr = err
			return
		}

		if len(currentChunk.Lines) > 0 {
			chunks <- currentChunk
		}
	}()

	go func() {
		workerWg.Wait()
		close(results)
	}()

	resultMap := make(map[int]ParseResult)
	nextExpected := 0
	var cumulativeState chunkState
	cumulativeState.absMode = true
	nodeID := int64(0)
	parseErr := error(nil)

	for result := range results {
		if result.Error != nil {
			parseErr = result.Error
			break
		}
		resultMap[result.ChunkIndex] = result

		for {
			res, ok := resultMap[nextExpected]
			if !ok {
				break
			}

			for _, node := range res.Nodes {
				if !cumulativeState.absMode {
					node.Pose.X += cumulativeState.pose.X
					node.Pose.Y += cumulativeState.pose.Y
					node.Pose.Z += cumulativeState.pose.Z
					node.Pose.A += cumulativeState.pose.A
					node.Pose.B += cumulativeState.pose.B
					node.Pose.C += cumulativeState.pose.C
				}

				if node.FeedRate == 0 && cumulativeState.feed != 0 {
					node.FeedRate = cumulativeState.feed
				}

				if node.MotionType == ast.MotionUnknown && cumulativeState.motion != 0 {
					switch cumulativeState.motion {
					case 1:
						node.MotionType = ast.MotionLinear
					case 2:
						node.MotionType = ast.MotionClockwiseArc
					case 3:
						node.MotionType = ast.MotionCounterClockwiseArc
					}
				}

				nodeID++
				node.ID = nodeID
				node.ChunkIndex = res.ChunkIndex
				nodeChan <- node
			}

			cumulativeState.pose = res.FinalState.pose
			cumulativeState.feed = res.FinalState.feed
			cumulativeState.motion = res.FinalState.motion
			cumulativeState.absMode = res.FinalState.absMode

			delete(resultMap, nextExpected)
			nextExpected++
		}
	}

	readerWg.Wait()

	if parseErr != nil {
		return totalLines, parseErr
	}
	if readerErr != nil {
		return totalLines, readerErr
	}

	return totalLines, nil
}

func (p *Parser) worker(chunks <-chan Chunk, results chan<- ParseResult, wg *sync.WaitGroup) {
	defer wg.Done()

	for chunk := range chunks {
		result := ParseResult{
			ChunkIndex: chunk.Index,
		}

		nodes, finalState, err := parseChunk(chunk)
		if err != nil {
			result.Error = err
			results <- result
			continue
		}

		result.Nodes = nodes
		result.FinalState = finalState
		results <- result
	}
}

func parseChunk(chunk Chunk) ([]*ast.Node, chunkState, error) {
	nodes := make([]*ast.Node, 0, len(chunk.Lines))
	var state chunkState
	state.absMode = true

	for i, line := range chunk.Lines {
		lineNum := chunk.StartLine + i

		block, err := lexer.ParseBlock(line)
		if err != nil {
			continue
		}
		block.LineNumber = lineNum

		if g90, ok := block.Get("G"); ok && int(g90) == 90 {
			state.absMode = true
		}
		if g91, ok := block.Get("G"); ok && int(g91) == 91 {
			state.absMode = false
		}

		if g0, ok := block.Get("G"); ok && int(g0) == 0 {
			state.motion = 0
		}
		if g1, ok := block.Get("G"); ok && int(g1) == 1 {
			state.motion = 1
		}
		if g2, ok := block.Get("G"); ok && int(g2) == 2 {
			state.motion = 2
		}
		if g3, ok := block.Get("G"); ok && int(g3) == 3 {
			state.motion = 3
		}

		node := &ast.Node{
			LineNumber: lineNum,
			RawLine:    line,
			Timestamp:  time.Now(),
		}

		if f, ok := block.Get("F"); ok {
			state.feed = f
			node.FeedRate = f
		}

		hasMotion := false
		if x, ok := block.Get("X"); ok {
			hasMotion = true
			if state.absMode {
				state.pose.X = x
			} else {
				state.pose.X += x
			}
		}
		if y, ok := block.Get("Y"); ok {
			hasMotion = true
			if state.absMode {
				state.pose.Y = y
			} else {
				state.pose.Y += y
			}
		}
		if z, ok := block.Get("Z"); ok {
			hasMotion = true
			if state.absMode {
				state.pose.Z = z
			} else {
				state.pose.Z += z
			}
		}
		if a, ok := block.Get("A"); ok {
			hasMotion = true
			if state.absMode {
				state.pose.A = a
			} else {
				state.pose.A += a
			}
		}
		if b, ok := block.Get("B"); ok {
			hasMotion = true
			if state.absMode {
				state.pose.B = b
			} else {
				state.pose.B += b
			}
		}
		if c, ok := block.Get("C"); ok {
			hasMotion = true
			if state.absMode {
				state.pose.C = c
			} else {
				state.pose.C += c
			}
		}

		node.Pose = state.pose

		if iVal, ok := block.Get("I"); ok {
			node.ArcParams.I = iVal
		}
		if jVal, ok := block.Get("J"); ok {
			node.ArcParams.J = jVal
		}
		if kVal, ok := block.Get("K"); ok {
			node.ArcParams.K = kVal
		}
		if rVal, ok := block.Get("R"); ok {
			node.ArcParams.R = rVal
		}

		switch state.motion {
		case 0:
			if hasMotion || block.HasGCode(0) {
				node.MotionType = ast.MotionRapid
			}
		case 1:
			if hasMotion || block.HasGCode(1) {
				node.MotionType = ast.MotionLinear
			}
		case 2:
			if hasMotion || block.HasGCode(2) {
				node.MotionType = ast.MotionClockwiseArc
			}
		case 3:
			if hasMotion || block.HasGCode(3) {
				node.MotionType = ast.MotionCounterClockwiseArc
			}
		default:
			if block.Comment != "" && len(block.Words) == 0 {
				node.MotionType = ast.MotionComment
			}
		}

		if t, ok := block.Get("T"); ok {
			node.MotionType = ast.MotionToolChange
			node.ToolChange = &ast.ToolChange{
				ToolID: int(t),
			}
			if s, ok := block.Get("S"); ok {
				node.ToolChange.SpindleSpeed = s
			}
			if m, ok := block.Get("M"); ok {
				switch int(m) {
				case 8:
					node.ToolChange.Coolant = "FLOOD"
				case 7:
					node.ToolChange.Coolant = "MIST"
				case 9:
					node.ToolChange.Coolant = "OFF"
				}
			}
		}

		if block.Comment != "" {
			node.Comment = block.Comment
		}

		if node.MotionType != ast.MotionUnknown || block.Comment != "" {
			nodes = append(nodes, node)
		}
	}

	return nodes, state, nil
}

type Stats struct {
	TotalLines  int
	TotalNodes  int
	RapidMoves  int
	LinearMoves int
	ArcMoves    int
	ToolChanges int
	Comments    int
	Unknown     int
	UniqueTools []int
	MaxX, MinX  float64
	MaxY, MinY  float64
	MaxZ, MinZ  float64
	MaxA, MinA  float64
	MaxB, MinB  float64
	MaxC, MinC  float64
}

func (p *Parser) ParseFileStats(filename string) (*Stats, error) {
	nodeChan := make(chan *ast.Node, 10000)
	stats := &Stats{
		UniqueTools: make([]int, 0),
		MinX:        1e30,
		MinY:        1e30,
		MinZ:        1e30,
		MinA:        1e30,
		MinB:        1e30,
		MinC:        1e30,
		MaxX:        -1e30,
		MaxY:        -1e30,
		MaxZ:        -1e30,
		MaxA:        -1e30,
		MaxB:        -1e30,
		MaxC:        -1e30,
	}

	toolSet := make(map[int]bool)
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		for node := range nodeChan {
			stats.TotalNodes++

			switch node.MotionType {
			case ast.MotionRapid:
				stats.RapidMoves++
			case ast.MotionLinear:
				stats.LinearMoves++
			case ast.MotionClockwiseArc, ast.MotionCounterClockwiseArc:
				stats.ArcMoves++
			case ast.MotionToolChange:
				stats.ToolChanges++
				if node.ToolChange != nil {
					if !toolSet[node.ToolChange.ToolID] {
						toolSet[node.ToolChange.ToolID] = true
						stats.UniqueTools = append(stats.UniqueTools, node.ToolChange.ToolID)
					}
				}
			case ast.MotionComment:
				stats.Comments++
			default:
				stats.Unknown++
			}

			if node.Pose.X < stats.MinX {
				stats.MinX = node.Pose.X
			}
			if node.Pose.X > stats.MaxX {
				stats.MaxX = node.Pose.X
			}
			if node.Pose.Y < stats.MinY {
				stats.MinY = node.Pose.Y
			}
			if node.Pose.Y > stats.MaxY {
				stats.MaxY = node.Pose.Y
			}
			if node.Pose.Z < stats.MinZ {
				stats.MinZ = node.Pose.Z
			}
			if node.Pose.Z > stats.MaxZ {
				stats.MaxZ = node.Pose.Z
			}
			if node.Pose.A < stats.MinA {
				stats.MinA = node.Pose.A
			}
			if node.Pose.A > stats.MaxA {
				stats.MaxA = node.Pose.A
			}
			if node.Pose.B < stats.MinB {
				stats.MinB = node.Pose.B
			}
			if node.Pose.B > stats.MaxB {
				stats.MaxB = node.Pose.B
			}
			if node.Pose.C < stats.MinC {
				stats.MinC = node.Pose.C
			}
			if node.Pose.C > stats.MaxC {
				stats.MaxC = node.Pose.C
			}
		}
	}()

	totalLines, err := p.ParseFile(filename, nodeChan)
	if err != nil {
		close(nodeChan)
		return nil, err
	}
	close(nodeChan)
	wg.Wait()

	stats.TotalLines = totalLines
	return stats, nil
}
