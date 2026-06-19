package cmd

import (
	"encoding/json"
	"fmt"
	"os"

	"cnc-gcode-decompiler/internal/storage"

	"github.com/spf13/cobra"
)

var (
	sampleLimit int
	outputFile  string
	prettyPrint bool
)

var dumpJsonCmd = &cobra.Command{
	Use:   "dump-json [db-file]",
	Short: "从数据库提取换刀指令并以 JSON 格式输出统计面板",
	Long: `从 SQLite 数据库中抽样提取关键换刀指令，
并以 JSON 格式输出格式化的统计面板信息。
包含刀具使用统计、运动类型分布等关键指标。`,
	Args: cobra.ExactArgs(1),
	RunE: runDumpJson,
}

func init() {
	dumpJsonCmd.Flags().IntVarP(&sampleLimit, "limit", "l", 0, "抽样换刀指令数量限制 (0 表示全部)")
	dumpJsonCmd.Flags().StringVarP(&outputFile, "output", "o", "", "输出文件路径 (默认: 标准输出)")
	dumpJsonCmd.Flags().BoolVarP(&prettyPrint, "pretty", "p", true, "美化 JSON 输出")

	rootCmd.AddCommand(dumpJsonCmd)
}

type ToolChangeInfo struct {
	ID           int64   `json:"id"`
	LineNumber   int     `json:"line_number"`
	ToolID       int     `json:"tool_id"`
	SpindleSpeed float64 `json:"spindle_speed,omitempty"`
	Coolant      string  `json:"coolant,omitempty"`
	PoseX        float64 `json:"pose_x"`
	PoseY        float64 `json:"pose_y"`
	PoseZ        float64 `json:"pose_z"`
	PoseA        float64 `json:"pose_a"`
	PoseB        float64 `json:"pose_b"`
	PoseC        float64 `json:"pose_c"`
	Comment      string  `json:"comment,omitempty"`
	RawLine      string  `json:"raw_line,omitempty"`
}

type MotionStatInfo struct {
	Type  string `json:"type"`
	Count int64  `json:"count"`
}

type ToolStatInfo struct {
	ToolID          int     `json:"tool_id"`
	ChangeCount     int64   `json:"change_count"`
	AvgSpindleSpeed float64 `json:"avg_spindle_speed"`
}

type DumpPanel struct {
	Database    string           `json:"database"`
	NodeCount   int64            `json:"node_count"`
	TotalLines  int              `json:"total_lines,omitempty"`
	FileName    string           `json:"filename,omitempty"`
	ToolChanges []ToolChangeInfo `json:"tool_changes"`
	MotionStats []MotionStatInfo `json:"motion_stats"`
	ToolStats   []ToolStatInfo   `json:"tool_stats"`
}

func runDumpJson(cmd *cobra.Command, args []string) error {
	dbFile := args[0]

	store, err := storage.NewSQLiteStore(dbFile)
	if err != nil {
		return fmt.Errorf("打开数据库失败: %w", err)
	}
	defer store.Close()

	nodeCount, _ := store.GetNodeCount()
	totalLines := 0
	if tlStr, err := store.GetProgramInfo("total_lines"); err == nil && tlStr != "" {
		fmt.Sscanf(tlStr, "%d", &totalLines)
	}
	fileName, _ := store.GetProgramInfo("filename")

	nodes, err := store.GetToolChangesSample(sampleLimit)
	if err != nil {
		return fmt.Errorf("获取换刀记录失败: %w", err)
	}

	motionStats, err := store.GetMotionStats()
	if err != nil {
		return fmt.Errorf("获取运动统计失败: %w", err)
	}

	toolStats, err := store.GetToolStats()
	if err != nil {
		return fmt.Errorf("获取刀具统计失败: %w", err)
	}

	panel := DumpPanel{
		Database:    dbFile,
		NodeCount:   nodeCount,
		TotalLines:  totalLines,
		FileName:    fileName,
		ToolChanges: make([]ToolChangeInfo, 0, len(nodes)),
		MotionStats: make([]MotionStatInfo, 0, len(motionStats)),
		ToolStats:   make([]ToolStatInfo, 0, len(toolStats)),
	}

	for _, node := range nodes {
		tc := ToolChangeInfo{
			ID:         node.ID,
			LineNumber: node.LineNumber,
			PoseX:      node.Pose.X,
			PoseY:      node.Pose.Y,
			PoseZ:      node.Pose.Z,
			PoseA:      node.Pose.A,
			PoseB:      node.Pose.B,
			PoseC:      node.Pose.C,
			Comment:    node.Comment,
			RawLine:    node.RawLine,
		}
		if node.ToolChange != nil {
			tc.ToolID = node.ToolChange.ToolID
			tc.SpindleSpeed = node.ToolChange.SpindleSpeed
			tc.Coolant = node.ToolChange.Coolant
		}
		panel.ToolChanges = append(panel.ToolChanges, tc)
	}

	for _, ms := range motionStats {
		panel.MotionStats = append(panel.MotionStats, MotionStatInfo{
			Type:  ms.Type,
			Count: ms.Count,
		})
	}

	for _, ts := range toolStats {
		panel.ToolStats = append(panel.ToolStats, ToolStatInfo{
			ToolID:          ts.ToolID,
			ChangeCount:     ts.ChangeCount,
			AvgSpindleSpeed: ts.AvgSpindleSpeed,
		})
	}

	var data []byte
	if prettyPrint {
		data, err = json.MarshalIndent(panel, "", "  ")
	} else {
		data, err = json.Marshal(panel)
	}
	if err != nil {
		return fmt.Errorf("序列化 JSON 失败: %w", err)
	}

	if outputFile != "" {
		if err := os.WriteFile(outputFile, data, 0644); err != nil {
			return fmt.Errorf("写入文件失败: %w", err)
		}
		fmt.Printf("JSON 统计面板已写入: %s\n", outputFile)
	} else {
		fmt.Println(string(data))
	}

	return nil
}
