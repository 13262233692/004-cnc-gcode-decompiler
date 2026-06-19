package cmd

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"cnc-gcode-decompiler/internal/ast"
	"cnc-gcode-decompiler/internal/parser"
	"cnc-gcode-decompiler/internal/storage"

	"github.com/spf13/cobra"
)

var (
	dbPath      string
	workers     int
	chunkSize   int
	batchSize   int
	showStats   bool
)

var parseCmd = &cobra.Command{
	Use:   "parse [file]",
	Short: "解析 .nc G-Code 文件并存入 SQLite 数据库",
	Long: `使用并发 Chunk 读取机制解析大型 .nc G-Code 文件，
提取空间直线插补(G01)、圆弧插补(G02/G03)以及 A/B/C 旋转轴位姿矢量，
转换为绝对空间坐标的抽象语法树(AST)，并写入内嵌 SQLite 数据库。`,
	Args: cobra.ExactArgs(1),
	RunE: runParse,
}

func init() {
	parseCmd.Flags().StringVarP(&dbPath, "db", "d", "", "SQLite 数据库文件路径 (默认: 输入文件名+.db)")
	parseCmd.Flags().IntVarP(&workers, "workers", "w", 0, "并发工作协程数 (默认: CPU 核心数)")
	parseCmd.Flags().IntVarP(&chunkSize, "chunk-size", "c", 10000, "每个 Chunk 的行数")
	parseCmd.Flags().IntVarP(&batchSize, "batch-size", "b", 5000, "数据库批量插入大小")
	parseCmd.Flags().BoolVarP(&showStats, "stats", "s", true, "解析完成后显示统计信息")

	rootCmd.AddCommand(parseCmd)
}

func runParse(cmd *cobra.Command, args []string) error {
	inputFile := args[0]

	if _, err := os.Stat(inputFile); os.IsNotExist(err) {
		return fmt.Errorf("文件不存在: %s", inputFile)
	}

	if dbPath == "" {
		ext := filepath.Ext(inputFile)
		dbPath = inputFile[:len(inputFile)-len(ext)] + ".db"
	}

	fmt.Printf("开始解析文件: %s\n", inputFile)
	fmt.Printf("输出数据库: %s\n", dbPath)
	fmt.Println("----------------------------------------")

	p := parser.NewParser().WithChunkSize(chunkSize)
	if workers > 0 {
		p.WithWorkers(workers)
	}

	store, err := storage.NewSQLiteStore(dbPath)
	if err != nil {
		return fmt.Errorf("创建数据库失败: %w", err)
	}
	defer store.Close()

	bi, err := store.NewBatchInserter(batchSize)
	if err != nil {
		return fmt.Errorf("创建批量插入器失败: %w", err)
	}
	defer bi.Close()

	nodeChan := make(chan *ast.Node, 10000)
	var insertWg sync.WaitGroup
	insertWg.Add(1)

	insertedCount := int64(0)
	startTime := time.Now()

	go func() {
		defer insertWg.Done()
		for node := range nodeChan {
			if err := bi.Insert(node); err != nil {
				fmt.Fprintf(os.Stderr, "插入失败: %v\n", err)
				continue
			}
			insertedCount++

			if insertedCount%50000 == 0 {
				if err := bi.Flush(); err != nil {
					fmt.Fprintf(os.Stderr, "刷新失败: %v\n", err)
					continue
				}
				newBi, err := store.NewBatchInserter(batchSize)
				if err != nil {
					fmt.Fprintf(os.Stderr, "新建批处理失败: %v\n", err)
					continue
				}
				bi.Close()
				bi = newBi
			}
		}
	}()

	totalLines, err := p.ParseFile(inputFile, nodeChan)
	if err != nil {
		close(nodeChan)
		return fmt.Errorf("解析失败: %w", err)
	}

	close(nodeChan)
	insertWg.Wait()

	if err := bi.Flush(); err != nil {
		return fmt.Errorf("最终刷新失败: %w", err)
	}

	store.SetProgramInfo("filename", inputFile)
	store.SetProgramInfo("total_lines", fmt.Sprintf("%d", totalLines))
	store.SetProgramInfo("parsed_at", time.Now().Format(time.RFC3339))

	elapsed := time.Since(startTime)
	fmt.Printf("解析完成!\n")
	fmt.Printf("总行数: %d\n", totalLines)
	fmt.Printf("写入节点: %d\n", insertedCount)
	fmt.Printf("耗时: %v\n", elapsed)
	fmt.Printf("速度: %.2f 行/秒\n", float64(totalLines)/elapsed.Seconds())
	fmt.Println("----------------------------------------")

	if showStats {
		printParseStats(store)
	}

	return nil
}

func printParseStats(store *storage.SQLiteStore) {
	motionStats, err := store.GetMotionStats()
	if err != nil {
		fmt.Fprintf(os.Stderr, "获取运动统计失败: %v\n", err)
		return
	}

	toolStats, err := store.GetToolStats()
	if err != nil {
		fmt.Fprintf(os.Stderr, "获取刀具统计失败: %v\n", err)
		return
	}

	fmt.Println("\n=== 运动类型统计 ===")
	for _, ms := range motionStats {
		fmt.Printf("  %-15s %d\n", ms.Type, ms.Count)
	}

	fmt.Println("\n=== 刀具使用统计 ===")
	for _, ts := range toolStats {
		fmt.Printf("  T%-4d  换刀次数: %-5d  平均转速: %.0f RPM\n",
			ts.ToolID, ts.ChangeCount, ts.AvgSpindleSpeed)
	}
	fmt.Println()
}
