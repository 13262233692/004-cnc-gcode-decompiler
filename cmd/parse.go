package cmd

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"cnc-gcode-decompiler/internal/ast"
	"cnc-gcode-decompiler/internal/parser"
	"cnc-gcode-decompiler/internal/storage"

	"github.com/spf13/cobra"
)

var (
	dbPathFlag    string
	workersFlag   int
	chunkSizeFlag int
	batchSizeFlag int
	showStatsFlag bool
	ringCapFlag   int
)

var parseCmd = &cobra.Command{
	Use:   "parse [file]",
	Short: "解析 .nc G-Code 文件并存入 SQLite 数据库",
	Long: `使用并发 Chunk 读取机制解析大型 .nc G-Code 文件，
提取空间直线插补(G01)、圆弧插补(G02/G03)以及 A/B/C 旋转轴位姿矢量，
转换为绝对空间坐标的抽象语法树(AST)，通过环形缓冲区+单写线程
聚合事务批量写入内嵌 SQLite 数据库（WAL 模式+BUSY 自动重试）。`,
	Args: cobra.ExactArgs(1),
	RunE: runParse,
}

func init() {
	parseCmd.Flags().StringVarP(&dbPathFlag, "db", "d", "", "SQLite 数据库文件路径 (默认: 输入文件名+.db)")
	parseCmd.Flags().IntVarP(&workersFlag, "workers", "w", 0, "并发工作协程数 (默认: CPU 核心数)")
	parseCmd.Flags().IntVarP(&chunkSizeFlag, "chunk-size", "c", 10000, "每个 Chunk 的行数")
	parseCmd.Flags().IntVarP(&batchSizeFlag, "batch-size", "b", 8192, "事务批量提交大小")
	parseCmd.Flags().IntVar(&ringCapFlag, "ring-cap", 65536, "写入环形缓冲区容量 (2的幂次)")
	parseCmd.Flags().BoolVarP(&showStatsFlag, "stats", "s", true, "解析完成后显示统计信息")

	rootCmd.AddCommand(parseCmd)
}

func runParse(cmd *cobra.Command, args []string) error {
	inputFile := args[0]

	if _, err := os.Stat(inputFile); os.IsNotExist(err) {
		return fmt.Errorf("文件不存在: %s", inputFile)
	}

	db := dbPathFlag
	if db == "" {
		ext := filepath.Ext(inputFile)
		db = inputFile[:len(inputFile)-len(ext)] + ".db"
	}

	if err := os.Remove(db); err != nil && !os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "警告: 清理旧数据库失败 (将尝试继续): %v\n", err)
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		os.Remove(db + suffix)
	}

	fmt.Printf("开始解析文件: %s\n", inputFile)
	fmt.Printf("输出数据库: %s\n", db)
	fmt.Printf("写入引擎: 环形缓冲区(%d) + 单写线程 + 批量事务(%d)\n", ringCapFlag, batchSizeFlag)
	fmt.Println("----------------------------------------")

	p := parser.NewParser().WithChunkSize(chunkSizeFlag)
	if workersFlag > 0 {
		p.WithWorkers(workersFlag)
	}

	store, err := storage.NewSQLiteStoreWithConfig(db, batchSizeFlag, ringCapFlag, 200*time.Millisecond)
	if err != nil {
		return fmt.Errorf("创建数据库失败: %w", err)
	}

	nodeChan := make(chan *ast.Node, 32768)
	done := make(chan struct{})

	var forwardErr error
	go func() {
		defer close(done)
		for node := range nodeChan {
			if err := store.AsyncInsert(node); err != nil {
				forwardErr = err
				for range nodeChan {
				}
				return
			}
		}
	}()

	startTime := time.Now()
	totalLines, parseErr := p.ParseFile(inputFile, nodeChan)
	close(nodeChan)
	<-done

	if parseErr != nil {
		store.Close()
		return fmt.Errorf("解析失败: %w", parseErr)
	}
	if forwardErr != nil {
		store.Close()
		return fmt.Errorf("写入入队失败: %w", forwardErr)
	}

	drainStart := time.Now()
	wstats, drainErr := store.Drain()
	drainDur := time.Since(drainStart)

	if drainErr != nil {
		store.Close()
		return fmt.Errorf("写入落盘失败: %w", drainErr)
	}

	infoErr := setProgramInfoSafe(store, inputFile, totalLines)

	elapsed := time.Since(startTime)
	fmt.Println("解析与写入完成!")
	fmt.Printf("总行数:     %d\n", totalLines)
	fmt.Printf("排队节点:   %d\n", wstats.Queued)
	fmt.Printf("成功写入:   %d\n", wstats.Inserted)
	fmt.Printf("事务提交:   %d 次 (平均批次 %.1f 条/事务)\n", wstats.Flushed, wstats.AvgBatchSize)
	fmt.Printf("BUSY重试:   %d 次\n", wstats.BusyRetries)
	fmt.Printf("峰值队列:   %d 个节点\n", wstats.PeakQueueLen)
	fmt.Printf("落盘等待:   %v\n", drainDur)
	fmt.Printf("总耗时:     %v\n", elapsed)
	fmt.Printf("吞吐速度:   %.2f 行/秒\n", float64(totalLines)/elapsed.Seconds())
	fmt.Println("----------------------------------------")

	if infoErr != nil {
		fmt.Fprintf(os.Stderr, "警告: 写入程序元信息失败: %v\n", infoErr)
	}

	if showStatsFlag {
		printParseStats(store)
	}

	if err := store.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "警告: 关闭数据库失败: %v\n", err)
	}
	return nil
}

func setProgramInfoSafe(store *storage.SQLiteStore, inputFile string, totalLines int) error {
	if err := store.SetProgramInfo("filename", inputFile); err != nil {
		return err
	}
	if err := store.SetProgramInfo("total_lines", fmt.Sprintf("%d", totalLines)); err != nil {
		return err
	}
	if err := store.SetProgramInfo("parsed_at", time.Now().Format(time.RFC3339)); err != nil {
		return err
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

	nodeCount, _ := store.GetNodeCount()

	fmt.Println("\n=== 运动类型统计 ===")
	var total int64
	for _, ms := range motionStats {
		total += ms.Count
		fmt.Printf("  %-15s %-8d", ms.Type, ms.Count)
		if nodeCount > 0 {
			fmt.Printf(" (%5.1f%%)", float64(ms.Count)*100.0/float64(nodeCount))
		}
		fmt.Println()
	}
	fmt.Printf("  %-15s %d\n", "合计:", total)

	fmt.Println("\n=== 刀具使用统计 ===")
	for _, ts := range toolStats {
		fmt.Printf("  T%-4d  换刀次数: %-5d  平均转速: %.0f RPM\n",
			ts.ToolID, ts.ChangeCount, ts.AvgSpindleSpeed)
	}
	if len(toolStats) == 0 {
		fmt.Println("  (无换刀记录)")
	}
	fmt.Println()
}
