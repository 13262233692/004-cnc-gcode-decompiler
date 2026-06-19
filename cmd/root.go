package cmd

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

var rootCmd = &cobra.Command{
	Use:   "gcode-decompiler",
	Short: "五轴联动数控机床 G-Code 逆向编译与分析工具",
	Long: `基于 Go 语言的高性能命令行工具，专用于精密制造业五轴联动数控机床的
底层 G-Code 代码逆向编译与分析。支持数 GB 级大文件并发解析、
空间坐标转换、SQLite 数据持久化等功能。`,
	Version: "1.0.0",
}

func Execute() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
