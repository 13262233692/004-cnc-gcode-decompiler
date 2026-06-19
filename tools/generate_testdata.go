package main

import (
	"bufio"
	"fmt"
	"math"
	"os"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: gen_test <output_file> <num_lines>")
		os.Exit(1)
	}

	filename := os.Args[1]
	numLines := 0
	fmt.Sscanf(os.Args[2], "%d", &numLines)

	f, err := os.Create(filename)
	if err != nil {
		fmt.Println("Error:", err)
		os.Exit(1)
	}
	defer f.Close()

	w := bufio.NewWriterSize(f, 1024*1024)
	defer w.Flush()

	fmt.Fprintln(w, "%")
	fmt.Fprintln(w, "O2001 (LARGE TEST PROGRAM - 5-AXIS)")
	fmt.Fprintln(w, "G90 G94 G17 G40 G49 G80")
	fmt.Fprintln(w, "G54")
	fmt.Fprintln(w, "T01 M06 (TOOL 1 - END MILL)")
	fmt.Fprintln(w, "S10000 M03")
	fmt.Fprintln(w, "M08")
	fmt.Fprintln(w, "G00 X0. Y0. Z10. A0. B0. C0.")

	for i := 0; i < numLines; i++ {
		x := float64(i) * 0.001
		y := math.Sin(float64(i)*0.001) * 50.0
		z := math.Cos(float64(i)*0.001) * 25.0
		a := float64(i) * 0.01
		b := float64(i) * 0.005
		c := float64(i) * 0.002
		fmt.Fprintf(w, "G01 X%.4f Y%.4f Z%.4f A%.4f B%.4f C%.4f F1500.\n",
			x, y, z, a, b, c)
	}

	fmt.Fprintln(w, "G00 Z50.")
	fmt.Fprintln(w, "M09")
	fmt.Fprintln(w, "M30")
	fmt.Fprintln(w, "%")

	fmt.Printf("Generated %d lines to %s\n", numLines+12, filename)
}
