package main

import (
	"bufio"
	"fmt"
	"gfs-client/cmd"
	"os"
	"strings"
)

func main() {
	// One-shot mode: gfs-client <command> [args...]
	if len(os.Args) > 1 {
		if err := cmd.Execute(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	// Interactive REPL
	fmt.Println("GFS Client - Enter commands (e.g., 'write ./file.txt /data/team-a/file.txt', 'exit' to quit):")
	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}
		input := strings.TrimSpace(scanner.Text())
		if input == "" {
			continue
		}
		if input == "exit" {
			break
		}
		os.Args = append([]string{"gfs-client"}, strings.Fields(input)...)
		if err := cmd.Execute(); err != nil {
			fmt.Println(err)
		}
	}
}
