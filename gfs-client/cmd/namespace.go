package cmd

import (
	"fmt"

	"github.com/spf13/cobra"
)

var mkdirCmd = &cobra.Command{
	Use:   "mkdir <remote-dir>",
	Short: "Create a remote directory (and parents)",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		sess, err := requireSession()
		if err != nil {
			return err
		}
		return sess.Mkdir(args[0])
	},
}

var rmdirCmd = &cobra.Command{
	Use:   "rmdir <remote-dir>",
	Short: "Remove an empty remote directory",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		sess, err := requireSession()
		if err != nil {
			return err
		}
		return sess.Rmdir(args[0])
	},
}

var renameCmd = &cobra.Command{
	Use:   "rename <from> <to>",
	Short: "Rename a remote file or directory",
	Args:  cobra.ExactArgs(2),
	RunE: func(cmd *cobra.Command, args []string) error {
		sess, err := requireSession()
		if err != nil {
			return err
		}
		return sess.Rename(args[0], args[1])
	},
}

var lsCmd = &cobra.Command{
	Use:   "ls [remote-dir]",
	Short: "List a remote directory",
	Args:  cobra.MaximumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		sess, err := requireSession()
		if err != nil {
			return err
		}
		path := "/"
		if len(args) == 1 {
			path = args[0]
		}
		out, err := sess.ListDir(path)
		if err != nil {
			return err
		}
		fmt.Printf("path=%v\n", out["path"])
		if dirs, ok := out["dirs"].([]any); ok {
			for _, d := range dirs {
				fmt.Printf("dir\t%v\n", d)
			}
		}
		if files, ok := out["files"].([]any); ok {
			for _, f := range files {
				fmt.Printf("file\t%v\n", f)
			}
		}
		return nil
	},
}

func init() {
	rootCmd.AddCommand(mkdirCmd, rmdirCmd, renameCmd, lsCmd)
}
