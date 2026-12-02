package cmd

import (
	"fmt"

	"github.com/spf13/cobra"
)

var listCmd = &cobra.Command{
	Use:   "list",
	Short: "List remote files visible to the current access token",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		sess, err := requireSession()
		if err != nil {
			return err
		}
		files, err := sess.List()
		if err != nil {
			return err
		}
		if len(files) == 0 {
			fmt.Println("(no files)")
			return nil
		}
		for _, f := range files {
			fmt.Printf("%s\tid=%s\tsize=%d\tchunks=%d\n", f.FileName, f.FileID, f.TotalSize, f.ChunkCount)
		}
		return nil
	},
}

func init() {
	rootCmd.AddCommand(listCmd)
}
