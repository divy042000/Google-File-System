package cmd

import (
	"github.com/spf13/cobra"
)

var appendCmd = &cobra.Command{
	Use:   "append <remote_path> <local_path>",
	Short: "Append local bytes to a remote file through the API gateway",
	Args:  cobra.ExactArgs(2),
	RunE: func(cmd *cobra.Command, args []string) error {
		sess, err := requireSession()
		if err != nil {
			return err
		}
		return sess.Append(args[0], args[1])
	},
}

func init() {
	rootCmd.AddCommand(appendCmd)
}
