package cmd

import "github.com/spf13/cobra"

var readCmd = &cobra.Command{
	Use:   "read <remote_path> <destination_path>",
	Short: "Read a remote file through the API gateway and verify each chunk",
	Args:  cobra.ExactArgs(2),
	RunE: func(cmd *cobra.Command, args []string) error {
		sess, err := requireSession()
		if err != nil {
			return err
		}
		return sess.Read(args[0], args[1])
	},
}

func init() {
	rootCmd.AddCommand(readCmd)
}
