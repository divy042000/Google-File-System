package cmd

import (
	"gfs-client/chunking"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

func resolveChunkingConfig(cmd *cobra.Command) (chunking.Config, error) {
	cfg, err := chunking.ConfigFromEnv()
	if err != nil {
		return chunking.Config{}, err
	}

	if cmd.Flags().Changed("chunker") {
		raw, _ := cmd.Flags().GetString("chunker")
		strategy, err := chunking.ParseStrategy(raw)
		if err != nil {
			return chunking.Config{}, err
		}
		cfg.Strategy = strategy
	}

	if cmd.Flags().Changed("min-chunk-mb") {
		v, _ := cmd.Flags().GetInt64("min-chunk-mb")
		cfg.MinSize = v * chunking.MiB
	}
	if cmd.Flags().Changed("avg-chunk-mb") {
		v, _ := cmd.Flags().GetInt64("avg-chunk-mb")
		cfg.AvgSize = v * chunking.MiB
	}
	if cmd.Flags().Changed("max-chunk-mb") {
		v, _ := cmd.Flags().GetInt64("max-chunk-mb")
		cfg.MaxSize = v * chunking.MiB
	}

	if cfg.Strategy == chunking.StrategyFixed {
		cfg.MinSize = cfg.AvgSize
		cfg.MaxSize = cfg.AvgSize
	}

	if err := cfg.Validate(); err != nil {
		return chunking.Config{}, err
	}
	return cfg, nil
}

func resetCommandFlags(cmd *cobra.Command) {
	cmd.LocalFlags().VisitAll(func(f *pflag.Flag) {
		_ = f.Value.Set(f.DefValue)
		f.Changed = false
	})
}

var writeCmd = &cobra.Command{
	Use:   "write <local_path> <remote_path>",
	Short: "Chunk a local file and store it at a remote path through the API gateway",
	Args:  cobra.ExactArgs(2),
	RunE: func(cmd *cobra.Command, args []string) error {
		defer resetCommandFlags(cmd)
		sess, err := requireSession()
		if err != nil {
			return err
		}
		cfg, err := resolveChunkingConfig(cmd)
		if err != nil {
			return err
		}
		return sess.Write(args[0], args[1], cfg)
	},
}

func init() {
	writeCmd.Flags().String("chunker", "", "Chunking strategy: 'cdc' (FastCDC default) or 'fixed'")
	writeCmd.Flags().Int64("min-chunk-mb", 0, "Minimum CDC chunk size in MiB (default 16)")
	writeCmd.Flags().Int64("avg-chunk-mb", 0, "Target average chunk size in MiB (default 64)")
	writeCmd.Flags().Int64("max-chunk-mb", 0, "Maximum CDC chunk size in MiB (default 128)")
	rootCmd.AddCommand(writeCmd)
}
