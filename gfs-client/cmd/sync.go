package cmd

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"gfs-client/chunking"
	"gfs-client/sync"

	"github.com/spf13/cobra"
)

var syncCmd = &cobra.Command{
	Use:   "sync",
	Short: "Continuously sync a local folder with a ShardFS remote prefix (multi-device)",
	Long: `Watches a local directory, uploads changes to ShardFS, and pulls remote
changes from other devices. Conflicts keep both copies (local sibling file).

Example:
  gfs-client login admin --password admin-change-me
  gfs-client sync --local ~/ShardFS --remote /sync/me --watch
`,
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		local, _ := cmd.Flags().GetString("local")
		remote, _ := cmd.Flags().GetString("remote")
		device, _ := cmd.Flags().GetString("device")
		poll, _ := cmd.Flags().GetDuration("poll")
		scan, _ := cmd.Flags().GetDuration("scan")
		watch, _ := cmd.Flags().GetBool("watch")
		include, _ := cmd.Flags().GetStringSlice("include")
		once, _ := cmd.Flags().GetBool("once")

		if local == "" || remote == "" {
			return fmt.Errorf("--local and --remote are required")
		}
		abs, err := filepath.Abs(local)
		if err != nil {
			return err
		}
		sess, err := requireSession()
		if err != nil {
			return err
		}
		chunkCfg, err := chunking.ConfigFromEnv()
		if err != nil {
			return err
		}
		cfg := sync.Config{
			LocalRoot:    abs,
			RemotePrefix: remote,
			Gateway:      gatewayURL(cmd),
			DeviceID:     device,
			PollEvery:    poll,
			LocalEvery:   scan,
			Include:      include,
			UseWatch:     watch,
			ChunkCfg:     chunkCfg,
		}
		agent, err := sync.NewAgent(cfg, sess)
		if err != nil {
			return err
		}

		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()

		if once {
			// Single pass: do not block forever — run with short cancel.
			cctx, ccancel := context.WithCancel(ctx)
			go func() {
				time.Sleep(100 * time.Millisecond)
				// Agent needs one local+remote tick; stop after a few seconds.
				time.Sleep(8 * time.Second)
				ccancel()
			}()
			fmt.Printf("sync once: local=%s remote=%s device=%s\n", abs, remote, cfg.DeviceID)
			return agent.Run(cctx)
		}

		dev := device
		if dev == "" {
			h, _ := os.Hostname()
			dev = "dev-" + h
		}
		fmt.Printf("sync running: local=%s remote=%s device=%s watch=%v\n", abs, remote, dev, watch)
		fmt.Println("Press Ctrl+C to stop.")
		return agent.Run(ctx)
	},
}

var syncStatusCmd = &cobra.Command{
	Use:   "status",
	Short: "Show local sync index cursor and dirty file count",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		local, _ := cmd.Flags().GetString("local")
		if local == "" {
			local, _ = cmd.Parent().Flags().GetString("local")
		}
		if local == "" {
			return fmt.Errorf("--local is required")
		}
		abs, err := filepath.Abs(local)
		if err != nil {
			return err
		}
		stateDir := filepath.Join(abs, ".shardfs-sync")
		idx, err := sync.LoadIndex(filepath.Join(stateDir, "index.json"), "")
		if err != nil {
			return err
		}
		q, err := sync.LoadQueue(filepath.Join(stateDir, "offline.json"))
		if err != nil {
			return err
		}
		dirty := 0
		for _, st := range idx.Files {
			if st != nil && st.Dirty {
				dirty++
			}
		}
		fmt.Printf("local=%s\n", abs)
		fmt.Printf("device=%s\n", idx.DeviceID)
		fmt.Printf("cursor=%d\n", idx.GetCursor())
		fmt.Printf("tracked_files=%d\n", len(idx.Files))
		fmt.Printf("dirty=%d\n", dirty)
		fmt.Printf("offline_queue=%d\n", len(q.Snapshot()))
		return nil
	},
}

func init() {
	syncCmd.Flags().String("local", "", "Local folder to sync")
	syncCmd.Flags().String("remote", "/sync", "Remote ShardFS prefix")
	syncCmd.Flags().String("device", os.Getenv("SHARDFS_DEVICE_ID"), "Device id (defaults to hostname)")
	syncCmd.Flags().Duration("poll", 5*time.Second, "Remote change poll interval")
	syncCmd.Flags().Duration("scan", 3*time.Second, "Local folder scan interval")
	syncCmd.Flags().Bool("watch", true, "Use SSE change notifications when available")
	syncCmd.Flags().StringSlice("include", nil, "Optional relative path prefixes to include")
	syncCmd.Flags().Bool("once", false, "Run a short sync pass then exit (for tests)")
	syncStatusCmd.Flags().String("local", "", "Local folder whose .shardfs-sync state to inspect")
	syncCmd.AddCommand(syncStatusCmd)
	rootCmd.AddCommand(syncCmd)
}
