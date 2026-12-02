package cmd

import (
	"fmt"
	"gfs-client/session"

	"github.com/spf13/cobra"
)

var activeSession *session.Session

var rootCmd = &cobra.Command{
	Use:   "gfs-client",
	Short: "A client for the GFS distributed file system",
}

func Execute() error {
	return rootCmd.Execute()
}

func init() {
	rootCmd.PersistentFlags().String("gateway", "", "API gateway base URL (or GATEWAY_URL)")
	rootCmd.PersistentFlags().String("auth", "", "Auth server base URL (or AUTH_URL)")
	rootCmd.PersistentPreRunE = func(cmd *cobra.Command, args []string) error {
		switch cmd.Name() {
		case "login", "gfs-client":
			return nil
		}
		if activeSession != nil {
			return nil
		}
		s, err := session.Open(gatewayURL(cmd))
		if err != nil {
			return err
		}
		activeSession = s
		return nil
	}
	rootCmd.PersistentPostRun = func(cmd *cobra.Command, args []string) {
		if activeSession != nil {
			activeSession.Close()
			activeSession = nil
		}
	}
}

func requireSession() (*session.Session, error) {
	if activeSession == nil {
		return nil, fmt.Errorf("client session is not open")
	}
	return activeSession, nil
}
