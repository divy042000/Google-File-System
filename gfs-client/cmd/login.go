package cmd

import (
	"fmt"
	"gfs-client/control"
	"log"
	"os"

	"github.com/spf13/cobra"
)

var loginCmd = &cobra.Command{
	Use:   "login <username>",
	Short: "Log in to the auth server and store an access token",
	Args:  cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		username := args[0]
		password, _ := cmd.Flags().GetString("password")
		if password == "" {
			password = os.Getenv("SHARDFS_PASSWORD")
		}
		if password == "" {
			log.Printf("password is required via --password or SHARDFS_PASSWORD")
			return
		}
		auth := authURL(cmd)
		if auth == "" {
			log.Printf("auth server URL is required via --auth or AUTH_URL")
			return
		}
		tok, err := control.Login(auth, username, password)
		if err != nil {
			log.Printf("login failed: %v", err)
			return
		}
		if err := control.SaveToken(tok); err != nil {
			log.Printf("failed to store token: %v", err)
			return
		}
		path, _ := control.TokenPath()
		fmt.Printf("logged in as %s (token stored at %s)\n", username, path)
	},
}

func gatewayURL(cmd *cobra.Command) string {
	if cmd != nil {
		if v, _ := cmd.Flags().GetString("gateway"); v != "" {
			return v
		}
	}
	return os.Getenv("GATEWAY_URL")
}

func authURL(cmd *cobra.Command) string {
	if cmd != nil {
		if v, _ := cmd.Flags().GetString("auth"); v != "" {
			return v
		}
	}
	return os.Getenv("AUTH_URL")
}

func init() {
	loginCmd.Flags().String("password", "", "Password (or set SHARDFS_PASSWORD)")
	rootCmd.AddCommand(loginCmd)
}
