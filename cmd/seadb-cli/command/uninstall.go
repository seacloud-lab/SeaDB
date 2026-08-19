package command

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/config"
	"github.com/spf13/cobra"
)

func newUninstallCommand(output io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "uninstall",
		Short: "Uninstall seadb-cli for the current user",
		Args:  RequireNoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			return runUninstall(output)
		},
	}
}

// runUninstall removes the installed executable and the default configuration
// directory, and refuses to run while a login is stored.
func runUninstall(output io.Writer) error {
	cfg, err := config.Active()
	if err != nil {
		return err
	}
	if cfg.LoggedIn() {
		return errors.New("cannot uninstall while logged in; run seadb-cli logout first")
	}

	currentPath, err := executablePath()
	if err != nil {
		return err
	}
	targetPath, err := installPath()
	if err != nil {
		return err
	}
	installed, err := sameFile(currentPath, targetPath)
	if err != nil {
		return err
	}
	if !installed {
		return fmt.Errorf("%s is not running from %s; run the installed command to uninstall it", executableName, targetPath)
	}

	defaultConfigPath, err := config.DefaultPath()
	if err != nil {
		return err
	}
	activeConfigPath, err := config.Path()
	if err != nil {
		return err
	}
	if defaultConfigPath != activeConfigPath {
		defaultConfig, err := config.LoadDefault()
		if err != nil {
			return err
		}
		if defaultConfig.LoggedIn() {
			return errors.New("cannot uninstall while the default configuration is logged in; unset SEADB_CONFIG and run seadb-cli logout first")
		}
	}
	if err := os.RemoveAll(filepath.Dir(defaultConfigPath)); err != nil {
		return fmt.Errorf("remove default configuration directory: %w", err)
	}
	if err := os.Remove(targetPath); err != nil {
		return fmt.Errorf("remove installed executable: %w", err)
	}
	fmt.Fprintf(output, "OK: uninstalled %s from %s\n", executableName, targetPath)
	return nil
}
