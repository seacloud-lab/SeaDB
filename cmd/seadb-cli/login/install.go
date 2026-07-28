package login

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const executableName = "seadb-cli"

// Install copies the running executable into the user-local binary directory.
func (s *Service) Install(force bool) error {
	sourcePath, err := executablePath()
	if err != nil {
		return err
	}
	targetPath, err := installPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		return fmt.Errorf("create installation directory: %w", err)
	}

	installed, err := sameFile(sourcePath, targetPath)
	if err != nil {
		return err
	}
	if installed {
		fmt.Fprintf(s.out, "OK: %s is already installed at %s\n", executableName, targetPath)
		s.writePathNotice(filepath.Dir(targetPath))
		return nil
	}
	if _, err := os.Lstat(targetPath); err == nil && !force {
		return fmt.Errorf("%s already exists; rerun install with --force to replace it", targetPath)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect installed executable: %w", err)
	}

	if err := copyExecutable(sourcePath, targetPath); err != nil {
		return err
	}
	fmt.Fprintf(s.out, "OK: installed %s to %s\n", executableName, targetPath)
	s.writePathNotice(filepath.Dir(targetPath))
	return nil
}

// Uninstall removes the user-local executable and default configuration directory.
func (s *Service) Uninstall() error {
	cfg, err := s.configStore.Load()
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

	defaultConfigPath, err := DefaultConfigPath()
	if err != nil {
		return err
	}
	defaultConfigStore, err := NewConfigStore(defaultConfigPath)
	if err != nil {
		return err
	}
	if defaultConfigStore.Path() != s.configStore.Path() {
		defaultConfig, err := defaultConfigStore.Load()
		if err != nil {
			return err
		}
		if defaultConfig.LoggedIn() {
			return errors.New("cannot uninstall while the default configuration is logged in; unset SEADB_CONFIG and run seadb-cli logout first")
		}
	}
	if err := os.RemoveAll(filepath.Dir(defaultConfigStore.Path())); err != nil {
		return fmt.Errorf("remove default configuration directory: %w", err)
	}
	if err := os.Remove(targetPath); err != nil {
		return fmt.Errorf("remove installed executable: %w", err)
	}
	fmt.Fprintf(s.out, "OK: uninstalled %s from %s\n", executableName, targetPath)
	return nil
}

func executablePath() (string, error) {
	path, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("resolve executable path: %w", err)
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return "", fmt.Errorf("resolve executable links: %w", err)
	}
	absolutePath, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve absolute executable path: %w", err)
	}
	return absolutePath, nil
}

func installPath() (string, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve user home directory: %w", err)
	}
	return filepath.Join(homeDir, ".local", "bin", executableName), nil
}

func sameFile(firstPath, secondPath string) (bool, error) {
	first, err := os.Stat(firstPath)
	if err != nil {
		return false, fmt.Errorf("inspect executable: %w", err)
	}
	second, err := os.Stat(secondPath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect installed executable: %w", err)
	}
	return os.SameFile(first, second), nil
}

func copyExecutable(sourcePath, targetPath string) error {
	source, err := os.Open(sourcePath)
	if err != nil {
		return fmt.Errorf("open executable: %w", err)
	}
	defer source.Close()

	temp, err := os.CreateTemp(filepath.Dir(targetPath), ".seadb-cli-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary executable: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)

	if _, err := io.Copy(temp, source); err != nil {
		temp.Close()
		return fmt.Errorf("copy executable: %w", err)
	}
	if err := temp.Chmod(0o755); err != nil {
		temp.Close()
		return fmt.Errorf("set executable permissions: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close temporary executable: %w", err)
	}
	if err := os.Rename(tempPath, targetPath); err != nil {
		return fmt.Errorf("install executable: %w", err)
	}
	return nil
}

func (s *Service) writePathNotice(installDir string) {
	for _, pathDir := range filepath.SplitList(os.Getenv("PATH")) {
		if filepath.Clean(pathDir) == filepath.Clean(installDir) {
			return
		}
	}
	fmt.Fprintf(
		s.out,
		"Add %s to PATH, then open a new shell:\nexport PATH=\"%s:$PATH\"\n",
		installDir,
		installDir,
	)
}
