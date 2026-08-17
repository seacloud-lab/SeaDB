package command

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/config"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/credential"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

const loginKeyLifetime = 30 * 24 * time.Hour

type prompter interface {
	Interactive() bool
	ReadLine(label string) (string, error)
	ReadPassword(label string) (string, error)
}

type terminalPrompter struct {
	reader *bufio.Reader
	output io.Writer
	fd     int
}

func newLoginCommand(options *ConnectionOptions, input io.Reader, output io.Writer) *cobra.Command {
	prompt := newTerminalPrompter(input, output)
	var username string
	var password string
	command := &cobra.Command{
		Use:   "login",
		Short: "Log in and save a SeaDB API key",
		Args:  RequireNoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			server, timeout, err := validateConnectionOptions(command, options)
			if err != nil {
				return err
			}
			return runLogin(
				command.Context(),
				prompt,
				output,
				server,
				timeout,
				username,
				password,
			)
		},
	}
	addServerOption(command, options)
	AddTimeoutOption(command, options)
	command.Flags().StringVarP(&username, "username", "u", "", "SeaDB username")
	command.Flags().StringVarP(&password, "password", "p", "", "SeaDB password")
	return command
}

// runLogin creates one API key and persists the accepted login state.
func runLogin(
	ctx context.Context,
	prompt prompter,
	output io.Writer,
	serverOption *string,
	timeoutOption *time.Duration,
	usernameOption string,
	passwordOption string,
) error {
	cfg, err := config.Active()
	if err != nil {
		return err
	}
	if cfg.LoggedIn() {
		return fmt.Errorf("already logged in as %s; run seadb-cli logout first", cfg.Username)
	}

	server := cfg.Server
	if serverOption != nil {
		server = *serverOption
	}
	if server == "" {
		if !prompt.Interactive() {
			return errors.New("server URL is required via --server or configuration")
		}
		server, err = prompt.ReadLine("Server URL: ")
		if err != nil {
			return fmt.Errorf("read server URL: %w", err)
		}
	}
	server, err = api.NormalizeServer(server)
	if err != nil {
		return err
	}

	client, err := api.NewClient(server, configuredTimeout(*cfg, timeoutOption))
	if err != nil {
		return err
	}
	if err := client.Ping(ctx); err != nil {
		return err
	}

	username := strings.TrimSpace(usernameOption)
	if username == "" {
		if !prompt.Interactive() {
			return errors.New("username is required via --username")
		}
		username, err = prompt.ReadLine("Username: ")
		if err != nil {
			return fmt.Errorf("read username: %w", err)
		}
		username = strings.TrimSpace(username)
	}
	if username == "" {
		return errors.New("username is required")
	}

	password := passwordOption
	if password == "" {
		if !prompt.Interactive() {
			return errors.New("password is required via --password")
		}
		password, err = prompt.ReadPassword("Password: ")
		if err != nil {
			return fmt.Errorf("read password: %w", err)
		}
	}
	if password == "" {
		return errors.New("password is required")
	}
	if err := createLoginAPIKey(ctx, client, username, password); err != nil {
		return err
	}

	next := *cfg
	next.Server = server
	next.Username = username
	next.KeyID = client.KeyID
	if err := persistLogin(next, client.Encoded); err != nil {
		return revokeNewAPIKey(ctx, client, err)
	}

	fmt.Fprintf(output, "OK: logged in as %s\n", username)
	return nil
}

func persistLogin(cfg config.Config, encoded string) error {
	if err := credential.Delete(cfg.Server, cfg.Username); err != nil {
		return fmt.Errorf("remove previous login credential: %w", err)
	}
	if err := credential.Set(cfg.Server, cfg.Username, encoded); err != nil {
		return fmt.Errorf("store login credential: %w", err)
	}
	if err := config.Save(cfg); err != nil {
		saveErr := fmt.Errorf("save login state: %w", err)
		if deleteErr := credential.Delete(cfg.Server, cfg.Username); deleteErr != nil {
			saveErr = errors.Join(saveErr, fmt.Errorf("remove saved login credential: %w", deleteErr))
		}
		return saveErr
	}
	return nil
}

func createLoginAPIKey(
	ctx context.Context,
	client *api.Client,
	username string,
	password string,
) error {
	hostname, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("resolve hostname: %w", err)
	}
	return api.CreateAPIKey(
		ctx,
		client,
		username,
		password,
		"seadb-cli-login@"+hostname,
		time.Now().Add(loginKeyLifetime).Unix(),
	)
}

func revokeNewAPIKey(
	ctx context.Context,
	client *api.Client,
	originalErr error,
) error {
	if err := api.DeleteAPIKey(ctx, client); err != nil {
		return errors.Join(originalErr, fmt.Errorf("revoke new login API key: %w", err))
	}
	return originalErr
}

func newTerminalPrompter(input io.Reader, output io.Writer) *terminalPrompter {
	fd := -1
	if descriptor, ok := input.(interface{ Fd() uintptr }); ok {
		fd = int(descriptor.Fd())
	}
	return &terminalPrompter{
		reader: bufio.NewReader(input),
		output: output,
		fd:     fd,
	}
}

func (p *terminalPrompter) Interactive() bool {
	return p.fd >= 0 && term.IsTerminal(p.fd)
}

func (p *terminalPrompter) ReadLine(label string) (string, error) {
	if _, err := fmt.Fprint(p.output, label); err != nil {
		return "", err
	}
	value, err := p.reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(value), nil
}

func (p *terminalPrompter) ReadPassword(label string) (string, error) {
	if _, err := fmt.Fprint(p.output, label); err != nil {
		return "", err
	}
	value, err := term.ReadPassword(p.fd)
	if _, writeErr := fmt.Fprintln(p.output); err == nil && writeErr != nil {
		return "", writeErr
	}
	if err != nil {
		return "", err
	}
	return string(value), nil
}
