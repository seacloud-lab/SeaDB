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
	command := &cobra.Command{
		Use:   "login",
		Short: "Log in and save a SeaDB API key",
		Args:  RequireNoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			server, timeout, err := validateConnectionOptions(command, options)
			if err != nil {
				return err
			}
			return runLogin(command.Context(), prompt, output, server, timeout)
		},
	}
	addServerOption(command, options)
	AddTimeoutOption(command, options)
	return command
}

// runLogin creates one API key and persists the local login state after the
// server accepts the prompted identity.
func runLogin(
	ctx context.Context,
	prompt prompter,
	output io.Writer,
	serverOption *string,
	timeoutOption *time.Duration,
) error {
	// Reject non-interactive use before writing configuration.
	if !prompt.Interactive() {
		return errors.New("login requires an interactive terminal")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if err := clearMissingLogin(&cfg, output); err != nil {
		return err
	}

	server := cfg.Server
	if serverOption != nil {
		server = *serverOption
	}
	if server == "" {
		server, err = prompt.ReadLine("Server URL: ")
		if err != nil {
			return fmt.Errorf("read server URL: %w", err)
		}
	}
	server, err = api.NormalizeServer(server)
	if err != nil {
		return err
	}

	client, err := api.NewClient(server, configuredTimeout(cfg, timeoutOption))
	if err != nil {
		return err
	}
	if err := client.Ping(ctx); err != nil {
		return err
	}

	cfg.Server = server
	if err := config.Save(cfg); err != nil {
		return fmt.Errorf("save connection configuration: %w", err)
	}

	username, err := prompt.ReadLine("Username: ")
	if err != nil {
		return fmt.Errorf("read username: %w", err)
	}
	username = strings.TrimSpace(username)
	if username == "" {
		return errors.New("username is required")
	}
	apiKey, err := createLoginAPIKey(ctx, client, prompt, username)
	if err != nil {
		return err
	}

	cfg.Username = username
	if err := persistLogin(ctx, client, cfg, apiKey); err != nil {
		return err
	}

	fmt.Fprintf(output, "OK: logged in as %s\n", username)
	return nil
}

// clearMissingLogin drops login metadata whose credential can no longer be read.
func clearMissingLogin(cfg *config.Config, output io.Writer) error {
	if !cfg.LoggedIn() {
		return nil
	}

	configPath, err := config.Path()
	if err != nil {
		return err
	}
	_, credentialErr := credential.Get(
		cfg.CredentialStore,
		configPath,
		cfg.Server,
		cfg.Username,
	)
	if credentialErr == nil {
		return fmt.Errorf("already logged in as %s; run seadb-cli logout first", cfg.Username)
	}
	// Report the server key before clearing its local identifier.
	fmt.Fprintf(
		output,
		"Note: %v; API key %s stays active in SeaDB until it expires, so delete it there if it is no longer needed\n",
		credentialUseError(credentialErr),
		cfg.KeyID,
	)

	storeTypes := []string{cfg.CredentialStore}
	if alternateType, _, ok := alternateCredential(*cfg, configPath); ok {
		storeTypes = append(storeTypes, alternateType)
	}
	if err := clearLocalLogin(cfg, configPath, storeTypes...); err != nil {
		return fmt.Errorf("clear stale login state: %w", err)
	}
	return nil
}

func persistLogin(
	ctx context.Context,
	client *api.Client,
	cfg config.Config,
	apiKey api.APIKey,
) error {
	configPath, err := config.Path()
	if err != nil {
		return revokeNewAPIKey(ctx, client, apiKey, err)
	}
	if err := credential.Set(
		cfg.CredentialStore,
		configPath,
		cfg.Server,
		cfg.Username,
		apiKey.Encoded,
	); err != nil {
		storeErr := fmt.Errorf("store login credential: %w", err)
		if deleteErr := credential.Delete(
			cfg.CredentialStore,
			configPath,
			cfg.Server,
			cfg.Username,
		); deleteErr != nil {
			storeErr = errors.Join(storeErr, fmt.Errorf("remove partial login credential: %w", deleteErr))
		}
		return revokeNewAPIKey(ctx, client, apiKey, storeErr)
	}

	cfg.KeyID = apiKey.KeyID
	if err := config.Save(cfg); err != nil {
		saveErr := fmt.Errorf("save login state: %w", err)
		if deleteErr := credential.Delete(
			cfg.CredentialStore,
			configPath,
			cfg.Server,
			cfg.Username,
		); deleteErr != nil {
			saveErr = errors.Join(saveErr, fmt.Errorf("remove saved login credential: %w", deleteErr))
		}
		return revokeNewAPIKey(ctx, client, apiKey, saveErr)
	}
	return nil
}

func createLoginAPIKey(
	ctx context.Context,
	client *api.Client,
	prompt prompter,
	username string,
) (api.APIKey, error) {
	password, err := prompt.ReadPassword("Password: ")
	if err != nil {
		return api.APIKey{}, fmt.Errorf("read password: %w", err)
	}
	if password == "" {
		return api.APIKey{}, errors.New("password is required")
	}

	hostname, err := os.Hostname()
	if err != nil {
		return api.APIKey{}, fmt.Errorf("resolve hostname: %w", err)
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
	apiKey api.APIKey,
	originalErr error,
) error {
	if err := api.DeleteAPIKeys(ctx, client, apiKey.Encoded, []string{apiKey.KeyID}); err != nil {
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
