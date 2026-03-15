package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type Config struct {
	DataDir   string                    `json:"data_dir"`
	Listen    string                    `json:"listen"`
	Providers map[string]ProviderConfig `json:"providers"`
}

type ProviderConfig struct {
	Enabled bool        `json:"enabled"`
	Mode    string      `json:"mode"`
	OAuth   OAuthConfig `json:"oauth"`
	API     APIConfig   `json:"api"`
}

type OAuthConfig struct {
	ClientID         string            `json:"client_id"`
	ClientSecret     string            `json:"client_secret"`
	AuthURL          string            `json:"auth_url"`
	TokenURL         string            `json:"token_url"`
	RedirectURL      string            `json:"redirect_url"`
	Scopes           []string          `json:"scopes"`
	ExtraAuthParams  map[string]string `json:"extra_auth_params"`
	ExtraTokenParams map[string]string `json:"extra_token_params"`
}

type APIConfig struct {
	BaseURL             string            `json:"base_url"`
	ModelsPath          string            `json:"models_path"`
	ResponsesPath       string            `json:"responses_path"`
	ChatCompletionsPath string            `json:"chat_completions_path"`
	GeneratePath        string            `json:"generate_path"`
	StreamGeneratePath  string            `json:"stream_generate_path"`
	LoadCodeAssistPath  string            `json:"load_code_assist_path"`
	OnboardUserPath     string            `json:"onboard_user_path"`
	ExtraHeaders        map[string]string `json:"extra_headers"`
}

type TokenSet struct {
	AccessToken  string            `json:"access_token"`
	RefreshToken string            `json:"refresh_token"`
	IDToken      string            `json:"id_token,omitempty"`
	TokenType    string            `json:"token_type,omitempty"`
	ExpiresAt    time.Time         `json:"expires_at"`
	AccountID    string            `json:"account_id,omitempty"`
	WorkspaceID  string            `json:"workspace_id,omitempty"`
	Email        string            `json:"email,omitempty"`
	ProjectID    string            `json:"project_id,omitempty"`
	Scope        string            `json:"scope,omitempty"`
	Extra        map[string]string `json:"extra,omitempty"`
}

type UsageSnapshot struct {
	Requests          int64             `json:"requests"`
	Successes         int64             `json:"successes"`
	Failures          int64             `json:"failures"`
	RateLimited       int64             `json:"rate_limited"`
	InputTokens       int64             `json:"input_tokens"`
	OutputTokens      int64             `json:"output_tokens"`
	LastHTTPStatus    int               `json:"last_http_status"`
	LastError         string            `json:"last_error,omitempty"`
	LastSeenHeaders   map[string]string `json:"last_seen_headers,omitempty"`
	RemoteRemaining   *float64          `json:"remote_remaining,omitempty"`
	RemoteWindowLabel string            `json:"remote_window_label,omitempty"`
	LastObservedAt    *time.Time        `json:"last_observed_at,omitempty"`
}

type Account struct {
	ID            string        `json:"id"`
	Provider      string        `json:"provider"`
	Label         string        `json:"label,omitempty"`
	Enabled       bool          `json:"enabled"`
	CreatedAt     time.Time     `json:"created_at"`
	UpdatedAt     time.Time     `json:"updated_at"`
	LastUsedAt    *time.Time    `json:"last_used_at,omitempty"`
	CooldownUntil *time.Time    `json:"cooldown_until,omitempty"`
	FailureCount  int           `json:"failure_count"`
	RoundRobinSeq int64         `json:"round_robin_seq"`
	Token         TokenSet      `json:"token"`
	Usage         UsageSnapshot `json:"usage"`
}

type PendingAuth struct {
	Provider     string            `json:"provider"`
	AccountID    string            `json:"account_id"`
	State        string            `json:"state"`
	CodeVerifier string            `json:"code_verifier"`
	CreatedAt    time.Time         `json:"created_at"`
	Extra        map[string]string `json:"extra,omitempty"`
}

type DB struct {
	Accounts []Account     `json:"accounts"`
	Pending  []PendingAuth `json:"pending"`
}

type Store struct {
	mu   sync.Mutex
	path string
	db   DB
}

type App struct {
	cfg *Config
	st  *Store
}

type TokenResponse struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	IDToken      string `json:"id_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int64  `json:"expires_in"`
	Scope        string `json:"scope"`
}

type InvokeRequest struct {
	AccountID string            `json:"account_id,omitempty"`
	Path      string            `json:"path,omitempty"`
	Method    string            `json:"method,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	Body      json.RawMessage   `json:"body,omitempty"`
	ProjectID string            `json:"project_id,omitempty"`
	Model     string            `json:"model,omitempty"`
}

type InvokeResponse struct {
	StatusCode int               `json:"status_code"`
	Headers    map[string]string `json:"headers"`
	Body       json.RawMessage   `json:"body"`
	AccountID  string            `json:"account_id"`
}

func main() {
	configPath := flag.String("config", "", "path to config file")
	writeSample := flag.String("write-sample-config", "", "write sample config and exit")
	flag.Parse()

	if *writeSample != "" {
		if err := saveSample(*writeSample); err != nil {
			log.Fatal(err)
		}
		log.Printf("wrote sample config to %s", *writeSample)
		return
	}

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	st, err := openStore(cfg.DataDir)
	if err != nil {
		log.Fatal(err)
	}
	app := &App{cfg: cfg, st: st}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", app.handleHealth)
	mux.HandleFunc("/oauth/callback/", app.handleOAuthCallback)
	mux.HandleFunc("/v1/accounts/import", app.handleImport)
	mux.HandleFunc("/v1/providers/", app.handleProviders)

	log.Printf("oauthrouter listening on %s", cfg.Listen)
	log.Printf("state dir: %s", cfg.DataDir)
	log.Fatal(http.ListenAndServe(cfg.Listen, mux))
}

func defaultConfig() *Config {
	return &Config{
		DataDir: "./state",
		Listen:  ":8787",
		Providers: map[string]ProviderConfig{
			"codex": {
				Enabled: true,
				Mode:    "oauth_pkce",
				OAuth: OAuthConfig{
					ClientID:    os.Getenv("CODEX_CLIENT_ID"),
					AuthURL:     "https://auth.openai.com/oauth/authorize",
					TokenURL:    "https://auth.openai.com/oauth/token",
					RedirectURL: "http://127.0.0.1:8787/oauth/callback/codex",
					Scopes: []string{
						"openid", "profile", "email", "offline_access",
						"api.connectors.read", "api.connectors.invoke",
					},
					ExtraAuthParams: map[string]string{
						"id_token_add_organizations": "true",
						"codex_cli_simplified_flow":  "true",
						"originator":                 "codex_cli_rs",
					},
				},
				API: APIConfig{
					BaseURL:             "https://chatgpt.com/backend-api/codex",
					ModelsPath:          "/models",
					ResponsesPath:       "/responses",
					ChatCompletionsPath: "/chat/completions",
					ExtraHeaders: map[string]string{
						"Accept":       "application/json",
						"Content-Type": "application/json",
					},
				},
			},
			"antigravity": {
				Enabled: true,
				Mode:    "oauth_pkce",
				OAuth: OAuthConfig{
					ClientID:     os.Getenv("ANTIGRAVITY_CLIENT_ID"),
					ClientSecret: os.Getenv("ANTIGRAVITY_CLIENT_SECRET"),
					AuthURL:      "https://accounts.google.com/o/oauth2/auth",
					TokenURL:     "https://oauth2.googleapis.com/token",
					RedirectURL:  "http://127.0.0.1:8787/oauth/callback/antigravity",
					Scopes: []string{
						"https://www.googleapis.com/auth/cloud-platform",
						"https://www.googleapis.com/auth/userinfo.email",
						"https://www.googleapis.com/auth/userinfo.profile",
						"https://www.googleapis.com/auth/cclog",
						"https://www.googleapis.com/auth/experimentsandconfigs",
					},
					ExtraAuthParams: map[string]string{
						"access_type": "offline",
						"prompt":      "consent",
					},
				},
				API: APIConfig{
					BaseURL:            "https://cloudcode-pa.googleapis.com",
					GeneratePath:       "/v1internal:generateContent",
					StreamGeneratePath: "/v1internal:streamGenerateContent?alt=sse",
					LoadCodeAssistPath: "/v1internal:loadCodeAssist",
					OnboardUserPath:    "/v1internal:onboardUser",
					ExtraHeaders: map[string]string{
						"User-Agent":        "antigravity/1.15.8 windows/amd64",
						"X-Goog-Api-Client": "google-cloud-sdk vscode_cloudshelleditor/0.1",
						"Client-Metadata":   `{"ideType":"ANTIGRAVITY","platform":"MACOS","pluginType":"GEMINI"}`,
						"Content-Type":      "application/json",
					},
				},
			},
			"claude": {
				Enabled: true,
				Mode:    "manual_token",
			},
		},
	}
}

func saveSample(path string) error {
	if path == "" {
		path = "config.example.json"
	}
	raw, err := json.MarshalIndent(defaultConfig(), "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o644)
}

func loadConfig(path string) (*Config, error) {
	cfg := defaultConfig()
	if path == "" {
		path = os.Getenv("OAUTH_ROUTER_CONFIG")
	}
	if path == "" {
		if _, err := os.Stat("config.json"); err == nil {
			path = "config.json"
		}
	}
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, cfg); err != nil {
			return nil, err
		}
	}
	cfg.DataDir = expandHome(cfg.DataDir)
	if cfg.Listen == "" {
		cfg.Listen = ":8787"
	}
	for id, p := range cfg.Providers {
		if p.OAuth.RedirectURL == "" {
			p.OAuth.RedirectURL = fmt.Sprintf("http://127.0.0.1%s/oauth/callback/%s", cfg.Listen, id)
			cfg.Providers[id] = p
		}
		if p.Enabled && p.Mode == "oauth_pkce" && p.OAuth.ClientID == "" {
			return nil, fmt.Errorf("provider %s: oauth client_id required", id)
		}
	}
	return cfg, nil
}

func expandHome(path string) string {
	if path == "" || path[0] != '~' {
		return path
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return path
	}
	return filepath.Join(home, strings.TrimPrefix(path, "~/"))
}

func openStore(dataDir string) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	st := &Store{path: filepath.Join(dataDir, "state.json")}
	raw, err := os.ReadFile(st.path)
	if err == nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, &st.db); err != nil {
			return nil, err
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return st, nil
}

func (s *Store) save() error {
	raw, err := json.MarshalIndent(&s.db, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *Store) putPending(p PendingAuth) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	filtered := s.db.Pending[:0]
	for _, item := range s.db.Pending {
		if !(item.Provider == p.Provider && item.AccountID == p.AccountID) {
			filtered = append(filtered, item)
		}
	}
	s.db.Pending = append(filtered, p)
	return s.save()
}

func (s *Store) getPending(state string) (PendingAuth, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.db.Pending {
		if p.State == state {
			return p, true
		}
	}
	return PendingAuth{}, false
}

func (s *Store) deletePending(state string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	filtered := s.db.Pending[:0]
	for _, item := range s.db.Pending {
		if item.State != state {
			filtered = append(filtered, item)
		}
	}
	s.db.Pending = filtered
	return s.save()
}

func (s *Store) upsertAccount(a Account) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	a.UpdatedAt = now
	if a.CreatedAt.IsZero() {
		a.CreatedAt = now
	}
	for i := range s.db.Accounts {
		if s.db.Accounts[i].Provider == a.Provider && s.db.Accounts[i].ID == a.ID {
			s.db.Accounts[i] = a
			return s.save()
		}
	}
	s.db.Accounts = append(s.db.Accounts, a)
	return s.save()
}

func (s *Store) listAccounts(provider string) []Account {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Account, 0, len(s.db.Accounts))
	for _, a := range s.db.Accounts {
		if provider == "" || a.Provider == provider {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Provider != out[j].Provider {
			return out[i].Provider < out[j].Provider
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *Store) getAccount(provider, id string) (Account, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range s.db.Accounts {
		if a.Provider == provider && a.ID == id {
			return a, true
		}
	}
	return Account{}, false
}

func (s *Store) mutateAccount(provider, id string, fn func(*Account) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.db.Accounts {
		if s.db.Accounts[i].Provider == provider && s.db.Accounts[i].ID == id {
			if err := fn(&s.db.Accounts[i]); err != nil {
				return err
			}
			s.db.Accounts[i].UpdatedAt = time.Now().UTC()
			return s.save()
		}
	}
	return os.ErrNotExist
}

func (a *App) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]any{"ok": true})
}


func (a *App) handleImport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}
	var req struct {
		Provider  string   `json:"provider"`
		AccountID string   `json:"account_id"`
		Label     string   `json:"label"`
		Token     TokenSet `json:"token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if req.Provider == "" || req.AccountID == "" {
		http.Error(w, "provider and account_id required", 400)
		return
	}
	if req.Token.ExpiresAt.IsZero() {
		req.Token.ExpiresAt = time.Now().UTC().Add(time.Hour)
	}
	if err := a.st.upsertAccount(Account{
		ID:       req.AccountID,
		Provider: req.Provider,
		Label:    req.Label,
		Enabled:  true,
		Token:    req.Token,
	}); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (a *App) handleProviders(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/providers/")
	parts := strings.Split(rest, "/")
	if len(parts) < 2 {
		http.Error(w, "bad path", 404)
		return
	}
	provider, action := parts[0], parts[1]
	switch action {
	case "oauth":
		a.handleOAuth(provider, parts[2:], w, r)
	case "accounts":
		a.handleAccounts(provider, parts[2:], w, r)
	case "select":
		a.handleSelect(provider, w, r)
	case "models":
		a.handleModels(provider, w, r)
	case "invoke":
		a.handleInvoke(provider, w, r)
	default:
		http.Error(w, "not found", 404)
	}
}

func (a *App) handleOAuth(provider string, parts []string, w http.ResponseWriter, r *http.Request) {
	if len(parts) == 0 {
		http.Error(w, "missing oauth action", 404)
		return
	}
	pcfg, ok := a.cfg.Providers[provider]
	if !ok {
		http.Error(w, "unknown provider", 404)
		return
	}
	switch parts[0] {
	case "start":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", 405)
			return
		}
		var req struct {
			AccountID string `json:"account_id"`
			ProjectID string `json:"project_id,omitempty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		verifier, challenge, err := pkce()
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		state, err := randString(24)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		vals := url.Values{}
		vals.Set("response_type", "code")
		vals.Set("client_id", pcfg.OAuth.ClientID)
		vals.Set("redirect_uri", pcfg.OAuth.RedirectURL)
		vals.Set("scope", strings.Join(pcfg.OAuth.Scopes, " "))
		vals.Set("state", state)
		vals.Set("code_challenge", challenge)
		vals.Set("code_challenge_method", "S256")
		for k, v := range pcfg.OAuth.ExtraAuthParams {
			vals.Set(k, v)
		}
		extra := map[string]string{}
		if req.ProjectID != "" {
			extra["project_id"] = req.ProjectID
		}
		if err := a.st.putPending(PendingAuth{
			Provider:     provider,
			AccountID:    req.AccountID,
			State:        state,
			CodeVerifier: verifier,
			CreatedAt:    time.Now().UTC(),
			Extra:        extra,
		}); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		writeJSON(w, 200, map[string]any{
			"url":        pcfg.OAuth.AuthURL + "?" + vals.Encode(),
			"state":      state,
			"provider":   provider,
			"account_id": req.AccountID,
			"meta":       extra,
		})
	case "finish":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", 405)
			return
		}
		var req struct {
			Input string `json:"input"`
			State string `json:"state,omitempty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		code, state, err := parseCodeOrRedirect(req.Input)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if req.State != "" {
			state = req.State
		}
		acc, err := a.finishOAuth(r.Context(), provider, code, state)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		writeJSON(w, 200, acc)
	default:
		http.Error(w, "not found", 404)
	}
}

func (a *App) handleOAuthCallback(w http.ResponseWriter, r *http.Request) {
	provider := strings.TrimPrefix(r.URL.Path, "/oauth/callback/")
	code := r.URL.Query().Get("code")
	state := r.URL.Query().Get("state")
	if provider == "" || code == "" || state == "" {
		http.Error(w, "missing code/state/provider", 400)
		return
	}
	acc, err := a.finishOAuth(r.Context(), provider, code, state)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprintf(w, "<html><body><h1>Authentication successful</h1><p>provider=%s account=%s email=%s</p><p>You can close this page.</p></body></html>", acc.Provider, acc.ID, acc.Token.Email)
}

func (a *App) finishOAuth(ctx context.Context, provider, code, state string) (Account, error) {
	pending, ok := a.st.getPending(state)
	if !ok {
		return Account{}, fmt.Errorf("unknown oauth state")
	}
	if pending.Provider != provider {
		return Account{}, fmt.Errorf("state/provider mismatch")
	}
	pcfg := a.cfg.Providers[provider]
	tok, err := exchangeOAuth(ctx, pcfg.OAuth, code, pending.CodeVerifier)
	if err != nil {
		return Account{}, err
	}
	ts := TokenSet{
		AccessToken:  tok.AccessToken,
		RefreshToken: tok.RefreshToken,
		IDToken:      tok.IDToken,
		TokenType:    tok.TokenType,
		ExpiresAt:    time.Now().UTC().Add(time.Duration(tok.ExpiresIn) * time.Second),
		Scope:        tok.Scope,
		Extra:        map[string]string{},
	}
	claims := decodeJWTClaims(tok.AccessToken)
	ts.AccountID, ts.WorkspaceID, ts.Email = extractAccountishFields(claims)
	if provider == "antigravity" {
		if ts.Email == "" {
			if email, err := fetchGoogleEmail(ctx, tok.AccessToken, pcfg.API.ExtraHeaders); err == nil {
				ts.Email = email
			}
		}
		if proj := pending.Extra["project_id"]; proj != "" {
			ts.ProjectID = proj
		}
	}
	acc := Account{
		ID:       pending.AccountID,
		Provider: provider,
		Enabled:  true,
		Token:    ts,
	}
	if old, ok := a.st.getAccount(provider, pending.AccountID); ok {
		acc.Label = old.Label
		acc.Usage = old.Usage
		acc.CreatedAt = old.CreatedAt
	}
	if err := a.st.upsertAccount(acc); err != nil {
		return Account{}, err
	}
	_ = a.st.deletePending(state)
	saved, _ := a.st.getAccount(provider, pending.AccountID)
	return saved, nil
}

func (a *App) handleAccounts(provider string, parts []string, w http.ResponseWriter, r *http.Request) {
	if len(parts) == 0 {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", 405)
			return
		}
		writeJSON(w, 200, a.st.listAccounts(provider))
		return
	}
	accountID := parts[0]
	if len(parts) == 1 {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", 405)
			return
		}
		if acc, ok := a.st.getAccount(provider, accountID); ok {
			writeJSON(w, 200, acc)
			return
		}
		http.Error(w, "not found", 404)
		return
	}
	if parts[1] == "usage" {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", 405)
			return
		}
		if acc, ok := a.st.getAccount(provider, accountID); ok {
			writeJSON(w, 200, acc.Usage)
			return
		}
		http.Error(w, "not found", 404)
		return
	}
	http.Error(w, "not found", 404)
}

func (a *App) handleSelect(provider string, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}
	acc, err := a.selectAccount(provider)
	if err != nil {
		http.Error(w, err.Error(), 404)
		return
	}
	writeJSON(w, 200, acc)
}

func (a *App) handleModels(provider string, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", 405)
		return
	}
	accountID := r.URL.Query().Get("account_id")
	switch provider {
	case "codex":
		resp, err := a.invokeCodex(r.Context(), InvokeRequest{
			AccountID: accountID,
			Method:    http.MethodGet,
			Path:      a.cfg.Providers["codex"].API.ModelsPath,
		})
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		passthrough(w, resp)
	case "antigravity":
		writeJSON(w, 200, map[string]any{
			"data": []map[string]string{
				{"id": "claude-sonnet-4-6"},
				{"id": "claude-opus-4-6-thinking"},
				{"id": "gemini-3-pro-high"},
				{"id": "gemini-3-pro-low"},
				{"id": "gpt-oss-120b-medium"},
			},
		})
	default:
		http.Error(w, "unsupported provider", 400)
	}
}

func (a *App) handleInvoke(provider string, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}
	var req InvokeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()

	var (
		resp InvokeResponse
		err  error
	)
	switch provider {
	case "codex":
		resp, err = a.invokeCodex(ctx, req)
	case "antigravity":
		resp, err = a.invokeAntigravity(ctx, req)
	default:
		http.Error(w, "unsupported provider", 400)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	passthrough(w, resp)
}

func (a *App) selectAccount(provider string) (Account, error) {
	accounts := a.st.listAccounts(provider)
	now := time.Now().UTC()
	usable := make([]Account, 0, len(accounts))
	for _, acc := range accounts {
		if !acc.Enabled {
			continue
		}
		if acc.CooldownUntil != nil && acc.CooldownUntil.After(now) {
			continue
		}
		if acc.Usage.RemoteRemaining != nil && *acc.Usage.RemoteRemaining <= 0 {
			continue
		}
		usable = append(usable, acc)
	}
	if len(usable) == 0 {
		return Account{}, fmt.Errorf("no usable accounts for provider %s", provider)
	}
	sort.Slice(usable, func(i, j int) bool {
		if usable[i].RoundRobinSeq == usable[j].RoundRobinSeq {
			return usable[i].ID < usable[j].ID
		}
		return usable[i].RoundRobinSeq < usable[j].RoundRobinSeq
	})
	chosen := usable[0]
	_ = a.st.mutateAccount(provider, chosen.ID, func(acc *Account) error {
		acc.RoundRobinSeq = time.Now().UnixNano()
		now2 := time.Now().UTC()
		acc.LastUsedAt = &now2
		return nil
	})
	updated, _ := a.st.getAccount(provider, chosen.ID)
	return updated, nil
}

func (a *App) ensureFresh(ctx context.Context, provider string, acc *Account) error {
	if acc.Token.RefreshToken == "" || time.Until(acc.Token.ExpiresAt) > 2*time.Minute {
		return nil
	}
	pcfg := a.cfg.Providers[provider]
	tok, err := refreshOAuth(ctx, pcfg.OAuth, acc.Token.RefreshToken)
	if err != nil {
		return err
	}
	acc.Token.AccessToken = tok.AccessToken
	acc.Token.RefreshToken = tok.RefreshToken
	acc.Token.IDToken = tok.IDToken
	acc.Token.TokenType = tok.TokenType
	acc.Token.ExpiresAt = time.Now().UTC().Add(time.Duration(tok.ExpiresIn) * time.Second)
	if tok.Scope != "" {
		acc.Token.Scope = tok.Scope
	}
	claims := decodeJWTClaims(tok.AccessToken)
	acct, ws, email := extractAccountishFields(claims)
	if acct != "" {
		acc.Token.AccountID = acct
	}
	if ws != "" {
		acc.Token.WorkspaceID = ws
	}
	if email != "" {
		acc.Token.Email = email
	}
	return a.st.upsertAccount(*acc)
}

func (a *App) invokeCodex(ctx context.Context, req InvokeRequest) (InvokeResponse, error) {
	pcfg := a.cfg.Providers["codex"]
	acc, err := a.resolveAccount("codex", req.AccountID)
	if err != nil {
		return InvokeResponse{}, err
	}
	if err := a.ensureFresh(ctx, "codex", &acc); err != nil {
		return InvokeResponse{}, err
	}
	path := req.Path
	if path == "" {
		path = pcfg.API.ResponsesPath
	}
	return a.doJSONRequest(ctx, "codex", pcfg.API.BaseURL+path, &acc, req.Method, req.Headers, req.Body)
}

func (a *App) invokeAntigravity(ctx context.Context, req InvokeRequest) (InvokeResponse, error) {
	pcfg := a.cfg.Providers["antigravity"]
	acc, err := a.resolveAccount("antigravity", req.AccountID)
	if err != nil {
		return InvokeResponse{}, err
	}
	if err := a.ensureFresh(ctx, "antigravity", &acc); err != nil {
		return InvokeResponse{}, err
	}

	var body map[string]any
	if len(req.Body) > 0 {
		if err := json.Unmarshal(req.Body, &body); err != nil {
			return InvokeResponse{}, err
		}
	} else {
		body = map[string]any{}
	}
	if req.Model != "" {
		body["model"] = req.Model
	}
	if req.ProjectID != "" {
		body["project"] = req.ProjectID
	} else if acc.Token.ProjectID != "" {
		body["project"] = acc.Token.ProjectID
	}
	if _, ok := body["userAgent"]; !ok {
		body["userAgent"] = "antigravity"
	}
	if _, ok := body["requestId"]; !ok {
		rid, _ := randString(12)
		body["requestId"] = rid
	}
	raw, _ := json.Marshal(body)
	return a.doJSONRequest(ctx, "antigravity", pcfg.API.BaseURL+pcfg.API.GeneratePath, &acc, http.MethodPost, req.Headers, raw)
}

func (a *App) resolveAccount(provider, accountID string) (Account, error) {
	if accountID != "" {
		if acc, ok := a.st.getAccount(provider, accountID); ok {
			return acc, nil
		}
		return Account{}, fmt.Errorf("account %s/%s not found", provider, accountID)
	}
	return a.selectAccount(provider)
}

func (a *App) doJSONRequest(ctx context.Context, provider, target string, acc *Account, method string, hdrs map[string]string, body []byte) (InvokeResponse, error) {
	if method == "" {
		if len(body) > 0 {
			method = http.MethodPost
		} else {
			method = http.MethodGet
		}
	}
	req, _ := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	pcfg := a.cfg.Providers[provider]
	for k, v := range pcfg.API.ExtraHeaders {
		req.Header.Set(k, v)
	}
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	req.Header.Set("Authorization", "Bearer "+acc.Token.AccessToken)
	if provider == "codex" && acc.Token.AccountID != "" {
		req.Header.Set("ChatGPT-Account-ID", acc.Token.AccountID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		_ = a.noteResult(provider, acc.ID, 0, nil, err)
		return InvokeResponse{}, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	headers := flattenHeaders(resp.Header)
	_ = a.noteResult(provider, acc.ID, resp.StatusCode, headers, nil)
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusForbidden {
		_ = a.st.mutateAccount(provider, acc.ID, func(ac *Account) error {
			cd := time.Now().UTC().Add(10 * time.Minute)
			ac.CooldownUntil = &cd
			return nil
		})
	}
	return InvokeResponse{
		StatusCode: resp.StatusCode,
		Headers:    headers,
		Body:       raw,
		AccountID:  acc.ID,
	}, nil
}

func (a *App) noteResult(provider, accountID string, status int, headers map[string]string, callErr error) error {
	return a.st.mutateAccount(provider, accountID, func(acc *Account) error {
		now := time.Now().UTC()
		acc.Usage.Requests++
		acc.Usage.LastHTTPStatus = status
		acc.Usage.LastSeenHeaders = headers
		acc.Usage.LastObservedAt = &now
		if callErr != nil {
			acc.Usage.Failures++
			acc.Usage.LastError = callErr.Error()
			acc.FailureCount++
			return nil
		}
		if status >= 200 && status < 300 {
			acc.Usage.Successes++
			acc.Usage.LastError = ""
			if acc.FailureCount > 0 {
				acc.FailureCount--
			}
		} else {
			acc.Usage.Failures++
			acc.FailureCount++
			acc.Usage.LastError = fmt.Sprintf("http_%d", status)
			if status == http.StatusTooManyRequests {
				acc.Usage.RateLimited++
			}
		}
		parseUsageHeaders(&acc.Usage, headers)
		return nil
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func passthrough(w http.ResponseWriter, resp InvokeResponse) {
	for k, v := range resp.Headers {
		lk := strings.ToLower(k)
		if lk == "content-length" || lk == "transfer-encoding" {
			continue
		}
		w.Header().Set(k, v)
	}
	if _, ok := resp.Headers["Content-Type"]; !ok {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(resp.Body)
}

func pkce() (string, string, error) {
	verifier, err := randString(32)
	if err != nil {
		return "", "", err
	}
	sum := sha256.Sum256([]byte(verifier))
	return verifier, base64.RawURLEncoding.EncodeToString(sum[:]), nil
}

func randString(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func decodeJWTClaims(tok string) map[string]any {
	parts := strings.Split(tok, ".")
	if len(parts) < 2 {
		return nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil
	}
	return out
}

func extractAccountishFields(claims map[string]any) (accountID, workspaceID, email string) {
	if claims == nil {
		return "", "", ""
	}
	for _, k := range []string{"accountId", "account_id", "chatgpt_account_id", "org_id", "organization_id"} {
		if v, ok := claims[k].(string); ok && v != "" {
			accountID = v
			break
		}
	}
	if v, ok := claims["email"].(string); ok {
		email = v
	}
	for _, k := range []string{"workspace_id", "workspaceId", "organization_id"} {
		if v, ok := claims[k].(string); ok && v != "" {
			workspaceID = v
			break
		}
	}
	return
}

func parseCodeOrRedirect(input string) (string, string, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return "", "", fmt.Errorf("empty code or redirect URL")
	}
	if !strings.Contains(input, "://") && !strings.Contains(input, "?") {
		return input, "", nil
	}
	u, err := url.Parse(input)
	if err != nil {
		return "", "", err
	}
	q := u.Query()
	return q.Get("code"), q.Get("state"), nil
}

func exchangeOAuth(ctx context.Context, cfg OAuthConfig, code, verifier string) (TokenResponse, error) {
	vals := url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {cfg.ClientID},
		"code":          {code},
		"redirect_uri":  {cfg.RedirectURL},
		"code_verifier": {verifier},
	}
	if cfg.ClientSecret != "" {
		vals.Set("client_secret", cfg.ClientSecret)
	}
	for k, v := range cfg.ExtraTokenParams {
		vals.Set(k, v)
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, cfg.TokenURL, strings.NewReader(vals.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return TokenResponse{}, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return TokenResponse{}, fmt.Errorf("token exchange failed: %s", strings.TrimSpace(string(raw)))
	}
	var tok TokenResponse
	if err := json.Unmarshal(raw, &tok); err != nil {
		return TokenResponse{}, err
	}
	return tok, nil
}

func refreshOAuth(ctx context.Context, cfg OAuthConfig, refreshToken string) (TokenResponse, error) {
	vals := url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {cfg.ClientID},
		"refresh_token": {refreshToken},
	}
	if cfg.ClientSecret != "" {
		vals.Set("client_secret", cfg.ClientSecret)
	}
	for k, v := range cfg.ExtraTokenParams {
		vals.Set(k, v)
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, cfg.TokenURL, strings.NewReader(vals.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return TokenResponse{}, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return TokenResponse{}, fmt.Errorf("refresh failed: %s", strings.TrimSpace(string(raw)))
	}
	var tok TokenResponse
	if err := json.Unmarshal(raw, &tok); err != nil {
		return TokenResponse{}, err
	}
	if tok.RefreshToken == "" {
		tok.RefreshToken = refreshToken
	}
	return tok, nil
}

func fetchGoogleEmail(ctx context.Context, accessToken string, extraHeaders map[string]string) (string, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://www.googleapis.com/oauth2/v1/userinfo?alt=json", nil)
	req.Header.Set("Authorization", "Bearer "+accessToken)
	for k, v := range extraHeaders {
		if !strings.EqualFold(k, "Content-Type") {
			req.Header.Set(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var payload struct {
		Email string `json:"email"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", err
	}
	return payload.Email, nil
}

func flattenHeaders(h http.Header) map[string]string {
	out := map[string]string{}
	for k, v := range h {
		out[k] = strings.Join(v, ", ")
	}
	return out
}

func parseUsageHeaders(dst *UsageSnapshot, headers map[string]string) {
	if dst == nil || headers == nil {
		return
	}
	for k, v := range headers {
		lk := strings.ToLower(k)
		if strings.Contains(lk, "remaining") {
			if f, err := parseFloatMaybe(v); err == nil {
				dst.RemoteRemaining = &f
			}
		}
		if strings.Contains(lk, "reset") {
			dst.RemoteWindowLabel = v
		}
	}
}

func parseFloatMaybe(s string) (float64, error) {
	s = strings.TrimSpace(s)
	var f float64
	_, err := fmt.Sscanf(s, "%f", &f)
	return f, err
}
