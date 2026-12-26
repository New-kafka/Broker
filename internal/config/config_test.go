package config

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func validConfig() *Config {
	return &Config{
		Name:            "broker",
		Port:            8080,
		HealthCheckPath: "/healthz",
		LogLevel:        "info",
		MaxBodyBytes:    DefaultMaxBodyBytes,
		ShutdownTimeout: time.Second,
		Postgres: Postgres{
			Host:         "db",
			Port:         5432,
			User:         "u",
			Password:     "p",
			Dbname:       "d",
			SSLMode:      "disable",
			MaxOpenConns: 1,
			MaxIdleConns: 1,
		},
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(c *Config)
		wantErr string
	}{
		{name: "valid", mutate: func(c *Config) {}},
		{name: "missing port", mutate: func(c *Config) { c.Port = 0 }, wantErr: "port"},
		{name: "missing postgres host", mutate: func(c *Config) { c.Postgres.Host = "" }, wantErr: "postgres.host"},
		{name: "missing postgres port", mutate: func(c *Config) { c.Postgres.Port = 0 }, wantErr: "postgres.port"},
		{name: "missing postgres user", mutate: func(c *Config) { c.Postgres.User = "" }, wantErr: "postgres.user"},
		{name: "missing postgres password", mutate: func(c *Config) { c.Postgres.Password = "" }, wantErr: "postgres.password"},
		{name: "missing postgres dbname", mutate: func(c *Config) { c.Postgres.Dbname = "" }, wantErr: "postgres.dbname"},
		{name: "port out of range", mutate: func(c *Config) { c.Port = 70000 }, wantErr: "port must be"},
		{name: "bad log level", mutate: func(c *Config) { c.LogLevel = "loud" }, wantErr: "log_level"},
		{name: "bad metric namespace", mutate: func(c *Config) { c.Name = "my-broker" }, wantErr: "name must match"},
		{name: "health path without slash", mutate: func(c *Config) { c.HealthCheckPath = "healthz" }, wantErr: "health_check_path"},
		{name: "zero body limit", mutate: func(c *Config) { c.MaxBodyBytes = 0 }, wantErr: "max_body_bytes"},
		{name: "zero open conns", mutate: func(c *Config) { c.Postgres.MaxOpenConns = 0 }, wantErr: "max_open_conns"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := validConfig()
			tc.mutate(c)
			err := c.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestDSNEscapesCredentials(t *testing.T) {
	p := Postgres{Host: "db.local", Port: 5433, User: "us er", Password: `p@ss w:rd/"x'`, Dbname: "my db", SSLMode: "disable"}
	u, err := url.Parse(p.DSN())
	if err != nil {
		t.Fatalf("DSN does not parse: %v", err)
	}
	if got := u.User.Username(); got != p.User {
		t.Errorf("user = %q, want %q", got, p.User)
	}
	if got, _ := u.User.Password(); got != p.Password {
		t.Errorf("password = %q, want %q", got, p.Password)
	}
	if u.Host != "db.local:5433" {
		t.Errorf("host = %q", u.Host)
	}
	if u.Path != "/my db" {
		t.Errorf("path = %q", u.Path)
	}
	if got := u.Query().Get("sslmode"); got != "disable" {
		t.Errorf("sslmode = %q", got)
	}
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return dir
}

const minimalYAML = `
port: 8080
postgres:
  host: db
  port: 5432
  user: u
  dbname: d
`

func TestLoadAppliesDefaultsAndEnv(t *testing.T) {
	t.Setenv("POSTGRES_PASSWORD", "from-env")
	t.Setenv("API_KEY", "k3y")
	cfg, err := Load(writeConfig(t, minimalYAML))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Name != DefaultName || cfg.HealthCheckPath != DefaultHealthCheckPath || cfg.LogLevel != DefaultLogLevel {
		t.Errorf("defaults not applied: %+v", cfg)
	}
	if cfg.MaxBodyBytes != 4<<20 {
		t.Errorf("MaxBodyBytes = %d", cfg.MaxBodyBytes)
	}
	if cfg.Postgres.Password != "from-env" {
		t.Errorf("password not taken from env: %q", cfg.Postgres.Password)
	}
	if cfg.APIKey != "k3y" {
		t.Errorf("api key not taken from env: %q", cfg.APIKey)
	}
}

func TestLoadReportsMissingRequired(t *testing.T) {
	t.Setenv("POSTGRES_PASSWORD", "")
	_, err := Load(writeConfig(t, minimalYAML))
	if err == nil {
		t.Fatal("expected error for missing postgres password")
	}
	if !strings.Contains(err.Error(), "postgres.password") {
		t.Fatalf("error %q does not name postgres.password", err)
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load(t.TempDir()); err == nil {
		t.Fatal("expected error when config.yml is absent")
	}
}
