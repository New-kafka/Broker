package config

import (
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/spf13/viper"
)

const (
	DefaultName            = "broker"
	DefaultHealthCheckPath = "/healthz"
	DefaultLogLevel        = "info"
	DefaultMaxBodyBytes    = int64(4 << 20)
	DefaultShutdownTimeout = 10 * time.Second
	DefaultSSLMode         = "disable"
	DefaultMaxOpenConns    = 20
	DefaultMaxIdleConns    = 5
)

// namePattern is a valid Prometheus metric namespace.
var namePattern = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)

type Postgres struct {
	Host         string `mapstructure:"host"`
	Port         int    `mapstructure:"port"`
	User         string `mapstructure:"user"`
	Password     string `mapstructure:"password"`
	Dbname       string `mapstructure:"dbname"`
	SSLMode      string `mapstructure:"sslmode"`
	MaxOpenConns int    `mapstructure:"max_open_conns"`
	MaxIdleConns int    `mapstructure:"max_idle_conns"`
}

type Config struct {
	Name            string        `mapstructure:"name"`
	Port            int           `mapstructure:"port"`
	HealthCheckPath string        `mapstructure:"health_check_path"`
	LogLevel        string        `mapstructure:"log_level"`
	APIKey          string        `mapstructure:"api_key"`
	MaxBodyBytes    int64         `mapstructure:"max_body_bytes"`
	ShutdownTimeout time.Duration `mapstructure:"shutdown_timeout"`
	Postgres        Postgres      `mapstructure:"postgres"`
}

// Load reads <dir>/config.yml. API_KEY and POSTGRES_PASSWORD env vars override the
// file. Defaults are applied, then required values are checked.
func Load(dir string) (*Config, error) {
	v := viper.New()
	v.SetConfigName("config")
	v.AddConfigPath(dir)
	if err := v.BindEnv("api_key", "API_KEY"); err != nil {
		return nil, fmt.Errorf("bind env API_KEY: %w", err)
	}
	if err := v.BindEnv("postgres.password", "POSTGRES_PASSWORD"); err != nil {
		return nil, fmt.Errorf("bind env POSTGRES_PASSWORD: %w", err)
	}
	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("read config from %s: %w", dir, err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}
	applyDefaults(&cfg)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func applyDefaults(c *Config) {
	if c.Name == "" {
		c.Name = DefaultName
	}
	if c.HealthCheckPath == "" {
		c.HealthCheckPath = DefaultHealthCheckPath
	}
	if c.LogLevel == "" {
		c.LogLevel = DefaultLogLevel
	}
	if c.MaxBodyBytes == 0 {
		c.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = DefaultShutdownTimeout
	}
	if c.Postgres.SSLMode == "" {
		c.Postgres.SSLMode = DefaultSSLMode
	}
	if c.Postgres.MaxOpenConns == 0 {
		c.Postgres.MaxOpenConns = DefaultMaxOpenConns
	}
	if c.Postgres.MaxIdleConns == 0 {
		c.Postgres.MaxIdleConns = DefaultMaxIdleConns
	}
}

// Validate reports every missing required value in one error, then every invalid value.
func (c *Config) Validate() error {
	var missing []string
	if c.Port == 0 {
		missing = append(missing, "port")
	}
	if c.Postgres.Host == "" {
		missing = append(missing, "postgres.host")
	}
	if c.Postgres.Port == 0 {
		missing = append(missing, "postgres.port")
	}
	if c.Postgres.User == "" {
		missing = append(missing, "postgres.user")
	}
	if c.Postgres.Password == "" {
		missing = append(missing, "postgres.password (or env POSTGRES_PASSWORD)")
	}
	if c.Postgres.Dbname == "" {
		missing = append(missing, "postgres.dbname")
	}
	if len(missing) > 0 {
		return fmt.Errorf("config: missing required values: %s", strings.Join(missing, ", "))
	}

	var problems []string
	if !validPort(c.Port) {
		problems = append(problems, "port must be 1-65535")
	}
	if !validPort(c.Postgres.Port) {
		problems = append(problems, "postgres.port must be 1-65535")
	}
	if !namePattern.MatchString(c.Name) {
		problems = append(problems, "name must match "+namePattern.String())
	}
	if !strings.HasPrefix(c.HealthCheckPath, "/") {
		problems = append(problems, "health_check_path must start with /")
	}
	if _, err := logrus.ParseLevel(c.LogLevel); err != nil {
		problems = append(problems, "log_level: "+err.Error())
	}
	if c.MaxBodyBytes <= 0 {
		problems = append(problems, "max_body_bytes must be > 0")
	}
	if c.ShutdownTimeout <= 0 {
		problems = append(problems, "shutdown_timeout must be > 0")
	}
	if c.Postgres.MaxOpenConns <= 0 {
		problems = append(problems, "postgres.max_open_conns must be > 0")
	}
	if c.Postgres.MaxIdleConns < 0 {
		problems = append(problems, "postgres.max_idle_conns must be >= 0")
	}
	if len(problems) > 0 {
		return fmt.Errorf("config: invalid values: %s", strings.Join(problems, "; "))
	}
	return nil
}

func validPort(p int) bool {
	return p >= 1 && p <= 65535
}

// DSN builds a URL-form connection string. Credentials are escaped, so spaces,
// quotes or '@' in the password are safe.
func (p Postgres) DSN() string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(p.User, p.Password),
		Host:     net.JoinHostPort(p.Host, strconv.Itoa(p.Port)),
		Path:     "/" + p.Dbname,
		RawQuery: url.Values{"sslmode": {p.SSLMode}}.Encode(),
	}
	return u.String()
}
