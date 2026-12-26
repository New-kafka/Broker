package http_server

import (
	"crypto/subtle"
	"net/http"

	"github.com/gin-gonic/gin"
)

const (
	apiKeyHeader = "X-API-Key"
	metricsPath  = "/metrics"
)

// bodyLimit caps every request body. Handlers turn the resulting error into 413.
func bodyLimit(maxBytes int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.Body != nil {
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxBytes)
		}
		c.Next()
	}
}

// apiKeyAuth requires X-API-Key on every route except the listed public paths.
// An empty apiKey disables the check (the caller logs a warning).
func apiKeyAuth(apiKey string, public ...string) gin.HandlerFunc {
	if apiKey == "" {
		return func(c *gin.Context) { c.Next() }
	}
	want := []byte(apiKey)
	exempt := make(map[string]struct{}, len(public))
	for _, p := range public {
		exempt[p] = struct{}{}
	}
	return func(c *gin.Context) {
		if _, ok := exempt[c.Request.URL.Path]; ok {
			c.Next()
			return
		}
		got := []byte(c.GetHeader(apiKeyHeader))
		if subtle.ConstantTimeCompare(got, want) != 1 {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "missing or invalid " + apiKeyHeader})
			return
		}
		c.Next()
	}
}
