package http_server

import (
	"github.com/gin-gonic/gin"
	"github.com/new-kafka/broker/internal/broker"
	ginprometheus "github.com/zsais/go-gin-prometheus"
)

// Options holds the router settings that come from config.
type Options struct {
	HealthCheckPath string
	APIKey          string
	MaxBodyBytes    int64
}

// NewRouter builds the HTTP engine. prom may be nil, which disables /metrics.
func NewRouter(store broker.Store, metrics *Metrics, prom *ginprometheus.Prometheus, opts Options) *gin.Engine {
	engine := gin.New()
	engine.HandleMethodNotAllowed = true
	engine.Use(gin.Recovery(), gin.Logger())
	if prom != nil {
		prom.Use(engine)
	}
	engine.Use(bodyLimit(opts.MaxBodyBytes), apiKeyAuth(opts.APIKey, opts.HealthCheckPath, metricsPath))

	h := &handler{store: store, metrics: metrics}
	engine.GET(opts.HealthCheckPath, h.healthz)

	engine.POST("/key", h.addKey)
	engine.GET("/keys", h.listKeys)
	engine.DELETE("/key/:key", h.deleteKey)
	engine.POST("/key/:key/set_master", h.setMaster)
	engine.POST("/key/:key/push", h.push)
	engine.POST("/key/:key/push_batch", h.pushBatch)
	engine.POST("/key/:key/pop", h.pop)
	engine.POST("/key/:key/ack", h.ack)
	engine.POST("/key/:key/export", h.export)
	engine.POST("/import", h.importKey)
	engine.GET("/front", h.front)

	engine.NoRoute(func(c *gin.Context) {
		c.JSON(404, gin.H{"error": "route not found"})
	})
	engine.NoMethod(func(c *gin.Context) {
		c.JSON(405, gin.H{"error": "method not allowed"})
	})
	return engine
}
