package http_server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/new-kafka/broker/internal/broker"
	"github.com/new-kafka/broker/internal/types"
	log "github.com/sirupsen/logrus"
)

type handler struct {
	store   broker.Store
	metrics *Metrics
}

func fail(c *gin.Context, status int, msg string) {
	c.JSON(status, gin.H{"error": msg})
}

// bindJSON decodes the request body into dst. It writes 413 or 400 and returns false on failure.
func bindJSON(c *gin.Context, dst any) bool {
	if err := json.NewDecoder(c.Request.Body).Decode(dst); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			fail(c, http.StatusRequestEntityTooLarge, "request body too large")
			return false
		}
		fail(c, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

// keyParam validates the :key path parameter.
func keyParam(c *gin.Context) (string, bool) {
	key := c.Param("key")
	if err := broker.ValidateKey(key); err != nil {
		fail(c, http.StatusBadRequest, err.Error())
		return "", false
	}
	return key, true
}

// writeStoreError maps store errors to status codes. Storage details are logged, not returned.
func writeStoreError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, broker.ErrInvalidKey):
		fail(c, http.StatusBadRequest, err.Error())
	case errors.Is(err, broker.ErrKeyNotFound):
		fail(c, http.StatusNotFound, "key not found")
	case errors.Is(err, broker.ErrKeyExists):
		fail(c, http.StatusConflict, "key already exists")
	case errors.Is(err, broker.ErrAckConflict):
		fail(c, http.StatusConflict, broker.ErrAckConflict.Error())
	default:
		log.WithError(err).Error("storage operation failed")
		fail(c, http.StatusServiceUnavailable, "storage unavailable")
	}
}

func (h *handler) healthz(c *gin.Context) {
	if err := h.store.Ping(c.Request.Context()); err != nil {
		fail(c, http.StatusServiceUnavailable, err.Error())
		return
	}
	c.JSON(http.StatusOK, gin.H{"message": "ok"})
}

func (h *handler) addKey(c *gin.Context) {
	var req types.AddKeyRequest
	if !bindJSON(c, &req) {
		return
	}
	if err := broker.ValidateKey(req.Key); err != nil {
		fail(c, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.store.AddKey(c.Request.Context(), req.Key, req.IsMaster); err != nil {
		writeStoreError(c, err)
		return
	}
	log.WithFields(log.Fields{"key": req.Key, "master": req.IsMaster}).Info("key added")
	c.JSON(http.StatusOK, gin.H{"message": "ok", "key": req.Key})
}

func (h *handler) listKeys(c *gin.Context) {
	keys, err := h.store.ListKeys(c.Request.Context())
	if err != nil {
		writeStoreError(c, err)
		return
	}
	if keys == nil {
		// Always serialise an array, never null, so clients can iterate safely.
		keys = []broker.KeyInfo{}
	}
	c.JSON(http.StatusOK, gin.H{"keys": keys})
}

func (h *handler) deleteKey(c *gin.Context) {
	key, ok := keyParam(c)
	if !ok {
		return
	}
	if err := h.store.DeleteKey(c.Request.Context(), key); err != nil {
		writeStoreError(c, err)
		return
	}
	log.WithField("key", key).Info("key deleted")
	c.JSON(http.StatusOK, gin.H{"message": "ok"})
}

func (h *handler) setMaster(c *gin.Context) {
	key, ok := keyParam(c)
	if !ok {
		return
	}
	var req types.KeySetMasterRequest
	if !bindJSON(c, &req) {
		return
	}
	if req.MasterStatus == nil {
		fail(c, http.StatusBadRequest, "masterStatus is required")
		return
	}
	if err := h.store.SetKeyMaster(c.Request.Context(), key, *req.MasterStatus); err != nil {
		writeStoreError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"message": "ok"})
}

func (h *handler) push(c *gin.Context) {
	key, ok := keyParam(c)
	if !ok {
		return
	}
	var req types.KeyPushRequest
	if !bindJSON(c, &req) {
		return
	}
	if req.Value == nil {
		fail(c, http.StatusBadRequest, "value is required")
		return
	}
	if err := h.store.Push(c.Request.Context(), key, req.Value); err != nil {
		writeStoreError(c, err)
		return
	}
	h.metrics.Pushed.Inc()
	log.WithFields(log.Fields{"key": key, "bytes": len(req.Value)}).Debug("message pushed")
	c.JSON(http.StatusOK, gin.H{"message": "ok"})
}

func (h *handler) pushBatch(c *gin.Context) {
	key, ok := keyParam(c)
	if !ok {
		return
	}
	var req types.KeyPushBatchRequest
	if !bindJSON(c, &req) {
		return
	}
	if len(req.Values) == 0 {
		fail(c, http.StatusBadRequest, "values must not be empty")
		return
	}
	for i, v := range req.Values {
		if v == nil {
			fail(c, http.StatusBadRequest, fmt.Sprintf("values[%d] is required", i))
			return
		}
	}
	count, err := h.store.PushBatch(c.Request.Context(), key, req.Values)
	if err != nil {
		writeStoreError(c, err)
		return
	}
	h.metrics.Pushed.Add(float64(count))
	log.WithFields(log.Fields{"key": key, "count": count}).Debug("batch pushed")
	c.JSON(http.StatusOK, gin.H{"count": count})
}

func (h *handler) pop(c *gin.Context) {
	key, ok := keyParam(c)
	if !ok {
		return
	}
	value, found, err := h.store.Pop(c.Request.Context(), key)
	if err != nil {
		writeStoreError(c, err)
		return
	}
	if !found {
		c.Status(http.StatusNoContent)
		return
	}
	h.metrics.Popped.Inc()
	c.JSON(http.StatusOK, gin.H{"message": "ok", "key": key, "value": value})
}

func (h *handler) ack(c *gin.Context) {
	key, ok := keyParam(c)
	if !ok {
		return
	}
	var req types.KeyAckRequest
	if !bindJSON(c, &req) {
		return
	}
	if req.Value == nil {
		fail(c, http.StatusBadRequest, "value is required")
		return
	}
	if err := h.store.Ack(c.Request.Context(), key, req.Value); err != nil {
		writeStoreError(c, err)
		return
	}
	h.metrics.Acked.Inc()
	c.JSON(http.StatusOK, gin.H{"message": "ok"})
}

func (h *handler) export(c *gin.Context) {
	key, ok := keyParam(c)
	if !ok {
		return
	}
	values, err := h.store.Export(c.Request.Context(), key)
	if err != nil {
		writeStoreError(c, err)
		return
	}
	if values == nil {
		values = [][]byte{}
	}
	c.JSON(http.StatusOK, gin.H{"values": values})
}

func (h *handler) importKey(c *gin.Context) {
	var req types.ImportRequest
	if !bindJSON(c, &req) {
		return
	}
	if err := broker.ValidateKey(req.Key); err != nil {
		fail(c, http.StatusBadRequest, err.Error())
		return
	}
	for i, v := range req.Values {
		if v == nil {
			fail(c, http.StatusBadRequest, fmt.Sprintf("values[%d] is required", i))
			return
		}
	}
	if err := h.store.Import(c.Request.Context(), req.Key, req.IsMaster, req.Values); err != nil {
		writeStoreError(c, err)
		return
	}
	log.WithFields(log.Fields{"key": req.Key, "master": req.IsMaster, "count": len(req.Values)}).Info("key imported")
	c.JSON(http.StatusOK, gin.H{"message": "ok", "key": req.Key})
}

func (h *handler) front(c *gin.Context) {
	key, value, found, err := h.store.Front(c.Request.Context())
	if err != nil {
		writeStoreError(c, err)
		return
	}
	if !found {
		c.Status(http.StatusNoContent)
		return
	}
	h.metrics.Popped.Inc()
	c.JSON(http.StatusOK, gin.H{"key": key, "value": value})
}
