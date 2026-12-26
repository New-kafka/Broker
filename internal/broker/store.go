package broker

import (
	"context"
	"errors"
)

var (
	ErrInvalidKey  = errors.New("invalid key name")
	ErrKeyExists   = errors.New("key already exists")
	ErrKeyNotFound = errors.New("key not found")
	ErrAckConflict = errors.New("queue is empty or front message does not match")
)

// KeyInfo describes one queue as returned by ListKeys.
type KeyInfo struct {
	Key      string `json:"key"`
	IsMaster bool   `json:"isMaster"`
	Depth    int64  `json:"depth"`
}

// Store is the storage contract used by the HTTP layer. *Broker implements it.
// Empty results are not errors: Pop and Front report found=false instead.
type Store interface {
	Ping(ctx context.Context) error
	AddKey(ctx context.Context, key string, isMaster bool) error
	DeleteKey(ctx context.Context, key string) error
	ListKeys(ctx context.Context) ([]KeyInfo, error)
	SetKeyMaster(ctx context.Context, key string, isMaster bool) error
	Push(ctx context.Context, key string, value []byte) error
	PushBatch(ctx context.Context, key string, values [][]byte) (int, error)
	Pop(ctx context.Context, key string) (value []byte, found bool, err error)
	Ack(ctx context.Context, key string, value []byte) error
	Export(ctx context.Context, key string) ([][]byte, error)
	Import(ctx context.Context, key string, isMaster bool, values [][]byte) error
	Front(ctx context.Context) (key string, value []byte, found bool, err error)
}

var _ Store = (*Broker)(nil)
