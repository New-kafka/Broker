package broker

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
	log "github.com/sirupsen/logrus"
)

const (
	// popSQL removes and returns the front message of one queue. SKIP LOCKED lets
	// concurrent consumers each take a different message without a process-wide lock.
	popSQL = `DELETE FROM messages WHERE id = (SELECT id FROM messages WHERE queue = $1 ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING value`
	// frontSQL is popSQL that also returns the queue name.
	frontSQL     = `DELETE FROM messages WHERE id = (SELECT id FROM messages WHERE queue = $1 ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING queue, value`
	frontRowSQL  = `SELECT id, value FROM messages WHERE queue = $1 ORDER BY id LIMIT 1 FOR UPDATE`
	pushSQL      = `INSERT INTO messages (queue, value) SELECT name, $2::bytea FROM queues WHERE name = $1`
	insertMsgSQL = `INSERT INTO messages (queue, value) VALUES ($1, $2)`
)

// dbtx is satisfied by both *sql.DB and *sql.Tx.
type dbtx interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Broker is the Postgres-backed queue store. It holds no locks of its own; atomicity
// comes from single statements and transactions, so it is safe to share and to run
// several instances against one database.
type Broker struct {
	db          *sql.DB
	frontCursor atomic.Uint64
}

// Open connects to Postgres, applies pool limits, verifies connectivity and runs the
// schema migration.
func Open(ctx context.Context, dsn string, maxOpen, maxIdle int) (*Broker, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(30 * time.Minute)

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	b := &Broker{db: db}
	if err := b.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return b, nil
}

// Close releases the connection pool.
func (b *Broker) Close() error {
	return b.db.Close()
}

// Ping checks database connectivity.
func (b *Broker) Ping(ctx context.Context) error {
	return b.db.PingContext(ctx)
}

func (b *Broker) migrate(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS queues (
			name TEXT PRIMARY KEY,
			is_master BOOLEAN NOT NULL DEFAULT false,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
		// Upgrades a queues table created by the old version, which had no created_at.
		`ALTER TABLE queues ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now()`,
		`CREATE TABLE IF NOT EXISTS messages (
			id BIGSERIAL PRIMARY KEY,
			queue TEXT NOT NULL REFERENCES queues(name) ON DELETE CASCADE,
			value BYTEA NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS messages_queue_id_idx ON messages (queue, id)`,
	}
	for _, stmt := range stmts {
		if _, err := b.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("migrate schema: %w", err)
		}
	}

	legacy, err := b.legacyTables(ctx)
	if err != nil {
		return err
	}
	if len(legacy) > 0 {
		log.WithField("tables", legacy).Warn("legacy per-queue tables found: they are NOT migrated or dropped; move their data into messages manually")
	}
	return nil
}

// legacyTables lists tables from the old one-table-per-queue layout (they have both
// id and value columns). They are only reported, never touched.
func (b *Broker) legacyTables(ctx context.Context) ([]string, error) {
	rows, err := b.db.QueryContext(ctx, `
		SELECT t.table_name
		FROM information_schema.tables t
		WHERE t.table_schema = current_schema()
		  AND t.table_type = 'BASE TABLE'
		  AND t.table_name NOT IN ('queues', 'messages')
		  AND EXISTS (SELECT 1 FROM information_schema.columns c
		              WHERE c.table_schema = t.table_schema AND c.table_name = t.table_name AND c.column_name = 'value')
		  AND EXISTS (SELECT 1 FROM information_schema.columns c
		              WHERE c.table_schema = t.table_schema AND c.table_name = t.table_name AND c.column_name = 'id')
		ORDER BY t.table_name`)
	if err != nil {
		return nil, fmt.Errorf("detect legacy tables: %w", err)
	}
	defer rows.Close()

	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan legacy table name: %w", err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate legacy tables: %w", err)
	}
	return names, nil
}

// AddKey creates an empty queue. ErrKeyExists if it is already present.
func (b *Broker) AddKey(ctx context.Context, key string, isMaster bool) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	return b.withTx(ctx, func(tx *sql.Tx) error {
		return insertQueue(ctx, tx, key, isMaster)
	})
}

// DeleteKey removes a queue and, through the cascade, all its messages.
func (b *Broker) DeleteKey(ctx context.Context, key string) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	res, err := b.db.ExecContext(ctx, `DELETE FROM queues WHERE name = $1`, key)
	if err != nil {
		return fmt.Errorf("delete key: %w", err)
	}
	n, err := rowsAffected(res)
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrKeyNotFound
	}
	return nil
}

// ListKeys returns every queue with its current depth.
func (b *Broker) ListKeys(ctx context.Context) ([]KeyInfo, error) {
	rows, err := b.db.QueryContext(ctx, `
		SELECT q.name, q.is_master, COUNT(m.id)
		FROM queues q
		LEFT JOIN messages m ON m.queue = q.name
		GROUP BY q.name, q.is_master
		ORDER BY q.name`)
	if err != nil {
		return nil, fmt.Errorf("list keys: %w", err)
	}
	defer rows.Close()

	keys := make([]KeyInfo, 0)
	for rows.Next() {
		var k KeyInfo
		if err := rows.Scan(&k.Key, &k.IsMaster, &k.Depth); err != nil {
			return nil, fmt.Errorf("scan key: %w", err)
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate keys: %w", err)
	}
	return keys, nil
}

// SetKeyMaster changes whether a queue is returned by Front.
func (b *Broker) SetKeyMaster(ctx context.Context, key string, isMaster bool) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	res, err := b.db.ExecContext(ctx, `UPDATE queues SET is_master = $2 WHERE name = $1`, key, isMaster)
	if err != nil {
		return fmt.Errorf("set master: %w", err)
	}
	n, err := rowsAffected(res)
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrKeyNotFound
	}
	return nil
}

// Push appends one message to a queue.
func (b *Broker) Push(ctx context.Context, key string, value []byte) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	res, err := b.db.ExecContext(ctx, pushSQL, key, nonNil(value))
	if err != nil {
		return fmt.Errorf("push: %w", err)
	}
	n, err := rowsAffected(res)
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrKeyNotFound
	}
	return nil
}

// PushBatch appends all values in one transaction. Either every message is stored or none.
func (b *Broker) PushBatch(ctx context.Context, key string, values [][]byte) (int, error) {
	if err := ValidateKey(key); err != nil {
		return 0, err
	}
	err := b.withTx(ctx, func(tx *sql.Tx) error {
		var one int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM queues WHERE name = $1 FOR SHARE`, key).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrKeyNotFound
		}
		if err != nil {
			return fmt.Errorf("lock key: %w", err)
		}
		for _, v := range values {
			if _, err := tx.ExecContext(ctx, insertMsgSQL, key, nonNil(v)); err != nil {
				return fmt.Errorf("insert message: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return len(values), nil
}

// Pop removes and returns the front message. found=false with a nil error means the
// queue exists but is empty. ErrKeyNotFound means the queue does not exist.
func (b *Broker) Pop(ctx context.Context, key string) ([]byte, bool, error) {
	if err := ValidateKey(key); err != nil {
		return nil, false, err
	}
	var value []byte
	err := b.db.QueryRowContext(ctx, popSQL, key).Scan(&value)
	if err == nil {
		return nonNil(value), true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, false, fmt.Errorf("pop: %w", err)
	}
	exists, err := keyExists(ctx, b.db, key)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		return nil, false, ErrKeyNotFound
	}
	return nil, false, nil
}

// Ack deletes the front message only if its value equals value. The row is locked
// while it is compared, so a concurrent pop cannot change it in between.
func (b *Broker) Ack(ctx context.Context, key string, value []byte) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	return b.withTx(ctx, func(tx *sql.Tx) error {
		var id int64
		var front []byte
		err := tx.QueryRowContext(ctx, frontRowSQL, key).Scan(&id, &front)
		if errors.Is(err, sql.ErrNoRows) {
			exists, err := keyExists(ctx, tx, key)
			if err != nil {
				return err
			}
			if !exists {
				return ErrKeyNotFound
			}
			return ErrAckConflict
		}
		if err != nil {
			return fmt.Errorf("ack: read front: %w", err)
		}
		if !bytes.Equal(front, value) {
			return ErrAckConflict
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE id = $1`, id); err != nil {
			return fmt.Errorf("ack: delete: %w", err)
		}
		return nil
	})
}

// Export returns all messages of a queue in order without removing them.
func (b *Broker) Export(ctx context.Context, key string) ([][]byte, error) {
	if err := ValidateKey(key); err != nil {
		return nil, err
	}
	var values [][]byte
	err := b.withTx(ctx, func(tx *sql.Tx) error {
		exists, err := keyExists(ctx, tx, key)
		if err != nil {
			return err
		}
		if !exists {
			return ErrKeyNotFound
		}
		rows, err := tx.QueryContext(ctx, `SELECT value FROM messages WHERE queue = $1 ORDER BY id`, key)
		if err != nil {
			return fmt.Errorf("export query: %w", err)
		}
		defer rows.Close()

		values = make([][]byte, 0)
		for rows.Next() {
			var v []byte
			if err := rows.Scan(&v); err != nil {
				return fmt.Errorf("export scan: %w", err)
			}
			values = append(values, nonNil(v))
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("export iterate: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return values, nil
}

// Import creates a queue and fills it with values in a single transaction. Any
// failure, including ErrKeyExists, leaves the database unchanged.
func (b *Broker) Import(ctx context.Context, key string, isMaster bool, values [][]byte) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	return b.withTx(ctx, func(tx *sql.Tx) error {
		if err := insertQueue(ctx, tx, key, isMaster); err != nil {
			return err
		}
		for _, v := range values {
			if _, err := tx.ExecContext(ctx, insertMsgSQL, key, nonNil(v)); err != nil {
				return fmt.Errorf("import message: %w", err)
			}
		}
		return nil
	})
}

// Front atomically pops the front message of one master queue. Masters are visited
// in a rotating order (name-sorted, cursor advanced on every call), so a busy master
// cannot starve the others. found=false means no master had a message.
func (b *Broker) Front(ctx context.Context) (string, []byte, bool, error) {
	masters, err := b.masterKeys(ctx)
	if err != nil {
		return "", nil, false, err
	}
	n := len(masters)
	if n == 0 {
		return "", nil, false, nil
	}

	start := (b.frontCursor.Add(1) - 1) % uint64(n)
	for i := 0; i < n; i++ {
		idx := int((start + uint64(i)) % uint64(n))
		var queue string
		var value []byte
		err := b.db.QueryRowContext(ctx, frontSQL, masters[idx]).Scan(&queue, &value)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return "", nil, false, fmt.Errorf("front: %w", err)
		}
		return queue, nonNil(value), true, nil
	}
	return "", nil, false, nil
}

func (b *Broker) masterKeys(ctx context.Context) ([]string, error) {
	rows, err := b.db.QueryContext(ctx, `SELECT name FROM queues WHERE is_master ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("list masters: %w", err)
	}
	defer rows.Close()

	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan master: %w", err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate masters: %w", err)
	}
	return names, nil
}

func (b *Broker) withTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	if err := fn(tx); err != nil {
		if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
			return errors.Join(err, fmt.Errorf("rollback: %w", rbErr))
		}
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

func insertQueue(ctx context.Context, q dbtx, key string, isMaster bool) error {
	_, err := q.ExecContext(ctx, `INSERT INTO queues (name, is_master) VALUES ($1, $2)`, key, isMaster)
	if isUniqueViolation(err) {
		return ErrKeyExists
	}
	if err != nil {
		return fmt.Errorf("insert queue: %w", err)
	}
	return nil
}

func keyExists(ctx context.Context, q dbtx, key string) (bool, error) {
	var one int
	err := q.QueryRowContext(ctx, `SELECT 1 FROM queues WHERE name = $1`, key).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check key: %w", err)
	}
	return true, nil
}

func isUniqueViolation(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == "23505"
}

func rowsAffected(res sql.Result) (int64, error) {
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("rows affected: %w", err)
	}
	return n, nil
}

// nonNil keeps empty payloads as [] rather than null in JSON and avoids NOT NULL violations.
func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}
