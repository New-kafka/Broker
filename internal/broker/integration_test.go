package broker

// DB-backed tests. They run only when TEST_DATABASE_URL points at a scratch Postgres
// database (for example postgres://user:pass@localhost:5432/broker_test?sslmode=disable).
// Every test uses its own key names and deletes them afterwards. The trigger test
// creates and drops a trigger on the messages table.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

func testDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping DB-backed test")
	}
	return dsn
}

func openTestBroker(t *testing.T) *Broker {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	b, err := Open(ctx, testDSN(t), 5, 2)
	if err != nil {
		t.Fatalf("open broker: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// uniqueName returns a valid key name unique to this run and registers its removal.
func uniqueName(t *testing.T, b *Broker, suffix string) string {
	t.Helper()
	name := fmt.Sprintf("it%d%s", time.Now().UnixNano(), suffix)
	t.Cleanup(func() { _ = b.DeleteKey(context.Background(), name) })
	return name
}

func mustAdd(t *testing.T, b *Broker, key string, master bool) {
	t.Helper()
	if err := b.AddKey(context.Background(), key, master); err != nil {
		t.Fatalf("AddKey(%s): %v", key, err)
	}
}

func mustPush(t *testing.T, b *Broker, key string, values ...string) {
	t.Helper()
	for _, v := range values {
		if err := b.Push(context.Background(), key, []byte(v)); err != nil {
			t.Fatalf("Push(%s): %v", key, err)
		}
	}
}

func TestIntegrationFIFO(t *testing.T) {
	b := openTestBroker(t)
	ctx := context.Background()
	key := uniqueName(t, b, "fifo")
	mustAdd(t, b, key, false)
	mustPush(t, b, key, "one", "two", "three")

	for _, want := range []string{"one", "two", "three"} {
		got, found, err := b.Pop(ctx, key)
		if err != nil {
			t.Fatalf("Pop: %v", err)
		}
		if !found {
			t.Fatalf("Pop: queue empty, want %q", want)
		}
		if string(got) != want {
			t.Fatalf("Pop = %q, want %q", got, want)
		}
	}

	_, found, err := b.Pop(ctx, key)
	if err != nil {
		t.Fatalf("Pop on empty queue: %v", err)
	}
	if found {
		t.Fatal("Pop on empty queue returned a value")
	}

	missing := uniqueName(t, b, "missing")
	if _, _, err := b.Pop(ctx, missing); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Pop on missing key: err = %v, want ErrKeyNotFound", err)
	}
}

func TestIntegrationAckMismatch(t *testing.T) {
	b := openTestBroker(t)
	ctx := context.Background()
	key := uniqueName(t, b, "ack")
	mustAdd(t, b, key, false)
	mustPush(t, b, key, "a", "b")

	if err := b.Ack(ctx, key, []byte("b")); !errors.Is(err, ErrAckConflict) {
		t.Fatalf("Ack with non-front value: err = %v, want ErrAckConflict", err)
	}
	if err := b.Ack(ctx, key, []byte("a")); err != nil {
		t.Fatalf("Ack front value: %v", err)
	}
	got, found, err := b.Pop(ctx, key)
	if err != nil || !found || string(got) != "b" {
		t.Fatalf("after ack, Pop = (%q, %v, %v), want (b, true, nil)", got, found, err)
	}
	if err := b.Ack(ctx, key, []byte("x")); !errors.Is(err, ErrAckConflict) {
		t.Fatalf("Ack on empty queue: err = %v, want ErrAckConflict", err)
	}

	missing := uniqueName(t, b, "nokey")
	if err := b.Ack(ctx, missing, []byte("x")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Ack on missing key: err = %v, want ErrKeyNotFound", err)
	}
}

func TestIntegrationAddKeyExists(t *testing.T) {
	b := openTestBroker(t)
	key := uniqueName(t, b, "dup")
	mustAdd(t, b, key, false)
	if err := b.AddKey(context.Background(), key, true); !errors.Is(err, ErrKeyExists) {
		t.Fatalf("second AddKey: err = %v, want ErrKeyExists", err)
	}
}

func TestIntegrationPushBatchAndListKeys(t *testing.T) {
	b := openTestBroker(t)
	ctx := context.Background()
	key := uniqueName(t, b, "batch")
	mustAdd(t, b, key, false)

	count, err := b.PushBatch(ctx, key, [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	if err != nil {
		t.Fatalf("PushBatch: %v", err)
	}
	if count != 3 {
		t.Fatalf("PushBatch count = %d, want 3", count)
	}

	keys, err := b.ListKeys(ctx)
	if err != nil {
		t.Fatalf("ListKeys: %v", err)
	}
	found := false
	for _, k := range keys {
		if k.Key == key {
			found = true
			if k.Depth != 3 || k.IsMaster {
				t.Fatalf("ListKeys entry = %+v, want depth 3 and not master", k)
			}
		}
	}
	if !found {
		t.Fatalf("ListKeys does not include %s", key)
	}

	missing := uniqueName(t, b, "nobatch")
	if _, err := b.PushBatch(ctx, missing, [][]byte{[]byte("a")}); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("PushBatch on missing key: err = %v, want ErrKeyNotFound", err)
	}
}

func TestIntegrationExportNonDestructive(t *testing.T) {
	b := openTestBroker(t)
	ctx := context.Background()
	key := uniqueName(t, b, "export")
	mustAdd(t, b, key, false)
	mustPush(t, b, key, "1", "2", "3")

	for i := 0; i < 2; i++ {
		values, err := b.Export(ctx, key)
		if err != nil {
			t.Fatalf("Export #%d: %v", i, err)
		}
		if len(values) != 3 || string(values[0]) != "1" || string(values[1]) != "2" || string(values[2]) != "3" {
			t.Fatalf("Export #%d = %q, want [1 2 3]", i, values)
		}
	}

	got, found, err := b.Pop(ctx, key)
	if err != nil || !found || string(got) != "1" {
		t.Fatalf("Pop after Export = (%q, %v, %v), want (1, true, nil)", got, found, err)
	}
}

func TestIntegrationImportRollback(t *testing.T) {
	b := openTestBroker(t)
	ctx := context.Background()
	installRejectTrigger(t, b)

	key := uniqueName(t, b, "imp")
	err := b.Import(ctx, key, false, [][]byte{[]byte("a"), []byte("b"), []byte("boom"), []byte("c")})
	if err == nil {
		t.Fatal("Import with rejected value succeeded, want error")
	}
	if _, err := b.Export(ctx, key); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("after failed import, Export err = %v, want ErrKeyNotFound (no partial queue)", err)
	}
	// The queue row must have been rolled back too, so the name is free again.
	mustAdd(t, b, key, false)
}

func TestIntegrationImportExistingKeyKeepsData(t *testing.T) {
	b := openTestBroker(t)
	ctx := context.Background()
	key := uniqueName(t, b, "impx")
	mustAdd(t, b, key, false)
	mustPush(t, b, key, "x")

	err := b.Import(ctx, key, true, [][]byte{[]byte("y")})
	if !errors.Is(err, ErrKeyExists) {
		t.Fatalf("Import of existing key: err = %v, want ErrKeyExists", err)
	}
	values, err := b.Export(ctx, key)
	if err != nil || len(values) != 1 || string(values[0]) != "x" {
		t.Fatalf("existing data changed: Export = (%q, %v)", values, err)
	}
}

func TestIntegrationFrontRotatesMasters(t *testing.T) {
	b := openTestBroker(t)
	ctx := context.Background()

	keys, err := b.ListKeys(ctx)
	if err != nil {
		t.Fatalf("ListKeys: %v", err)
	}
	for _, k := range keys {
		if k.IsMaster {
			t.Skipf("database already has master key %q; rotation test needs a clean masters set", k.Key)
		}
	}

	// Same prefix, so name order is a before b and the rotation order is deterministic.
	base := fmt.Sprintf("it%d", time.Now().UnixNano())
	k1 := base + "a"
	k2 := base + "b"
	t.Cleanup(func() {
		_ = b.DeleteKey(context.Background(), k1)
		_ = b.DeleteKey(context.Background(), k2)
	})
	mustAdd(t, b, k1, true)
	mustAdd(t, b, k2, true)
	mustPush(t, b, k1, "a1", "a2", "a3")
	mustPush(t, b, k2, "b1", "b2", "b3")

	var order []string
	for i := 0; i < 6; i++ {
		key, _, found, err := b.Front(ctx)
		if err != nil {
			t.Fatalf("Front #%d: %v", i, err)
		}
		if !found {
			t.Fatalf("Front #%d: nothing found, want a message", i)
		}
		order = append(order, key)
	}
	want := []string{k1, k2, k1, k2, k1, k2}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("Front order = %v, want alternating %v", order, want)
		}
	}

	_, _, found, err := b.Front(ctx)
	if err != nil {
		t.Fatalf("Front on drained masters: %v", err)
	}
	if found {
		t.Fatal("Front on drained masters returned a message")
	}
}

func TestIntegrationLegacyTablesKept(t *testing.T) {
	b := openTestBroker(t)
	ctx := context.Background()
	legacy := fmt.Sprintf("it_legacy%d", time.Now().UnixNano())
	if _, err := b.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id SERIAL PRIMARY KEY, value BYTEA)", legacy)); err != nil {
		t.Fatalf("create legacy table: %v", err)
	}
	t.Cleanup(func() {
		_, _ = b.db.ExecContext(context.Background(), fmt.Sprintf("DROP TABLE IF EXISTS %s", legacy))
	})

	// Re-running the migration must report the table and leave it in place.
	b2, err := Open(ctx, testDSN(t), 2, 1)
	if err != nil {
		t.Fatalf("reopen broker: %v", err)
	}
	defer b2.Close()

	names, err := b2.legacyTables(ctx)
	if err != nil {
		t.Fatalf("legacyTables: %v", err)
	}
	found := false
	for _, n := range names {
		if n == legacy {
			found = true
		}
	}
	if !found {
		t.Fatalf("legacyTables = %v, does not include %s", names, legacy)
	}

	var count int
	if err := b2.db.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_name = $1`, legacy).Scan(&count); err != nil {
		t.Fatalf("check legacy table: %v", err)
	}
	if count != 1 {
		t.Fatalf("legacy table was removed (count=%d)", count)
	}
}

// installRejectTrigger makes inserts of the value "boom" fail, so a multi-row import
// fails in the middle of its transaction.
func installRejectTrigger(t *testing.T, b *Broker) {
	t.Helper()
	ctx := context.Background()
	const fn = `CREATE OR REPLACE FUNCTION broker_it_reject_boom() RETURNS trigger AS $$
BEGIN
  IF NEW.value = convert_to('boom', 'UTF8') THEN
    RAISE EXCEPTION 'boom rejected by test trigger';
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql`
	cleanup := func() {
		_, _ = b.db.ExecContext(context.Background(), `DROP TRIGGER IF EXISTS broker_it_reject_boom ON messages`)
		_, _ = b.db.ExecContext(context.Background(), `DROP FUNCTION IF EXISTS broker_it_reject_boom()`)
	}
	cleanup()
	t.Cleanup(cleanup)

	if _, err := b.db.ExecContext(ctx, fn); err != nil {
		t.Fatalf("create trigger function: %v", err)
	}
	if _, err := b.db.ExecContext(ctx, `CREATE TRIGGER broker_it_reject_boom BEFORE INSERT ON messages FOR EACH ROW EXECUTE PROCEDURE broker_it_reject_boom()`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
}
