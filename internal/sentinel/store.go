package sentinel

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	// Pure-Go SQLite: the daemon cross-compiles with CGO disabled.
	_ "modernc.org/sqlite"
)

// MemoryJournal is the journal path that keeps everything in RAM —
// the mode for hosts whose storage dislikes continuous writes.
const MemoryJournal = ":memory:"

// schemaTables and schemaIndexes are applied either side of the
// grafts: an index over a column migrate is about to add cannot be
// created before that column exists, and an older journal would
// fail its open rather than reach the migration that saves it.
const schemaTables = `
CREATE TABLE IF NOT EXISTS frames (
	corr          TEXT PRIMARY KEY,
	relay        TEXT NOT NULL,
	at_ms        INTEGER NOT NULL,
	bytes        INTEGER NOT NULL,
	rssi_dbm     REAL NOT NULL,
	snr_db       REAL NOT NULL,
	airtime_ms   REAL NOT NULL,
	signal_dbm   REAL NOT NULL DEFAULT 0,
	freq_err_hz  REAL NOT NULL DEFAULT 0,
	binding      TEXT NOT NULL DEFAULT '',
	caused_by    TEXT NOT NULL DEFAULT '',
	ptype        TEXT NOT NULL DEFAULT '',
	route        TEXT NOT NULL DEFAULT '',
	scope        TEXT NOT NULL DEFAULT '',
	path_len     INTEGER NOT NULL DEFAULT 0,
	verdict      TEXT NOT NULL DEFAULT '',
	duplicate_of TEXT NOT NULL DEFAULT '',
	node         TEXT NOT NULL DEFAULT '',
	pubkey       TEXT NOT NULL DEFAULT '',
	detail       TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS relay_states (
	at_ms INTEGER NOT NULL,
	relay TEXT NOT NULL,
	state TEXT NOT NULL,
	err   TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS observer_states (
	at_ms    INTEGER NOT NULL,
	observer TEXT NOT NULL,
	state    TEXT NOT NULL,
	cause    TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS noise (
	relay      TEXT PRIMARY KEY,
	count      INTEGER NOT NULL DEFAULT 0,
	last_at_ms INTEGER NOT NULL,
	last_err   TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS noise_floor (
	relay     TEXT PRIMARY KEY,
	at_ms     INTEGER NOT NULL,
	dbm       REAL NOT NULL,
	spread_db REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS tx (
	at_ms      INTEGER NOT NULL,
	relay      TEXT NOT NULL,
	corr       TEXT NOT NULL,
	kind       TEXT NOT NULL,
	airtime_ms REAL NOT NULL,
	power_dbm  INTEGER NOT NULL,
	shadow     INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tx_drop_events (
	at_ms  INTEGER NOT NULL,
	relay  TEXT NOT NULL,
	corr   TEXT NOT NULL,
	reason TEXT NOT NULL,
	kind   TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS tx_drops (
	relay      TEXT NOT NULL,
	reason     TEXT NOT NULL,
	count      INTEGER NOT NULL DEFAULT 0,
	last_at_ms INTEGER NOT NULL,
	PRIMARY KEY (relay, reason)
);
CREATE TABLE IF NOT EXISTS metrics_raw (
	series TEXT NOT NULL,
	relay  TEXT NOT NULL,
	at_ms  INTEGER NOT NULL,
	value  REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS metrics_hourly (
	series TEXT NOT NULL,
	relay  TEXT NOT NULL,
	at_ms  INTEGER NOT NULL,
	min    REAL NOT NULL,
	avg    REAL NOT NULL,
	max    REAL NOT NULL,
	n      INTEGER NOT NULL,
	PRIMARY KEY (series, relay, at_ms)
);
CREATE TABLE IF NOT EXISTS metrics_daily (
	series TEXT NOT NULL,
	relay  TEXT NOT NULL,
	at_ms  INTEGER NOT NULL,
	min    REAL NOT NULL,
	avg    REAL NOT NULL,
	max    REAL NOT NULL,
	n      INTEGER NOT NULL,
	PRIMARY KEY (series, relay, at_ms)
);
`

const schemaIndexes = `CREATE INDEX IF NOT EXISTS frames_at ON frames(at_ms);
CREATE INDEX IF NOT EXISTS frames_pubkey ON frames(pubkey, at_ms);
CREATE INDEX IF NOT EXISTS frames_dup ON frames(duplicate_of);
CREATE INDEX IF NOT EXISTS frames_caused_by ON frames(caused_by);
-- The two columns a reader filters frames by. Both hold a handful of
-- distinct words over a journal that only grows, so the index is what
-- keeps "which words are there" a question worth asking at all.
CREATE INDEX IF NOT EXISTS frames_ptype ON frames(ptype);
CREATE INDEX IF NOT EXISTS frames_verdict ON frames(verdict);
CREATE INDEX IF NOT EXISTS relay_states_at ON relay_states(at_ms);
CREATE INDEX IF NOT EXISTS observer_states_at ON observer_states(at_ms);
CREATE INDEX IF NOT EXISTS tx_corr ON tx(corr);
CREATE INDEX IF NOT EXISTS tx_drop_events_corr ON tx_drop_events(corr);
CREATE INDEX IF NOT EXISTS tx_drop_events_at ON tx_drop_events(at_ms);
CREATE INDEX IF NOT EXISTS tx_at ON tx(at_ms);
CREATE INDEX IF NOT EXISTS metrics_raw_key ON metrics_raw(series, relay, at_ms);
`

// Frame is one journalled reception, judgement included once it lands.
type Frame struct {
	Correlation string
	Relay       string
	At          time.Time
	Bytes       int
	RSSI        float64
	SNR         float64
	SignalRSSI  float64
	FreqErrHz   float64
	// Binding and CausedBy distinguish a controller-local hand-over from
	// an RF reception and link it back to the emission that caused it.
	// Empty Binding means the radio measurements above came from a
	// demodulator; a hand-over's zero values are absence markers.
	Binding     string
	CausedBy    string
	Airtime     time.Duration
	Type        string
	Route       string
	Scope       string
	PathLen     int
	Verdict     string
	DuplicateOf string
	Node        string
	PubKey      string
	Detail      string
}

// store is the journal's SQLite backend. A single connection serialises
// writers; the mesh's frame rate is nowhere near a bottleneck.
//
// Writes are grouped into one transaction, the batch, committed every
// commit interval: a transaction per event would rewrite every page it
// touches, and wear the flash. Readers query through the batch, so
// they see what the disk does not have yet; mu guards it against the
// commit.
type store struct {
	db *sql.DB

	mu      sync.Mutex
	batch   *sql.Tx
	pending uint64 // events the batch holds, counted as failures if it is lost
}

// sqlConn is the common read and write face of *sql.DB and *sql.Tx.
type sqlConn interface {
	sqlExecer
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// reader is where a query runs: the open batch, or the database when
// none is open. The caller holds mu.
func (s *store) reader() sqlConn {
	if s.batch != nil {
		return s.batch
	}
	return s.db
}

// write runs one event's statements inside the batch. The savepoint
// undoes a failed event alone and keeps the rest of the batch.
func (s *store) write(ctx context.Context, fn func(sqlExecer) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.batch == nil {
		// Detached: database/sql rolls a transaction back when its
		// context ends, and the batch must survive shutdown.
		tx, err := s.db.BeginTx(context.WithoutCancel(ctx), nil)
		if err != nil {
			return err
		}
		s.batch = tx
	}
	if _, err := s.batch.ExecContext(ctx, `SAVEPOINT event`); err != nil {
		return err
	}
	if err := fn(s.batch); err != nil {
		// If SQLite dropped the transaction, these fail and the
		// commit reports the loss.
		_, _ = s.batch.ExecContext(ctx, `ROLLBACK TO event`)
		_, _ = s.batch.ExecContext(ctx, `RELEASE event`)
		return err
	}
	if _, err := s.batch.ExecContext(ctx, `RELEASE event`); err != nil {
		return err
	}
	s.pending++
	return nil
}

// commit writes the batch to disk and answers how many events it held.
func (s *store) commit(ctx context.Context) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, err := s.commitLocked()
	if err != nil {
		// A refused COMMIT can leave SQLite inside the transaction,
		// and no batch could begin again.
		_, _ = s.db.ExecContext(ctx, `ROLLBACK`)
	}
	return n, err
}

func (s *store) commitLocked() (uint64, error) {
	if s.batch == nil {
		return 0, nil
	}
	n := s.pending
	err := s.batch.Commit()
	s.batch, s.pending = nil, 0
	return n, err
}

// tightenJournal births a missing journal 0600 and CORRECTS an
// existing one: the installations already exposed at 0644 are
// precisely the ones an upgrade must protect, and the WAL sidecars
// inherit the main file's mode when SQLite recreates them. Failures
// surface — a journal that cannot be protected is worth stopping for.
func tightenJournal(path string) error {
	if err := tightenFile(path, "journal", true); err != nil {
		return err
	}
	// Sidecars a previous, looser life left behind.
	for _, side := range []string{path + "-wal", path + "-shm"} {
		if err := tightenFile(side, "journal sidecar", false); err != nil {
			return err
		}
	}
	return nil
}

// tightenFile protects ONE regular file, creating it when asked to.
// O_NOFOLLOW judges and chmods the same opened inode: Lstat followed by
// Chmod still left a replacement window in which a regular path could
// become a symlink and carry the chmod to an unrelated target.
func tightenFile(path, what string, create bool) error {
	flags := unix.O_RDWR | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	// #nosec G304 -- the operator configures this journal path; O_NOFOLLOW and f.Stat guard its inode
	fd, err := unix.Open(path, flags, 0)
	if errors.Is(err, unix.ENOENT) && create {
		// #nosec G304 -- as above, with exclusive creation
		fd, err = unix.Open(path, flags|unix.O_CREAT|unix.O_EXCL, 0o600)
	}
	if errors.Is(err, unix.ENOENT) && !create {
		return nil
	}
	if err != nil {
		// Name a stable non-regular object when possible. This Lstat is
		// diagnostic only: no path-based mutation follows it.
		if st, statErr := os.Lstat(path); statErr == nil && !st.Mode().IsRegular() {
			return fmt.Errorf("%s path %s is a %s, not a regular file",
				what, path, fileKind(st.Mode()))
		}
		return fmt.Errorf("%s open safely: %w", what, err)
	}
	f := os.NewFile(uintptr(fd), path)
	if f == nil {
		_ = unix.Close(fd)
		return fmt.Errorf("%s open safely: invalid file descriptor", what)
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return fmt.Errorf("%s stat: %w", what, err)
	}
	if !st.Mode().IsRegular() {
		return fmt.Errorf("%s path %s is a %s, not a regular file",
			what, path, fileKind(st.Mode()))
	}
	if st.Mode().Perm() != 0o600 {
		if err := f.Chmod(0o600); err != nil {
			return fmt.Errorf("%s cannot be protected: %w", what, err)
		}
	}
	return nil
}

// fileKind names a non-regular mode for the refusal message.
func fileKind(m os.FileMode) string {
	switch {
	case m.IsDir():
		return "directory"
	case m&os.ModeSymlink != 0:
		return "symlink"
	case m&os.ModeDevice != 0:
		return "device"
	case m&os.ModeSocket != 0:
		return "socket"
	case m&os.ModeNamedPipe != 0:
		return "fifo"
	}
	return "non-regular file"
}

func openStore(ctx context.Context, path string) (*store, error) {
	if path != MemoryJournal {
		if err := tightenJournal(path); err != nil {
			return nil, err
		}
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if path != MemoryJournal {
		// WAL batches fsyncs — kinder to flash, and crash-safe enough
		// for an observation archive.
		// auto_vacuum must precede table creation; on a journal that
		// predates it, prune keeps working and only page reuse differs.
		if _, err := db.ExecContext(ctx,
			"PRAGMA auto_vacuum=INCREMENTAL; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;"); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("journal pragmas: %w", err)
		}
	}
	if _, err := db.ExecContext(ctx, schemaTables); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("journal schema: %w", err)
	}
	if err := migrate(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("journal migration: %w", err)
	}
	if _, err := db.ExecContext(ctx, schemaIndexes); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("journal indexes: %w", err)
	}
	return &store{db: db}, nil
}

// graft is one column added to a table after it first shipped.
type graft struct{ column, ddl string }

// The column shapes the grafts use.
const (
	ddlText = "TEXT NOT NULL DEFAULT ''"
	ddlReal = "REAL NOT NULL DEFAULT 0"
	ddlInt  = "INTEGER NOT NULL DEFAULT 0"
)

// grafts lists every column added since a table first shipped. CREATE
// IF NOT EXISTS leaves an existing table alone, so a journal from an
// older build reaches the current schema through here — and every
// column added to a shipped table belongs on this list, or that
// journal fails its first insert.
var grafts = map[string][]graft{
	// Every frames column that carries a default is listed, not just
	// the ones added last: the list costs nothing on a current journal
	// and spares an older one a cryptic failure when an index reaches
	// for a column nobody grafted.
	"frames": {
		{"ptype", ddlText},
		{"route", ddlText},
		{"scope", ddlText},
		{"path_len", ddlInt},
		{"verdict", ddlText},
		{"duplicate_of", ddlText},
		{"node", ddlText},
		{"pubkey", ddlText},
		{"detail", ddlText},
		{"signal_dbm", ddlReal},
		{"freq_err_hz", ddlReal},
		{"binding", ddlText},
		{"caused_by", ddlText},
	},
	"noise_floor": {
		{"spread_db", ddlReal},
	},
}

// migrate brings a journal created by an earlier schema up to date,
// idempotently.
func migrate(ctx context.Context, db *sql.DB) error {
	if err := migrateCorrelationColumns(ctx, db); err != nil {
		return err
	}
	for table, cols := range grafts {
		present, err := tableColumns(ctx, db, table)
		if err != nil {
			return err
		}
		for _, c := range cols {
			if present[c.column] {
				continue
			}
			if _, err := db.ExecContext(ctx,
				fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`, table, c.column, c.ddl)); err != nil {
				return fmt.Errorf("graft %s.%s: %w", table, c.column, err)
			}
		}
	}
	return nil
}

// migrateCorrelationColumns retires the old radio-ambiguous label
// while preserving every journalled causal chain. These literals are
// the sole remaining use of the legacy vocabulary: they identify the
// schema an older binary actually wrote.
func migrateCorrelationColumns(ctx context.Context, db *sql.DB) error {
	const legacyColumn = "txn"
	for _, table := range []string{"frames", "tx", "tx_drop_events"} {
		present, err := tableColumns(ctx, db, table)
		if err != nil {
			return err
		}
		switch {
		case present["corr"] && present[legacyColumn]:
			return fmt.Errorf("%s has both corr and legacy %s columns", table, legacyColumn)
		case present["corr"]:
			continue
		case present[legacyColumn]:
			if _, err := db.ExecContext(ctx,
				fmt.Sprintf(`ALTER TABLE %s RENAME COLUMN %s TO corr`, table, legacyColumn)); err != nil {
				return fmt.Errorf("rename %s.%s to corr: %w", table, legacyColumn, err)
			}
		default:
			return fmt.Errorf("%s has no correlation column", table)
		}
	}
	// SQLite updates an index definition when its column is renamed,
	// but not the index's own name. Drop those historical names before
	// schemaIndexes creates their corr-labelled replacements.
	if _, err := db.ExecContext(ctx,
		`DROP INDEX IF EXISTS tx_txn; DROP INDEX IF EXISTS tx_drop_events_txn;`); err != nil {
		return fmt.Errorf("drop legacy correlation indexes: %w", err)
	}
	return nil
}

// tableColumns reads a table's current column set.
func tableColumns(ctx context.Context, db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info(%s)`, table))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cols := map[string]bool{}
	for rows.Next() {
		var cid, notnull, pk int
		var name, ctype string
		var dflt any
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols[name] = true
	}
	return cols, rows.Err()
}

// insertObserved lands one reception and its verdict as the single
// row they are: the archive event carries both, so a bus drop can no
// longer strand a row without its verdict or a verdict without its
// reception — the two halves of the old heard/judged pair.
func (s *store) insertObserved(ctx context.Context, f Frame) error {
	return s.write(ctx, func(ex sqlExecer) error {
		_, err := ex.ExecContext(ctx,
			`INSERT OR REPLACE INTO frames (corr, relay, at_ms, bytes, rssi_dbm, snr_db, airtime_ms,
			        signal_dbm, freq_err_hz, binding, caused_by, ptype, route, scope, path_len,
			        verdict, duplicate_of, node, pubkey, detail)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			f.Correlation, f.Relay, f.At.UnixMilli(), f.Bytes, f.RSSI, f.SNR,
			float64(f.Airtime)/float64(time.Millisecond), f.SignalRSSI, f.FreqErrHz,
			f.Binding, f.CausedBy,
			f.Type, f.Route, f.Scope, f.PathLen, f.Verdict, f.DuplicateOf,
			f.Node, f.PubKey, f.Detail)
		return err
	})
}

// recordCorrupt counts a corrupt reception. One aggregate row per
// relay: a noise storm publishes thousands of these, and the archive's
// job is to make the storm visible, not to spend the journal on it.
func (s *store) recordCorrupt(ctx context.Context, at time.Time, relay, errText string) error {
	return s.write(ctx, func(ex sqlExecer) error {
		_, err := ex.ExecContext(ctx,
			`INSERT INTO noise (relay, count, last_at_ms, last_err) VALUES (?, 1, ?, ?)
			 ON CONFLICT(relay) DO UPDATE SET
			   count = count + 1, last_at_ms = excluded.last_at_ms,
			   last_err = excluded.last_err`,
			relay, at.UnixMilli(), errText,
		)
		return err
	})
}

// recordNoiseFloor keeps the latest measure and both history series as
// one event. They are three projections of one bus event: a partial
// write would make the live status and consolidated history disagree
// about a measurement that only happened once.
func (s *store) recordNoiseFloor(ctx context.Context, at time.Time, relay string, dbm, spreadDB float64) error {
	return s.write(ctx, func(ex sqlExecer) error {
		if _, err := ex.ExecContext(ctx,
			`INSERT INTO noise_floor (relay, at_ms, dbm, spread_db) VALUES (?, ?, ?, ?)
			 ON CONFLICT(relay) DO UPDATE SET
			   at_ms = excluded.at_ms, dbm = excluded.dbm, spread_db = excluded.spread_db`,
			relay, at.UnixMilli(), dbm, spreadDB,
		); err != nil {
			return err
		}
		if err := insertMetricWith(ctx, ex, "noise_floor", relay, at, dbm); err != nil {
			return err
		}
		return insertMetricWith(ctx, ex, "noise_spread", relay, at, spreadDB)
	})
}

// The metrics tiers, RRD-style but in SQL: raw points age into hourly
// consolidation, hourly into daily, each tier bounded in time. The
// tables are generic — series names the measurement — because the
// noise floor will not be the last archived series.
const (
	metricRawKeep   = 24 * time.Hour
	metricDailyKeep = 2 * 365 * 24 * time.Hour

	hourMS = int64(time.Hour / time.Millisecond)
	dayMS  = 24 * hourMS
)

// insertMetric records one raw point of a series.
func (s *store) insertMetric(ctx context.Context, series, relay string, at time.Time, value float64) error {
	return s.write(ctx, func(ex sqlExecer) error {
		return insertMetricWith(ctx, ex, series, relay, at, value)
	})
}

// sqlExecer is the common write face of *sql.DB and *sql.Tx.
type sqlExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func insertMetricWith(ctx context.Context, db sqlExecer,
	series, relay string, at time.Time, value float64,
) error {
	_, err := db.ExecContext(ctx,
		`INSERT INTO metrics_raw (series, relay, at_ms, value) VALUES (?, ?, ?, ?)`,
		series, relay, at.UnixMilli(), value)
	return err
}

// The two consolidation steps, one query each. Everything strictly
// older than ?1 (bucket-aligned) aggregates per ?2-wide bucket and
// merges into the destination — merged on conflict, so a bucket
// rolled in two passes still sums correctly.
const (
	rollupRawSQL = `
	INSERT INTO metrics_hourly (series, relay, at_ms, min, avg, max, n)
	SELECT series, relay, (at_ms/?2)*?2, MIN(value), AVG(value), MAX(value), COUNT(*)
	FROM metrics_raw WHERE at_ms < ?1 GROUP BY series, relay, (at_ms/?2)*?2
	ON CONFLICT(series, relay, at_ms) DO UPDATE SET
	  avg = (metrics_hourly.avg*metrics_hourly.n + excluded.avg*excluded.n)
	        / (metrics_hourly.n + excluded.n),
	  min = MIN(metrics_hourly.min, excluded.min),
	  max = MAX(metrics_hourly.max, excluded.max),
	  n   = metrics_hourly.n + excluded.n`

	rollupHourlySQL = `
	INSERT INTO metrics_daily (series, relay, at_ms, min, avg, max, n)
	SELECT series, relay, (at_ms/?2)*?2, MIN(min), SUM(avg*n)/SUM(n), MAX(max), SUM(n)
	FROM metrics_hourly WHERE at_ms < ?1 GROUP BY series, relay, (at_ms/?2)*?2
	ON CONFLICT(series, relay, at_ms) DO UPDATE SET
	  avg = (metrics_daily.avg*metrics_daily.n + excluded.avg*excluded.n)
	        / (metrics_daily.n + excluded.n),
	  min = MIN(metrics_daily.min, excluded.min),
	  max = MAX(metrics_daily.max, excluded.max),
	  n   = metrics_daily.n + excluded.n`
)

// rollupMetrics ages the tiers: raw older than a day consolidates into
// hourly buckets, hourly older than the journal's retention into daily
// ones, and daily rows fall off after two years.
func (s *store) rollupMetrics(ctx context.Context, now time.Time, retention, metricsRetention time.Duration) error {
	// One transaction per pass: a consolidation folds rows into a
	// bucket and then deletes them, so a crash between the two would
	// double that bucket's count for good — the tiers are supposed to
	// be a lossless retelling, not an approximation that drifts.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if metricsRetention <= 0 {
		metricsRetention = metricDailyKeep
	}
	rawCut := (now.Add(-metricRawKeep).UnixMilli() / hourMS) * hourMS
	if _, err := tx.ExecContext(ctx, rollupRawSQL, rawCut, hourMS); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM metrics_raw WHERE at_ms < ?`, rawCut); err != nil {
		return err
	}
	hourlyCut := (now.Add(-retention).UnixMilli() / dayMS) * dayMS
	if _, err := tx.ExecContext(ctx, rollupHourlySQL, hourlyCut, dayMS); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM metrics_hourly WHERE at_ms < ?`, hourlyCut); err != nil {
		return err
	}
	// metrics_retention bounds the WHOLE metric history, tier by
	// tier: a knob that only trimmed daily left hourly buckets alive
	// past the depth it announced whenever it undercut retention.
	metricsCut := now.Add(-metricsRetention).UnixMilli()
	for _, table := range []string{"metrics_raw", "metrics_hourly", "metrics_daily"} {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM `+table+` WHERE at_ms < ?`, metricsCut); err != nil { // #nosec G202 -- fixed table names
			return err
		}
	}
	return tx.Commit()
}

// MetricBucket is one consolidated span of a series' history.
type MetricBucket struct {
	At  time.Time
	Min float64
	Avg float64
	Max float64
	N   int
}

// MetricHistory returns a series' buckets since the given instant,
// oldest first, across every tier: daily and hourly rows as stored,
// raw points consolidated per hour on the fly — one uniform shape.
func (s *store) MetricHistory(ctx context.Context, series, relay string, since time.Time) ([]MetricBucket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := `SELECT at_ms, min, avg, max, n FROM metrics_daily
	        WHERE series = ?1 AND relay = ?2 AND at_ms >= ?3
	      UNION ALL
	      SELECT at_ms, min, avg, max, n FROM metrics_hourly
	        WHERE series = ?1 AND relay = ?2 AND at_ms >= ?3
	      UNION ALL
	      SELECT (at_ms/?4)*?4, MIN(value), AVG(value), MAX(value), COUNT(*)
	        FROM metrics_raw
	        WHERE series = ?1 AND relay = ?2 AND at_ms >= ?3
	        GROUP BY (at_ms/?4)*?4
	      ORDER BY at_ms`
	rows, err := s.reader().QueryContext(ctx, q, series, relay, since.UnixMilli(), hourMS)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []MetricBucket
	for rows.Next() {
		var b MetricBucket
		var atMS int64
		if err := rows.Scan(&atMS, &b.Min, &b.Avg, &b.Max, &b.N); err != nil {
			return nil, err
		}
		b.At = time.UnixMilli(atMS)
		out = append(out, b)
	}
	return out, rows.Err()
}

// Noise is one relay's corrupt-reception tally.
type Noise struct {
	Relay   string
	Count   int
	LastAt  time.Time
	LastErr string
}

// Noise lists each relay's tally, most recently noisy first.
func (s *store) Noise(ctx context.Context) ([]Noise, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.reader().QueryContext(ctx,
		`SELECT relay, count, last_at_ms, last_err FROM noise ORDER BY last_at_ms DESC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Noise
	for rows.Next() {
		var n Noise
		var lastMS int64
		if err := rows.Scan(&n.Relay, &n.Count, &lastMS, &n.LastErr); err != nil {
			return nil, err
		}
		n.LastAt = time.UnixMilli(lastMS)
		out = append(out, n)
	}
	return out, rows.Err()
}

func (s *store) insertRelayState(ctx context.Context, at time.Time, relay, state, errText string) error {
	return s.write(ctx, func(ex sqlExecer) error {
		_, err := ex.ExecContext(ctx,
			`INSERT INTO relay_states (at_ms, relay, state, err) VALUES (?, ?, ?, ?)`,
			at.UnixMilli(), relay, state, errText,
		)
		return err
	})
}

func (s *store) insertObserverState(ctx context.Context, at time.Time, observer, state, cause string) error {
	return s.write(ctx, func(ex sqlExecer) error {
		_, err := ex.ExecContext(ctx,
			`INSERT INTO observer_states (at_ms, observer, state, cause) VALUES (?, ?, ?, ?)`,
			at.UnixMilli(), observer, state, cause,
		)
		return err
	})
}

// StateTransition is one lifecycle fact from either supervised world.
// Kind says relay or observer; Name is the instance; Cause carries the
// relay error or observer connection cause under one readable field.
type StateTransition struct {
	At    time.Time `json:"at"`
	Kind  string    `json:"kind"`
	Name  string    `json:"name"`
	State string    `json:"state"`
	Cause string    `json:"cause,omitempty"`
}

// StateHistory interleaves relay and observer transitions, newest
// first. The tables are separate write models but one operator
// timeline: a broker loss beside a relay bounce is the useful answer.
func (s *store) StateHistory(ctx context.Context, since time.Time, limit int) ([]StateTransition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.reader().QueryContext(ctx, `
		SELECT at_ms, kind, name, state, cause FROM (
		  SELECT at_ms, 'relay' AS kind, relay AS name, state, err AS cause
		    FROM relay_states WHERE at_ms >= ?
		  UNION ALL
		  SELECT at_ms, 'observer' AS kind, observer AS name, state, cause
		    FROM observer_states WHERE at_ms >= ?
		) ORDER BY at_ms DESC, kind, name LIMIT ?`, since.UnixMilli(), since.UnixMilli(), limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make([]StateTransition, 0, limit)
	for rows.Next() {
		var st StateTransition
		var atMS int64
		if err := rows.Scan(&atMS, &st.Kind, &st.Name, &st.State, &st.Cause); err != nil {
			return nil, err
		}
		st.At = time.UnixMilli(atMS)
		out = append(out, st)
	}
	return out, rows.Err()
}

// prune drops everything older than the retention and, when maxFrames
// is set, everything beyond the newest maxFrames rows — the journal is
// bounded in time always and in size when asked. The metrics tiers age
// in the same pass. Freed pages go back to the filesystem where
// auto_vacuum applies. The batch commits first: it holds the only
// connection.
func (s *store) prune(ctx context.Context, now time.Time,
	retention, metricsRetention time.Duration, maxFrames int,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.commitLocked(); err != nil {
		return err
	}
	cutoff := now.Add(-retention).UnixMilli()
	if _, err := s.db.ExecContext(ctx, `DELETE FROM frames WHERE at_ms < ?`, cutoff); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM relay_states WHERE at_ms < ?`, cutoff); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM observer_states WHERE at_ms < ?`, cutoff); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM tx WHERE at_ms < ?`, cutoff); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM tx_drop_events WHERE at_ms < ?`, cutoff); err != nil {
		return err
	}
	if maxFrames > 0 {
		if _, err := s.db.ExecContext(ctx,
			`DELETE FROM frames WHERE corr IN (
			   SELECT corr FROM frames ORDER BY at_ms DESC LIMIT -1 OFFSET ?)`,
			maxFrames); err != nil {
			return err
		}
	}
	if err := s.rollupMetrics(ctx, now, retention, metricsRetention); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `PRAGMA incremental_vacuum;`)
	return err
}

// FrameQuery filters RecentFrames; zero values mean "any". The
// correlation prefix — the short displayed form of an id — finds its
// full rows.
type FrameQuery struct {
	CorrelationPrefix string
	Relay             string
	Type              string
	Verdict           string
	// Since and Until bound the window; zero means unbounded on that
	// side. Both are inclusive: a frame stamped exactly on the edge
	// was asked for.
	Since time.Time
	Until time.Time
	Limit int
}

// query renders the filters as SQL onto a base statement, one place
// for every query that takes them — the row query and the count that
// confesses what the row query's cap left out must agree on what
// "matching" means. Every fragment is a literal; values ride in args.
func (fq FrameQuery) query(base string) (string, []any) {
	q, args := base, []any{}
	if fq.CorrelationPrefix != "" {
		lo, hi := prefixRange(fq.CorrelationPrefix)
		q += ` AND corr >= ? AND corr < ?`
		args = append(args, lo, hi)
	}
	if fq.Relay != "" {
		q += ` AND relay = ?`
		args = append(args, fq.Relay)
	}
	if fq.Type != "" {
		q += ` AND ptype = ?`
		args = append(args, fq.Type)
	}
	if fq.Verdict != "" {
		q += ` AND verdict = ?`
		args = append(args, fq.Verdict)
	}
	if !fq.Since.IsZero() {
		q += ` AND at_ms >= ?`
		args = append(args, fq.Since.UnixMilli())
	}
	if !fq.Until.IsZero() {
		q += ` AND at_ms <= ?`
		args = append(args, fq.Until.UnixMilli())
	}
	return q, args
}

// RecentFrames returns the newest matching frames, newest first.
// Filtering happens in SQL: a busy channel cannot starve a filtered
// view, and the correlation prefix is an index range, not a LIKE.
func (s *store) RecentFrames(ctx context.Context, fq FrameQuery) ([]Frame, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recentFrames(ctx, fq)
}

// recentFrames is RecentFrames for a caller already holding mu.
func (s *store) recentFrames(ctx context.Context, fq FrameQuery) ([]Frame, error) {
	q, args := fq.query(`SELECT corr, relay, at_ms, bytes, rssi_dbm, snr_db, airtime_ms, signal_dbm, freq_err_hz,
	             binding, caused_by, ptype, route, scope, path_len, verdict, duplicate_of, node, pubkey, detail
	      FROM frames WHERE 1=1`)
	q += ` ORDER BY at_ms DESC LIMIT ?`
	args = append(args, fq.Limit)

	rows, err := s.reader().QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []Frame
	for rows.Next() {
		var f Frame
		var atMS int64
		var airtimeMS float64
		if err := rows.Scan(&f.Correlation, &f.Relay, &atMS, &f.Bytes, &f.RSSI, &f.SNR,
			&airtimeMS, &f.SignalRSSI, &f.FreqErrHz,
			&f.Binding, &f.CausedBy,
			&f.Type, &f.Route, &f.Scope, &f.PathLen, &f.Verdict, &f.DuplicateOf,
			&f.Node, &f.PubKey, &f.Detail); err != nil {
			return nil, err
		}
		f.At = time.UnixMilli(atMS)
		f.Airtime = time.Duration(airtimeMS * float64(time.Millisecond))
		out = append(out, f)
	}
	return out, rows.Err()
}

// Node is one entry of the directory the mesh writes about itself.
type Node struct {
	Name     string
	Type     string
	PubKey   string
	Heard    int
	LastAt   time.Time
	BestRSSI float64
	// HasRSSI is false when every row for this node either came from a
	// local hand-over or a judgement whose reception was lost: neither
	// carries a measurement.
	HasRSSI bool
	// DriftHz averages the carrier offset of the node's frames whose
	// reception measured one: its crystal's health, in hertz.
	DriftHz float64
}

// Nodes lists every advertising node ever journalled, most recently
// heard first. Name and type come from the freshest advert that
// carried them.
func (s *store) Nodes(ctx context.Context) ([]Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// The directory is built from verified adverts only: name and type
	// come from the freshest ADVERT row, and rows of other types never
	// contribute a key. The pubkey index carries the subqueries.
	rows, err := s.reader().QueryContext(ctx, `
		SELECT f.pubkey,
		       (SELECT node FROM frames n WHERE n.pubkey = f.pubkey
		          AND n.ptype = 'ADVERT' AND n.node != '' ORDER BY n.at_ms DESC LIMIT 1),
		       (SELECT detail FROM frames n WHERE n.pubkey = f.pubkey
		          AND n.ptype = 'ADVERT' AND n.detail != '' ORDER BY n.at_ms DESC LIMIT 1),
		       COUNT(*), MAX(f.at_ms),
		       MAX(CASE WHEN f.binding = '' AND f.rssi_dbm != 0 THEN f.rssi_dbm END),
	       AVG(CASE WHEN f.binding = '' AND f.freq_err_hz != 0 THEN f.freq_err_hz END)
		FROM frames f WHERE f.pubkey != '' AND f.ptype = 'ADVERT'
		GROUP BY f.pubkey ORDER BY MAX(f.at_ms) DESC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []Node
	for rows.Next() {
		var n Node
		var name, typ sql.NullString
		var best, drift sql.NullFloat64
		var lastMS int64
		if err := rows.Scan(&n.PubKey, &name, &typ, &n.Heard, &lastMS, &best, &drift); err != nil {
			return nil, err
		}
		n.Name, n.Type = name.String, typ.String
		// A row recovered from a judgement alone carries no reception
		// quality; 0 dBm would read as a hundred decibels too good.
		n.BestRSSI, n.HasRSSI = best.Float64, best.Valid
		n.DriftHz = drift.Float64
		n.LastAt = time.UnixMilli(lastMS)
		out = append(out, n)
	}
	return out, rows.Err()
}

// Chain returns a correlation's frames, locally caused receptions, and whole
// duplicate family. A composed emission and the reception handed to a
// co-located relay use distinct correlations; caused_by keeps that causal edge
// queryable from the emitting side as well as visible on the receiving side.
func (s *store) Chain(ctx context.Context, correlationPrefix string) ([]Frame, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	own, err := s.recentFrames(ctx, FrameQuery{CorrelationPrefix: correlationPrefix, Limit: 16})
	if err != nil {
		return nil, err
	}
	caused, err := s.causedBy(ctx, correlationPrefix)
	if err != nil {
		return nil, err
	}
	own = append(own, caused...)
	if len(own) == 0 {
		return nil, nil
	}
	seen := map[string]bool{}
	var out []Frame
	add := func(frames []Frame) {
		for _, f := range frames {
			if !seen[f.Correlation] {
				seen[f.Correlation] = true
				out = append(out, f)
			}
		}
	}
	for _, f := range own {
		root := f
		if f.DuplicateOf != "" {
			orig, err := s.recentFrames(ctx, FrameQuery{CorrelationPrefix: f.DuplicateOf, Limit: 1})
			if err != nil {
				return nil, err
			}
			if len(orig) == 1 {
				root = orig[0]
			}
		}
		add([]Frame{root})
		dups, err := s.duplicatesOf(ctx, root.Correlation[:min(len(root.Correlation), 12)])
		if err != nil {
			return nil, err
		}
		add(dups)
		add([]Frame{f})
	}
	return out, nil
}

func (s *store) causedBy(ctx context.Context, prefix string) ([]Frame, error) {
	lo, hi := prefixRange(prefix)
	rows, err := s.reader().QueryContext(ctx,
		`SELECT corr FROM frames WHERE caused_by >= ? AND caused_by < ? ORDER BY at_ms`, lo, hi)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var correlations []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		correlations = append(correlations, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var out []Frame
	for _, id := range correlations {
		frames, err := s.recentFrames(ctx, FrameQuery{CorrelationPrefix: id, Limit: 1})
		if err != nil {
			return nil, err
		}
		out = append(out, frames...)
	}
	return out, nil
}

func (s *store) duplicatesOf(ctx context.Context, short string) ([]Frame, error) {
	rows, err := s.reader().QueryContext(ctx,
		`SELECT corr FROM frames WHERE duplicate_of = ? ORDER BY at_ms`, short)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var correlations []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		correlations = append(correlations, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var out []Frame
	for _, t := range correlations {
		f, err := s.recentFrames(ctx, FrameQuery{CorrelationPrefix: t, Limit: 1})
		if err != nil {
			return nil, err
		}
		out = append(out, f...)
	}
	return out, nil
}

// VerdictCounts sums a relay's judgements by verdict.
func (s *store) VerdictCounts(ctx context.Context, relay string) (map[string]int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.reader().QueryContext(ctx,
		`SELECT verdict, COUNT(*) FROM frames WHERE relay = ? AND verdict != '' GROUP BY verdict`,
		relay)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[string]int{}
	for rows.Next() {
		var v string
		var n int
		if err := rows.Scan(&v, &n); err != nil {
			return nil, err
		}
		out[v] = n
	}
	return out, rows.Err()
}

// CountFrames says how many rows match, the cap notwithstanding — the
// number a capped listing owes its reader when the window held more.
func (s *store) CountFrames(ctx context.Context, fq FrameQuery) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, args := fq.query(`SELECT COUNT(*) FROM frames WHERE 1=1`)
	var n int
	err := s.reader().QueryRowContext(ctx, q, args...).Scan(&n)
	return n, err
}

// FrameVocabulary is what the journal actually holds in the two
// columns a reader may filter on. A filter for a word nothing was
// ever recorded with matches nothing, so this is the only list worth
// offering to someone choosing one.
func (s *store) FrameVocabulary(ctx context.Context) (types, verdicts []string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if types, err = s.distinct(ctx,
		`SELECT DISTINCT ptype FROM frames WHERE ptype != '' ORDER BY 1`); err != nil {
		return nil, nil, err
	}
	if verdicts, err = s.distinct(ctx,
		`SELECT DISTINCT verdict FROM frames WHERE verdict != '' ORDER BY 1`); err != nil {
		return nil, nil, err
	}
	return types, verdicts, nil
}

// distinct reads one column of values.
func (s *store) distinct(ctx context.Context, query string) ([]string, error) {
	rows, err := s.reader().QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// Relays lists every relay name the journal holds records for, from
// any table that carries one — configuration is not consulted, so a
// removed relay's archive stays addressable.
func (s *store) Relays(ctx context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.reader().QueryContext(ctx, `
		SELECT relay FROM frames
		UNION SELECT relay FROM relay_states
		UNION SELECT relay FROM noise
		UNION SELECT relay FROM noise_floor
		UNION SELECT relay FROM metrics_raw
		UNION SELECT relay FROM metrics_hourly
		UNION SELECT relay FROM metrics_daily
		UNION SELECT relay FROM tx
		UNION SELECT relay FROM tx_drops
		ORDER BY relay`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// FrameCount is the journal's current size.
func (s *store) FrameCount(ctx context.Context) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	err := s.reader().QueryRowContext(ctx, `SELECT COUNT(*) FROM frames`).Scan(&n)
	return n, err
}

// Close commits what the batch still holds, then closes the journal.
func (s *store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.commitLocked()
	return errors.Join(err, s.db.Close())
}

// prefixRange turns a string prefix into a half-open range: every
// string starting with the prefix sorts in [prefix, next), where next
// is the prefix with its last byte incremented. No wildcards exist,
// so nothing needs escaping.
func prefixRange(prefix string) (lo, hi string) {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xFF {
			b[i]++
			return prefix, string(b[:i+1])
		}
	}
	// All 0xFF bytes: everything from the prefix on matches.
	return prefix, "\xff\xff\xff\xff\xff"
}

// Sent is one journalled emission — the duty ledger's row.
type Sent struct {
	At       time.Time
	Relay    string
	Kind     string
	Airtime  time.Duration
	PowerDBm int8
	Shadow   bool
}

// recordSent journals one emission and the sliding-hour metric derived
// from it as one event. A ledger row without its metric — or a metric
// without the ledger row that proves it — is not a valid event.
func (s *store) recordSent(ctx context.Context, at time.Time, relay, correlationID, kind string,
	airtime time.Duration, powerDBm int8, shadow bool, window time.Duration,
) error {
	return s.write(ctx, func(ex sqlExecer) error {
		if _, err := ex.ExecContext(ctx,
			`INSERT INTO tx (at_ms, relay, corr, kind, airtime_ms, power_dbm, shadow)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			at.UnixMilli(), relay, correlationID, kind,
			float64(airtime)/float64(time.Millisecond), powerDBm, shadow); err != nil {
			return err
		}
		return insertMetricWith(ctx, ex, "tx_airtime", relay, at, window.Seconds())
	})
}

// SentFor lists the emissions of one correlation, oldest first. The
// argument is a prefix — the short form an operator reads in a log
// line addresses its rows, exactly as it does for receptions, and a
// full id is simply a prefix of itself.
func (s *store) SentFor(ctx context.Context, correlationPrefix string) ([]Sent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	lo, hi := prefixRange(correlationPrefix)
	rows, err := s.reader().QueryContext(ctx,
		`SELECT at_ms, relay, kind, airtime_ms, power_dbm, shadow
		 FROM tx WHERE corr >= ? AND corr < ? ORDER BY at_ms`, lo, hi)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Sent
	for rows.Next() {
		var t Sent
		var atMS int64
		var airMS float64
		if err := rows.Scan(&atMS, &t.Relay, &t.Kind, &airMS, &t.PowerDBm, &t.Shadow); err != nil {
			return nil, err
		}
		t.At = time.UnixMilli(atMS)
		t.Airtime = time.Duration(airMS * float64(time.Millisecond))
		out = append(out, t)
	}
	return out, rows.Err()
}

// TxSince lists emissions since an instant, oldest first — what the
// airtime window needs to resume where a restart left it.
func (s *store) TxSince(ctx context.Context, since time.Time) ([]Sent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.reader().QueryContext(ctx,
		`SELECT at_ms, relay, kind, airtime_ms, power_dbm, shadow
		 FROM tx WHERE at_ms >= ? ORDER BY at_ms`, since.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Sent
	for rows.Next() {
		var t Sent
		var atMS int64
		var airMS float64
		if err := rows.Scan(&atMS, &t.Relay, &t.Kind, &airMS, &t.PowerDBm, &t.Shadow); err != nil {
			return nil, err
		}
		t.At = time.UnixMilli(atMS)
		t.Airtime = time.Duration(airMS * float64(time.Millisecond))
		out = append(out, t)
	}
	return out, rows.Err()
}

// recordTxDrop tallies one refused emission by reason — bounded rows,
// like the corrupt tally.
// recordTxDrop journals one refused emission — the event with its
// correlation, and the by-reason tally — as one event, so the aggregate
// can never disagree with the events it summarises. The events answer
// "what happened to corr X"; the tally answers "what does this site
// lose to".
func (s *store) recordTxDrop(ctx context.Context, at time.Time, relay, correlationID, reason, kind string) error {
	return s.write(ctx, func(ex sqlExecer) error {
		if _, err := ex.ExecContext(ctx,
			`INSERT INTO tx_drop_events (at_ms, relay, corr, reason, kind) VALUES (?, ?, ?, ?, ?)`,
			at.UnixMilli(), relay, correlationID, reason, kind); err != nil {
			return err
		}
		_, err := ex.ExecContext(ctx,
			`INSERT INTO tx_drops (relay, reason, count, last_at_ms) VALUES (?, ?, 1, ?)
			 ON CONFLICT(relay, reason) DO UPDATE SET
			   count = count + 1, last_at_ms = excluded.last_at_ms`,
			relay, reason, at.UnixMilli())
		return err
	})
}

// TxDropEvent is one refused emission, as the journal remembers it.
type TxDropEvent struct {
	At          time.Time
	Relay       string
	Correlation string
	Reason      string
	Kind        string
}

// DropsFor lists the refusals recorded under one correlation prefix,
// oldest first — the missing half of the heard → judged → sent chain.
func (s *store) DropsFor(ctx context.Context, correlationPrefix string) ([]TxDropEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	lo, hi := prefixRange(correlationPrefix)
	rows, err := s.reader().QueryContext(ctx,
		`SELECT at_ms, relay, corr, reason, kind FROM tx_drop_events
		  WHERE corr >= ? AND corr < ? ORDER BY at_ms`, lo, hi)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []TxDropEvent
	for rows.Next() {
		var e TxDropEvent
		var at int64
		if err := rows.Scan(&at, &e.Relay, &e.Correlation, &e.Reason, &e.Kind); err != nil {
			return nil, err
		}
		e.At = time.UnixMilli(at)
		out = append(out, e)
	}
	return out, rows.Err()
}

// TxDrop is one relay's refusal tally for one reason.
type TxDrop struct {
	Relay  string
	Reason string
	Count  int
	LastAt time.Time
}

// TxDrops lists the refusal tallies, most recent first.
func (s *store) TxDrops(ctx context.Context) ([]TxDrop, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.reader().QueryContext(ctx,
		`SELECT relay, reason, count, last_at_ms FROM tx_drops ORDER BY last_at_ms DESC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []TxDrop
	for rows.Next() {
		var d TxDrop
		var lastMS int64
		if err := rows.Scan(&d.Relay, &d.Reason, &d.Count, &lastMS); err != nil {
			return nil, err
		}
		d.LastAt = time.UnixMilli(lastMS)
		out = append(out, d)
	}
	return out, rows.Err()
}
