package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"time"

	_ "modernc.org/sqlite"
)

// ---------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------

// itemsTableBody is the single source for the items table definition — used by
// the fresh-DB schema below AND the composite-key rebuild migration. Item
// identity is (cart_id, id): the same item uuid legitimately exists in more
// than one room (an item moved between carts, or a cart torn down and
// re-shared, keeps its uuid). A global PK on id alone misfiled cross-room
// writes into whichever room first owned the uuid (2026-07-10 incident: a
// re-shared cart's room stayed empty forever while every add LWW-updated the
// old room's rows and acked "applied").
const itemsTableBody = `
    id            TEXT NOT NULL,
    cart_id       TEXT NOT NULL,
    title         TEXT,
    quantity      INTEGER DEFAULT 1,
    checked       INTEGER DEFAULT 0,
    notes         TEXT,
    specification TEXT,
    urgency_level INTEGER DEFAULT 1,
    global_id     TEXT,
    frequency_days INTEGER,
    is_active     INTEGER DEFAULT 1,
    paused_at     REAL,
    pause_reason  TEXT,
    deferred_guess_date REAL,
    deferred_guess_authored_at REAL,
    purchased_at  REAL,
    purchase_store_brand TEXT,
    purchase_cancelled  INTEGER DEFAULT 0,
    category_hint_name  TEXT,
    category_hint_icon  TEXT,
    category_hint_color TEXT,
    store_hint_brand    TEXT,
    last_wanted_at REAL,
    quiet_until_first_purchase INTEGER DEFAULT 0,
    attributed_to TEXT,
    ts            REAL NOT NULL,
    field_ts      TEXT,
    device_id     TEXT,
    deleted       INTEGER DEFAULT 0,
    deleted_at    REAL,
    marker        TEXT,
    echo          TEXT,
    added_by      TEXT,
    deleted_by    TEXT,
    PRIMARY KEY (cart_id, id),
    FOREIGN KEY (cart_id) REFERENCES rooms(cart_id) ON DELETE CASCADE
`

var schema = `
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS users (
    user_id      TEXT PRIMARY KEY,
    display_name TEXT,
    color        TEXT,
    tier         TEXT NOT NULL DEFAULT 'free'
);

CREATE TABLE IF NOT EXISTS rooms (
    cart_id    TEXT PRIMARY KEY,
    owner_id   TEXT NOT NULL,
    secret     TEXT NOT NULL,
    created_at REAL NOT NULL,
    cart_name  TEXT NOT NULL DEFAULT '',
    hex_color  TEXT NOT NULL DEFAULT ''
);

-- sub_key is the member's WebSocket subscription credential: a per-(cart, member)
-- secret minted at create/join and handed to that member alone. The socket is
-- user-scoped (one connection carries every cart a person belongs to), so the
-- cart id is no longer half of the address and can no longer stand in for proof
-- of membership — the key is what proves a connection may subscribe to a cart,
-- and it also fixes the identity the connection writes under. It dies with the
-- member row: a revoke or a leave removes the row, and the key stops resolving
-- in the same statement. No cascade rotation — revoking one member leaves every
-- other member's key working, which the shared invite secret cannot do.
CREATE TABLE IF NOT EXISTS members (
    cart_id   TEXT NOT NULL,
    user_id   TEXT NOT NULL,
    joined_at REAL NOT NULL,
    sub_key   TEXT NOT NULL,
    PRIMARY KEY (cart_id, user_id),
    FOREIGN KEY (cart_id) REFERENCES rooms(cart_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS items (` + itemsTableBody + `);

-- Consumption reservoir: per-(cart_id, spine) capped raw event log of
-- consumption events, used to warm-start cadence at item creation/join (§3.4).
-- The global_id column holds the reservoir SPINE = COALESCE(concept global_id,
-- cart-scoped item id) (ADR-052 — concept-less items key on their item id); the
-- column keeps its name (one table, no migration). NOT live-synced — read once
-- via GET/POST history endpoints (§5).
CREATE TABLE IF NOT EXISTS consumption_events (
    cart_id   TEXT NOT NULL,
    global_id TEXT NOT NULL,
    ts        REAL NOT NULL,
    PRIMARY KEY (cart_id, global_id, ts),
    FOREIGN KEY (cart_id) REFERENCES rooms(cart_id) ON DELETE CASCADE
);

-- An ended membership's final list (ADR-101 §4): the cart's live rows as they stood when the account's
-- membership ended by a revoke or a leave, kept 30 days and handed only to that account. Keyed by the
-- subscription key the membership held, which is what a removed device still presents. Deliberately no
-- foreign key to rooms: the last member's leave deletes the room, and the list must outlive it.
CREATE TABLE IF NOT EXISTS ended_memberships (
    sub_key  TEXT PRIMARY KEY,
    cart_id  TEXT NOT NULL,
    user_id  TEXT NOT NULL,
    ended_at REAL NOT NULL,
    rows     TEXT NOT NULL
);

-- A room that has moved to end-to-end encryption (mark.go). A row here is what freezes the room. Every value
-- is opaque to the relay. A secret goes with its member row and with its mark.
CREATE TABLE IF NOT EXISTS marks (
    cart_id  TEXT PRIMARY KEY,
    vault_id TEXT NOT NULL,
    anchor   TEXT NOT NULL,
    FOREIGN KEY (cart_id) REFERENCES rooms(cart_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS mark_secrets (
    cart_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    secret  TEXT NOT NULL,
    PRIMARY KEY (cart_id, user_id),
    FOREIGN KEY (cart_id, user_id) REFERENCES members(cart_id, user_id) ON DELETE CASCADE,
    FOREIGN KEY (cart_id) REFERENCES marks(cart_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_members_cart_id ON members(cart_id);
-- UNIQUE, not merely an index: sub_key is looked up on its own to resolve a
-- connection's (cart, user), so a collision would resolve one member's key to
-- another member's row. The uniqueness is the lookup's correctness condition.
CREATE UNIQUE INDEX IF NOT EXISTS idx_members_sub_key ON members(sub_key);
CREATE INDEX IF NOT EXISTS idx_items_cart_id   ON items(cart_id);
CREATE INDEX IF NOT EXISTS idx_items_tombstone ON items(deleted, deleted_at);
CREATE INDEX IF NOT EXISTS idx_consumption_concept ON consumption_events(cart_id, global_id);
CREATE INDEX IF NOT EXISTS idx_ended_memberships_ended_at ON ended_memberships(ended_at);
`

// itemFactColumns lists the v3.6 fact columns (TDD §3.1) added to a pre-existing
// items table. CREATE TABLE IF NOT EXISTS above only takes effect on a fresh DB;
// a deployed DB needs these ALTER TABLE migrations to gain the same columns.
var itemFactColumns = []struct{ name, ddl string }{
	{"global_id", "ALTER TABLE items ADD COLUMN global_id TEXT"},
	{"frequency_days", "ALTER TABLE items ADD COLUMN frequency_days INTEGER"},
	{"is_active", "ALTER TABLE items ADD COLUMN is_active INTEGER DEFAULT 1"},
	{"paused_at", "ALTER TABLE items ADD COLUMN paused_at REAL"},
	{"pause_reason", "ALTER TABLE items ADD COLUMN pause_reason TEXT"},
	{"deferred_guess_date", "ALTER TABLE items ADD COLUMN deferred_guess_date REAL"},
	{"deferred_guess_authored_at", "ALTER TABLE items ADD COLUMN deferred_guess_authored_at REAL"}, // ADR-053 anchor authorship time
	{"purchased_at", "ALTER TABLE items ADD COLUMN purchased_at REAL"},                             // ADR-050 purchase fact time
	// The BRAND NAME of the shop a member bought at, riding the same checked-carrying ops as
	// purchased_at. It exists because a store RECORD never crosses this relay — stores are personal —
	// so a receiving device has nothing it could resolve for a partner's trip, and naming its own shop
	// would be inventing one. Stored so the fact survives the receiver being offline, exactly like
	// purchased_at: the app settles a purchase into history up to a day after the tap, and by then the
	// op is long gone.
	{"purchase_store_brand", "ALTER TABLE items ADD COLUMN purchase_store_brand TEXT"},
	// R-585: true only when an author's cancels:true verdict lowered or advanced the row's act, so a
	// reconnecting phone reads the cancel off the state row instead of keeping a purchase its author took
	// back. A bit, never the verdict itself: cancels:false is not stored, and neither is the offset. It
	// cannot be derived from the reservoir lacking the act — legacy rows lack acts nobody cancelled.
	{"purchase_cancelled", "ALTER TABLE items ADD COLUMN purchase_cancelled INTEGER DEFAULT 0"},
	// ADR-051 label hints — the sender's category/store labels, a receiver-side hydration backstop.
	{"category_hint_name", "ALTER TABLE items ADD COLUMN category_hint_name TEXT"},
	{"category_hint_icon", "ALTER TABLE items ADD COLUMN category_hint_icon TEXT"},
	{"category_hint_color", "ALTER TABLE items ADD COLUMN category_hint_color TEXT"},
	{"store_hint_brand", "ALTER TABLE items ADD COLUMN store_hint_brand TEXT"},
	// The instant a member last said they still want this item (resuming it, or marking it needed
	// now). Stored so the fact survives a peer being offline: the app's staleness clock reads it, and
	// without it here a reconnecting device would see only the older row timestamp and could pause an
	// item somebody had just re-confirmed.
	{"last_wanted_at", "ALTER TABLE items ADD COLUMN last_wanted_at REAL"},
	// A flag meaning "make no prediction about this item until the NEXT purchase of it". The wire key
	// says "first" for compatibility with clients already sending it; the meaning is the next
	// purchase, not only the first one ever. Do not re-key it to match the meaning — the name is the
	// contract with deployed apps. Stored so a member who was offline when the flag was set still
	// learns the item is quiet instead of predicting for it.
	{"quiet_until_first_purchase", "ALTER TABLE items ADD COLUMN quiet_until_first_purchase INTEGER DEFAULT 0"},
	// ADR-096: each content key's own LWW clock, a JSON map from wire key to ts plus a floor entry "*".
	// NULL on a row written before it: that row's floor is its ts as it stands (readFieldClocks).
	{"field_ts", "ALTER TABLE items ADD COLUMN field_ts TEXT"},
	// ADR-101 §1: a row's life. marker is minted by the relay when an add inserts or revives the row;
	// echo is the 16 bytes that add carried, opaque to the relay. Both are UUID text, uppercase.
	{"marker", "ALTER TABLE items ADD COLUMN marker TEXT"},
	{"echo", "ALTER TABLE items ADD COLUMN echo TEXT"},
	// ADR-101 §7 (R-609): who began the row's life and who ended it. Each is the actor handleDelta computed
	// for that op, set where the marker is set and where the row becomes a tombstone. NULL on a row from
	// before the columns: nothing backfills them.
	{"added_by", "ALTER TABLE items ADD COLUMN added_by TEXT"},
	{"deleted_by", "ALTER TABLE items ADD COLUMN deleted_by TEXT"},
}

// ---------------------------------------------------------------------------
// Init
// ---------------------------------------------------------------------------

// InitDB opens the SQLite database, applies the schema, and prunes old tombstones.
func InitDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("InitDB open: %w", err)
	}
	// SQLite performs best with a single writer connection — and TWO things depend on
	// it for CORRECTNESS, not only for throughput. Both have to be discharged before it
	// is raised, and the second is the easy one to miss because nothing here asks for it.
	//
	// 1. joinCartHandler's capacity check reads the member count and inserts in separate
	//    statements, and it is this serialisation, not its transaction, that stops two
	//    people joining a full cart at the same instant. Give that handler a real
	//    EXCLUSIVE lock before raising this.
	// 2. ⚠️ `PRAGMA foreign_keys=ON` is a PER-CONNECTION setting, applied once in the
	//    schema below. With one connection for the process lifetime it holds for every
	//    statement; with a pool, connections opened later run with foreign keys OFF and
	//    every ON DELETE CASCADE in the schema silently stops firing. That is not
	//    housekeeping: createCartHandler accepts a client-PROPOSED cart id and promises
	//    it touches no existing data, which rests on a deleted room taking its members,
	//    items and consumption events with it. Set the pragma on every new connection
	//    (a connector hook, not a one-shot Exec) before raising this.
	db.SetMaxOpenConns(1)

	if _, err := db.Exec(schema); err != nil {
		return nil, fmt.Errorf("InitDB schema: %w", err)
	}
	if err := migrateItemFactColumns(db); err != nil {
		return nil, fmt.Errorf("InitDB migrate: %w", err)
	}
	if err := migrateItemsCompositeKey(db); err != nil {
		return nil, fmt.Errorf("InitDB composite-key migrate: %w", err)
	}
	if err := migrateItemLives(db); err != nil {
		return nil, fmt.Errorf("InitDB life migrate: %w", err)
	}

	pruneExpired(db)
	return db, nil
}

// migrateItemFactColumns adds any of itemFactColumns missing from an existing
// items table. Idempotent: a fresh DB (columns already created above) and a
// previously-migrated DB both no-op.
func migrateItemFactColumns(db *sql.DB) error {
	existing, err := existingColumns(db, "items")
	if err != nil {
		return err
	}
	for _, m := range itemFactColumns {
		if existing[m.name] {
			continue
		}
		if _, err := db.Exec(m.ddl); err != nil {
			return fmt.Errorf("add column %s: %w", m.name, err)
		}
	}
	return nil
}

// migrateItemsCompositeKey rebuilds a pre-existing items table whose primary
// key is the legacy global `id` onto the composite (cart_id, id) key (see
// itemsTableBody). SQLite cannot alter a primary key in place, so the table is
// recreated and rows copied by explicit column list (order-independent — a
// deployed table's ALTER-appended fact columns sit in a different order than a
// fresh one's). Runs AFTER migrateItemFactColumns so every copied column
// exists. Idempotent: detected via table_info — on the composite key, cart_id
// is part of the PK; on the legacy key it is not. A failure aborts startup —
// better down than misfiling writes.
func migrateItemsCompositeKey(db *sql.DB) error {
	pkCols, err := primaryKeyColumns(db, "items")
	if err != nil {
		return err
	}
	if pkCols["cart_id"] {
		return nil // already composite
	}

	const cols = `id, cart_id, title, quantity, checked, notes, specification,
		urgency_level, global_id, frequency_days, is_active, paused_at,
		pause_reason, deferred_guess_date, deferred_guess_authored_at, purchased_at,
		purchase_store_brand, purchase_cancelled,
		category_hint_name, category_hint_icon, category_hint_color, store_hint_brand,
		last_wanted_at, quiet_until_first_purchase,
		attributed_to, ts, field_ts, device_id, deleted, deleted_at, marker, echo, added_by, deleted_by`

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	steps := []string{
		"CREATE TABLE items_new (" + itemsTableBody + ")",
		"INSERT INTO items_new (" + cols + ") SELECT " + cols + " FROM items",
		"DROP TABLE items",
		"ALTER TABLE items_new RENAME TO items",
		"CREATE INDEX idx_items_cart_id   ON items(cart_id)",
		"CREATE INDEX idx_items_tombstone ON items(deleted, deleted_at)",
	}
	for _, s := range steps {
		if _, err := tx.Exec(s); err != nil {
			return fmt.Errorf("composite-key step %q: %w", s[:min(40, len(s))], err)
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	log.Printf("migrateItemsCompositeKey: items rebuilt with PRIMARY KEY (cart_id, id)")
	return nil
}

// migrateItemLives gives every live row that has no life a fresh marker and no echo (ADR-101 §1). A row
// written before the columns existed is the only one that can lack a marker: an add always mints one.
// Tombstones get neither, and prune within 30 days. Idempotent: a second run finds no live row without one.
func migrateItemLives(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	rows, err := tx.Query(`SELECT cart_id, id FROM items WHERE deleted = 0 AND marker IS NULL`)
	if err != nil {
		return err
	}
	var keys [][2]string
	for rows.Next() {
		var k [2]string
		if err := rows.Scan(&k[0], &k[1]); err != nil {
			rows.Close()
			return err
		}
		keys = append(keys, k)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, k := range keys {
		if _, err := tx.Exec(`UPDATE items SET marker = ? WHERE cart_id = ? AND id = ?`, newMarker(), k[0], k[1]); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if len(keys) > 0 {
		log.Printf("migrateItemLives: gave %d live rows a marker", len(keys))
	}
	return nil
}

// primaryKeyColumns returns the set of column names in table's primary key.
func primaryKeyColumns(db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	pk := make(map[string]bool)
	for rows.Next() {
		var cid, notnull, pkOrd int
		var name, ctype string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pkOrd); err != nil {
			return nil, err
		}
		if pkOrd > 0 {
			pk[name] = true
		}
	}
	return pk, rows.Err()
}

// existingColumns returns the set of column names currently on table.
func existingColumns(db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols := make(map[string]bool)
	for rows.Next() {
		var cid, notnull, pk int
		var name, ctype string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols[name] = true
	}
	return cols, rows.Err()
}

// retention is how long the relay keeps a tombstone, and an ended membership's final list (ADR-101 §4).
const retention = 30 * 24 * time.Hour

func retentionCutoff() float64 { return float64(time.Now().Add(-retention).Unix()) }

// pruneExpired removes tombstones and ended memberships older than the retention window. It runs at startup
// and hourly. A marked room keeps its tombstones: its last state is what a member who updates late moves
// from, and without them a deleted item would be taken along as that member's own.
func pruneExpired(db *sql.DB) {
	cutoff := retentionCutoff()
	for _, p := range []struct{ what, stmt string }{
		{"tombstones", `DELETE FROM items WHERE deleted=1 AND deleted_at < ? AND cart_id NOT IN (SELECT cart_id FROM marks)`},
		{"ended memberships", `DELETE FROM ended_memberships WHERE ended_at < ?`},
	} {
		res, err := db.Exec(p.stmt, cutoff)
		if err != nil {
			log.Printf("pruneExpired %s: %v", p.what, err)
			continue
		}
		if n, _ := res.RowsAffected(); n > 0 {
			log.Printf("pruneExpired: removed %d %s", n, p.what)
		}
	}
}

// ---------------------------------------------------------------------------
// Users
// ---------------------------------------------------------------------------

// UpsertUser inserts or updates a user record.
func UpsertUser(db *sql.DB, userID, displayName, color string) error {
	_, err := db.Exec(`
		INSERT INTO users (user_id, display_name, color)
		VALUES (?, ?, ?)
		ON CONFLICT(user_id) DO UPDATE SET
		    display_name = excluded.display_name,
		    color        = excluded.color
	`, userID, displayName, color)
	return err
}

// ---------------------------------------------------------------------------
// Rooms
// ---------------------------------------------------------------------------

// CreateRoom inserts a new room record.
func CreateRoom(db *sql.DB, cartID, ownerID, secret, cartName, hexColor string) error {
	_, err := db.Exec(`
		INSERT INTO rooms (cart_id, owner_id, secret, created_at, cart_name, hex_color)
		VALUES (?, ?, ?, ?, ?, ?)
	`, cartID, ownerID, secret, float64(time.Now().Unix()), cartName, hexColor)
	return err
}

// GetSecret returns the current invite secret for a cart.
func GetSecret(db *sql.DB, cartID string) (string, error) {
	var secret string
	err := db.QueryRow(`SELECT secret FROM rooms WHERE cart_id = ?`, cartID).Scan(&secret)
	if err == sql.ErrNoRows {
		return "", fmt.Errorf("cart not found")
	}
	return secret, err
}

// GetOwner returns the current owner user_id for a cart.
func GetOwner(db *sql.DB, cartID string) (string, error) {
	var ownerID string
	err := db.QueryRow(`SELECT owner_id FROM rooms WHERE cart_id = ?`, cartID).Scan(&ownerID)
	if err == sql.ErrNoRows {
		return "", fmt.Errorf("cart not found")
	}
	return ownerID, err
}

// TransferOwner updates the owner of a cart.
func TransferOwner(db *sql.DB, cartID, newOwnerID string) error {
	_, err := db.Exec(`UPDATE rooms SET owner_id = ? WHERE cart_id = ?`, newOwnerID, cartID)
	return err
}

// RotateSecret generates a new secret for a cart and persists it.
func RotateSecret(db *sql.DB, cartID string) (string, error) {
	newSecret := generateSecret()
	_, err := db.Exec(`UPDATE rooms SET secret = ? WHERE cart_id = ?`, newSecret, cartID)
	if err != nil {
		return "", err
	}
	return newSecret, nil
}

// DeleteRoom removes the room and all cascaded members and items.
func DeleteRoom(db *sql.DB, cartID string) error {
	_, err := db.Exec(`DELETE FROM rooms WHERE cart_id = ?`, cartID)
	return err
}

// RoomExists reports whether a room already occupies this cart id. Used by
// create to refuse a client-proposed id rather than adopt or overwrite the room
// already living at it.
func RoomExists(db *sql.DB, cartID string) (bool, error) {
	var n int
	err := db.QueryRow(`SELECT COUNT(*) FROM rooms WHERE cart_id = ?`, cartID).Scan(&n)
	return n > 0, err
}

// CartIDResidue reports whether any row keyed to cartID survives in the tables
// that hang off rooms, with no room to own them.
//
// In a healthy database this is unreachable — every one of those tables declares
// ON DELETE CASCADE and the pragma is on — which is exactly why create calls it.
// A client may PROPOSE a cart id, and the promise attached to that (create
// "touches no existing data") must be true on its own terms rather than on the
// strength of a cascade nothing tests and one refactor could switch off. If this
// ever returns true, the cascade is not doing what the schema says and the right
// answer is to refuse rather than hand the caller somebody else's rows.
func CartIDResidue(db *sql.DB, cartID string) (bool, error) {
	var n int
	err := db.QueryRow(`
		SELECT
		    (SELECT COUNT(*) FROM members            WHERE cart_id = ?) +
		    (SELECT COUNT(*) FROM items              WHERE cart_id = ?) +
		    (SELECT COUNT(*) FROM consumption_events WHERE cart_id = ?) +
		    (SELECT COUNT(*) FROM marks              WHERE cart_id = ?) +
		    (SELECT COUNT(*) FROM mark_secrets       WHERE cart_id = ?)
	`, cartID, cartID, cartID, cartID, cartID).Scan(&n)
	return n > 0, err
}

// ---------------------------------------------------------------------------
// Members
// ---------------------------------------------------------------------------

// IsMember reports whether userID is a member of cartID.
func IsMember(db *sql.DB, cartID, userID string) (bool, error) {
	var n int
	err := db.QueryRow(`
		SELECT COUNT(*) FROM members WHERE cart_id = ? AND user_id = ?
	`, cartID, userID).Scan(&n)
	return n > 0, err
}

// GetMemberCount returns the number of members in a cart.
func GetMemberCount(db *sql.DB, cartID string) (int, error) {
	var n int
	err := db.QueryRow(`SELECT COUNT(*) FROM members WHERE cart_id = ?`, cartID).Scan(&n)
	return n, err
}

// AddMember upserts a member record and returns that member's subscription key
// (idempotent — re-join is safe).
//
// A re-join KEEPS the existing key rather than minting a fresh one. The key is
// per (cart, member), not per device, so re-minting would silently lock out the
// member's other devices, which hold the old value and have no way to learn of
// the change. Only a real membership change — a revoke or a leave, both of which
// delete the row — retires a key.
func AddMember(db *sql.DB, cartID, userID string) (string, error) {
	if _, err := db.Exec(`
		INSERT INTO members (cart_id, user_id, joined_at, sub_key)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(cart_id, user_id) DO UPDATE SET joined_at = excluded.joined_at
	`, cartID, userID, float64(time.Now().Unix()), generateSubKey()); err != nil {
		return "", err
	}
	return GetSubKey(db, cartID, userID)
}

// GetSubKey returns the subscription key already minted for a member.
func GetSubKey(db *sql.DB, cartID, userID string) (string, error) {
	var subKey string
	err := db.QueryRow(
		`SELECT sub_key FROM members WHERE cart_id = ? AND user_id = ?`, cartID, userID,
	).Scan(&subKey)
	if err == sql.ErrNoRows {
		return "", fmt.Errorf("not a member")
	}
	return subKey, err
}

// ResolveSubKey turns a subscription key into the (cart, member) pair it was
// minted for. `ok` is false for an unknown key — including one that was valid
// until its member row was deleted by a revoke or a leave.
//
// The identifiers are returned together or not at all: nothing that fails to
// resolve may yield a cartID a caller could subscribe to, or a userID a caller
// could write under. That is why this returns the pair rather than two lookups.
func ResolveSubKey(db *sql.DB, subKey string) (cartID, userID string, ok bool, err error) {
	if subKey == "" {
		return "", "", false, nil
	}
	var c, u string
	scanErr := db.QueryRow(
		`SELECT cart_id, user_id FROM members WHERE sub_key = ?`, subKey,
	).Scan(&c, &u)
	if scanErr == sql.ErrNoRows {
		return "", "", false, nil
	}
	if scanErr != nil {
		return "", "", false, scanErr
	}
	return c, u, true, nil
}

// RemoveMember ends a membership, by a revoke or a leave, and returns its final list (ADR-101 §4): the
// cart's live rows as they stand at that moment, each with its life and its ts. The list is kept in
// ended_memberships under the key the membership held, in the same transaction that deletes the member row,
// so no op can land between the two. It returns nil when there was no membership to end, and a non-nil list,
// possibly empty, when there was: the list's presence is what tells the account it was removed.
func RemoveMember(db *sql.DB, cartID, userID string) ([]ItemRow, error) {
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var subKey string
	err = tx.QueryRow(`SELECT sub_key FROM members WHERE cart_id = ? AND user_id = ?`, cartID, userID).Scan(&subKey)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	list, err := GetItems(tx, cartID)
	if err != nil {
		return nil, err
	}
	if list == nil {
		list = []ItemRow{}
	}
	rows, err := json.Marshal(list)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`
		INSERT INTO ended_memberships (sub_key, cart_id, user_id, ended_at, rows) VALUES (?, ?, ?, ?, ?)
	`, subKey, cartID, userID, float64(time.Now().Unix()), string(rows)); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`DELETE FROM members WHERE cart_id = ? AND user_id = ?`, cartID, userID); err != nil {
		return nil, err
	}
	return list, tx.Commit()
}

// FinalList returns the final list kept for an ended key of cartID, or nil when there is none: the key never
// ended a membership of that cart, or its list is past the retention window.
func FinalList(db *sql.DB, subKey, cartID string) ([]ItemRow, error) {
	var raw string
	err := db.QueryRow(`
		SELECT rows FROM ended_memberships WHERE sub_key = ? AND cart_id = ? AND ended_at >= ?
	`, subKey, cartID, retentionCutoff()).Scan(&raw)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	list := []ItemRow{}
	if err := json.Unmarshal([]byte(raw), &list); err != nil {
		return nil, err
	}
	return list, nil
}

// GetMembers returns all members of a cart with their user metadata.
//
// Tier is reported for the cart OWNER only; every other member's tier comes back
// as the empty string. The owner's plan is the one a client acts on (it decides
// whether a shared cart is frozen), and nothing reads anyone else's — so nobody
// else's is sent. A plan is not a secret; this is simply not broadcasting a fact
// that has no reader.
//
// The join to rooms is a LEFT join so that a cart whose room row is missing still
// returns its members (with no tier) rather than none: losing the member list is a
// far worse failure than losing a tier, and it would be a silent one.
func GetMembers(db *sql.DB, cartID string) ([]MemberInfo, error) {
	rows, err := db.Query(`
		SELECT u.user_id, COALESCE(u.display_name,''), COALESCE(u.color,''),
		       CASE WHEN u.user_id = r.owner_id THEN u.tier ELSE '' END
		FROM members m
		JOIN users u ON m.user_id = u.user_id
		LEFT JOIN rooms r ON r.cart_id = m.cart_id
		WHERE m.cart_id = ?
		ORDER BY m.joined_at ASC
	`, cartID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var members []MemberInfo
	for rows.Next() {
		var mi MemberInfo
		if err := rows.Scan(&mi.UserID, &mi.DisplayName, &mi.Color, &mi.Tier); err != nil {
			return nil, err
		}
		members = append(members, mi)
	}
	return members, rows.Err()
}

// ---------------------------------------------------------------------------
// Items
// ---------------------------------------------------------------------------

// itemRowColumns and scanItemRow are the one reading of an item row into its wire shape, shared by the
// state (GetItems) and the ack (readRow), so an ack never carries a row the state would show differently.
const itemRowColumns = `id, COALESCE(title,''), quantity, checked, attributed_to, ts,
       notes, specification, COALESCE(urgency_level,1),
       global_id, frequency_days, COALESCE(is_active,1),
       paused_at, pause_reason, deferred_guess_date, deferred_guess_authored_at, purchased_at,
       purchase_store_brand, COALESCE(purchase_cancelled,0),
       category_hint_name, category_hint_icon, category_hint_color, store_hint_brand,
       last_wanted_at, COALESCE(quiet_until_first_purchase,0),
       COALESCE(marker,''), COALESCE(echo,''), COALESCE(added_by,'')`

// tombstoneRowColumns is the same for a tombstone: its id, its death instant, and the life it ended.
const tombstoneRowColumns = `id, COALESCE(deleted_at, ts), COALESCE(marker,''), COALESCE(echo,''), COALESCE(added_by,''), COALESCE(deleted_by,'')`

// scanner is what *sql.Row and *sql.Rows both offer.
type scanner interface {
	Scan(dest ...any) error
}

func scanItemRow(sc scanner) (ItemRow, error) {
	var item ItemRow
	var attributedTo sql.NullString
	var notes sql.NullString
	var specification sql.NullString
	var globalID sql.NullString
	var frequencyDays sql.NullInt64
	var pausedAt sql.NullFloat64
	var pauseReason sql.NullString
	var deferredGuessDate sql.NullFloat64
	var deferredGuessAuthoredAt sql.NullFloat64
	var purchasedAt sql.NullFloat64
	var purchaseStoreBrand sql.NullString
	var categoryHintName sql.NullString
	var categoryHintIcon sql.NullString
	var categoryHintColor sql.NullString
	var storeHintBrand sql.NullString
	var lastWantedAt sql.NullFloat64
	if err := sc.Scan(
		&item.ID, &item.Title, &item.Quantity, &item.Checked,
		&attributedTo, &item.Ts,
		&notes, &specification, &item.UrgencyLevel,
		&globalID, &frequencyDays, &item.IsActive,
		&pausedAt, &pauseReason, &deferredGuessDate, &deferredGuessAuthoredAt, &purchasedAt,
		&purchaseStoreBrand, &item.Cancels,
		&categoryHintName, &categoryHintIcon, &categoryHintColor, &storeHintBrand,
		&lastWantedAt, &item.QuietUntilFirstPurchase,
		&item.Marker, &item.Echo, &item.AddedBy,
	); err != nil {
		return ItemRow{}, err
	}
	if attributedTo.Valid {
		item.AttributedTo = &attributedTo.String
	}
	if notes.Valid {
		item.Notes = &notes.String
	}
	if specification.Valid {
		item.Specification = &specification.String
	}
	if globalID.Valid {
		item.GlobalID = &globalID.String
	}
	if frequencyDays.Valid {
		fd := int(frequencyDays.Int64)
		item.FrequencyDays = &fd
	}
	if pausedAt.Valid {
		item.PausedAt = &pausedAt.Float64
	}
	if pauseReason.Valid {
		item.PauseReason = &pauseReason.String
	}
	if deferredGuessDate.Valid {
		item.DeferredGuessDate = &deferredGuessDate.Float64
	}
	if deferredGuessAuthoredAt.Valid {
		item.DeferredGuessAuthoredAt = &deferredGuessAuthoredAt.Float64
	}
	if purchasedAt.Valid {
		item.PurchasedAt = &purchasedAt.Float64
	}
	if purchaseStoreBrand.Valid {
		item.PurchaseStoreBrand = &purchaseStoreBrand.String
	}
	if categoryHintName.Valid {
		item.CategoryHintName = &categoryHintName.String
	}
	if categoryHintIcon.Valid {
		item.CategoryHintIcon = &categoryHintIcon.String
	}
	if categoryHintColor.Valid {
		item.CategoryHintColor = &categoryHintColor.String
	}
	if storeHintBrand.Valid {
		item.StoreHintBrand = &storeHintBrand.String
	}
	if lastWantedAt.Valid {
		item.LastWantedAt = &lastWantedAt.Float64
	}
	return item, nil
}

// rowsQuerier is what *sql.DB and *sql.Tx both offer for a multi-row read.
type rowsQuerier interface {
	Query(query string, args ...any) (*sql.Rows, error)
}

// GetItems returns all non-deleted items for a cart.
func GetItems(db rowsQuerier, cartID string) ([]ItemRow, error) {
	rows, err := db.Query(`SELECT `+itemRowColumns+`
		FROM items
		WHERE cart_id = ? AND deleted = 0
		ORDER BY ts ASC
	`, cartID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []ItemRow
	for rows.Next() {
		item, err := scanItemRow(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// GetTombstones returns all soft-deleted rows for a cart (ADR-038 invariant A).
func GetTombstones(db rowsQuerier, cartID string) ([]TombstoneRow, error) {
	rows, err := db.Query(`SELECT `+tombstoneRowColumns+` FROM items WHERE cart_id = ? AND deleted = 1`, cartID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tombstones []TombstoneRow
	for rows.Next() {
		var t TombstoneRow
		if err := rows.Scan(&t.ID, &t.DeletedAt, &t.Marker, &t.Echo, &t.AddedBy, &t.DeletedBy); err != nil {
			return nil, err
		}
		tombstones = append(tombstones, t)
	}
	return tombstones, rows.Err()
}

// GetCartRows reads a cart's live rows and its tombstones in ONE read-only transaction, so a write cannot land
// between the two reads and show one row in both lists (ADR-101 §9): a row appears in exactly one. Inside the
// transaction only tx is used. MaxOpenConns is 1, so any helper that took db here would wait for the one
// connection the transaction holds, forever.
func GetCartRows(db *sql.DB, cartID string) ([]ItemRow, []TombstoneRow, error) {
	tx, err := db.Begin()
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	items, err := GetItems(tx, cartID)
	if err != nil {
		return nil, nil, err
	}
	tombstones, err := GetTombstones(tx, cartID)
	if err != nil {
		return nil, nil, err
	}
	return items, tombstones, nil
}

// readRow reads one row as the cart's state would show it (ADR-101 §2): a live row as an ItemRow, a
// tombstone as a TombstoneRow, and a missing row as neither.
func readRow(q querier, cartID, itemID string) (*ItemRow, *TombstoneRow, error) {
	var deleted bool
	err := q.QueryRow(`SELECT deleted FROM items WHERE cart_id = ? AND id = ?`, cartID, itemID).Scan(&deleted)
	if err == sql.ErrNoRows {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if deleted {
		var t TombstoneRow
		if err := q.QueryRow(`SELECT `+tombstoneRowColumns+` FROM items WHERE cart_id = ? AND id = ?`, cartID, itemID).
			Scan(&t.ID, &t.DeletedAt, &t.Marker, &t.Echo, &t.AddedBy, &t.DeletedBy); err != nil {
			return nil, nil, err
		}
		return nil, &t, nil
	}
	item, err := scanItemRow(q.QueryRow(`SELECT `+itemRowColumns+` FROM items WHERE cart_id = ? AND id = ?`, cartID, itemID))
	if err != nil {
		return nil, nil, err
	}
	return &item, nil, nil
}

// ---------------------------------------------------------------------------
// Consumption Reservoir (§3.4)
// ---------------------------------------------------------------------------

const (
	// reservoirCap is a dumb storage/abuse ceiling on rows retained per
	// (cart_id, spine) — NOT the semantic bound. The client caps the send side by
	// purchase-DAY to the learning window (ADR-052 §2/§3); this row cap must stay
	// ≥ that client cap and is never synced cross-repo — a Swift and a Go repo
	// sharing a live constant is the forbidden one-directional sync-rule drift.
	// With day-deduped sends, 20 rows now means ~20 days, comfortably above the
	// window.
	reservoirCap = 20

	// consumptionRetractWindow bounds how long after a check-off an uncheck may
	// retract it. Chosen as a generous "I just tapped wrong" correction window
	// across multi-device LWW propagation — long enough to cover realistic
	// accidental-tap + quick-correct latency, short enough that a deliberate
	// later re-purchase cycle is never mistaken for an undo.
	consumptionRetractWindow = 30.0 // seconds
)

// reservoirMove is what one op does to the consumption reservoir, decided by decideCompletion. The
// reservoir moves with the act, never with the row: it records an act only when a check-off advances
// the item, and retracts one by identity on its author's cancel.
type reservoirMove struct {
	kind reservoirMoveKind
	at   float64 // the act recorded or retracted; for retractRecent, the uncheck's own raw ts
}

type reservoirMoveKind int

const (
	reservoirNone reservoirMoveKind = iota
	reservoirRecord
	reservoirRetract
	// reservoirRetractRecent is an uncheck that carries no verdict (a client that predates it): it
	// retracts the most recent event only if it falls within consumptionRetractWindow of the uncheck's
	// raw ts — not the LWW value the row stored, which is capped at the relay's clock + 60 s — so an
	// uncheck of a long-ago check-off never deletes an older, legitimate consumption.
	reservoirRetractRecent
)

// captureConsumption applies a reservoirMove, keyed on the reservoir SPINE = COALESCE(global_id, id):
// the concept global_id when the item has one, else the cart-scoped item id (ADR-052 — concept-less
// items keep accreting for late joiners, matching the client's COALESCE(concept, item.uuid) spine). The
// spine is read from the row, because a completion op typically carries no globalID. The act is never
// read from the row: the owner hands it over, so there is no instant here to make one up from.
func captureConsumption(q querier, cartID, itemID string, m reservoirMove) {
	if m.kind == reservoirNone {
		return
	}
	var globalID sql.NullString
	if err := q.QueryRow(`
		SELECT global_id FROM items WHERE id = ? AND cart_id = ?
	`, itemID, cartID).Scan(&globalID); err != nil {
		return
	}
	spine := itemID
	if globalID.Valid && globalID.String != "" {
		spine = globalID.String
	}

	act := m.at
	switch m.kind {
	case reservoirRecord:
		// A re-assert of the same act keys the same (cart_id, global_id, ts) row, so INSERT OR IGNORE
		// collapses it (idempotent by construction, no cross-day phantom).
		if _, err := q.Exec(`
			INSERT OR IGNORE INTO consumption_events (cart_id, global_id, ts) VALUES (?, ?, ?)
		`, cartID, spine, act); err != nil {
			log.Printf("captureConsumption: insert: %v", err)
			return
		}
		pruneConsumptionEvents(q, cartID, spine)
		return
	case reservoirRetractRecent:
		var maxTs sql.NullFloat64
		if err := q.QueryRow(`
			SELECT MAX(ts) FROM consumption_events WHERE cart_id = ? AND global_id = ?
		`, cartID, spine).Scan(&maxTs); err != nil || !maxTs.Valid {
			return
		}
		if diff := m.at - maxTs.Float64; diff < -consumptionRetractWindow || diff > consumptionRetractWindow {
			return
		}
		act = maxTs.Float64
	}
	if _, err := q.Exec(`
		DELETE FROM consumption_events WHERE cart_id = ? AND global_id = ? AND ts = ?
	`, cartID, spine, act); err != nil {
		log.Printf("captureConsumption: retract: %v", err)
	}
}

// pruneConsumptionEvents caps a (cart_id, global_id) reservoir to the most
// recent reservoirCap rows.
func pruneConsumptionEvents(q querier, cartID, globalID string) {
	_, err := q.Exec(`
		DELETE FROM consumption_events
		WHERE cart_id = ? AND global_id = ? AND ts NOT IN (
			SELECT ts FROM consumption_events
			WHERE cart_id = ? AND global_id = ?
			ORDER BY ts DESC LIMIT ?
		)
	`, cartID, globalID, cartID, globalID, reservoirCap)
	if err != nil {
		log.Printf("pruneConsumptionEvents: %v", err)
	}
}

// GetConsumptionEvents returns all event timestamps for (cartID, globalID),
// oldest first.
func GetConsumptionEvents(db *sql.DB, cartID, globalID string) ([]float64, error) {
	rows, err := db.Query(`
		SELECT ts FROM consumption_events WHERE cart_id = ? AND global_id = ? ORDER BY ts ASC
	`, cartID, globalID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []float64
	for rows.Next() {
		var ts float64
		if err := rows.Scan(&ts); err != nil {
			return nil, err
		}
		events = append(events, ts)
	}
	return events, rows.Err()
}

// BackfillConsumptionEvents merges device-uploaded pre-share history into the
// reservoir and caps it to reservoirCap (§3.4 pre-share backfill).
func BackfillConsumptionEvents(db *sql.DB, cartID, globalID string, events []float64) error {
	for _, ts := range events {
		if _, err := db.Exec(`
			INSERT OR IGNORE INTO consumption_events (cart_id, global_id, ts) VALUES (?, ?, ?)
		`, cartID, globalID, ts); err != nil {
			return err
		}
	}
	pruneConsumptionEvents(db, cartID, globalID)
	return nil
}

// ---------------------------------------------------------------------------
// LWW
// ---------------------------------------------------------------------------

// querier is what *sql.DB and *sql.Tx both offer, so one op's reads and writes can share the
// transaction that makes them a single step.
type querier interface {
	Exec(query string, args ...any) (sql.Result, error)
	QueryRow(query string, args ...any) *sql.Row
}

// completionKeys are the wire keys of an op's completion part (R-585). Every other key is content.
// purchaseUTCOffset passes through to peers beside an act and is never stored.
var completionKeys = map[string]bool{
	"checked": true, "purchasedAt": true, "purchaseStoreBrand": true, "cancels": true, "purchaseUTCOffset": true,
}

// actSkew bounds how far past the relay's clock an act instant may sit and still be an act: the same
// 60 s the LWW clamp allows a ts. A later purchasedAt is no act at all — admitted, it would sit above
// every real act of the following hours and refuse each of them.
const actSkew = 60.0

// OpOutcome is what one op did.
type OpOutcome struct {
	Applied   bool           // some part of the op took effect: the sender's ack reads "applied", else "discarded"
	Broadcast bool           // peers must hear of it
	Fields    map[string]any // the op's keys that took effect — exactly what a broadcast relays
	Rescued   bool           // an older edit won a key below the row clock: members need the cart's state (ADR-096 §5)
	// The row as it stands after the op, read in the op's own transaction (ADR-101 §2): a live row, a
	// tombstone, or neither when no row exists.
	Item      *ItemRow
	Tombstone *TombstoneRow
}

// ApplyOp applies one op in one transaction. The op splits by its keys (R-585): the CONTENT part follows
// last-write-wins key by key (ApplyLWW, ADR-096), and the COMPLETION part applies by act identity whatever LWW said
// (decideCompletion). A completion that loses LWW is still an act — an uncheck made offline before
// somebody renamed the item is still that member's uncheck — but its stale content must not ride in on
// it. The guards bind the whole op: an update to a missing or tombstoned row, and an add older than its
// tombstone, apply neither part. A marked room takes no op (errRoomFrozen), and the check is inside the
// transaction that writes, so no op can be applied after the mark.
func ApplyOp(
	db *sql.DB,
	cartID string,
	o Op,
	ts float64,
	deviceID, userID string,
) (OpOutcome, error) {
	itemID, op, fields := o.ID, o.Op, o.Fields
	tx, err := db.Begin()
	if err != nil {
		return OpOutcome{}, err
	}
	defer tx.Rollback()

	if marked, err := isMarked(tx, cartID); err != nil {
		return OpOutcome{}, err
	} else if marked {
		return OpOutcome{}, errRoomFrozen
	}

	lww, err := ApplyLWW(tx, cartID, o, ts, deviceID, userID)
	if err != nil {
		return OpOutcome{}, err
	}
	if lww.refused {
		var out OpOutcome
		out.Item, out.Tombstone, err = readRow(tx, cartID, itemID)
		return out, err
	}
	if op == "delete" {
		out := OpOutcome{Applied: true, Broadcast: true, Fields: fields}
		if out.Item, out.Tombstone, err = readRow(tx, cartID, itemID); err != nil {
			return OpOutcome{}, err
		}
		return out, tx.Commit()
	}

	var row completionPair
	var wanted sql.NullFloat64
	var deleted bool
	if err := tx.QueryRow(`
		SELECT checked, purchased_at, attributed_to, purchase_store_brand, COALESCE(purchase_cancelled,0), last_wanted_at, deleted
		FROM items WHERE id=? AND cart_id=?
	`, itemID, cartID).Scan(&row.checked, &row.purchasedAt, &row.completer, &row.brand, &row.cancelled, &wanted, &deleted); err != nil {
		return OpOutcome{}, err
	}
	var v completionVerdict
	var w wantVerdict
	if !deleted { // an add that lost LWW to a stale tombstone left the row deleted: no act or want lands on it
		now := float64(time.Now().Unix())
		v = decideCompletion(op, fields, lww, row, now, ts, userID)
		w = decideWant(fields, wanted, now)
	}
	// The silence a member asked for ends on a check-off that advanced the act, or on a want that advanced
	// the register — unless this op sets the flag itself and its key won, which is then authoritative. A
	// flag whose key lost is stale content, but its act or want still ends the silence.
	clearQuiet := v.clearQuiet || w.advanced && !lww.won["quietUntilFirstPurchase"]
	if v.next != row || w.advanced || clearQuiet {
		if _, err := tx.Exec(`
			UPDATE items SET checked=?, purchased_at=?, attributed_to=?, purchase_store_brand=?, purchase_cancelled=?,
			    last_wanted_at=?,
			    quiet_until_first_purchase = CASE WHEN ? THEN 0 ELSE quiet_until_first_purchase END
			WHERE id=? AND cart_id=?
		`, boolToInt(v.next.checked), v.next.purchasedAt, v.next.completer, v.next.brand, boolToInt(v.next.cancelled),
			w.next, clearQuiet, itemID, cartID); err != nil {
			return OpOutcome{}, err
		}
	}
	captureConsumption(tx, cartID, itemID, v.capture)

	// Applied: a key won, the row clock rose, the act took effect, or the want advanced. Discarded therefore
	// means every content key had a newer write, or a guard refused the op.
	out := OpOutcome{Applied: len(lww.won) > 0 || lww.rose || v.tookEffect || w.advanced, Rescued: lww.rescued}
	for k, val := range fields {
		switch {
		case k == "lastWantedAt": // a member's latest want: neither content nor completion, decideWant's register
			if !w.advanced {
				continue
			}
		case completionKeys[k]:
			if !v.tookEffect {
				continue
			}
		case !lww.won[k]:
			continue
		}
		if out.Fields == nil {
			out.Fields = map[string]any{}
		}
		out.Fields[k] = val
	}
	out.Broadcast = len(out.Fields) > 0
	if out.Item, out.Tombstone, err = readRow(tx, cartID, itemID); err != nil {
		return OpOutcome{}, err
	}
	return out, tx.Commit()
}

// wantVerdict is decideWant's ruling on one op.
type wantVerdict struct {
	next     sql.NullFloat64 // the register after the op
	advanced bool            // the op moved the register: its key goes to peers
}

// decideWant is the one owner of last_wanted_at: a monotone register, the max of the stored instant and
// the op's, applied whenever the op passes the whole-op guards, whether or not its content won LWW.
// Members re-assert an item's whole content, want included, and rely on receivers only moving forward — an
// older want riding a newer rename must not drag the row back, and a newer want riding an older rename
// must not be lost. A non-numeric value, or one past now + actSkew, is no want: admitted, a far-future
// instant would sit above every real want and refuse them all.
func decideWant(fields map[string]any, stored sql.NullFloat64, now float64) wantVerdict {
	v := wantVerdict{next: stored}
	t, ok := fields["lastWantedAt"].(float64)
	if !ok || t > now+actSkew || stored.Valid && t <= stored.Float64 {
		return v
	}
	v.next = sql.NullFloat64{Float64: t, Valid: true}
	v.advanced = true
	return v
}

// completionPair is an item row's completion state. (checked, purchasedAt) is a monotone register on the
// act instant; completer and brand describe the act it holds, and cancelled is its author's stored
// verdict that the act was taken back.
type completionPair struct {
	checked     bool
	purchasedAt sql.NullFloat64
	completer   sql.NullString
	brand       sql.NullString
	cancelled   bool
}

// completionVerdict is decideCompletion's ruling on one op.
type completionVerdict struct {
	next       completionPair // the row's completion state after the op
	capture    reservoirMove
	clearQuiet bool // the derived end of a "quiet until the next purchase" (R-549): a check-off advanced the act
	tookEffect bool // the op's completion keys go to peers
}

// decideCompletion is the one owner of an op's completion part (R-585): the row's new pair, its cancel
// bit, the reservoir move, and whether peers hear of it. Op shapes are read by their KEYS, never by
// which build sent them — the relay cannot tell an old client's snapshot from a new client's op, so a
// shape decides. `row` is the item's completion state before the op; `lww` is LWW's verdict on its
// content; `rawTs` is the op's own ts, unclamped.
//
//   - A check-off with a valid act t advances the pair only to a later act (row P null, or t > P), and
//     records t. Anything else is refused whole: a re-assert of the act already held, or an older one.
//   - An uncheck's author verdict is followed, never recomputed. cancels:true retracts t by identity
//     whatever the pair did, lowers the pair only if t is the act it holds, and advances it if t is
//     later (the uncheck reached the relay before its own check-off). cancels:false keeps everything.
//   - An uncheck with no verdict (a client that predates it) stays under the ROW clock: it lowers the pair
//     only when its ts beat the row's, the row is checked, and it names the row's act or nothing.
//   - An add's checked:false asserts nothing: an add is a birth snapshot, not an act.
//
// A valid act is a numeric purchasedAt no later than now + actSkew. No act ever comes from ts.
func decideCompletion(
	op string,
	fields map[string]any,
	lww lwwVerdict,
	row completionPair,
	now, rawTs float64,
	userID string,
) completionVerdict {
	v := completionVerdict{next: row}
	checked, ok := fields["checked"].(bool)
	if !ok {
		return v // a purchasedAt or a brand without checked asserts nothing
	}
	t, named := fields["purchasedAt"].(float64)
	isAct := named && t <= now+actSkew
	p := row.purchasedAt

	if checked {
		if !isAct || p.Valid && t <= p.Float64 {
			return v
		}
		brand, hasBrand := fields["purchaseStoreBrand"].(string)
		v.next = completionPair{
			checked:     true,
			purchasedAt: sql.NullFloat64{Float64: t, Valid: true},
			completer:   sql.NullString{String: userID, Valid: true},
			brand:       sql.NullString{String: brand, Valid: hasBrand}, // a new act never inherits the last one's shop
		}
		v.capture = reservoirMove{reservoirRecord, t}
		// An explicit flag in this op wins over the derived clear, but only if its key won: a losing flag
		// is stale content, and its act still ends the silence.
		v.clearQuiet = !lww.won["quietUntilFirstPurchase"]
		v.tookEffect = true
		return v
	}
	if op == "add" {
		return v
	}

	cancels, hasVerdict := fields["cancels"].(bool)
	switch {
	case hasVerdict && !cancels:
		return v // the act stands as history
	case hasVerdict && isAct:
		v.capture = reservoirMove{reservoirRetract, t}
		v.tookEffect = true
		switch {
		case p.Valid && t == p.Float64:
			v.next = completionPair{purchasedAt: p, brand: row.brand, cancelled: true}
		case !p.Valid || t > p.Float64:
			v.next = completionPair{purchasedAt: sql.NullFloat64{Float64: t, Valid: true}, cancelled: true}
		}
		return v
	}
	// No verdict: bare, naming an act without one, or cancels with no act to name.
	namesRowAct := !named || p.Valid && t == p.Float64
	if !lww.rowWon || !row.checked || !namesRowAct {
		return v
	}
	v.next = completionPair{purchasedAt: p, brand: row.brand}
	v.capture = reservoirMove{reservoirRetractRecent, rawTs}
	v.tookEffect = true
	return v
}

// lwwVerdict is ApplyLWW's ruling on an op's content part (ADR-096).
type lwwVerdict struct {
	refused bool            // a guard refused the whole op: an update to a missing or tombstoned row, an add older than its tombstone
	won     map[string]bool // the content keys that applied: exactly what of the content part peers may hear
	rowWon  bool            // the op's ts beat the row clock as it stood before the op — the pre-ADR-096 verdict
	rose    bool            // the row clock rose: ts and device_id moved
	rescued bool            // a key won while the op's ts sat below the row clock: phones' per-item gates would hold it
}

// isContentKey reports whether a wire key belongs to an op's content part: everything but its completion
// (decideCompletion's) and its want (decideWant's).
func isContentKey(k string) bool { return !completionKeys[k] && k != "lastWantedAt" }

// isSnapshot reports the whole-item snapshot shape: an update carrying checked, title and quantity together.
// Builds before R-587 send it for every edit, and the state door's push-back sends it with an act. It keeps
// the row rule — judged key by key, a stale snapshot would write stale values into keys older than its ts.
func isSnapshot(op string, fields map[string]any) bool {
	_, c := fields["checked"]
	_, t := fields["title"]
	_, q := fields["quantity"]
	return op == "update" && c && t && q
}

// fieldFloor is the field_ts entry every key absent from the map reads.
const fieldFloor = "*"

// readFieldClocks decodes a row's field_ts. A row with no map — written before ADR-096 — takes its ts as it
// stands as its floor, and its first write stores that floor before the row clock rises. Never the row's
// CURRENT ts: that rises with every write, and an untouched key would then lose to the key next to it.
func readFieldClocks(raw sql.NullString, rowTs float64) map[string]float64 {
	clocks := map[string]float64{}
	if raw.Valid {
		if err := json.Unmarshal([]byte(raw.String), &clocks); err != nil {
			log.Printf("readFieldClocks: malformed field_ts %q: %v — reading the row ts as the floor", raw.String, err)
			clocks = map[string]float64{}
		}
	}
	if _, ok := clocks[fieldFloor]; !ok {
		clocks[fieldFloor] = rowTs
	}
	return clocks
}

func clockOf(clocks map[string]float64, k string) float64 {
	if c, ok := clocks[k]; ok {
		return c
	}
	return clocks[fieldFloor]
}

func encodeFieldClocks(clocks map[string]float64) string {
	b, _ := json.Marshal(clocks) // a map of string to float64 always encodes
	return string(b)
}

// ApplyLWW applies an op's CONTENT part by last-write-wins (TDD §4.5, ADR-096), and the guards that bind the
// whole op. It never writes a completion column: those are decideCompletion's.
//
// Content is decided key by key: each key applies only if the op's ts beats that key's own clock, and a tie
// keeps the stored value. Two shapes keep the row rule — an add, and the whole-item snapshot (isSnapshot) —
// and apply all of their content only when their ts beats the row clock. The row clock never goes down.
func ApplyLWW(
	q querier,
	cartID string,
	o Op,
	ts float64,
	deviceID, actor string,
) (lwwVerdict, error) {
	itemID, op, fields := o.ID, o.Op, o.Fields
	refused := lwwVerdict{refused: true}
	// Clamp ts: prevent far-future clients from permanently winning all conflicts.
	effectiveTs := ts
	if maxTs := float64(time.Now().Unix()) + 60; ts > maxTs {
		effectiveTs = maxTs
	}

	if op == "delete" {
		// A delete of a row that exists and is already tombstoned changes nothing: refused, so peers are
		// not told twice and deleted_at is not extended (ADR-098 §3).
		var already int
		var marker, echo string
		err := q.QueryRow(`SELECT deleted, COALESCE(marker,''), COALESCE(echo,'') FROM items WHERE id=? AND cart_id=?`, itemID, cartID).
			Scan(&already, &marker, &echo)
		if err != nil && err != sql.ErrNoRows {
			return refused, err
		}
		if err == nil && already == 1 {
			log.Printf("ApplyLWW: delete skipped on tombstoned item %s/%s", cartID, itemID)
			return refused, nil
		}
		// A delete that names a selector ends a life only if every selector it names matches the live one
		// (ADR-101 §3). Anything else changes nothing, and it never inserts a tombstone over a missing row:
		// that tombstone exists to stop a stale add, and a named life that is not here leaves none to stop.
		// A delete naming neither keeps the rule below, whichever build sent it.
		if o.Marker != "" || o.Echo != "" {
			if err == sql.ErrNoRows || o.Marker != "" && o.Marker != marker || o.Echo != "" && o.Echo != echo {
				log.Printf("ApplyLWW: delete skipped on %s/%s — it names a life that is not the live one", cartID, itemID)
				return refused, nil
			}
		}

		// Soft-delete: mark deleted + deleted_at. If row doesn't exist, insert a
		// tombstone so stale add ops can't resurrect the item.
		res, err := q.Exec(`
			UPDATE items SET deleted=1, deleted_at=?, deleted_by=? WHERE id=? AND cart_id=?
		`, effectiveTs, actor, itemID, cartID)
		if err != nil {
			return refused, err
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			// No existing row — insert tombstone.
			_, err = q.Exec(`
				INSERT INTO items (id, cart_id, ts, device_id, deleted, deleted_at, deleted_by)
				VALUES (?, ?, ?, ?, 1, ?, ?)
			`, itemID, cartID, effectiveTs, deviceID, effectiveTs, actor)
			if err != nil {
				return refused, err
			}
		}
		return lwwVerdict{rowWon: true}, nil
	}

	// op == "add" or "update"
	type existingRow struct {
		ts        float64
		deviceID  string
		deleted   int
		deletedAt sql.NullFloat64
		fieldTs   sql.NullString
	}

	// Item identity is (cart_id, id) — an unscoped id lookup here once matched
	// the same uuid living in ANOTHER room and LWW-updated that room's row
	// instead of inserting into this one (the 2026-07-10 re-share incident).
	var existing existingRow
	err := q.QueryRow(`
		SELECT ts, COALESCE(device_id,''), deleted, deleted_at, field_ts
		FROM items WHERE id=? AND cart_id=?
	`, itemID, cartID).Scan(&existing.ts, &existing.deviceID, &existing.deleted, &existing.deletedAt, &existing.fieldTs)

	if err == sql.ErrNoRows {
		// No existing row: only an add may create one. An update carries only the
		// fields its act changed, so a row built from it is partial (a notes edit
		// would become an item with an empty title). The same rule as ADR-039's
		// "an update must never resurrect", one step earlier: an update must never
		// create. An update can reach a missing row only through a lost add, and
		// the client's orphan self-heal repairs that by re-sending the whole add.
		// Discarding leaves the row absent so that repair can still see it.
		if op == "update" {
			log.Printf("ApplyLWW: update skipped on missing item %s/%s — only an add creates", cartID, itemID)
			return refused, nil
		}
		if err := insertItem(q, cartID, itemID, fields, o.Echo, effectiveTs, deviceID, actor); err != nil {
			return refused, err
		}
		return lwwVerdict{won: contentKeysOf(fields), rowWon: true, rose: true}, nil
	}
	if err != nil {
		return refused, err
	}

	// Tombstone exists — check if deletion wins.
	if existing.deleted == 1 && existing.deletedAt.Valid && existing.deletedAt.Float64 > effectiveTs {
		return refused, nil // deletion wins; discard this write
	}

	// An update must never resurrect a tombstoned row (ADR-039): partial-field
	// resurrection can construct a ghost — e.g. an empty-titled item from a lone
	// {"checked": false}. Only an add — a deliberate re-add carrying full fields
	// — may bring a tombstoned row back (handled by updateItem's op=="add" clear
	// below, since the row already exists here). Skip and log.
	if existing.deleted == 1 && op == "update" {
		log.Printf("ApplyLWW: update skipped on tombstoned item %s/%s — no resurrect", cartID, itemID)
		return refused, nil
	}

	// Live row or stale tombstone being re-added.
	v := lwwVerdict{
		won:    map[string]bool{},
		rowWon: effectiveTs > existing.ts || effectiveTs == existing.ts && deviceID < existing.deviceID,
		rose:   effectiveTs > existing.ts,
	}
	rebirth := op == "add" && v.rowWon // a re-add over a stale tombstone, or over a live row it beat
	// Only a re-add over a tombstone begins a new life (ADR-101 §1); an add that beats a live row keeps it.
	var life *rowLife
	if rebirth && existing.deleted == 1 {
		life = beginLife(o.Echo, actor)
	}
	clocks := readFieldClocks(existing.fieldTs, existing.ts)
	var lost []string
	switch {
	case op == "add" || isSnapshot(op, fields):
		if v.rowWon {
			v.won = contentKeysOf(fields)
		}
	default:
		for k := range fields {
			if isContentKey(k) && effectiveTs > clockOf(clocks, k) {
				v.won[k] = true
			}
		}
		v.rescued = len(v.won) > 0 && effectiveTs < existing.ts
	}
	for k := range fields {
		if !isContentKey(k) {
			continue
		}
		if v.won[k] {
			clocks[k] = effectiveTs
		} else if clockOf(clocks, k) != effectiveTs { // a tie is a replay, which does nothing: not a loss
			lost = append(lost, k)
		}
	}
	if rebirth {
		clocks = map[string]float64{fieldFloor: effectiveTs} // a birth stamps the floor, not its keys
	}
	if len(lost) > 0 || v.rescued {
		sort.Strings(lost)
		log.Printf("ApplyLWW: %s/%s content keys lost %v rescued %v", cartID, itemID, lost, sortedKeys(v.won, v.rescued))
	}

	if len(v.won) == 0 && !v.rose && !rebirth {
		return v, nil
	}
	rowTs, rowDevice := existing.ts, existing.deviceID
	if v.rose {
		rowTs, rowDevice = effectiveTs, deviceID
	}
	content := map[string]any{}
	for k := range v.won {
		content[k] = fields[k]
	}
	if err := updateItem(q, cartID, itemID, rebirth, life, content, rowTs, rowDevice, encodeFieldClocks(clocks)); err != nil {
		return refused, err
	}
	return v, nil
}

// contentKeysOf is the set of an op's content keys.
func contentKeysOf(fields map[string]any) map[string]bool {
	out := map[string]bool{}
	for k := range fields {
		if isContentKey(k) {
			out[k] = true
		}
	}
	return out
}

// sortedKeys lists a rescue's winning keys for the log line, or nothing when the op rescued none.
func sortedKeys(set map[string]bool, rescued bool) []string {
	if !rescued {
		return nil
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// rowLife is the life an add begins (ADR-101 §1): a marker the relay mints, and the echo the add carried,
// NULL when it carried none.
type rowLife struct {
	marker  string
	echo    sql.NullString
	addedBy string // the actor of the add that began it (ADR-101 §7)
}

func beginLife(echo, actor string) *rowLife {
	return &rowLife{marker: newMarker(), echo: sql.NullString{String: echo, Valid: echo != ""}, addedBy: actor}
}

// insertItem creates a row from an add's content part, and begins its life. Its completion columns start empty — an
// unchecked item nobody has bought — and decideCompletion applies the add's act, if it carries one.
// The want register starts empty too: decideWant applies the add's lastWantedAt.
func insertItem(
	q querier,
	cartID, itemID string,
	fields map[string]any,
	echo string,
	ts float64,
	deviceID, actor string,
) error {
	life := beginLife(echo, actor)
	title, _ := fields["title"].(string)
	quantity := 1
	if q, ok := fields["quantity"].(float64); ok {
		quantity = int(q)
	}
	var notes any
	if v, ok := fields["notes"]; ok && v != nil {
		notes = v
	}
	var specification any
	if v, ok := fields["specification"]; ok && v != nil {
		specification = v
	}
	urgencyLevel := 1
	if v, ok := fields["urgencyLevel"].(float64); ok {
		urgencyLevel = int(v)
	}

	var globalID any
	if v, ok := fields["globalID"]; ok {
		globalID = v
	}
	var frequencyDays any
	if v, ok := fields["frequencyDays"]; ok {
		if arg, ok := coerceNumericOrNull("frequencyDays", v); ok {
			frequencyDays = arg
		}
	}
	isActive := true
	if v, ok := fields["isActive"].(bool); ok {
		isActive = v
	}
	var pausedAt any
	if v, ok := fields["pausedAt"]; ok {
		pausedAt = v
	}
	var pauseReason any
	if v, ok := fields["pauseReason"]; ok {
		pauseReason = v
	}
	var deferredGuessDate any
	if v, ok := fields["deferredGuessDate"]; ok {
		deferredGuessDate = v
	}
	// ADR-053: the anchor's authorship instant rides beside the anchor on the birth snapshot; persisted
	// so state rows carry the pair and every device derives consumption from facts.
	var deferredGuessAuthoredAt any
	if v, ok := fields["deferredGuessAuthoredAt"]; ok {
		deferredGuessAuthoredAt = v
	}
	// ADR-051: the sender's label hints ride the add-op birth snapshot; persisted so state rows carry
	// them for joiners. Present-keys-only, like every other field here — an absent key stays NULL.
	var categoryHintName any
	if v, ok := fields["categoryHintName"]; ok {
		categoryHintName = v
	}
	var categoryHintIcon any
	if v, ok := fields["categoryHintIcon"]; ok {
		categoryHintIcon = v
	}
	var categoryHintColor any
	if v, ok := fields["categoryHintColor"]; ok {
		categoryHintColor = v
	}
	var storeHintBrand any
	if v, ok := fields["storeHintBrand"]; ok {
		storeHintBrand = v
	}
	// "Predict nothing about this item until its next purchase." Present-keys-only like the rest; an
	// absent key leaves the flag off. (The wire key says "first"; the meaning is the next purchase.)
	quietUntilFirstPurchase := false
	if v, ok := fields["quietUntilFirstPurchase"].(bool); ok {
		quietUntilFirstPurchase = v
	}

	_, err := q.Exec(`
		INSERT INTO items
		    (id, cart_id, title, quantity, notes, specification, urgency_level,
		     global_id, frequency_days, is_active, paused_at, pause_reason, deferred_guess_date,
		     deferred_guess_authored_at, category_hint_name, category_hint_icon,
		     category_hint_color, store_hint_brand, quiet_until_first_purchase,
		     ts, field_ts, device_id, marker, echo, added_by)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, itemID, cartID, title, quantity,
		notes, specification, urgencyLevel,
		globalID, frequencyDays, boolToInt(isActive), pausedAt, pauseReason, deferredGuessDate,
		deferredGuessAuthoredAt, categoryHintName, categoryHintIcon,
		categoryHintColor, storeHintBrand, boolToInt(quietUntilFirstPurchase),
		ts, encodeFieldClocks(map[string]float64{fieldFloor: ts}), deviceID, life.marker, life.echo, life.addedBy)
	return err
}

// coerceInt asserts a JSON-decoded numeric field (float64) to an int SQL arg.
// A wrong-typed value from a misbehaving/future client is reported ok=false —
// the caller skips the field rather than panicking the handler goroutine.
func coerceInt(field string, v any) (int, bool) {
	f, ok := v.(float64)
	if !ok {
		log.Printf("decode: field %q expected number, got %T — skipping", field, v)
		return 0, false
	}
	return int(f), true
}

// coerceBool asserts a JSON-decoded boolean field. ok=false (with a log) for a
// wrong-typed value, so the caller skips the field.
func coerceBool(field string, v any) (bool, bool) {
	b, ok := v.(bool)
	if !ok {
		log.Printf("decode: field %q expected bool, got %T — skipping", field, v)
	}
	return b, ok
}

// coerceNumericOrNull handles a field that is legitimately either a JSON number
// or an explicit null (frequencyDays: null = occasional). An explicit null maps
// to a nil SQL arg (applied); a wrong-typed value is reported ok=false (with a
// log) so the caller skips the field rather than overwriting or panicking.
func coerceNumericOrNull(field string, v any) (any, bool) {
	if v == nil {
		return nil, true
	}
	f, ok := v.(float64)
	if !ok {
		log.Printf("decode: field %q expected number or null, got %T — skipping", field, v)
		return nil, false
	}
	return int(f), true
}

// updateItem writes the content keys an op won, with the row's clock, its device and its key clocks as
// ApplyLWW ruled them. `fields` holds only winning content keys: completion keys are decideCompletion's
// and never reach here — so a rename never moves the completer, and an old client's whole-row snapshot
// cannot write its stale checked state.
func updateItem(
	q querier,
	cartID, itemID string,
	rebirth bool,
	life *rowLife,
	fields map[string]any,
	ts float64,
	deviceID, fieldTs string,
) error {
	// Build SET clause from fields that are present.
	setClauses := "ts=?, device_id=?, field_ts=?"
	args := []any{ts, deviceID, fieldTs}

	// Only a deliberate re-add may clear a tombstone; an update must never
	// resurrect (ADR-039). ApplyLWW already blocks update-over-tombstone,
	// so this both effects the intended add-resurrect and is defense in depth.
	if rebirth {
		setClauses += ", deleted=0, deleted_at=NULL, deleted_by=NULL"
	}
	if life != nil {
		setClauses += ", marker=?, echo=?, added_by=?"
		args = append(args, life.marker, life.echo, life.addedBy)
	}

	if v, ok := fields["title"]; ok {
		setClauses += ", title=?"
		args = append(args, v)
	}
	if v, ok := fields["quantity"]; ok {
		if q, ok := coerceInt("quantity", v); ok {
			setClauses += ", quantity=?"
			args = append(args, q)
		}
	}
	if v, ok := fields["notes"]; ok {
		setClauses += ", notes=?"
		args = append(args, v)
	}
	if v, ok := fields["specification"]; ok {
		setClauses += ", specification=?"
		args = append(args, v)
	}
	if v, ok := fields["urgencyLevel"]; ok {
		if u, ok := coerceInt("urgencyLevel", v); ok {
			setClauses += ", urgency_level=?"
			args = append(args, u)
		}
	}
	if v, ok := fields["globalID"]; ok {
		setClauses += ", global_id=?"
		args = append(args, v)
	}
	if v, ok := fields["frequencyDays"]; ok {
		if arg, ok := coerceNumericOrNull("frequencyDays", v); ok {
			setClauses += ", frequency_days=?"
			args = append(args, arg)
		}
	}
	if v, ok := fields["isActive"]; ok {
		if b, ok := coerceBool("isActive", v); ok {
			setClauses += ", is_active=?"
			args = append(args, boolToInt(b))
		}
	}
	if v, ok := fields["pausedAt"]; ok {
		setClauses += ", paused_at=?"
		args = append(args, v)
	}
	if v, ok := fields["pauseReason"]; ok {
		setClauses += ", pause_reason=?"
		args = append(args, v)
	}
	if v, ok := fields["deferredGuessDate"]; ok {
		setClauses += ", deferred_guess_date=?"
		args = append(args, v)
	}
	// ADR-053: the anchor's authorship instant rides beside the anchor on a field-targeted anchor update
	// (present-keys-only, pairs the anchor's NSNull on a clear) so the persisted pair stays consistent.
	if v, ok := fields["deferredGuessAuthoredAt"]; ok {
		setClauses += ", deferred_guess_authored_at=?"
		args = append(args, v)
	}
	// ADR-051: a member's manual relabel enqueues a field-targeted hint update. Present-keys-only —
	// an absent hint key leaves the last recorded hint intact (never cleared by an unrelated op).
	if v, ok := fields["categoryHintName"]; ok {
		setClauses += ", category_hint_name=?"
		args = append(args, v)
	}
	if v, ok := fields["categoryHintIcon"]; ok {
		setClauses += ", category_hint_icon=?"
		args = append(args, v)
	}
	if v, ok := fields["categoryHintColor"]; ok {
		setClauses += ", category_hint_color=?"
		args = append(args, v)
	}
	if v, ok := fields["storeHintBrand"]; ok {
		setClauses += ", store_hint_brand=?"
		args = append(args, v)
	}
	// Set when a member asks for no predictions until the next purchase or the next Need Now,
	// whichever comes first. An explicit key in THIS op is authoritative and wins outright — the
	// derived clears run only when this op is silent on the flag.
	if v, ok := fields["quietUntilFirstPurchase"]; ok {
		if b, ok := coerceBool("quietUntilFirstPurchase", v); ok {
			setClauses += ", quiet_until_first_purchase=?"
			args = append(args, boolToInt(b))
		}
	}
	args = append(args, itemID, cartID)
	_, err := q.Exec(
		fmt.Sprintf(`UPDATE items SET %s WHERE id=? AND cart_id=?`, setClauses),
		args...,
	)
	return err
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
