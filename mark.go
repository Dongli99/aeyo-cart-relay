package main

// A cart that moves to end-to-end encryption leaves a mark on its room, and the room is frozen from then on.
//
// The mark is where the cart went and how each member gets in: the new copy's id, a value a device checks it
// by, and one invite secret per other member. The relay reads none of them. A frozen room serves its last
// state and the mark, takes no change and no new member, and can still be left. Deleting the room's row in
// marks undoes all of it.

import (
	"database/sql"
	"errors"
	"log"
	"net/http"
)

// maxMarkText bounds, in bytes, each opaque value a mark carries.
const maxMarkText = 256

// errRoomFrozen is what a write to a marked room fails with.
var errRoomFrozen = errors.New("room is marked")

func isMarked(q querier, cartID string) (bool, error) {
	var n int
	err := q.QueryRow(`SELECT COUNT(*) FROM marks WHERE cart_id = ?`, cartID).Scan(&n)
	return n > 0, err
}

// refuseIfMarked answers 409 for a marked room, and reports whether it answered. It is for the doors that
// check before they write. A change and a join check inside the transaction that writes.
func refuseIfMarked(db *sql.DB, w http.ResponseWriter, cartID string) bool {
	marked, err := isMarked(db, cartID)
	if err != nil {
		log.Printf("refuseIfMarked: %v", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return true
	}
	if marked {
		writeError(w, http.StatusConflict, "cart has moved")
	}
	return marked
}

// readMark returns the room's mark and every member's secret, keyed by userID, or a nil mark for a room
// that has none. It is one query, so a mark is never seen without its secrets.
func readMark(db *sql.DB, cartID string) (*Mark, map[string]string, error) {
	rows, err := db.Query(`
		SELECT m.vault_id, m.anchor, s.user_id, s.secret FROM marks m
		LEFT JOIN mark_secrets s ON s.cart_id = m.cart_id
		WHERE m.cart_id = ?`, cartID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var mark *Mark
	secrets := map[string]string{}
	for rows.Next() {
		var m Mark
		var userID, secret sql.NullString
		if err := rows.Scan(&m.VaultID, &m.Anchor, &userID, &secret); err != nil {
			return nil, nil, err
		}
		mark = &m
		if userID.Valid {
			secrets[userID.String] = secret.String
		}
	}
	return mark, secrets, rows.Err()
}

// servedTo is the state userID is sent: in a marked room the mark carries that member's own secret, and
// nobody else's.
func (s StateMsg) servedTo(userID string) StateMsg {
	if s.Mark != nil {
		m := *s.Mark
		m.Secret = s.secrets[userID]
		s.Mark = &m
	}
	return s
}

// putMark gives a room its mark if it has none, and reports whether this call did. The first mark stays. A
// secret is stored only for someone who is a member now.
func putMark(db *sql.DB, cartID, vaultID, anchor string, secrets map[string]string) (bool, error) {
	tx, err := db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	res, err := tx.Exec(`INSERT INTO marks (cart_id, vault_id, anchor) VALUES (?, ?, ?)
		ON CONFLICT(cart_id) DO NOTHING`, cartID, vaultID, anchor)
	if err != nil {
		return false, err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return false, err
	}
	// A mark deleted by hand with foreign keys off leaves its secrets behind; none of them is this mark's.
	if _, err := tx.Exec(`DELETE FROM mark_secrets WHERE cart_id = ?`, cartID); err != nil {
		return false, err
	}
	for userID, secret := range secrets {
		if _, err := tx.Exec(`INSERT INTO mark_secrets (cart_id, user_id, secret)
			SELECT cart_id, user_id, ? FROM members WHERE cart_id = ? AND user_id = ?`, secret, cartID, userID); err != nil {
			return false, err
		}
	}
	return true, tx.Commit()
}

// POST /api/cart/{cartID}/mark — any member, on their own key. Every attempt is answered with the room's
// state as that member is served it, so a first mark, a resend and a mark that came second all read the
// one that stands. The call that lands it also sends that state to every connection on the room.
func markHandler(db *sql.DB, hub *Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cartID, userID, ok := authorizeCartActor(db, w, r, r.PathValue("cartID"))
		if !ok {
			return
		}

		var body struct {
			VaultID string            `json:"vaultID"`
			Anchor  string            `json:"anchor"`
			Secrets map[string]string `json:"secrets"`
		}
		fits := func(s string) bool { return s != "" && len(s) <= maxMarkText }
		valid := decodeBody(w, r, &body) == nil && fits(body.VaultID) && fits(body.Anchor)
		for _, secret := range body.Secrets {
			valid = valid && fits(secret)
		}
		if !valid {
			writeError(w, http.StatusBadRequest, "invalid request body")
			return
		}

		landed, err := putMark(db, cartID, body.VaultID, body.Anchor, body.Secrets)
		if err != nil {
			log.Printf("mark: %v", err)
			writeError(w, http.StatusInternalServerError, "internal error")
			return
		}
		if landed {
			sendState(db, hub, cartID, func(*Client) bool { return true })
		}
		writeJSON(w, http.StatusOK, buildStateMsg(db, cartID).servedTo(userID))
	}
}
