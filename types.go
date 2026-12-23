package main

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
)

// ---------------------------------------------------------------------------
// Wire format structs — JSON field names match TDD §3.3 exactly.
// ---------------------------------------------------------------------------

// Wire protocol version (TDD §3.3). Absent v/minV on the wire = 1 (pre-version
// peers). The server stamps both on every state message: a client below minV
// refuses the state, stops syncing and asks its user to update. minV was raised
// to 2 on 1.8.21's release day (R-585), so a pre-1.8.21 build stops syncing
// shared carts.
//
// The server speaks 2 to 5 at once (ADR-101 §8): 3, 4 and 5 only add keys a
// v2 build ignores. The one exception is a marked room (mark.go), whose state
// alone carries markedMinVersion: a client below it cannot follow the cart to
// where it went, so it stops. The one place the server reads a client's v is
// the delta fan-out:
// a connection whose subscription declares ownDeviceFanOut or later also hears
// its own account's other connections (ADR-101 §6).
const (
	protocolVersion  = 5 // the highest protocol version this server speaks
	minClientVersion = 2 // lowest client protocol version the server serves
	markedMinVersion = 5 // the minV of a marked room's state
	ownDeviceFanOut  = 4 // the version from which a connection hears its own account's deltas
)

// StateMsg is a room's whole state: sent to a connection when it subscribes to the cart and after changes
// that call for a fresh snapshot, and the answer to a mark.
type StateMsg struct {
	Type       string         `json:"type"` // "state"
	V          int            `json:"v"`    // = protocolVersion
	MinV       int            `json:"minV"` // = minClientVersion, or markedMinVersion in a marked room; a client below this refuses to sync
	CartID     string         `json:"cartID"`
	OwnerID    string         `json:"ownerID"`
	Items      []ItemRow      `json:"items"`
	Members    []MemberInfo   `json:"members"`
	Tombstones []TombstoneRow `json:"tombstones"` // ADR-038: soft-deleted rows, so the client deletes on explicit tombstone rather than absence
	Mark       *Mark          `json:"mark,omitempty"`

	secrets map[string]string // userID → secret; servedTo puts one member's own into Mark
}

// Mark says where a cart moved, as one member is served it (mark.go). All three values are opaque to the
// relay. Secret is that member's own invite secret, and absent when the mark holds none for them.
type Mark struct {
	VaultID string `json:"vaultID"`
	Anchor  string `json:"anchor"`
	Secret  string `json:"secret,omitempty"`
}

// AckMsg acknowledges a processed delta back to the originating connection only
// (never broadcast). ADR-038 invariant B: the client removes a PendingWrite only
// on a matching ack.
type AckMsg struct {
	Type   string  `json:"type"` // "ack"
	CartID string  `json:"cartID"`
	ItemID string  `json:"itemID"`
	Ts     float64 `json:"ts"`
	Status string  `json:"status"` // "applied" | "discarded" | "rejected"
	// The row as the cart's state would show it after the relay applied or declined the op (ADR-101 §2):
	// one of the two for applied and discarded, when the row exists, and neither for rejected, because
	// nothing was read. The same shapes as the state's, so the life and the ts arrive with the ack.
	Item      *ItemRow      `json:"item,omitempty"`
	Tombstone *TombstoneRow `json:"tombstone,omitempty"`
}

// TombstoneRow is a soft-deleted item surfaced in state messages (ADR-038 invariant A). It carries the
// life it ended (ADR-101 §1); a tombstone that ended no life the relay knows of carries none.
type TombstoneRow struct {
	ID        string  `json:"id"`
	DeletedAt float64 `json:"deletedAt"`
	Marker    string  `json:"marker,omitempty"`
	Echo      string  `json:"echo,omitempty"`
	// Who began the life this tombstone ended, and who ended it (ADR-101 §7); absent = not recorded.
	AddedBy   string `json:"addedBy,omitempty"`
	DeletedBy string `json:"deletedBy,omitempty"`
}

// DeltaMsg is the delta wire format (client→server and server→other clients).
// UserID is absent in the client→server direction; injected by the server for relay.
type DeltaMsg struct {
	Type     string  `json:"type"`        // "delta"
	V        int     `json:"v,omitempty"` // client protocol version; omitempty keeps a pre-version client's absent v absent on relay (absent = 1)
	CartID   string  `json:"cartID"`
	UserID   string  `json:"userID,omitempty"` // injected by server on relay
	DeviceID string  `json:"deviceID"`
	Ts       float64 `json:"ts"`
	Ops      []Op    `json:"ops"`
}

// Op is a single operation within a delta message.
type Op struct {
	Op     string         `json:"op"` // "add" | "update" | "delete"
	ID     string         `json:"id"` // item UUID
	Fields map[string]any `json:"fields,omitempty"`
	// Marker and Echo name a row's life (ADR-101 §1), beside the id and never inside fields, because a life
	// is not content. On an add, Echo is the 16 bytes the adding device chose; the relay keeps it with the
	// life the add begins. On a delete, either one is a selector: the delete ends only the life it names
	// (ADR-101 §3). On a relayed add or delete they are the row's life as the relay holds it.
	Marker string `json:"marker,omitempty"`
	Echo   string `json:"echo,omitempty"`
	// Actor opts an op out of userID injection: "system" (systemActor) attributes
	// the write to the reserved system sentinel instead of the connection's userID
	// (RULE[sharing.system-attribution] — staleness auto-pause and other
	// device-derived household decisions are attributed to system, not a member).
	// Any other value is ignored and the connection's userID is used as normal.
	Actor string `json:"actor,omitempty"`
}

// uppercaseIDs puts every id the relay keys a row by into one case at receipt (ADR-101 §5): the item id,
// the globalID when it is a string, and the life's marker and echo. Every build already sends uppercase;
// this makes a lowercase sender name the same row instead of a second one. Cart ids are not touched: they
// stay lowercase.
func (o *Op) uppercaseIDs() {
	o.ID, o.Marker, o.Echo = strings.ToUpper(o.ID), strings.ToUpper(o.Marker), strings.ToUpper(o.Echo)
	if g, ok := o.Fields["globalID"].(string); ok {
		o.Fields["globalID"] = strings.ToUpper(g)
	}
}

// systemActor is the reserved attribution sentinel for device-derived household
// writes (e.g. staleness auto-pause). It is never a real CloudKit User Record ID.
const systemActor = "system"

// MemberInfo describes a cart member as returned in state and REST responses.
type MemberInfo struct {
	UserID      string `json:"userID"`
	DisplayName string `json:"displayName"`
	Color       string `json:"color"`
	Tier        string `json:"tier"`
}

// ItemRow is the item representation used in state messages and REST responses.
// Tombstoned items are never included.
type ItemRow struct {
	ID string `json:"id"`
	// The row's life (ADR-101 §1): the marker the relay minted when an add created or revived the row, and
	// the echo that add carried. Every live row has a marker; echo is absent when the add carried none.
	Marker string `json:"marker,omitempty"`
	Echo   string `json:"echo,omitempty"`
	// Who began this life (ADR-101 §7): the actor of the add that created or revived the row. Absent = not
	// recorded. A live row has no deleter.
	AddedBy           string   `json:"addedBy,omitempty"`
	Title             string   `json:"title"`
	Quantity          int      `json:"quantity"`
	Checked           bool     `json:"checked"`
	AttributedTo      *string  `json:"attributedTo"`
	Ts                float64  `json:"ts"`
	Notes             *string  `json:"notes"`
	Specification     *string  `json:"specification"`
	UrgencyLevel      int      `json:"urgencyLevel"`
	GlobalID          *string  `json:"globalID"`
	FrequencyDays     *int     `json:"frequencyDays"`
	IsActive          bool     `json:"isActive"`
	PausedAt          *float64 `json:"pausedAt"`
	PauseReason       *string  `json:"pauseReason"`
	DeferredGuessDate *float64 `json:"deferredGuessDate"`
	// DeferredGuessAuthoredAt is the instant the authored anchor (DeferredGuessDate) was DECLARED
	// (ADR-053). It rides beside the anchor wherever the anchor rides so every device derives anchor
	// CONSUMPTION — "the authored when has been fulfilled by a later purchase" — from facts alone,
	// instead of syncing a write-time clear (the distributed-mutation disease ADR-050 diagnosed on Ts).
	// Same presence semantics as DeferredGuessDate: field-merged, and pairs the anchor's NSNull on a
	// clear. Absent-tolerant — an old client omits it and the receiver falls back to value comparison.
	DeferredGuessAuthoredAt *float64 `json:"deferredGuessAuthoredAt"`
	// PurchasedAt is the instant of the latest purchase act the row holds (ADR-050, R-585) —
	// distinct from Ts (the LWW ordering time). The row is checked, or unchecked when an uncheck
	// took that act back. omitempty: a row that never held an act omits it, and an absent key
	// means no act — a receiver never makes one up from Ts. State rows carry it so a reconnect
	// snapshot, not only a live delta, delivers the fact (closing the state-door hole).
	PurchasedAt *float64 `json:"purchasedAt,omitempty"`
	// PurchaseStoreBrand is the BRAND NAME of the shop that purchase happened at, riding the same
	// checked-carrying ops and rows as PurchasedAt. A store RECORD never crosses this relay — stores
	// are personal — so this string is the only thing a receiving device can honestly say about where
	// a household member shopped; resolving its own store for someone else's trip would invent a fact.
	// The relay stores and returns it verbatim and never interprets it. omitempty: an unchecked row, a
	// purchase with no store, and every row written before this column existed all omit the key, and an
	// absent key means "that purchase's store is unknown" — never "reuse the last one".
	PurchaseStoreBrand *string `json:"purchaseStoreBrand,omitempty"`
	// Cancels is true when the author of an uncheck said it takes back the act PurchasedAt names (R-585),
	// so a member who was offline for the uncheck still cancels that purchase on reconnect, and does not
	// keep one the household dropped. It is the author's verdict, stored as one bit and never recomputed.
	// omitempty, and only ever true: a row lowered without a verdict, a "keep" verdict, and every row
	// written before the column existed all omit the key — and an absent key never means "cancelled".
	Cancels bool `json:"cancels,omitempty"`
	// Label hints (ADR-051): the sender's own category/store labels, carried so a receiver can
	// fill its OWN blank fields once, as a backstop to receiver-side resolution — not synced state
	// (category/store stay personal). Additive & absent-tolerant like PurchasedAt: old rows yield
	// nil hints and today's behaviour; state rows carry them so joiners see them (the ADR-020
	// STATE-absence lesson made structural). omitempty keeps an old/hint-less row's keys off the wire.
	CategoryHintName  *string `json:"categoryHintName,omitempty"`
	CategoryHintIcon  *string `json:"categoryHintIcon,omitempty"`
	CategoryHintColor *string `json:"categoryHintColor,omitempty"`
	StoreHintBrand    *string `json:"storeHintBrand,omitempty"`
	// LastWantedAt is the instant a member last said they still want this item — resuming a paused
	// item, or marking it needed now. It is a separate fact from Ts (which is only the ordering
	// stamp for conflicting writes), and the app's staleness clock reads it: an item nobody has
	// wanted for a long time is eventually paused. Carried on state rows, not only live messages, so
	// a device that was offline when somebody re-confirmed the item does not pause it anyway.
	// omitempty: an item nobody has re-confirmed omits the key. An absent key means "unchanged" and
	// nothing else — a client must not fall back to Ts. Ts moves on any write, so reading a want from
	// it would invent one out of an unrelated edit, which is the whole failure this field exists to
	// avoid: an item somebody merely renamed would look like an item somebody asked for.
	LastWantedAt *float64 `json:"lastWantedAt,omitempty"`
	// QuietUntilFirstPurchase means "make no prediction about this item until its next purchase or
	// its next Need Now, whichever comes first" — a member's explicit request for silence, set when
	// they dismiss a suggestion for an item they buy only occasionally. Stored so a member who was
	// offline when it was set still learns the item is quiet; without it here, their device would
	// keep predicting for an item the household muted.
	//
	// The clear is DERIVED, not sent: no client ever puts `false` on the wire for this key (R-549).
	// The relay itself clears the persisted column when a check-off advances the item's act
	// (decideCompletion in db.go) or an op's lastWantedAt is strictly newer than the stored one
	// (decideWant) — that is what lets an old build, which will never send the key, still heal on its
	// next purchase or want.
	//
	// The name says "first" and the meaning is the NEXT purchase. That is deliberate: the key is the
	// contract with apps already in the field, so the meaning widened and the key did not. Do not
	// rename this column to match the meaning — it would silently stop matching the wire.
	QuietUntilFirstPurchase bool `json:"quietUntilFirstPurchase"`
}

// The four messages below carried no cartID while a connection served exactly one
// cart and the receiver could infer it. A connection now carries every cart its
// member belongs to, so each states its own subject.

// MemberRemovedMsg is broadcast to all connected members when a member is revoked.
type MemberRemovedMsg struct {
	Type   string `json:"type"`   // "member_removed"
	CartID string `json:"cartID"` // the cart the member was removed from
	UserID string `json:"userID"` // the removed member's userID
	// FinalList is the removed account's final list (ADR-101 §4), on its own connections' copy only. A
	// pointer so an empty list still travels as [] while every other copy carries no key.
	FinalList *[]ItemRow `json:"finalList,omitempty"`
}

// SecretRotatedMsg is sent to remaining connected members after a revoke.
type SecretRotatedMsg struct {
	Type   string `json:"type"`   // "secret_rotated"
	CartID string `json:"cartID"` // the cart whose invite secret changed
	Secret string `json:"secret"` // new invite secret
}

// OwnerTransferredMsg is broadcast to all members when ownership changes.
type OwnerTransferredMsg struct {
	Type        string `json:"type"`
	CartID      string `json:"cartID"` // the cart whose owner changed
	NewOwnerID  string `json:"newOwnerID"`
	DisplayName string `json:"displayName"`
}

// ---------------------------------------------------------------------------
// Subscription — the client's opening move
// ---------------------------------------------------------------------------

// SubscribeMsg is the client→server subscription request. It is the first
// message on a connection (nothing is registered before it arrives) and may be
// sent again at any time to REPLACE the connection's subscription set, which is
// how a cart the person just joined or left reaches an already-open socket
// without a reconnect.
type SubscribeMsg struct {
	Type  string          `json:"type"`        // "subscribe"
	V     int             `json:"v,omitempty"` // client protocol version; absent = 1
	Carts []SubscribeCart `json:"carts"`
}

// SubscribeCart is one requested (cart, credential) pair. The key alone would be
// enough to resolve the cart; the cartID is sent alongside so a client that has
// mixed up its own storage is told so, instead of silently subscribing to a cart
// it did not mean.
type SubscribeCart struct {
	CartID string `json:"cartID"`
	SubKey string `json:"subKey"`
}

// SubscribeResultMsg answers a SubscribeMsg. A pair that fails to verify is
// reported here and the rest of the subscription proceeds — one revoked cart
// must not cost a person the sync of every other cart they are in.
type SubscribeResultMsg struct {
	Type     string            `json:"type"` // "subscribe_result"
	V        int               `json:"v"`
	MinV     int               `json:"minV"`
	Accepted []string          `json:"accepted"`
	Rejected []SubscribeReject `json:"rejected"`
}

// SubscribeReject explains one refused pair. The client treats a rejected cart
// the way it treats member_removed: it is no longer in that cart.
type SubscribeReject struct {
	CartID string `json:"cartID"`
	Reason string `json:"reason"`
	// FinalList rides an unknown_key refusal of a key whose membership ended within the retention window
	// (ADR-101 §4). The reason stays unknown_key, which every build acts on; the list's presence is what
	// says the account was removed. Absent for every other refusal.
	FinalList *[]ItemRow `json:"finalList,omitempty"`
}

// Rejection reasons. They distinguish "you are not in this cart any more" from
// "this request is malformed", because the client acts on the first and only
// logs the second.
const (
	rejectUnknownKey   = "unknown_key"   // no member row holds this key — never minted, or revoked/left since
	rejectCartMismatch = "cart_mismatch" // the key is valid but was minted for a different cart
	rejectMalformed    = "malformed"     // not a cart id shape, or an empty key
	rejectUserMismatch = "user_mismatch" // the key belongs to a different person than this connection's other keys
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// generateSecret returns a random invite token in the form
// "AEYO-XXXX-XXXX-XXXX-XXXX" where each X is an uppercase hex digit — 8 bytes,
// so 64 bits of entropy.
//
// 64 rather than 128 because this is a code a person reads aloud, types from a
// message, or scans off a QR, and every extra group makes that worse. What makes
// 64 enough is the rate limiter in front of it: /api/cart/join is capped per IP
// at a burst of 15 refilling 1/sec, so an online guessing attack gets nowhere
// near 2^64, and the secret is rotated on every revoke besides. A credential
// that is never read by a human has no such tradeoff — see generateSubKey,
// which takes the full 16 bytes.
func generateSecret() string {
	b := make([]byte, 8) // 8 bytes = 16 hex chars = 4 groups of 4
	if _, err := rand.Read(b); err != nil {
		// crypto/rand failure is unrecoverable in a security context
		panic(fmt.Sprintf("generateSecret: crypto/rand failed: %v", err))
	}
	return fmt.Sprintf("AEYO-%04X-%04X-%04X-%04X",
		uint16(b[0])<<8|uint16(b[1]),
		uint16(b[2])<<8|uint16(b[3]),
		uint16(b[4])<<8|uint16(b[5]),
		uint16(b[6])<<8|uint16(b[7]),
	)
}

// generateSubKey returns a 128-bit random member subscription key as 32
// lowercase hex characters. Unlike the invite secret it is never read aloud,
// typed, or put in a link, so it carries no grouping and no prefix — it is only
// ever moved machine-to-machine.
func generateSubKey() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		// crypto/rand failure is unrecoverable in a security context
		panic(fmt.Sprintf("generateSubKey: crypto/rand failed: %v", err))
	}
	return hex.EncodeToString(b)
}

// newMarker mints a row life's marker (ADR-101 §1): 16 random bytes as UUID text, uppercase like every
// id the relay keys a row by.
func newMarker() string { return strings.ToUpper(newUUID()) }

// newUUID returns a random UUID v4 string.
func newUUID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("newUUID: crypto/rand failed: %v", err))
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant bits
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%12x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
