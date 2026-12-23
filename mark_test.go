package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// ---------------------------------------------------------------------------
// A relay served over real HTTP and real sockets
// ---------------------------------------------------------------------------

type server struct {
	t    *testing.T
	db   *sql.DB
	hub  *Hub
	srv  *httptest.Server
	path string
}

func serve(t *testing.T, path string) *server {
	t.Helper()
	db, err := InitDB(path)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	s := &server{t: t, db: db, hub: NewHub(), path: path}
	s.srv = httptest.NewServer(newMux(db, s.hub))
	t.Cleanup(s.stop)
	return s
}

func (s *server) stop() {
	s.srv.Close()
	s.db.Close()
}

func newServer(t *testing.T) *server { return serve(t, filepath.Join(t.TempDir(), "mark.db")) }

type testCart struct {
	id, secret string
	keys       map[string]string
}

// cart makes a room owned by the first user, with every other user a member.
func (s *server) cart(users ...string) *testCart {
	s.t.Helper()
	c := &testCart{id: newUUID(), secret: generateSecret(), keys: map[string]string{}}
	for _, u := range users {
		if err := UpsertUser(s.db, u, u, "#fff"); err != nil {
			s.t.Fatal(err)
		}
	}
	if err := CreateRoom(s.db, c.id, users[0], c.secret, "cart", "#fff"); err != nil {
		s.t.Fatal(err)
	}
	for _, u := range users {
		key, err := AddMember(s.db, c.id, u)
		if err != nil {
			s.t.Fatal(err)
		}
		c.keys[u] = key
	}
	return c
}

// call is one HTTP request. It reports rather than stops on a failure, so it can run off the test's goroutine.
func (s *server) call(method, path, key string, body any) (int, []byte) {
	s.t.Helper()
	var in io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		in = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, s.srv.URL+path, in)
	if key != "" {
		req.Header.Set("X-Sub-Key", key)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Errorf("%s %s: %v", method, path, err)
		return 0, nil
	}
	defer res.Body.Close()
	out, _ := io.ReadAll(res.Body)
	return res.StatusCode, out
}

type markBody struct {
	VaultID string            `json:"vaultID"`
	Anchor  string            `json:"anchor"`
	Secrets map[string]string `json:"secrets,omitempty"`
}

func (s *server) mark(c *testCart, user string, body markBody) (int, []byte) {
	return s.call("POST", "/api/cart/"+c.id+"/mark", c.keys[user], body)
}

// mustMark marks and returns the state the caller was answered with.
func (s *server) mustMark(c *testCart, user string, body markBody) wireState {
	s.t.Helper()
	code, raw := s.mark(c, user, body)
	if code != 200 {
		s.t.Errorf("mark by %s: %d %s", user, code, raw)
	}
	return decodeState(s.t, raw)
}

type wireState struct {
	Type   string `json:"type"`
	CartID string `json:"cartID"`
	MinV   int    `json:"minV"`
	Mark   *Mark  `json:"mark"`
	Items  []struct {
		ID    string `json:"id"`
		Title string `json:"title"`
	} `json:"items"`
}

func (s wireState) ids() []string {
	var out []string
	for _, i := range s.Items {
		out = append(out, i.ID)
	}
	sort.Strings(out)
	return out
}

func (s wireState) secret() string {
	if s.Mark == nil {
		return ""
	}
	return s.Mark.Secret
}

func decodeState(t *testing.T, raw []byte) wireState {
	t.Helper()
	var s wireState
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Errorf("decode state: %v in %s", err, raw)
	}
	return s
}

// socket is one device's connection, everything it has received kept.
type socket struct {
	t    *testing.T
	conn *websocket.Conn
	sub  map[string]any
	in   chan []byte

	mu  sync.Mutex
	all bytes.Buffer
}

// dial connects as user to the carts and sends the subscription, without waiting for an answer. It declares
// protocol 4, as shipped builds do.
func (s *server) dial(user string, carts ...*testCart) *socket {
	s.t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.srv.URL, "http")+"/ws", nil)
	if err != nil {
		s.t.Fatalf("dial: %v", err)
	}
	s.t.Cleanup(func() { conn.Close() })
	var list []SubscribeCart
	for _, c := range carts {
		list = append(list, SubscribeCart{CartID: c.id, SubKey: c.keys[user]})
	}
	k := &socket{t: s.t, conn: conn, in: make(chan []byte, 2048),
		sub: map[string]any{"type": "subscribe", "v": 4, "carts": list}}
	k.send(k.sub)
	go func() {
		defer close(k.in)
		for {
			_, m, err := conn.ReadMessage()
			if err != nil {
				return
			}
			k.mu.Lock()
			k.all.Write(m)
			k.all.WriteByte('\n')
			k.mu.Unlock()
			k.in <- m
		}
	}()
	return k
}

// connect dials and waits for the subscription's answer and each cart's first state.
func (s *server) connect(user string, carts ...*testCart) *socket {
	s.t.Helper()
	k := s.dial(user, carts...)
	k.next("subscribe_result", "")
	for range carts {
		k.next("state", "")
	}
	return k
}

func (k *socket) send(v any) {
	k.t.Helper()
	if err := k.conn.WriteJSON(v); err != nil {
		k.t.Errorf("socket write: %v", err)
	}
}

// next returns the next message of the type (and cart, when named), passing over others.
func (k *socket) next(typ, cartID string) []byte {
	k.t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case m, ok := <-k.in:
			if !ok {
				k.t.Fatalf("socket closed while waiting for %s", typ)
			}
			var head struct{ Type, CartID string }
			json.Unmarshal(m, &head)
			if head.Type == typ && (cartID == "" || head.CartID == cartID) {
				return m
			}
		case <-deadline:
			k.t.Fatalf("no %s within 5s", typ)
		}
	}
}

func (k *socket) state(c *testCart) wireState {
	k.t.Helper()
	return decodeState(k.t, k.next("state", c.id))
}

// drain returns every message that arrives before the socket is quiet for a moment.
func (k *socket) drain() [][]byte {
	var out [][]byte
	for {
		select {
		case m, ok := <-k.in:
			if !ok {
				return out
			}
			out = append(out, m)
		case <-time.After(300 * time.Millisecond):
			return out
		}
	}
}

// fence returns once everything queued for this socket before the call has arrived.
func (k *socket) fence() {
	k.t.Helper()
	k.send(k.sub)
	k.next("subscribe_result", "")
}

func (k *socket) received() string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.all.String()
}

func (k *socket) delta(c *testCart, ts float64, op Op) {
	k.t.Helper()
	k.send(DeltaMsg{Type: "delta", CartID: c.id, DeviceID: "dev", Ts: ts, Ops: []Op{op}})
}

type wireAck struct {
	ItemID    string         `json:"itemID"`
	Status    string         `json:"status"`
	Item      map[string]any `json:"item"`
	Tombstone map[string]any `json:"tombstone"`
}

func (k *socket) ack() wireAck {
	k.t.Helper()
	var a wireAck
	if err := json.Unmarshal(k.next("ack", ""), &a); err != nil {
		k.t.Fatal(err)
	}
	return a
}

// write sends one op and returns its ack.
func (k *socket) write(c *testCart, ts float64, op Op) wireAck {
	k.t.Helper()
	k.delta(c, ts, op)
	return k.ack()
}

func addOp(id string) Op { return Op{Op: "add", ID: id, Fields: map[string]any{"title": id}} }

// tables is every row of every table, so two readings can be compared.
func (s *server) tables() string {
	s.t.Helper()
	var out []string
	for _, table := range []string{"users", "rooms", "members", "items", "consumption_events",
		"ended_memberships", "marks", "mark_secrets"} {
		rows, err := s.db.Query("SELECT * FROM " + table)
		if err != nil {
			s.t.Fatal(err)
		}
		cols, _ := rows.Columns()
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				s.t.Fatal(err)
			}
			out = append(out, fmt.Sprintf("%s %v", table, vals))
		}
		rows.Close()
	}
	sort.Strings(out)
	return strings.Join(out, "\n")
}

func (s *server) count(query string, args ...any) int {
	s.t.Helper()
	var n int
	if err := s.db.QueryRow(query, args...).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

// ---------------------------------------------------------------------------
// The mark
// ---------------------------------------------------------------------------

func TestTheFirstMarkStays(t *testing.T) {
	s := newServer(t)
	check := func(where string, got wireState, vault, anchor, secret string) {
		t.Helper()
		if got.Mark == nil || got.Mark.VaultID != vault || got.Mark.Anchor != anchor || got.Mark.Secret != secret {
			t.Errorf("%s: mark = %+v, want %s / %s / secret %q", where, got.Mark, vault, anchor, secret)
		}
		if got.MinV != markedMinVersion || got.Type != "state" {
			t.Errorf("%s: type %q minV %d, want a state at %d", where, got.Type, got.MinV, markedMinVersion)
		}
	}

	t.Run("in turn", func(t *testing.T) {
		c := s.cart("alice", "bob", "carol")
		first := markBody{"vault-1", "anchor-1", map[string]string{"bob": "bob-1", "carol": "carol-1"}}
		second := markBody{"vault-2", "anchor-2", map[string]string{"alice": "alice-2", "carol": "carol-2"}}
		check("the first mark", s.mustMark(c, "alice", first), "vault-1", "anchor-1", "")
		check("a resend", s.mustMark(c, "alice", first), "vault-1", "anchor-1", "")
		check("the loser", s.mustMark(c, "bob", second), "vault-1", "anchor-1", "bob-1")
		check("a later reader", s.mustMark(c, "carol", second), "vault-1", "anchor-1", "carol-1")
	})

	t.Run("at once", func(t *testing.T) {
		for round := 0; round < 20; round++ {
			c := s.cart("alice", "bob")
			var got [2]wireState
			var wg sync.WaitGroup
			start := make(chan struct{})
			for i, who := range [][2]string{{"alice", "bob"}, {"bob", "alice"}} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					got[i] = s.mustMark(c, who[0], markBody{"vault-" + who[0], "anchor",
						map[string]string{who[1]: who[1] + "-from-" + who[0]}})
				}()
			}
			close(start)
			wg.Wait()
			if got[0].Mark == nil || got[1].Mark == nil {
				t.Fatalf("round %d: an answer carries no mark", round)
			}
			winner := strings.TrimPrefix(got[0].Mark.VaultID, "vault-")
			loser, i := "bob", 1
			if winner == "bob" {
				loser, i = "alice", 0
			}
			check("the other answer", got[i], "vault-"+winner, "anchor", loser+"-from-"+winner)
			check("the winner's answer", got[1-i], "vault-"+winner, "anchor", "")
		}
	})
}

// Every connection on the room hears of the mark when it lands, and no message to anyone, on any door,
// holds another member's secret.
func TestNobodyIsSentAnotherMembersSecret(t *testing.T) {
	s := newServer(t)
	users := []string{"alice", "bob", "carol", "dave"}
	c := s.cart(users...)
	secrets := map[string]string{}
	for _, u := range users {
		secrets[u] = "secret-of-" + u
	}
	answers := map[string]*bytes.Buffer{}
	for _, u := range append(users, "mallory") {
		answers[u] = &bytes.Buffer{}
	}
	call := func(who, method, path, key string, body any) {
		t.Helper()
		_, raw := s.call(method, path, key, body)
		answers[who].Write(raw)
		answers[who].WriteByte('\n')
	}

	sockets := map[string][]*socket{}
	for _, u := range users {
		sockets[u] = []*socket{s.connect(u, c)}
	}
	sockets["alice"] = append(sockets["alice"], s.connect("alice", c)) // a second device
	sockets["bob"][0].write(c, 100, addOp("MILK"))

	path := "/api/cart/" + c.id
	body := markBody{"vault", "anchor", secrets}
	call("alice", "POST", path+"/mark", c.keys["alice"], body)
	for u, ks := range sockets {
		for _, k := range ks {
			if got := k.state(c); got.secret() != secrets[u] {
				t.Errorf("%s was pushed secret %q at the mark, want their own", u, got.secret())
			}
		}
	}

	// Everything a member or a stranger can ask of a marked room.
	call("bob", "POST", path+"/mark", c.keys["bob"], markBody{"other", "other", nil})
	sockets["carol"] = append(sockets["carol"], s.connect("carol", c))
	sockets["bob"][0].fence()
	sockets["bob"][0].write(c, 200, addOp("EGGS"))
	call("alice", "POST", "/api/cart/join", "", map[string]any{"cartID": c.id, "secret": c.secret, "userID": "bob"})
	call("mallory", "POST", "/api/cart/join", "", map[string]any{"cartID": c.id, "secret": c.secret, "userID": "mallory"})
	call("alice", "POST", "/api/cart/revoke", c.keys["alice"], map[string]any{"cartID": c.id, "targetUserID": "bob"})
	call("alice", "POST", "/api/cart/transfer", c.keys["alice"], map[string]any{"cartID": c.id, "newOwnerID": "bob"})
	call("alice", "POST", path+"/invite", c.keys["alice"], map[string]any{"rotate": false})
	call("bob", "GET", path+"/history?globalID=X", c.keys["bob"], nil)
	call("bob", "POST", path+"/history/backfill", c.keys["bob"], map[string]any{"globalID": "X", "events": []float64{1}})
	call("dave", "POST", "/api/cart/leave", c.keys["dave"], map[string]any{"cartID": c.id})
	call("alice", "POST", "/api/cart/leave", c.keys["alice"], map[string]any{"cartID": c.id}) // the owner's leave broadcasts a state
	for _, k := range sockets["bob"] {
		k.state(c)
	}
	for _, u := range []string{"bob", "carol"} {
		for _, k := range sockets[u] {
			k.fence()
		}
	}

	for who, buf := range answers {
		text := buf.String()
		for _, k := range sockets[who] {
			text += k.received()
		}
		for _, u := range users {
			if has := strings.Contains(text, secrets[u]); u != who && has {
				t.Errorf("%s was sent %s's secret", who, u)
			} else if u == who && who != "dave" && !has {
				t.Errorf("%s was never sent their own secret, so the search proves nothing", who)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// The freeze
// ---------------------------------------------------------------------------

// Every change acked "applied" is in the state the mark's answer and push carry, and none acked "rejected"
// is in it.
func TestWritesRacingTheMark(t *testing.T) {
	s := newServer(t)
	c := s.cart("alice", "bob")
	writer := s.connect("bob", c)
	watcher := s.connect("alice", c)

	const n = 200
	ids := make([]string, n)
	for i := range ids {
		ids[i] = newMarker()
	}
	go func() {
		for i, id := range ids {
			writer.delta(c, float64(1000+i), addOp(id))
		}
	}()

	var applied, rejected []string
	answered := make(chan wireState, 1)
	for i := 0; i < n; i++ {
		switch a := writer.ack(); a.Status {
		case "applied":
			applied = append(applied, a.ItemID)
		case "rejected":
			rejected = append(rejected, a.ItemID)
			if a.Item != nil || a.Tombstone != nil {
				t.Errorf("a rejected ack carries a row: %+v", a)
			}
		default:
			t.Errorf("ack %q for %s", a.Status, a.ItemID)
		}
		if i == 40 {
			go func() { answered <- s.mustMark(c, "alice", markBody{"vault", "anchor", nil}) }()
		}
	}
	answer := <-answered

	var pushed wireState
	for pushed.Mark == nil {
		pushed = watcher.state(c)
	}
	sort.Strings(applied)
	if len(applied) == 0 || len(rejected) == 0 {
		t.Fatalf("applied %d, rejected %d: the writes did not straddle the mark", len(applied), len(rejected))
	}
	t.Logf("applied %d, rejected %d", len(applied), len(rejected))
	for where, got := range map[string]wireState{"the answer": answer, "the push": pushed,
		"a later subscription": s.connectState("alice", c)} {
		if strings.Join(got.ids(), ",") != strings.Join(applied, ",") {
			t.Errorf("%s holds %d rows, the relay accepted %d", where, len(got.ids()), len(applied))
		}
	}
}

// connectState is the state a new connection is sent.
func (s *server) connectState(user string, c *testCart) wireState {
	s.t.Helper()
	k := s.dial(user, c)
	defer k.conn.Close()
	return k.state(c)
}

// A write and the mark both land while a state is being read. Whatever that state says, one that carries
// the mark carries the write.
func TestAStateReadAsTheMarkLandsIsNeverShortOfAWrite(t *testing.T) {
	var armed atomic.Bool
	var s *server
	var c *testCart
	betweenReads = func() {
		if !armed.CompareAndSwap(true, false) {
			return
		}
		if _, err := ApplyOp(s.db, c.id, addOp("LATE"), 100, "dev", "alice"); err != nil {
			t.Error(err)
		}
		if _, err := putMark(s.db, c.id, "vault", "anchor", nil); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { betweenReads = func() {} }) // runs last: the server has stopped by then
	s = newServer(t)
	c = s.cart("alice", "bob")

	armed.Store(true)
	got := s.connect("bob", c)
	var first wireState
	lines := strings.Split(strings.TrimSpace(got.received()), "\n")
	first = decodeState(t, []byte(lines[len(lines)-1]))
	if first.Type != "state" || armed.Load() {
		t.Fatalf("the seam did not fire on a state read: %+v", first)
	}
	if first.Mark != nil && len(first.ids()) != 1 {
		t.Errorf("a marked state lacks a write the relay accepted: rows %v", first.ids())
	}
	if later := s.connectState("bob", c); later.Mark == nil || len(later.ids()) != 1 {
		t.Errorf("control: the next state is %+v", later)
	}
}

// A subscription's state is held between its read and its queueing while the mark lands. The older state is
// never queued last.
func TestAHeldSubscriptionNeverQueuesTheOlderStateLast(t *testing.T) {
	var armed atomic.Bool
	held, release := make(chan struct{}), make(chan struct{})
	betweenReadAndQueue = func() {
		if armed.CompareAndSwap(true, false) {
			close(held)
			<-release
		}
	}
	t.Cleanup(func() { betweenReadAndQueue = func() {} })
	s := newServer(t)
	c := s.cart("alice", "bob")

	armed.Store(true)
	k := s.dial("bob", c)
	<-held
	marked := make(chan struct{})
	go func() {
		s.mustMark(c, "alice", markBody{"vault", "anchor", map[string]string{"bob": "bobs"}})
		close(marked)
	}()
	// The mark is stored whatever the hold; give its push every chance to overtake.
	for s.count(`SELECT COUNT(*) FROM marks`) == 0 {
		time.Sleep(time.Millisecond)
	}
	select {
	case <-marked:
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	<-marked

	var states []wireState
	for _, m := range k.drain() {
		if st := decodeState(t, m); st.Type == "state" {
			states = append(states, st)
		}
	}
	if len(states) != 2 {
		t.Fatalf("got %d states, want the held one and the mark's", len(states))
	}
	if last := states[len(states)-1]; last.Mark == nil || last.MinV != markedMinVersion {
		t.Errorf("the last state queued is unmarked: %+v", last)
	}
}

// One row per door. A marked room refuses each, and nothing changes in any table.
func TestAMarkedRoomRefusesEveryChange(t *testing.T) {
	s := newServer(t)
	c := s.cart("alice", "bob", "carol")
	k := s.connect("alice", c)
	k.write(c, 100, addOp("MILK"))
	k.write(c, 101, addOp("BREAD"))
	k.write(c, 102, Op{Op: "delete", ID: "BREAD"})
	if code, raw := s.call("POST", "/api/cart/"+c.id+"/history/backfill", c.keys["alice"],
		map[string]any{"globalID": "X", "events": []float64{1000}}); code != 200 {
		t.Fatalf("backfill before the mark: %d %s", code, raw)
	}
	s.mustMark(c, "alice", markBody{"vault", "anchor", map[string]string{"bob": "bobs", "carol": "carols"}})
	before := s.tables()

	path := "/api/cart/" + c.id
	join := func(user string) map[string]any {
		return map[string]any{"cartID": c.id, "secret": c.secret, "userID": user, "displayName": "n", "color": "#000"}
	}
	doors := []struct {
		name, path, key string
		body            map[string]any
		want            int
	}{
		{"a member joins again", "/api/cart/join", c.keys["bob"], join("bob"), 403},
		{"someone new joins", "/api/cart/join", "", join("mallory"), 403},
		{"revoke", "/api/cart/revoke", c.keys["alice"], map[string]any{"cartID": c.id, "targetUserID": "bob"}, 409},
		{"transfer", "/api/cart/transfer", c.keys["alice"], map[string]any{"cartID": c.id, "newOwnerID": "bob"}, 409},
		{"read the invite", path + "/invite", c.keys["alice"], map[string]any{"rotate": false}, 409},
		{"rotate the invite", path + "/invite", c.keys["alice"], map[string]any{"rotate": true}, 409},
		{"backfill", path + "/history/backfill", c.keys["bob"], map[string]any{"globalID": "X", "events": []float64{2000}}, 409},
	}
	for _, d := range doors {
		t.Run(d.name, func(t *testing.T) {
			code, raw := s.call("POST", d.path, d.key, d.body)
			if code != d.want {
				t.Errorf("%d %s, want %d", code, raw, d.want)
			}
			if d.want == 403 {
				for _, word := range []string{"full", "capacity", "not found"} {
					if strings.Contains(strings.ToLower(string(raw)), word) {
						t.Errorf("the refusal says %q: %s", word, raw)
					}
				}
			}
			if after := s.tables(); after != before {
				t.Errorf("tables changed:\n%s\n--- were\n%s", after, before)
			}
		})
	}

	for i, op := range []Op{
		addOp("EGGS"),
		{Op: "update", ID: "MILK", Fields: map[string]any{"title": "Oat milk"}},
		{Op: "delete", ID: "MILK"},
		// Older than the row: unmarked it would be "discarded", which a client takes as settled.
		{Op: "update", ID: "MILK", Fields: map[string]any{"title": "Stale"}},
	} {
		t.Run(fmt.Sprintf("delta %d %s", i, op.Op), func(t *testing.T) {
			ts := float64(200 + i)
			if i == 3 {
				ts = 1
			}
			if a := k.write(c, ts, op); a.Status != "rejected" || a.Item != nil || a.Tombstone != nil {
				t.Errorf("ack = %+v, want rejected with no row", a)
			}
			if after := s.tables(); after != before {
				t.Errorf("tables changed:\n%s\n--- were\n%s", after, before)
			}
		})
	}

	t.Run("history, a subscription and the mark stay open", func(t *testing.T) {
		if code, raw := s.call("GET", path+"/history?globalID=X", c.keys["bob"], nil); code != 200 || !strings.Contains(string(raw), "1000") {
			t.Errorf("history: %d %s", code, raw)
		}
		if got := s.connectState("carol", c); got.Mark == nil || got.secret() != "carols" {
			t.Errorf("subscription: %+v", got.Mark)
		}
		s.mustMark(c, "bob", markBody{"v", "a", nil})
	})

	t.Run("leave", func(t *testing.T) {
		leave := func(user string) {
			t.Helper()
			if code, raw := s.call("POST", "/api/cart/leave", c.keys[user], map[string]any{"cartID": c.id}); code != 200 {
				t.Errorf("leave %s: %d %s", user, code, raw)
			}
		}
		secretsOf := func(user string) int {
			return s.count(`SELECT COUNT(*) FROM mark_secrets WHERE cart_id = ? AND user_id = ?`, c.id, user)
		}
		leave("bob")
		if secretsOf("bob") != 0 || secretsOf("carol") != 1 || s.count(`SELECT COUNT(*) FROM marks`) != 1 {
			t.Errorf("after bob left: bob %d, carol %d, marks %d", secretsOf("bob"), secretsOf("carol"),
				s.count(`SELECT COUNT(*) FROM marks`))
		}
		leave("alice") // the owner: ownership passes, the mark stays
		leave("carol")
		if m, ms, r := s.count(`SELECT COUNT(*) FROM marks`), s.count(`SELECT COUNT(*) FROM mark_secrets`),
			s.count(`SELECT COUNT(*) FROM rooms`); m != 0 || ms != 0 || r != 0 {
			t.Errorf("after the last leave: marks %d, secrets %d, rooms %d", m, ms, r)
		}
	})
}

func TestAnUnmarkedRoomBesideAMarkedOneIsUntouched(t *testing.T) {
	s := newServer(t)
	moved, stayed := s.cart("alice", "bob"), s.cart("alice", "bob")
	k := s.connect("alice", moved, stayed)
	s.mustMark(moved, "bob", markBody{"vault", "anchor", nil})
	if got := k.state(moved); got.MinV != markedMinVersion {
		t.Errorf("the marked room's minV = %d", got.MinV)
	}
	if a := k.write(stayed, 100, addOp("MILK")); a.Status != "applied" {
		t.Errorf("a write to the unmarked room was %s", a.Status)
	}
	if a := k.write(moved, 101, addOp("MILK")); a.Status != "rejected" {
		t.Errorf("a write to the marked room was %s", a.Status)
	}
	fresh := s.dial("alice", stayed)
	raw := fresh.next("state", stayed.id)
	if got := decodeState(t, raw); got.MinV != minClientVersion || bytes.Contains(raw, []byte(`"mark"`)) {
		t.Errorf("the unmarked room's state: %s", raw)
	}
}

func TestAMarkedRoomKeepsItsTombstonesThroughARestart(t *testing.T) {
	s := newServer(t)
	moved, stayed := s.cart("alice"), s.cart("alice")
	for _, c := range []*testCart{moved, stayed} {
		k := s.connect("alice", c)
		k.write(c, 100, addOp("MILK"))
		k.write(c, 101, Op{Op: "delete", ID: "MILK"})
	}
	if _, err := s.db.Exec(`UPDATE items SET deleted_at = ?`, float64(time.Now().Add(-40*24*time.Hour).Unix())); err != nil {
		t.Fatal(err)
	}
	s.mustMark(moved, "alice", markBody{"vault", "anchor", nil})

	s.stop()
	after := serve(t, s.path)
	tombstones := func(c *testCart) int {
		return after.count(`SELECT COUNT(*) FROM items WHERE cart_id = ? AND deleted = 1`, c.id)
	}
	if tombstones(moved) != 1 || tombstones(stayed) != 0 {
		t.Errorf("tombstones: marked room %d, unmarked %d; want 1 and 0", tombstones(moved), tombstones(stayed))
	}
}

// A database from before marks existed has neither table. It opens, its rooms are unmarked, and a mark on
// one of them is undone by deleting its row.
func TestADatabaseFromBeforeMarksOpensAndAMarkCanBeUndone(t *testing.T) {
	s := newServer(t)
	c := s.cart("alice", "bob")
	s.connect("alice", c).write(c, 100, addOp("MILK"))
	if _, err := s.db.Exec(`DROP TABLE mark_secrets; DROP TABLE marks`); err != nil {
		t.Fatal(err)
	}
	s.stop()
	s = serve(t, s.path)

	k := s.connect("alice", c)
	if got := s.connectState("bob", c); got.Mark != nil || got.MinV != minClientVersion || len(got.Items) != 1 {
		t.Errorf("an old room reads as %+v", got)
	}
	if a := k.write(c, 101, addOp("EGGS")); a.Status != "applied" {
		t.Errorf("a write before the mark was %s", a.Status)
	}
	mark := markBody{"vault", "anchor", map[string]string{"bob": "bobs"}}
	s.mustMark(c, "alice", mark)
	if a := k.write(c, 102, addOp("BREAD")); a.Status != "rejected" {
		t.Errorf("a write after the mark was %s", a.Status)
	}

	if _, err := s.db.Exec(`DELETE FROM marks`); err != nil {
		t.Fatal(err)
	}
	if n := s.count(`SELECT COUNT(*) FROM mark_secrets`); n != 0 {
		t.Errorf("%d secrets outlived their mark", n)
	}
	if a := k.write(c, 103, addOp("BREAD")); a.Status != "applied" {
		t.Errorf("a write after the mark was undone was %s", a.Status)
	}
	if got := s.connectState("bob", c); got.Mark != nil || got.MinV != minClientVersion {
		t.Errorf("the undone room still reads as marked: %+v", got)
	}
}

// The sqlite3 shell leaves foreign keys off, so a mark deleted there leaves its secrets behind. The room can
// still be marked again, and serves only the new mark's secrets.
func TestAMarkDeletedByHandLeavesNoSecretForTheNext(t *testing.T) {
	s := newServer(t)
	c := s.cart("alice", "bob", "carol")
	s.mustMark(c, "alice", markBody{"vault-1", "a", map[string]string{"bob": "bob-1", "carol": "carol-1"}})
	if _, err := s.db.Exec(`PRAGMA foreign_keys=OFF; DELETE FROM marks; PRAGMA foreign_keys=ON`); err != nil {
		t.Fatal(err)
	}
	if code, raw := s.mark(c, "alice", markBody{"vault-2", "a", map[string]string{"bob": "bob-2"}}); code != 200 {
		t.Fatalf("marking again: %d %s", code, raw)
	}
	if bob, carol := s.connectState("bob", c).secret(), s.connectState("carol", c).secret(); bob != "bob-2" || carol != "" {
		t.Errorf("bob reads %q and carol %q, want the new mark's alone", bob, carol)
	}
}

func TestAMarkIsTakenWholeOrNotAtAll(t *testing.T) {
	s := newServer(t)
	c, other := s.cart("alice", "bob"), s.cart("alice")
	path := "/api/cart/" + c.id + "/mark"
	long := strings.Repeat("x", maxMarkText+1)
	bad := []struct {
		name string
		body any
	}{
		{"no body", nil},
		{"no vault id", markBody{"", "a", nil}},
		{"no anchor", markBody{"v", "", nil}},
		{"a long vault id", markBody{long, "a", nil}},
		{"a long anchor", markBody{"v", long, nil}},
		{"an empty secret", markBody{"v", "a", map[string]string{"bob": ""}}},
		{"a long secret", markBody{"v", "a", map[string]string{"bob": long}}},
		{"a secret that is no text", map[string]any{"vaultID": "v", "anchor": "a", "secrets": map[string]any{"bob": 7}}},
	}
	for _, tc := range bad {
		if code, raw := s.call("POST", path, c.keys["alice"], tc.body); code != 400 {
			t.Errorf("%s: %d %s, want 400", tc.name, code, raw)
		}
	}
	for name, key := range map[string]string{"no key": "", "another room's key": other.keys["alice"]} {
		if code, _ := s.call("POST", path, key, markBody{"v", "a", nil}); code != 401 && code != 403 {
			t.Errorf("%s: %d", name, code)
		}
	}
	if n := s.count(`SELECT COUNT(*) FROM marks`) + s.count(`SELECT COUNT(*) FROM mark_secrets`); n != 0 {
		t.Errorf("a refused mark wrote %d rows", n)
	}

	longest := strings.Repeat("x", maxMarkText)
	got := s.mustMark(c, "alice", markBody{longest, longest, map[string]string{"bob": longest, "stranger": "s"}})
	if got.Mark == nil || got.Mark.VaultID != longest {
		t.Errorf("a mark at the limit: %+v", got.Mark)
	}
	if n := s.count(`SELECT COUNT(*) FROM mark_secrets`); n != 1 {
		t.Errorf("%d secrets stored, want the member's alone", n)
	}
}
