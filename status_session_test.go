package whatsmeow

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/session"
	"go.mau.fi/libsignal/util/optional"
	"google.golang.org/protobuf/proto"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/keys"
)

type memPreKeyStore struct {
	store.PreKeyStore
	mu sync.Mutex
	m  map[uint32]*keys.PreKey
}

func (s *memPreKeyStore) GetPreKey(_ context.Context, id uint32) (*keys.PreKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m[id], nil
}
func (s *memPreKeyStore) RemovePreKey(_ context.Context, id uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, id)
	return nil
}

// statusPeers is a contact posting to us with real Signal encryption, delivered through the
// client's own node handlers.
type statusPeers struct {
	t                    *testing.T
	cli                  *Client
	log                  *recordingLogger
	dispatched           *[]any
	sessions             *memSessionStore
	preKeys              *memPreKeyStore
	contact              *store.Device
	contactLID, ownLID   types.JID
	nextPreKey, stanzaID uint32
}

func newStatusPeers(t *testing.T) *statusPeers {
	cli, log, dispatched := statusRoutingClient(t)
	p := &statusPeers{
		t: t, cli: cli, log: log, dispatched: dispatched,
		sessions:   &memSessionStore{m: map[string][]byte{}},
		preKeys:    &memPreKeyStore{m: map[uint32]*keys.PreKey{}},
		contactLID: types.NewJID("270578695069938", types.HiddenUserServer),
		ownLID:     cli.Store.LID,
	}
	own := keys.NewKeyPair()
	cli.Store.IdentityKey = own
	cli.Store.SignedPreKey = own.CreateSignedPreKey(1)
	cli.Store.RegistrationID = 77
	cli.Store.Sessions = p.sessions
	cli.Store.PreKeys = p.preKeys
	cli.Store.Identities = &memIdentityStore{m: map[string][32]byte{}}
	p.contact = &store.Device{
		IdentityKey: keys.NewKeyPair(), RegistrationID: 88,
		Sessions:   &memSessionStore{m: map[string][]byte{}},
		Identities: &memIdentityStore{m: map[string][32]byte{}},
	}
	return p
}

// handshake starts a fresh session from the contact to us in ctx's scope, on a new one-time prekey.
func (p *statusPeers) handshake(ctx context.Context) {
	p.t.Helper()
	p.nextPreKey++
	pre := keys.NewPreKey(p.nextPreKey)
	p.preKeys.m[p.nextPreKey] = pre
	signed := p.cli.Store.SignedPreKey
	bundle := prekey.NewBundle(p.cli.Store.RegistrationID, 0,
		optional.NewOptionalUint32(p.nextPreKey), signed.KeyID,
		ecc.NewDjbECPublicKey(*pre.Pub), ecc.NewDjbECPublicKey(*signed.Pub), *signed.Signature,
		identity.NewKey(ecc.NewDjbECPublicKey(*p.cli.Store.IdentityKey.Pub)))
	if err := session.NewBuilderFromSignal(p.contact, p.ownLID.SignalAddress(), pbSerializer).ProcessBundle(ctx, bundle); err != nil {
		p.t.Fatal(err)
	}
}

// ackSession makes the contact's session in ctx's scope send plain "msg" from now on, as it
// would after hearing from us.
func (p *statusPeers) ackSession(ctx context.Context) {
	p.t.Helper()
	sess, err := p.contact.LoadSession(ctx, p.ownLID.SignalAddress())
	if err != nil {
		p.t.Fatal(err)
	}
	sess.SessionState().ClearUnackPreKeyMessage()
	if err = p.contact.StoreSession(ctx, p.ownLID.SignalAddress(), sess); err != nil {
		p.t.Fatal(err)
	}
}

func (p *statusPeers) enc(ctx context.Context, text string) waBinary.Node {
	p.t.Helper()
	plaintext, err := proto.Marshal(&waE2E.Message{Conversation: proto.String(text)})
	if err != nil {
		p.t.Fatal(err)
	}
	builder := session.NewBuilderFromSignal(p.contact, p.ownLID.SignalAddress(), pbSerializer)
	ct, err := session.NewCipher(builder, p.ownLID.SignalAddress()).Encrypt(ctx, padMessage(plaintext))
	if err != nil {
		p.t.Fatal(err)
	}
	encType := "msg"
	if ct.Type() == 3 {
		encType = "pkmsg"
	}
	return waBinary.Node{Tag: "enc", Attrs: waBinary.Attrs{"type": encType, "v": "2"}, Content: ct.Serialize()}
}

func (p *statusPeers) deliver(node *waBinary.Node) {
	p.stanzaID++
	node.Attrs["id"] = "3EB0STATUS" + string(rune('A'+p.stanzaID))
	p.cli.nodeHandlers[node.Tag](context.Background(), node)
}

func (p *statusPeers) status(scoped bool, enc waBinary.Node) {
	content := []waBinary.Node{enc}
	if scoped {
		content = append(content, waBinary.Node{Tag: "meta", Attrs: waBinary.Attrs{"session_scope": "status"}})
	}
	p.deliver(statusStanza(types.StatusBroadcastJID, p.contactLID, content...))
}

func (p *statusPeers) chat(enc waBinary.Node) {
	p.deliver(&waBinary.Node{Tag: "message", Attrs: waBinary.Attrs{"from": p.contactLID, "t": "1794039607", "type": "text"}, Content: []waBinary.Node{enc}})
}

func (p *statusPeers) lastMessage() *events.Message {
	p.t.Helper()
	if len(*p.dispatched) > 0 {
		if m, ok := (*p.dispatched)[len(*p.dispatched)-1].(*events.Message); ok {
			return m
		}
	}
	p.t.Fatalf("no message dispatched last; events %v, warnings %v", *p.dispatched, p.log.warns)
	return nil
}

func (p *statusPeers) want(text, stanza string) {
	p.t.Helper()
	m := p.lastMessage()
	if m.Message.GetConversation() != text || m.Info.StanzaTag != stanza {
		p.t.Fatalf("got %q in <%s>, want %q in <%s>; warnings %v", m.Message.GetConversation(), m.Info.StanzaTag, text, stanza, p.log.warns)
	}
}

func (p *statusPeers) hasStatusSession() bool {
	_, ok := p.sessions.m[p.contactLID.SignalAddress().String()+"_status"]
	return ok
}

// A status in its own session decrypts there, and the chat session beside it keeps working.
func TestContactStatusInSeparateSession(t *testing.T) {
	p := newStatusPeers(t)
	chat, status := context.Background(), store.WithStatusSession(context.Background())
	p.handshake(chat)
	p.chat(p.enc(chat, "chat 1"))
	p.want("chat 1", "message")

	p.handshake(status)
	p.status(true, p.enc(status, "status 1"))
	p.want("status 1", "status")
	if got := p.lastMessage().Info.MsgMetaInfo.SessionScope; got != "status" {
		t.Fatalf("SessionScope = %q", got)
	}
	if !p.hasStatusSession() {
		t.Fatal("a status-scoped handshake did not create a status session")
	}

	p.ackSession(chat)
	p.ackSession(status)
	p.chat(p.enc(chat, "chat 2"))
	p.want("chat 2", "message")
	p.status(true, p.enc(status, "status 2"))
	p.want("status 2", "status")
}

// Upstream's case: no scope means the chat session.
func TestContactStatusWithoutScopeUsesChatSession(t *testing.T) {
	p := newStatusPeers(t)
	chat := context.Background()
	p.handshake(chat)
	p.status(false, p.enc(chat, "unscoped"))
	p.want("unscoped", "status")
	if p.hasStatusSession() {
		t.Fatal("an unscoped status created a status session")
	}
}

// Baileys #3080: marked status-scoped but built on the chat session, whose one-time prekey is gone.
func TestScopedStatusBuiltOnChatSession(t *testing.T) {
	for _, acked := range []bool{false, true} {
		p := newStatusPeers(t)
		chat := context.Background()
		p.handshake(chat)
		p.chat(p.enc(chat, "chat 1"))
		if acked {
			p.ackSession(chat)
		}
		p.status(true, p.enc(chat, "status on chat"))
		p.want("status on chat", "status")
		if p.hasStatusSession() {
			t.Fatal("the fallback created a status session")
		}
		p.chat(p.enc(chat, "chat 2"))
		p.want("chat 2", "message")
	}
}

// The mirror: the first thing a sender ever sends us is a "scoped" status on its chat session, so
// the handshake lands in the status session. Their next direct message must still decrypt.
func TestChatMessageOnHandshakeFirstSeenInStatus(t *testing.T) {
	p := newStatusPeers(t)
	chat := context.Background()
	p.handshake(chat)
	p.status(true, p.enc(chat, "status first"))
	p.want("status first", "status")
	p.chat(p.enc(chat, "then a chat"))
	p.want("then a chat", "message")
}

// A handshake neither session knows, on a spent prekey, still fails and asks for a retry.
func TestScopedStatusOnUnknownHandshakeFails(t *testing.T) {
	p := newStatusPeers(t)
	chat, status := context.Background(), store.WithStatusSession(context.Background())
	p.handshake(chat)
	p.chat(p.enc(chat, "chat 1"))
	p.handshake(status)
	delete(p.preKeys.m, p.nextPreKey)
	p.status(true, p.enc(status, "lost"))
	evt, ok := (*p.dispatched)[len(*p.dispatched)-1].(*events.UndecryptableMessage)
	if !ok || evt.Info.StanzaTag != "status" {
		t.Fatalf("want an undecryptable status, got %v", *p.dispatched)
	}
	p.chat(p.enc(chat, "chat 2"))
	p.want("chat 2", "message")
}

func TestContactStatusReceiptClass(t *testing.T) {
	node := statusStanza(types.StatusBroadcastJID, types.NewJID("270578695069938", types.HiddenUserServer))
	if got := buildBaseReceipt("X", node)["class"]; got != "status" {
		t.Fatalf("class = %v, want status", got)
	}
	node.Tag = "message"
	if got, ok := buildBaseReceipt("X", node)["class"]; ok {
		t.Fatalf("a status in <message> got class %v", got)
	}
}

// The send path unwraps before marshaling, so unwrapping must leave the message alone.
func TestSendTypeLookupDoesNotModifyMessage(t *testing.T) {
	msg := &waE2E.Message{
		MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: []byte("secret")},
		GroupStatusMessageV2: &waE2E.FutureProofMessage{Message: &waE2E.Message{
			ImageMessage: &waE2E.ImageMessage{},
		}},
	}
	before := proto.Clone(msg)
	if got := getTypeFromMessage(msg); got != "media" {
		t.Fatalf("type = %q", got)
	}
	if got := getMediaTypeFromMessage(msg); got != "image" {
		t.Fatalf("media type = %q", got)
	}
	if !proto.Equal(before, msg) {
		t.Fatal("looking up the type changed the message that is about to be sent")
	}
}

// Upstream #1390: a response arriving while its waiter is cancelled must not panic.
func TestCancelResponseLeavesTakenChannelOpen(t *testing.T) {
	cli, _ := testClient(t)
	cli.responseWaiters = make(map[string]chan<- *waBinary.Node)
	ch := cli.waitResponse("req")
	cli.responseWaitersLock.Lock()
	delete(cli.responseWaiters, "req") // what receiveResponse does just before sending
	cli.responseWaitersLock.Unlock()
	cli.cancelResponse("req", ch)
	ch <- &waBinary.Node{} // panics if cancelResponse closed it
}

// WhatsApp redelivers stanzas. A duplicate that only the other session knows is dropped, not retried.
func TestDuplicateScopedStatusOnChatSessionIsIgnored(t *testing.T) {
	p := newStatusPeers(t)
	chat := context.Background()
	p.handshake(chat)
	p.chat(p.enc(chat, "chat 1"))
	dup := p.enc(chat, "status")
	p.status(true, dup)
	p.want("status", "status")
	n := len(*p.dispatched)
	p.status(true, dup)
	if len(*p.dispatched) != n {
		t.Fatalf("a duplicate status dispatched %T", (*p.dispatched)[n])
	}
}

// A contact who reinstalled has a new identity, so both old sessions go.
func TestClearUntrustedIdentityDropsStatusSession(t *testing.T) {
	p := newStatusPeers(t)
	status := store.WithStatusSession(context.Background())
	p.handshake(status)
	p.status(true, p.enc(status, "hi"))
	if !p.hasStatusSession() {
		t.Fatal("no status session to clear")
	}
	if err := p.cli.clearUntrustedIdentity(context.Background(), p.contactLID); err != nil {
		t.Fatal(err)
	}
	if len(p.sessions.m) != 0 {
		t.Fatalf("sessions left: %d", len(p.sessions.m))
	}
}

// The phone never answers for view-once and Restricted chat messages. Others are still asked for with
// AutomaticMessageRerequestFromPhone off, which is how our worker runs (upstream stops asking then).
func TestUnavailableMessagePhoneRequests(t *testing.T) {
	for uType, want := range map[events.UnavailableType]bool{
		"":                               true,
		events.UnavailableTypeViewOnce:   false,
		events.UnavailableTypeSenderDrop: false,
	} {
		p := newStatusPeers(t)
		p.chat(waBinary.Node{Tag: "unavailable", Attrs: waBinary.Attrs{"type": string(uType)}})
		// The request and then the ack go out on their own goroutine; with no socket both log a failure.
		for deadline := time.Now().Add(5 * time.Second); !p.log.has("Failed to send acknowledgement"); {
			if time.Now().After(deadline) {
				t.Fatalf("type %q: never acked", uType)
			}
			time.Sleep(time.Millisecond)
		}
		if got := p.log.has("Failed to send request for unavailable message"); got != want {
			t.Errorf("type %q: asked the phone = %t, want %t; warnings %v", uType, got, want, p.log.warns)
		}
	}
}
