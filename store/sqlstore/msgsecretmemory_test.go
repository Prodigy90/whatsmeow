package sqlstore

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

type fakeSecretStore struct {
	puts  []types.MessageID
	reads int
}

func (f *fakeSecretStore) PutMessageSecret(_ context.Context, _, _ types.JID, id types.MessageID, _ []byte) error {
	f.puts = append(f.puts, id)
	return nil
}

func (f *fakeSecretStore) PutMessageSecrets(_ context.Context, inserts []store.MessageSecretInsert) error {
	for _, insert := range inserts {
		f.puts = append(f.puts, insert.ID)
	}
	return nil
}

func (f *fakeSecretStore) GetMessageSecret(context.Context, types.JID, types.JID, types.MessageID) ([]byte, types.JID, error) {
	f.reads++
	return []byte("from db"), types.EmptyJID, nil
}

func secretOf(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

// The sender chooses both, so neither may take more memory than a real one.
func TestRecentMsgSecretsIgnoresOversized(t *testing.T) {
	secrets := newRecentMsgSecrets(&fakeSecretStore{}, 3)
	group, person := types.NewJID("1203", types.GroupServer), types.NewJID("234", types.DefaultUserServer)
	_ = secrets.PutMessageSecret(context.Background(), group, person, "big-secret", make([]byte, 64<<10))
	_ = secrets.PutMessageSecret(context.Background(), group, person, strings.Repeat("x", 64<<10), secretOf(1))
	if len(secrets.entries) != 0 || len(secrets.order) != 0 {
		t.Errorf("kept %d oversized entries", len(secrets.entries))
	}
}

func TestRecentMsgSecrets(t *testing.T) {
	ctx := context.Background()
	inner := &fakeSecretStore{}
	secrets := newRecentMsgSecrets(inner, 3)
	group := types.NewJID("1203", types.GroupServer)
	person := types.NewJID("234", types.DefaultUserServer)
	bot := types.NewJID("867051314767696", types.BotServer)

	for i := range 5 {
		if err := secrets.PutMessageSecret(ctx, group, person, fmt.Sprint(i), secretOf(byte(i))); err != nil {
			t.Fatal(err)
		}
	}
	// A repeat must neither replace the secret nor use up a slot.
	_ = secrets.PutMessageSecret(ctx, group, person, "4", secretOf(99))
	_ = secrets.PutMessageSecrets(ctx, []store.MessageSecretInsert{{Chat: group, Sender: person, ID: "history", Secret: []byte("x")}})
	if len(inner.puts) != 0 {
		t.Fatalf("wrote %v to the database, want nothing", inner.puts)
	}
	for i := 2; i < 5; i++ {
		got, sender, err := secrets.GetMessageSecret(ctx, person, group, fmt.Sprint(i))
		if err != nil || !bytes.Equal(got, secretOf(byte(i))) || sender != person {
			t.Errorf("message %d = %v from %v (%v)", i, got, sender, err)
		}
	}
	if inner.reads != 0 {
		t.Errorf("read the database %d times for messages in memory", inner.reads)
	}
	if got, _, _ := secrets.GetMessageSecret(ctx, group, person, "1"); string(got) != "from db" {
		t.Errorf("an evicted message gave %q, want the database's answer", got)
	}
	if len(secrets.entries) != 3 || len(secrets.order) != 3 {
		t.Errorf("kept %d entries and %d IDs, want 3", len(secrets.entries), len(secrets.order))
	}

	_ = secrets.PutMessageSecret(ctx, bot, person, "prompt", []byte("p"))
	_ = secrets.PutMessageSecrets(ctx, []store.MessageSecretInsert{
		{Chat: group, Sender: person, ID: "skipped", Secret: []byte("x")},
		{Chat: bot, Sender: person, ID: "root", Secret: []byte("r")},
	})
	if fmt.Sprint(inner.puts) != "[prompt root]" {
		t.Errorf("wrote %v for bot chats, want [prompt root]", inner.puts)
	}
}

// Both ways a device gets its stores go through initializeDevice: loading a stored one, and
// PutDevice when a new link completes. The first history sync follows the second.
func TestRecentMsgSecretsWiring(t *testing.T) {
	jid := types.NewJID("234", types.DefaultUserServer)
	for _, size := range []int{0, 10} {
		device := &store.Device{ID: &jid}
		(&Container{RecentMsgSecrets: size}).initializeDevice(device)
		if _, wrapped := device.MsgSecrets.(*recentMsgSecrets); wrapped != (size > 0) {
			t.Errorf("RecentMsgSecrets=%d gave %T", size, device.MsgSecrets)
		}
		if _, ok := device.Sessions.(*SQLStore); !ok {
			t.Errorf("RecentMsgSecrets=%d changed another store to %T", size, device.Sessions)
		}
	}
}
