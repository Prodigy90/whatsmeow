package sqlstore

import (
	"context"
	"sync"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// recentMsgSecrets keeps the secrets of the latest live messages in memory and writes only
// bot chats' secrets to the database. See Container.RecentMsgSecrets.
//
// The only read whatsmeow makes on its own is to decrypt a bot's reply, which arrives
// moments after the message it answers. In a group with a bot that message can be from
// anyone, so every live secret is kept for a while. Secrets from history sync are dropped.
// The other reads are in functions the application calls, such as DecryptPollVote.
type recentMsgSecrets struct {
	store.MsgSecretStore

	lock    sync.Mutex
	size    int
	order   []types.MessageID
	next    int
	entries map[types.MessageID]recentMsgSecret
}

// The sender picks both the secret and the message ID, so anything longer than a real one
// is not kept: a few thousand oversized ones would fill the process's memory.
const (
	msgSecretLength      = 32
	maxRememberedIDBytes = 128
)

type recentMsgSecret struct {
	sender types.JID
	secret []byte
}

func newRecentMsgSecrets(inner store.MsgSecretStore, size int) *recentMsgSecrets {
	return &recentMsgSecrets{
		MsgSecretStore: inner,
		size:           size,
		entries:        make(map[types.MessageID]recentMsgSecret),
	}
}

func (r *recentMsgSecrets) PutMessageSecret(ctx context.Context, chat, sender types.JID, id types.MessageID, secret []byte) error {
	if len(secret) == msgSecretLength && len(id) <= maxRememberedIDBytes {
		r.remember(id, recentMsgSecret{sender: sender.ToNonAD(), secret: secret})
	}
	if chat.IsBot() {
		return r.MsgSecretStore.PutMessageSecret(ctx, chat, sender, id, secret)
	}
	return nil
}

func (r *recentMsgSecrets) PutMessageSecrets(ctx context.Context, inserts []store.MessageSecretInsert) error {
	var bots []store.MessageSecretInsert
	for _, insert := range inserts {
		if insert.Chat.IsBot() {
			bots = append(bots, insert)
		}
	}
	if len(bots) == 0 {
		return nil
	}
	return r.MsgSecretStore.PutMessageSecrets(ctx, bots)
}

// GetMessageSecret matches on the message ID alone: the same chat or sender can be named
// by phone number in one place and by LID in another, and a wrong secret only fails to
// decrypt. A miss falls back to the database.
func (r *recentMsgSecrets) GetMessageSecret(ctx context.Context, chat, sender types.JID, id types.MessageID) ([]byte, types.JID, error) {
	r.lock.Lock()
	entry, ok := r.entries[id]
	r.lock.Unlock()
	if ok {
		return entry.secret, entry.sender, nil
	}
	return r.MsgSecretStore.GetMessageSecret(ctx, chat, sender, id)
}

// remember keeps the first secret seen for an ID, as the database's ON CONFLICT DO NOTHING
// does, and replaces the oldest entry once full.
func (r *recentMsgSecrets) remember(id types.MessageID, entry recentMsgSecret) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if _, ok := r.entries[id]; ok {
		return
	}
	if len(r.order) < r.size {
		r.order = append(r.order, id)
	} else {
		delete(r.entries, r.order[r.next])
		r.order[r.next] = id
		r.next = (r.next + 1) % r.size
	}
	r.entries[id] = entry
}
