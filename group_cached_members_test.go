package whatsmeow

import (
	"testing"

	"go.mau.fi/whatsmeow/types"
)

func TestCachedGroupMembers_NeverFetches(t *testing.T) {
	group := types.NewJID("1203", types.GroupServer)
	member := types.NewJID("1", types.HiddenUserServer)
	// No socket: anything that tried to reach the server would fail or panic.
	cli := &Client{groupCache: map[types.JID]*groupMetaCache{}}
	if members, ok := cli.CachedGroupMembers(group); ok || members != nil {
		t.Fatalf("an unknown group returned %v, %v", members, ok)
	}
	cli.groupCache[group] = &groupMetaCache{Members: []types.JID{member}}
	members, ok := cli.CachedGroupMembers(group)
	if !ok || len(members) != 1 || members[0] != member {
		t.Fatalf("cached group = %v, %v", members, ok)
	}
	members[0] = types.EmptyJID
	if cli.groupCache[group].Members[0] != member {
		t.Fatal("the caller can change the cache")
	}
}
