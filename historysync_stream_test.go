package whatsmeow

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
)

func sampleHistorySync(convs int) *waHistorySync.HistorySync {
	hs := &waHistorySync.HistorySync{
		SyncType:           waHistorySync.HistorySync_FULL.Enum(),
		ChunkOrder:         proto.Uint32(3),
		Progress:           proto.Uint32(42),
		NctSalt:            []byte("salt"),
		CompanionMetaNonce: proto.String("nonce"),
		Pushnames: []*waHistorySync.Pushname{
			{ID: proto.String("2348000000001@s.whatsapp.net"), Pushname: proto.String("Ada")},
		},
		PhoneNumberToLidMappings: []*waHistorySync.PhoneNumberToLIDMapping{
			{PnJID: proto.String("2348000000001@s.whatsapp.net"), LidJID: proto.String("111@lid")},
		},
		GlobalSettings: &waHistorySync.GlobalSettings{ChatLockSettings: nil},
	}
	for i := range convs {
		hs.Conversations = append(hs.Conversations, &waHistorySync.Conversation{
			ID:     proto.String(fmt.Sprintf("23480%08d@s.whatsapp.net", i)),
			LidJID: proto.String(fmt.Sprintf("%d@lid", 1000+i)),
			Messages: []*waHistorySync.HistorySyncMsg{{
				Message: &waWeb.WebMessageInfo{
					Key:              &waCommon.MessageKey{ID: proto.String(fmt.Sprintf("MSG%d", i))},
					MessageTimestamp: proto.Uint64(uint64(1700000000 + i)),
				},
				MsgOrderID: proto.Uint64(uint64(i)),
			}},
		})
	}
	return hs
}

func TestWalkHistorySyncMatchesFullUnmarshal(t *testing.T) {
	want := sampleHistorySync(250)
	raw, err := proto.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}

	var got []*waHistorySync.Conversation
	skeleton, err := walkHistorySync(bufio.NewReader(bytes.NewReader(raw)), func(c *waHistorySync.Conversation) error {
		got = append(got, c)
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	if len(got) != len(want.Conversations) {
		t.Fatalf("got %d conversations, want %d", len(got), len(want.Conversations))
	}
	for i := range got {
		if !proto.Equal(got[i], want.Conversations[i]) {
			t.Fatalf("conversation %d differs", i)
		}
	}
	if skeleton.Conversations != nil {
		t.Fatalf("skeleton should not carry conversations")
	}
	wantSkeleton := proto.Clone(want).(*waHistorySync.HistorySync)
	wantSkeleton.Conversations = nil
	if !proto.Equal(skeleton, wantSkeleton) {
		t.Fatalf("skeleton differs:\n got %v\nwant %v", skeleton, wantSkeleton)
	}
}

func TestWalkHistorySyncStopsOnCallbackError(t *testing.T) {
	raw, _ := proto.Marshal(sampleHistorySync(5))
	boom := errors.New("boom")
	n := 0
	_, err := walkHistorySync(bufio.NewReader(bytes.NewReader(raw)), func(*waHistorySync.Conversation) error {
		n++
		if n == 2 {
			return boom
		}
		return nil
	})
	if !errors.Is(err, boom) || n != 2 {
		t.Fatalf("err=%v n=%d, want boom after 2", err, n)
	}
}

func TestWalkHistorySyncRejectsTruncatedAndHugeFields(t *testing.T) {
	raw, _ := proto.Marshal(sampleHistorySync(3))
	if _, err := walkHistorySync(bufio.NewReader(bytes.NewReader(raw[:len(raw)-5])), func(*waHistorySync.Conversation) error { return nil }); err == nil {
		t.Fatal("truncated input should fail")
	}

	var huge []byte
	huge = protowire.AppendTag(huge, historyConversationsField, protowire.BytesType)
	huge = protowire.AppendVarint(huge, maxHistoryFieldBytes+1)
	if _, err := walkHistorySync(bufio.NewReader(bytes.NewReader(huge)), func(*waHistorySync.Conversation) error { return nil }); !errors.Is(err, ErrHistorySyncFieldTooLarge) {
		t.Fatalf("want ErrHistorySyncFieldTooLarge, got %v", err)
	}
}
