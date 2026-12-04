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
	"go.mau.fi/whatsmeow/proto/waE2E"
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
	skeleton, err := walkHistorySync(bufio.NewReader(bytes.NewReader(raw)), nil, func(c *waHistorySync.Conversation) error {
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
	_, err := walkHistorySync(bufio.NewReader(bytes.NewReader(raw)), nil, func(*waHistorySync.Conversation) error {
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
	if _, err := walkHistorySync(bufio.NewReader(bytes.NewReader(raw[:len(raw)-5])), nil, func(*waHistorySync.Conversation) error { return nil }); err == nil {
		t.Fatal("truncated input should fail")
	}

	var huge []byte
	huge = protowire.AppendTag(huge, historyConversationsField, protowire.BytesType)
	huge = protowire.AppendVarint(huge, maxHistoryFieldBytes+1)
	if _, err := walkHistorySync(bufio.NewReader(bytes.NewReader(huge)), nil, func(*waHistorySync.Conversation) error { return nil }); !errors.Is(err, ErrHistorySyncFieldTooLarge) {
		t.Fatalf("want ErrHistorySyncFieldTooLarge, got %v", err)
	}
}

func TestWalkHistorySyncLargeConversation(t *testing.T) {
	big := &waHistorySync.Conversation{
		ID:     proto.String("2348000000099@s.whatsapp.net"),
		LidJID: proto.String("999@lid"),
		Name:   proto.String("Big chat"),
	}
	for i := range 60000 {
		big.Messages = append(big.Messages, &waHistorySync.HistorySyncMsg{
			Message: &waWeb.WebMessageInfo{
				Key:           &waCommon.MessageKey{ID: proto.String(fmt.Sprintf("BIG%06d", i))},
				MessageSecret: bytes.Repeat([]byte{byte(i)}, 32),
				Message:       &waE2E.Message{Conversation: proto.String(fmt.Sprintf("message number %d with some text", i))},
			},
			MsgOrderID: proto.Uint64(uint64(i)),
		})
	}
	if proto.Size(big) <= largeConversationBytes {
		t.Fatalf("fixture is %d bytes, want > %d", proto.Size(big), largeConversationBytes)
	}
	hs := sampleHistorySync(3)
	hs.Conversations = append(hs.Conversations[:1], append([]*waHistorySync.Conversation{big}, hs.Conversations[1:]...)...)
	raw, err := proto.Marshal(hs)
	if err != nil {
		t.Fatal(err)
	}

	var got []*waHistorySync.Conversation
	var trailing []string
	_, err = walkHistorySync(bufio.NewReader(bytes.NewReader(raw)), func(batch *waHistorySync.Conversation) {
		if batch.GetID() != big.GetID() {
			t.Fatalf("trailing batch for %q, want %q", batch.GetID(), big.GetID())
		}
		for _, m := range batch.Messages {
			trailing = append(trailing, m.GetMessage().GetKey().GetID())
		}
	}, func(c *waHistorySync.Conversation) error {
		got = append(got, c)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 {
		t.Fatalf("got %d conversations, want 4", len(got))
	}
	small0, head, small1 := got[0], got[1], got[2]
	if !proto.Equal(small0, hs.Conversations[0]) || !proto.Equal(small1, hs.Conversations[2]) {
		t.Fatal("small conversations around the large one changed")
	}
	wantHead := proto.Clone(big).(*waHistorySync.Conversation)
	wantHead.Messages = wantHead.Messages[:largeConversationKeptMessages]
	if !proto.Equal(head, wantHead) {
		t.Fatal("large conversation head differs from its fields plus first kept messages")
	}
	if len(trailing) != len(big.Messages)-largeConversationKeptMessages {
		t.Fatalf("trailing messages = %d, want %d", len(trailing), len(big.Messages)-largeConversationKeptMessages)
	}
	if trailing[0] != "BIG000050" || trailing[len(trailing)-1] != "BIG059999" {
		t.Fatalf("trailing range %s..%s", trailing[0], trailing[len(trailing)-1])
	}
}
