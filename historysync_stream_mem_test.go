package whatsmeow

import (
	"bufio"
	"compress/zlib"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
)

// TestHistorySyncMemory is a manual gate, run inside a memory-limited container:
//
//	HSYNC_MEM_MODE=gen  HSYNC_MEM_FILE=/x/chunk.zlib go test -run TestHistorySyncMemory
//	HSYNC_MEM_MODE=old|new HSYNC_MEM_FILE=/x/chunk.zlib ./whatsmeow.test -test.run TestHistorySyncMemory
//
// "old" decodes the chunk the way DownloadHistorySync does; "new" walks it the
// way StreamHistorySync does. Under a 192Mi limit the old mode is expected to be
// OOM-killed and the new mode to pass.
func TestHistorySyncMemory(t *testing.T) {
	mode, file := os.Getenv("HSYNC_MEM_MODE"), os.Getenv("HSYNC_MEM_FILE")
	if mode == "" || file == "" {
		t.Skip("manual memory gate; set HSYNC_MEM_MODE and HSYNC_MEM_FILE")
	}
	switch mode {
	case "gen":
		f, err := os.Create(file)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		zw := zlib.NewWriter(f)
		// Write conversations one at a time so generating never needs the tree.
		text := strings.Repeat("Good morning, is the red one still available? ", 8)
		var rawTotal int
		head, _ := proto.Marshal(&waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_FULL.Enum(), Progress: proto.Uint32(60)})
		_, _ = zw.Write(head)
		for i := range 20000 {
			conv := &waHistorySync.Conversation{ID: proto.String(fmt.Sprintf("23480%08d@s.whatsapp.net", i))}
			for j := range 20 {
				conv.Messages = append(conv.Messages, &waHistorySync.HistorySyncMsg{Message: &waWeb.WebMessageInfo{
					Key:     &waCommon.MessageKey{ID: proto.String(fmt.Sprintf("M%d_%d", i, j))},
					Message: &waE2E.Message{Conversation: proto.String(fmt.Sprintf("%s%d", text, i*j))},
				}})
			}
			wrapped, _ := proto.Marshal(&waHistorySync.HistorySync{Conversations: []*waHistorySync.Conversation{conv}})
			rawTotal += len(wrapped)
			_, _ = zw.Write(wrapped) // concatenated messages merge repeated fields
		}
		_ = zw.Close()
		st, _ := f.Stat()
		t.Logf("raw %d MB, compressed %d MB", rawTotal>>20, st.Size()>>20)
	case "old":
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		zr, _ := zlib.NewReader(strings.NewReader(string(data)))
		raw, err := io.ReadAll(zr)
		if err != nil {
			t.Fatal(err)
		}
		var hs waHistorySync.HistorySync
		if err := proto.Unmarshal(raw, &hs); err != nil {
			t.Fatal(err)
		}
		report(t, len(hs.Conversations))
	case "new":
		f, err := os.Open(file)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		zr, _ := zlib.NewReader(f)
		n := 0
		if _, err := walkHistorySync(bufio.NewReaderSize(zr, 64<<10), nil, func(*waHistorySync.Conversation) error { n++; return nil }); err != nil {
			t.Fatal(err)
		}
		report(t, n)
	}
}

func report(t *testing.T, convs int) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	t.Logf("conversations=%d heap_sys=%dMB total_alloc=%dMB", convs, m.HeapSys>>20, m.TotalAlloc>>20)
	fmt.Printf("RESULT conversations=%d heap_sys=%dMB\n", convs, m.HeapSys>>20)
}
