package whatsmeow

import (
	"bufio"
	"compress/zlib"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// HistorySyncNotificationHandler, when set on a Client (and ManualHistorySyncDownload
// is false), receives every history sync notification synchronously, before
// whatsmeow downloads anything. The handler takes ownership of the chunk: it is
// expected to persist the notification somewhere durable and process it later
// with DownloadHistorySyncToFile + StreamHistorySync, which never hold the whole
// decoded chunk in memory.
//
// If the handler returns an error, the notification falls back to the built-in
// path (download, decode the whole chunk, dispatch events.HistorySync).
//
// Why: the built-in path decompresses and unmarshals the whole chunk at once.
// A year of history makes that one allocation larger than a small worker's
// memory limit, and because the history-sync receipt and the message ack are
// sent before the download starts, a crash mid-chunk loses that chunk for good.
type HistorySyncNotificationHandler func(ctx context.Context, info *types.MessageInfo, notif *waE2E.HistorySyncNotification) error

// maxHistoryFieldBytes bounds one length-delimited field (one conversation) so a
// corrupt length prefix fails cleanly instead of allocating gigabytes.
const maxHistoryFieldBytes = 256 << 20

// historyLIDFlushAt is how many conversation-derived LID mappings are collected
// before they are written in one batch.
const historyLIDFlushAt = 500

// ErrHistorySyncFieldTooLarge is returned when a single field in a history sync
// chunk claims to be larger than maxHistoryFieldBytes.
var ErrHistorySyncFieldTooLarge = errors.New("history sync field too large")

// DownloadHistorySyncToFile downloads and decrypts a (non-inline) history sync
// blob into file. The result is still zlib-compressed; pass it to
// StreamHistorySync. Nothing is held in memory beyond small copy buffers.
func (cli *Client) DownloadHistorySyncToFile(ctx context.Context, notif *waE2E.HistorySyncNotification, file *os.File) error {
	if cli == nil {
		return ErrClientIsNil
	}
	if notif.InitialHistBootstrapInlinePayload != nil {
		return errors.New("history sync notification carries an inline payload; nothing to download")
	}
	return cli.DownloadToFile(ctx, notif, file)
}

// DeleteHistorySyncMedia asks the server to delete a processed history sync blob,
// as the built-in path does after dispatching events.HistorySync.
func (cli *Client) DeleteHistorySyncMedia(ctx context.Context, notif *waE2E.HistorySyncNotification) error {
	if notif.GetDirectPath() == "" {
		return nil
	}
	return cli.DeleteMedia(ctx, MediaHistory, notif.GetDirectPath(), notif.GetFileEncSHA256(), notif.GetEncHandle())
}

// StreamHistorySync reads a zlib-compressed HistorySync from compressed and hands
// each conversation to onConversation as soon as it is decoded, so peak memory is
// one conversation rather than the whole chunk. It performs the same storage the
// built-in DownloadHistorySync does (NCT salt, LID mappings, push names, message
// secrets, global settings, companion nonce), synchronously.
//
// The returned HistorySync carries every top-level field except Conversations.
// onConversation may be nil. If it returns an error, streaming stops and that
// error is returned (storage already done for earlier conversations stays done).
func (cli *Client) StreamHistorySync(
	ctx context.Context,
	compressed io.Reader,
	onConversation func(*waHistorySync.Conversation) error,
) (*waHistorySync.HistorySync, error) {
	zr, err := zlib.NewReader(compressed)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare to decompress: %w", err)
	}
	defer zr.Close()

	var lidPairs []store.LIDMapping
	flushLIDs := func() {
		if len(lidPairs) == 0 {
			return
		}
		if err := cli.Store.LIDs.PutManyLIDMappings(ctx, lidPairs); err != nil {
			cli.Log.Warnf("Failed to store %d LID mappings from history sync conversations: %v", len(lidPairs), err)
		}
		lidPairs = lidPairs[:0]
	}

	skeleton, err := walkHistorySync(bufio.NewReaderSize(zr, 64<<10), func(conv *waHistorySync.Conversation) error {
		pairs, _, _, _ := historyLIDMappings(&waHistorySync.HistorySync{Conversations: []*waHistorySync.Conversation{conv}})
		lidPairs = append(lidPairs, pairs...)
		if len(lidPairs) >= historyLIDFlushAt {
			flushLIDs()
		}
		cli.storeHistoricalMessageSecrets(ctx, []*waHistorySync.Conversation{conv})
		if onConversation != nil {
			return onConversation(conv)
		}
		return nil
	})
	flushLIDs()
	if err != nil {
		return nil, err
	}

	cli.Log.Debugf("Streamed history sync (type %s, chunk %d, progress %d)", skeleton.GetSyncType(), skeleton.GetChunkOrder(), skeleton.GetProgress())
	if err := cli.storeNCTSalt(ctx, skeleton.GetNctSalt()); err != nil {
		cli.Log.Warnf("Failed to store NCT salt from history sync: %v", err)
	}
	// Top-level mappings only: the skeleton has no conversations.
	cli.storeHistorySyncLIDMappings(ctx, skeleton)
	if skeleton.GetSyncType() == waHistorySync.HistorySync_PUSH_NAME {
		cli.handleHistoricalPushNames(ctx, skeleton.GetPushnames())
	}
	if skeleton.GlobalSettings != nil {
		cli.storeGlobalSettings(ctx, skeleton.GlobalSettings)
	}
	if skeleton.CompanionMetaNonce != nil {
		cli.storeCompanionMetaNonce(ctx, skeleton.GetCompanionMetaNonce())
	}
	return skeleton, nil
}

// historyConversationsField is HistorySync.conversations (WAWebProtobufsHistorySync.proto).
const historyConversationsField protowire.Number = 2

// walkHistorySync decodes a raw (decompressed) HistorySync from r one top-level
// field at a time. Each conversation is unmarshalled on its own and passed to
// onConv; every other field is re-encoded into a small buffer that becomes the
// returned skeleton. Exported behaviour lives in StreamHistorySync; this is split
// out so it can be tested without a Client.
func walkHistorySync(r *bufio.Reader, onConv func(*waHistorySync.Conversation) error) (*waHistorySync.HistorySync, error) {
	var skeleton []byte
	var buf []byte
	for {
		tag, err := binary.ReadUvarint(r)
		if errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("failed to read field tag: %w", err)
		}
		num, typ := protowire.DecodeTag(tag)
		if num < protowire.MinValidNumber {
			return nil, fmt.Errorf("invalid field number %d", num)
		}
		switch typ {
		case protowire.VarintType:
			v, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, fmt.Errorf("failed to read varint field %d: %w", num, err)
			}
			skeleton = protowire.AppendTag(skeleton, num, typ)
			skeleton = protowire.AppendVarint(skeleton, v)
		case protowire.Fixed32Type, protowire.Fixed64Type:
			n := 4
			if typ == protowire.Fixed64Type {
				n = 8
			}
			var fixed [8]byte
			if _, err := io.ReadFull(r, fixed[:n]); err != nil {
				return nil, fmt.Errorf("failed to read fixed field %d: %w", num, err)
			}
			skeleton = protowire.AppendTag(skeleton, num, typ)
			skeleton = append(skeleton, fixed[:n]...)
		case protowire.BytesType:
			length, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, fmt.Errorf("failed to read length of field %d: %w", num, err)
			}
			if length > maxHistoryFieldBytes {
				return nil, fmt.Errorf("%w: field %d is %d bytes", ErrHistorySyncFieldTooLarge, num, length)
			}
			if uint64(cap(buf)) < length {
				buf = make([]byte, length)
			}
			buf = buf[:length]
			if _, err := io.ReadFull(r, buf); err != nil {
				return nil, fmt.Errorf("failed to read field %d: %w", num, err)
			}
			if num == historyConversationsField {
				conv := &waHistorySync.Conversation{}
				// proto.Unmarshal copies bytes fields, so buf can be reused.
				if err := proto.Unmarshal(buf, conv); err != nil {
					return nil, fmt.Errorf("failed to unmarshal conversation: %w", err)
				}
				if err := onConv(conv); err != nil {
					return nil, err
				}
			} else {
				skeleton = protowire.AppendTag(skeleton, num, typ)
				skeleton = protowire.AppendBytes(skeleton, buf)
			}
			// Don't let one unusually large field pin a large buffer for the rest
			// of the chunk.
			if cap(buf) > 4<<20 {
				buf = nil
			}
		default:
			return nil, fmt.Errorf("unsupported wire type %d for field %d", typ, num)
		}
	}
	hs := &waHistorySync.HistorySync{}
	if err := proto.Unmarshal(skeleton, hs); err != nil {
		return nil, fmt.Errorf("failed to unmarshal history sync skeleton: %w", err)
	}
	return hs, nil
}
