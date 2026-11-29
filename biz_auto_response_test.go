package whatsmeow

import (
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// The WhatsApp Business app marks messages it sends by itself (greeting / away) with a
// <biz auto_response="..."/> child (WA Web WASmaxOutMessagePublishBizAutoResponseMixin)
// and automated sends with <automated/>. Consumers use them to tell those apart from a
// message the owner typed.
func TestParseMessageInfoBizAutoResponse(t *testing.T) {
	cli := groupStatusTestClient()
	peer := types.NewJID("2348012345678", types.DefaultUserServer)
	mk := func(children ...waBinary.Node) *waBinary.Node {
		return &waBinary.Node{Tag: "message", Attrs: waBinary.Attrs{
			"from": peer, "id": "3EB0A1B2C3D4E5F6", "t": "1794039607", "type": "text",
		}, Content: children}
	}
	info, err := cli.parseMessageInfo(mk(waBinary.Node{Tag: "biz", Attrs: waBinary.Attrs{"auto_response": "greeting"}}))
	if err != nil {
		t.Fatal(err)
	}
	if info.BizAutoResponse != "greeting" || info.Automated {
		t.Errorf("biz auto_response: got %q automated=%v", info.BizAutoResponse, info.Automated)
	}
	info, err = cli.parseMessageInfo(mk(waBinary.Node{Tag: "automated"}))
	if err != nil {
		t.Fatal(err)
	}
	if !info.Automated || info.BizAutoResponse != "" {
		t.Errorf("automated: got %q automated=%v", info.BizAutoResponse, info.Automated)
	}
	info, err = cli.parseMessageInfo(mk())
	if err != nil {
		t.Fatal(err)
	}
	if info.Automated || info.BizAutoResponse != "" {
		t.Errorf("plain message flagged: %q automated=%v", info.BizAutoResponse, info.Automated)
	}
}
