package sqlstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"

	"go.mau.fi/util/dbutil"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

func TestPutManyLIDMappings_ReadsBeforeWriting(t *testing.T) {
	pair := func(lid, pn string) store.LIDMapping {
		return store.LIDMapping{LID: types.NewJID(lid, types.HiddenUserServer), PN: types.NewJID(pn, types.DefaultUserServer)}
	}
	for _, tc := range []struct {
		name       string
		in         []store.LIDMapping
		wantWrites []string // LIDs inserted, in order
	}{
		{"all stored", []store.LIDMapping{pair("1", "11"), pair("2", "22")}, nil},
		{"new pairs go out sorted", []store.LIDMapping{pair("9", "99"), pair("1", "11"), pair("3", "33")}, []string{"3", "9"}},
		{"stored LID with another PN", []store.LIDMapping{pair("1", "77")}, []string{"1"}},
		{"one PN on two LIDs keeps the given order", []store.LIDMapping{pair("9", "11"), pair("1", "11")}, []string{"9", "1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &recordingDB{cols: []string{"lid", "pn"}, rows: [][]driver.Value{{"1", "11"}, {"2", "22"}}}
			raw := sql.OpenDB(&recordingConnector{state: state})
			defer raw.Close()
			db, err := dbutil.NewWithDB(raw, "postgres")
			if err != nil {
				t.Fatal(err)
			}
			m := NewCachedLIDMap(db)
			if err = m.PutManyLIDMappings(context.Background(), tc.in); err != nil {
				t.Fatal(err)
			}
			var wrote []string
			for _, stmt := range state.execs {
				if stmt.query == putLIDMappingQuery {
					wrote = append(wrote, stmt.args[0].Value.(string))
				}
			}
			if len(wrote) != len(tc.wantWrites) {
				t.Fatalf("wrote %v, want %v", wrote, tc.wantWrites)
			}
			for i := range wrote {
				if wrote[i] != tc.wantWrites[i] {
					t.Fatalf("wrote %v, want %v", wrote, tc.wantWrites)
				}
			}
			if len(tc.wantWrites) == 0 && state.begins != 0 {
				t.Error("nothing to write, but a transaction was opened")
			}
		})
	}
}
