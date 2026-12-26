// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package sqlstore contains an SQL-backed implementation of the interfaces in the store package.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/util/exslices"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

type CachedLIDMap struct {
	db *dbutil.Database

	pnToLIDCache map[string]string
	lidToPNCache map[string]string
	cacheFilled  bool
	lidCacheLock sync.RWMutex
}

var _ store.LIDStore = (*CachedLIDMap)(nil)
var _ store.IdleCacheReleaser = (*CachedLIDMap)(nil)

func NewCachedLIDMap(db *dbutil.Database) *CachedLIDMap {
	return &CachedLIDMap{
		db: db,

		pnToLIDCache: make(map[string]string),
		lidToPNCache: make(map[string]string),
	}
}

const (
	deleteExistingLIDMappingQuery = `DELETE FROM whatsmeow_lid_map WHERE (lid<>$1 AND pn=$2)`
	// No conflict target: another writer may be inserting this same pair right now, and
	// the clash can show up on either unique column. Naming only lid turned the other
	// case into an error that rolled the whole batch back.
	putLIDMappingQuery     = `INSERT INTO whatsmeow_lid_map (lid, pn) VALUES ($1, $2) ON CONFLICT DO NOTHING`
	updateLIDMappingQuery  = `UPDATE whatsmeow_lid_map SET pn=$2 WHERE lid=$1 AND pn<>$2`
	getLIDForPNQuery       = `SELECT lid FROM whatsmeow_lid_map WHERE pn=$1`
	getPNForLIDQuery       = `SELECT pn FROM whatsmeow_lid_map WHERE lid=$1`
	getAllLIDMappingsQuery = `SELECT lid, pn FROM whatsmeow_lid_map`
)

var convertLIDRow = dbutil.ConvertRowFn[store.LIDMapping](func(rows dbutil.Scannable) (store.LIDMapping, error) {
	var lidUser, pnUser string
	err := rows.Scan(&lidUser, &pnUser)
	if err != nil {
		return store.LIDMapping{}, err
	}
	return store.LIDMapping{
		LID: types.JID{User: lidUser, Server: types.DefaultUserServer},
		PN:  types.JID{User: pnUser, Server: types.DefaultUserServer},
	}, nil
})

func (s *CachedLIDMap) FillCache(ctx context.Context) error {
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	res := convertLIDRow.NewRowIter(s.db.Query(ctx, getAllLIDMappingsQuery))
	err := s.scanManyLids(res, nil)
	s.cacheFilled = err == nil
	return err
}

// ReleaseCache drops the in-memory PN↔LID maps and returns how many mappings
// they held. It also clears cacheFilled: with it set, a miss would be read as
// "no mapping" instead of falling through to the database.
func (s *CachedLIDMap) ReleaseCache() int {
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	n := len(s.pnToLIDCache)
	s.pnToLIDCache = make(map[string]string)
	s.lidToPNCache = make(map[string]string)
	s.cacheFilled = false
	return n
}

func (s *CachedLIDMap) scanManyLids(res dbutil.RowIter[store.LIDMapping], fn func(lid, pn string)) error {
	return res.Iter(func(mapping store.LIDMapping) (bool, error) {
		s.pnToLIDCache[mapping.PN.User] = mapping.LID.User
		s.lidToPNCache[mapping.LID.User] = mapping.PN.User
		if fn != nil {
			fn(mapping.LID.User, mapping.PN.User)
		}
		return true, nil
	})
}

func (s *CachedLIDMap) getLIDMapping(ctx context.Context, source types.JID, targetServer, query string, sourceToTarget, targetToSource map[string]string) (types.JID, error) {
	s.lidCacheLock.RLock()
	targetUser, ok := sourceToTarget[source.User]
	cacheFilled := s.cacheFilled
	s.lidCacheLock.RUnlock()
	if ok || cacheFilled {
		if targetUser == "" {
			return types.JID{}, nil
		}
		return types.JID{User: targetUser, Device: source.Device, Server: targetServer}, nil
	}
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	err := s.db.QueryRow(ctx, query, source.User).Scan(&targetUser)
	if errors.Is(err, sql.ErrNoRows) {
		// continue with empty result
	} else if err != nil {
		return types.JID{}, err
	}
	sourceToTarget[source.User] = targetUser
	if targetUser != "" {
		targetToSource[targetUser] = source.User
		return types.JID{User: targetUser, Device: source.Device, Server: targetServer}, nil
	}
	return types.JID{}, nil
}

func (s *CachedLIDMap) GetLIDForPN(ctx context.Context, pn types.JID) (types.JID, error) {
	if pn.Server != types.DefaultUserServer {
		return types.JID{}, fmt.Errorf("invalid GetLIDForPN call with non-PN JID %s", pn)
	}
	return s.getLIDMapping(
		ctx, pn, types.HiddenUserServer, getLIDForPNQuery,
		s.pnToLIDCache, s.lidToPNCache,
	)
}

func (s *CachedLIDMap) GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error) {
	if lid.Server != types.HiddenUserServer {
		return types.JID{}, fmt.Errorf("invalid GetPNForLID call with non-LID JID %s", lid)
	}
	return s.getLIDMapping(
		ctx, lid, types.DefaultUserServer, getPNForLIDQuery,
		s.lidToPNCache, s.pnToLIDCache,
	)
}

func (s *CachedLIDMap) GetManyLIDsForPNs(ctx context.Context, pns []types.JID) (map[types.JID]types.JID, error) {
	if len(pns) == 0 {
		return nil, nil
	}

	result := make(map[types.JID]types.JID, len(pns))

	s.lidCacheLock.RLock()
	missingPNs := make([]string, 0, len(pns))
	missingPNDevices := make(map[string][]types.JID)
	for _, pn := range pns {
		if pn.Server != types.DefaultUserServer {
			continue
		}
		if lidUser, ok := s.pnToLIDCache[pn.User]; ok && lidUser != "" {
			result[pn] = types.JID{User: lidUser, Device: pn.Device, Server: types.HiddenUserServer}
		} else if !s.cacheFilled {
			missingPNs = append(missingPNs, pn.User)
			missingPNDevices[pn.User] = append(missingPNDevices[pn.User], pn)
		}
	}
	s.lidCacheLock.RUnlock()

	if len(missingPNs) == 0 {
		return result, nil
	}

	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()

	var res dbutil.RowIter[store.LIDMapping]
	if s.db.Dialect == dbutil.Postgres && PostgresArrayWrapper != nil {
		res = convertLIDRow.NewRowIter(s.db.Query(
			ctx,
			`SELECT lid, pn FROM whatsmeow_lid_map WHERE pn = ANY($1)`,
			PostgresArrayWrapper(missingPNs),
		))
	} else {
		placeholders := make([]string, len(missingPNs))
		for i := range missingPNs {
			placeholders[i] = fmt.Sprintf("$%d", i+1)
		}
		res = convertLIDRow.NewRowIter(s.db.Query(
			ctx,
			fmt.Sprintf(`SELECT lid, pn FROM whatsmeow_lid_map WHERE pn IN (%s)`, strings.Join(placeholders, ",")),
			exslices.CastToAny(missingPNs)...,
		))
	}
	err := s.scanManyLids(res, func(lid, pn string) {
		for _, dev := range missingPNDevices[pn] {
			lidDev := dev
			lidDev.Server = types.HiddenUserServer
			lidDev.User = lid
			result[dev] = lidDev
		}
	})
	return result, err
}

// GetManyPNsForLIDs is the batched inverse of GetManyLIDsForPNs: given a set of
// LID JIDs, it returns their phone-number JIDs. Mirrors GetManyLIDsForPNs exactly
// (cache-first via lidToPNCache, one `WHERE lid IN (...)` query for the misses),
// so callers that hold many LIDs (e.g. group-member resolution) avoid an N+1 of
// per-LID GetPNForLID lookups. Adapted from upstream whatsmeow #974 to our fork's
// convertLIDRow/scanManyLids row-iter pattern.
func (s *CachedLIDMap) GetManyPNsForLIDs(ctx context.Context, lids []types.JID) (map[types.JID]types.JID, error) {
	if len(lids) == 0 {
		return nil, nil
	}

	result := make(map[types.JID]types.JID, len(lids))

	s.lidCacheLock.RLock()
	missingLIDs := make([]string, 0, len(lids))
	missingLIDDevices := make(map[string][]types.JID)
	for _, lid := range lids {
		if lid.Server != types.HiddenUserServer {
			continue
		}
		if pnUser, ok := s.lidToPNCache[lid.User]; ok && pnUser != "" {
			result[lid] = types.JID{User: pnUser, Device: lid.Device, Server: types.DefaultUserServer}
		} else if !s.cacheFilled {
			missingLIDs = append(missingLIDs, lid.User)
			missingLIDDevices[lid.User] = append(missingLIDDevices[lid.User], lid)
		}
	}
	s.lidCacheLock.RUnlock()

	if len(missingLIDs) == 0 {
		return result, nil
	}

	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()

	var res dbutil.RowIter[store.LIDMapping]
	if s.db.Dialect == dbutil.Postgres && PostgresArrayWrapper != nil {
		res = convertLIDRow.NewRowIter(s.db.Query(
			ctx,
			`SELECT lid, pn FROM whatsmeow_lid_map WHERE lid = ANY($1)`,
			PostgresArrayWrapper(missingLIDs),
		))
	} else {
		placeholders := make([]string, len(missingLIDs))
		for i := range missingLIDs {
			placeholders[i] = fmt.Sprintf("$%d", i+1)
		}
		res = convertLIDRow.NewRowIter(s.db.Query(
			ctx,
			fmt.Sprintf(`SELECT lid, pn FROM whatsmeow_lid_map WHERE lid IN (%s)`, strings.Join(placeholders, ",")),
			exslices.CastToAny(missingLIDs)...,
		))
	}
	err := s.scanManyLids(res, func(lid, pn string) {
		for _, dev := range missingLIDDevices[lid] {
			pnDev := dev
			pnDev.Server = types.DefaultUserServer
			pnDev.User = pn
			result[dev] = pnDev.ToNonAD()
		}
	})
	return result, err
}

func (s *CachedLIDMap) PutLIDMapping(ctx context.Context, lid, pn types.JID) error {
	if lid.Server != types.HiddenUserServer || pn.Server != types.DefaultUserServer {
		return fmt.Errorf("invalid PutLIDMapping call %s/%s", lid, pn)
	}
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	cachedLID, ok := s.pnToLIDCache[pn.User]
	if ok && cachedLID == lid.User {
		return nil
	}
	missing, err := s.unlockedDropStoredMappings(ctx, []store.LIDMapping{{LID: lid, PN: pn}})
	if err != nil {
		return err
	} else if len(missing) == 0 {
		return nil
	}
	return s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		return s.unlockedPutLIDMapping(ctx, lid, pn)
	})
}

func (s *CachedLIDMap) PutManyLIDMappings(ctx context.Context, mappings []store.LIDMapping) error {
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	mappings = slices.DeleteFunc(mappings, func(mapping store.LIDMapping) bool {
		if mapping.LID.Server != types.HiddenUserServer || mapping.PN.Server != types.DefaultUserServer {
			zerolog.Ctx(ctx).Debug().
				Stringer("entry_lid", mapping.LID).
				Stringer("entry_pn", mapping.PN).
				Msg("Ignoring invalid entry in PutManyLIDMappings")
			return true
		}
		cachedLID, ok := s.pnToLIDCache[mapping.PN.User]
		if ok && cachedLID == mapping.LID.User {
			return true
		}
		return false
	})
	mappings = exslices.DeduplicateUnsortedOverwrite(mappings)
	if len(mappings) == 0 {
		return nil
	}
	// The cache is empty after a restart or an idle release, so most of what reaches
	// this point is already stored. Writing it again would change nothing but still lock
	// every row, and stores sharing this table then queue behind each other.
	mappings, err := s.unlockedDropStoredMappings(ctx, mappings)
	if err != nil {
		return err
	} else if len(mappings) == 0 {
		return nil
	}
	// Every writer locks rows in the same order, so two batches with the same new pairs
	// wait for each other instead of deadlocking. A batch that maps one PN to two LIDs
	// keeps its order, because there the last entry has to win.
	if !hasRepeatedPN(mappings) {
		slices.SortStableFunc(mappings, func(a, b store.LIDMapping) int {
			return strings.Compare(a.LID.User, b.LID.User)
		})
	}
	return s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, mapping := range mappings {
			err := s.unlockedPutLIDMapping(ctx, mapping.LID, mapping.PN)
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func hasRepeatedPN(mappings []store.LIDMapping) bool {
	seen := make(map[string]struct{}, len(mappings))
	for _, mapping := range mappings {
		if _, ok := seen[mapping.PN.User]; ok {
			return true
		}
		seen[mapping.PN.User] = struct{}{}
	}
	return false
}

var errLIDMappingLost = errors.New("another writer mapped this phone number to a different LID at the same time")

// lidMappingReadBatch bounds the placeholders in one read when there's no array wrapper.
const lidMappingReadBatch = 500

// unlockedDropStoredMappings returns the mappings the database doesn't already hold as
// given, and caches the ones it does. Both columns are unique, so a row with the same
// LID and PN proves that neither side is mapped to anything else.
func (s *CachedLIDMap) unlockedDropStoredMappings(ctx context.Context, mappings []store.LIDMapping) ([]store.LIDMapping, error) {
	stored := make(map[string]string, len(mappings))
	collect := func(mapping store.LIDMapping) (bool, error) {
		stored[mapping.LID.User] = mapping.PN.User
		return true, nil
	}
	lids := make([]string, len(mappings))
	for i, mapping := range mappings {
		lids[i] = mapping.LID.User
	}
	if s.db.Dialect == dbutil.Postgres && PostgresArrayWrapper != nil {
		err := convertLIDRow.NewRowIter(s.db.Query(
			ctx,
			`SELECT lid, pn FROM whatsmeow_lid_map WHERE lid = ANY($1)`,
			PostgresArrayWrapper(lids),
		)).Iter(collect)
		if err != nil {
			return nil, fmt.Errorf("failed to read stored LID mappings: %w", err)
		}
	} else {
		for chunk := range slices.Chunk(lids, lidMappingReadBatch) {
			placeholders := make([]string, len(chunk))
			for i := range chunk {
				placeholders[i] = fmt.Sprintf("$%d", i+1)
			}
			err := convertLIDRow.NewRowIter(s.db.Query(
				ctx,
				fmt.Sprintf(`SELECT lid, pn FROM whatsmeow_lid_map WHERE lid IN (%s)`, strings.Join(placeholders, ",")),
				exslices.CastToAny(chunk)...,
			)).Iter(collect)
			if err != nil {
				return nil, fmt.Errorf("failed to read stored LID mappings: %w", err)
			}
		}
	}
	// A LID or PN named twice with different partners is left to the write path whole, so
	// that the last entry wins exactly as it did when every pair was written.
	lidCount := make(map[string]int, len(mappings))
	pnCount := make(map[string]int, len(mappings))
	for _, mapping := range mappings {
		lidCount[mapping.LID.User]++
		pnCount[mapping.PN.User]++
	}
	return slices.DeleteFunc(mappings, func(mapping store.LIDMapping) bool {
		lid, pn := mapping.LID.User, mapping.PN.User
		if stored[lid] != pn || lidCount[lid] > 1 || pnCount[pn] > 1 {
			return false
		}
		s.unlockedCachePair(lid, pn)
		return true
	}), nil
}

// unlockedCachePair caches a pair and drops what either side was mapped to before, so a
// number that moved can't still resolve to its old LID.
func (s *CachedLIDMap) unlockedCachePair(lid, pn string) {
	oldLID := s.pnToLIDCache[pn]
	oldPN := s.lidToPNCache[lid]
	s.pnToLIDCache[pn] = lid
	s.lidToPNCache[lid] = pn
	if oldPN != "" && oldPN != pn && s.pnToLIDCache[oldPN] == lid {
		delete(s.pnToLIDCache, oldPN)
	}
	if oldLID != "" && oldLID != lid && s.lidToPNCache[oldLID] == pn {
		delete(s.lidToPNCache, oldLID)
	}
}

func (s *CachedLIDMap) unlockedPutLIDMapping(ctx context.Context, lid, pn types.JID) error {
	if lid.Server != types.HiddenUserServer || pn.Server != types.DefaultUserServer {
		return fmt.Errorf("invalid PutLIDMapping call %s/%s", lid, pn)
	}
	_, err := s.db.Exec(ctx, deleteExistingLIDMappingQuery, lid.User, pn.User)
	if err != nil {
		return err
	}
	res, err := s.db.Exec(ctx, putLIDMappingQuery, lid.User, pn.User)
	if err != nil {
		return err
	}
	if inserted, err := res.RowsAffected(); err != nil {
		return err
	} else if inserted == 0 {
		if _, err = s.db.Exec(ctx, updateLIDMappingQuery, lid.User, pn.User); err != nil {
			return err
		}
		// Another writer may have given this number to a different LID since the DELETE.
		// Then neither statement did anything, and caching our pair would hide theirs.
		var storedPN string
		err = s.db.QueryRow(ctx, getPNForLIDQuery, lid.User).Scan(&storedPN)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		} else if storedPN != pn.User {
			return errLIDMappingLost
		}
	}
	s.unlockedCachePair(lid.User, pn.User)
	return nil
}
