package whitewater

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	SchemaStoreDomain = "whitewater"
	SchemaStoreName   = "whitewater.schema.registry"
)

type SchemaTarget string

const (
	SchemaTargetKey     SchemaTarget = "key"
	SchemaTargetMessage SchemaTarget = "message"
)

type SchemaType string

const (
	SchemaTypeJSON     SchemaType = "JSON"
	SchemaTypeAvro     SchemaType = "AVRO"
	SchemaTypeProtobuf SchemaType = "PROTOBUF"
)

type SchemaCompatibility string

const (
	SchemaCompatNone               SchemaCompatibility = "NONE"
	SchemaCompatBackward           SchemaCompatibility = "BACKWARD"
	SchemaCompatBackwardTransitive SchemaCompatibility = "BACKWARD_TRANSITIVE"
	SchemaCompatForward            SchemaCompatibility = "FORWARD"
	SchemaCompatForwardTransitive  SchemaCompatibility = "FORWARD_TRANSITIVE"
	SchemaCompatFull               SchemaCompatibility = "FULL"
	SchemaCompatFullTransitive     SchemaCompatibility = "FULL_TRANSITIVE"
)

type SchemaVersion struct {
	Version     int        `json:"version"`
	Type        SchemaType `json:"type"`
	Definition  string     `json:"definition"`
	CreatedAtNs int64      `json:"created_at_ns"`
}

type SchemaEntry struct {
	Key           string              `json:"key"`
	Resource      string              `json:"resource"`
	Target        SchemaTarget        `json:"target"`
	Type          SchemaType          `json:"type"`
	Compatibility SchemaCompatibility `json:"compatibility"`
	Version       int                 `json:"version"`
	Definition    string              `json:"definition"`
	UpdatedAtNs   int64               `json:"updated_at_ns"`
	Versions      []SchemaVersion     `json:"versions"`
	ReadOnly      bool                `json:"read_only"`
	SourceKey     string              `json:"source_key,omitempty"`
	SourceCluster string              `json:"source_cluster,omitempty"`
	LinkedTargets []string            `json:"linked_targets,omitempty"`
}

type SchemaCompatibilityResult struct {
	Compatible bool     `json:"compatible"`
	Messages   []string `json:"messages"`
}

func IsReservedSchemaStoreName(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case SchemaStoreName, "schema.registry", "schema-registry", "whitewater.schema-registry":
		return true
	default:
		return false
	}
}

func ComposeRegistryKey(resource string, target SchemaTarget) (string, error) {
	parts := strings.SplitN(strings.TrimSpace(resource), "|", 2)
	res, err := dottedName(strings.TrimSpace(parts[0]))
	if err != nil {
		return "", err
	}
	t := strings.ToLower(strings.TrimSpace(string(target)))
	if t == "key" || t == "k" {
		return res + "|key", nil
	}
	return res + "|message", nil
}

const DefaultSchemaCacheTTL = 5 * time.Minute

type cachedSchemaSlot struct {
	found     bool
	entry     SchemaEntry
	validate  func([]byte) []string
	expiresAt time.Time
}

type SchemaRegistry struct {
	transport    *transport
	mu           sync.Mutex
	slotCache    map[string]cachedSchemaSlot
	writerFeeds  map[string]string
	cacheTTL     time.Duration
	lookupCount  int64
	storeEnsured bool
}

func newSchemaRegistry(t *transport) *SchemaRegistry {
	return &SchemaRegistry{
		transport:   t,
		slotCache:   make(map[string]cachedSchemaSlot),
		writerFeeds: make(map[string]string),
		cacheTTL:    DefaultSchemaCacheTTL,
	}
}

func (sr *SchemaRegistry) SetCacheTTL(d time.Duration) *SchemaRegistry {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	if d < 0 {
		d = 0
	}
	sr.cacheTTL = d
	capExp := time.Now().Add(d)
	for k, v := range sr.slotCache {
		if v.found && v.expiresAt.After(capExp) {
			v.expiresAt = capExp
			sr.slotCache[k] = v
		}
	}
	return sr
}

func (sr *SchemaRegistry) LookupCount() int64 {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	return sr.lookupCount
}

func (sr *SchemaRegistry) registerWriterFeed(writer, feed string) {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	if writer != "" && feed != "" {
		sr.writerFeeds[writer] = feed
	}
}

func (sr *SchemaRegistry) feedForWriter(writer string) string {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	return sr.writerFeeds[writer]
}

func (sr *SchemaRegistry) RefreshCache() {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	sr.slotCache = make(map[string]cachedSchemaSlot)
}

func (sr *SchemaRegistry) ValidateResourceWrite(
	ctx context.Context, resource string, keyBytes, messageBytes []byte,
) error {
	if strings.TrimSpace(resource) == "" || IsReservedSchemaStoreName(resource) {
		return nil
	}
	norm := strings.TrimSpace(strings.SplitN(resource, "|", 2)[0])
	var violations []string
	if keySlot, err := sr.resolveSlot(ctx, norm, SchemaTargetKey); err != nil {
		return err
	} else if keySlot.found && len(keyBytes) > 0 {
		for _, msg := range keySlot.validate(keyBytes) {
			violations = append(violations, fmt.Sprintf("%s|key (%s): %s", norm, keySlot.entry.Type, msg))
		}
	}
	if msgSlot, err := sr.resolveSlot(ctx, norm, SchemaTargetMessage); err != nil {
		return err
	} else if msgSlot.found {
		for _, msg := range msgSlot.validate(messageBytes) {
			violations = append(violations, fmt.Sprintf("%s|message (%s): %s", norm, msgSlot.entry.Type, msg))
		}
	}
	if len(violations) > 0 {
		return errorOf(KindSchemaValidation, 422, "schema.validation_failed",
			fmt.Sprintf("Schema validation failed for %s: %s", norm, strings.Join(violations, "; ")))
	}
	return nil
}

func (sr *SchemaRegistry) resolveSlot(
	ctx context.Context, resource string, target SchemaTarget,
) (cachedSchemaSlot, error) {
	regKey, err := ComposeRegistryKey(resource, target)
	if err != nil {
		return cachedSchemaSlot{}, err
	}
	now := time.Now()
	sr.mu.Lock()
	if cached, ok := sr.slotCache[regKey]; ok {
		if !cached.found || now.Before(cached.expiresAt) {
			sr.mu.Unlock()
			return cached, nil
		}
	}
	ttl := sr.cacheTTL
	sr.mu.Unlock()
	entry, err := sr.lookupDirect(ctx, resource, target)
	if err != nil {
		return cachedSchemaSlot{}, err
	}
	var slot cachedSchemaSlot
	if entry != nil {
		slot = cachedSchemaSlot{
			found:     true,
			entry:     *entry,
			validate:  compileSchemaValidator(entry.Type, entry.Definition),
			expiresAt: now.Add(ttl),
		}
	}
	sr.mu.Lock()
	sr.slotCache[regKey] = slot
	sr.mu.Unlock()
	return slot, nil
}

func (sr *SchemaRegistry) GetSchema(
	ctx context.Context, resource string, target SchemaTarget,
) (*SchemaEntry, error) {
	return sr.lookupDirect(ctx, resource, target)
}

func (sr *SchemaRegistry) lookupDirect(
	ctx context.Context, resource string, target SchemaTarget,
) (*SchemaEntry, error) {
	regKey, err := ComposeRegistryKey(resource, target)
	if err != nil {
		return nil, err
	}
	sr.mu.Lock()
	sr.lookupCount++
	sr.mu.Unlock()
	raw, err := sr.transport.post(ctx, "/v1/state-stores/lookup", map[string]any{
		"store":      SchemaStoreName,
		"key_base64": base64.StdEncoding.EncodeToString([]byte(regKey)),
		"strict":     false,
	})
	if err != nil {
		if IsRefused(err) || IsUnavailable(err) {
			msg := strings.ToLower(err.Error())
			if strings.Contains(msg, "does not exist") || strings.Contains(msg, "not found") || strings.Contains(msg, "no mutation-journal") {
				return nil, nil
			}
		}
		return nil, err
	}
	body, err := decodeBody(raw)
	if err != nil {
		return nil, err
	}
	found, _ := body["found"].(bool)
	payloadB64 := stringField(body, "payload_base64")
	if !found || payloadB64 == "" {
		return nil, nil
	}
	decoded, err := base64.StdEncoding.DecodeString(payloadB64)
	if err != nil {
		return nil, err
	}
	entry := parseSchemaEntryWire(regKey, decoded)
	if strings.TrimSpace(entry.Definition) == "" {
		return nil, nil
	}
	return &entry, nil
}

func (sr *SchemaRegistry) CheckCompatibility(
	ctx context.Context, resource, definition string, target SchemaTarget, stype SchemaType,
) (SchemaCompatibilityResult, error) {
	existing, err := sr.lookupDirect(ctx, resource, target)
	if err != nil {
		return SchemaCompatibilityResult{}, err
	}
	if existing == nil {
		errs := validateSchemaDefinition(stype, definition)
		return SchemaCompatibilityResult{Compatible: len(errs) == 0, Messages: errs}, nil
	}
	return evaluateSchemaCompatibility(stype, definition, existing.Versions, existing.Compatibility), nil
}

func (sr *SchemaRegistry) UpdateSchema(
	ctx context.Context,
	resource, definition string,
	target SchemaTarget,
	stype SchemaType,
	compat ...SchemaCompatibility,
) (SchemaEntry, error) {
	if IsReservedSchemaStoreName(resource) {
		return SchemaEntry{}, fmt.Errorf("%s is an internal system store", SchemaStoreName)
	}
	regKey, err := ComposeRegistryKey(resource, target)
	if err != nil {
		return SchemaEntry{}, err
	}
	normRes := strings.SplitN(regKey, "|", 2)[0]
	if errs := validateSchemaDefinition(stype, definition); len(errs) > 0 {
		return SchemaEntry{}, errorOf(KindSchemaValidation, 422, "schema.validation_failed",
			fmt.Sprintf("Invalid %s schema definition: %s", stype, strings.Join(errs, "; ")))
	}
	if err := sr.ensureStoreExists(ctx); err != nil {
		return SchemaEntry{}, err
	}
	existing, err := sr.lookupDirect(ctx, normRes, target)
	if err != nil {
		return SchemaEntry{}, err
	}
	if existing != nil && existing.ReadOnly {
		return SchemaEntry{}, errorOf(KindSchemaValidation, 422, "schema.validation_failed",
			fmt.Sprintf("%s is a read-only linked schema (source: %s) — update the source schema instead", regKey, existing.SourceKey))
	}
	nowNs := time.Now().UnixNano()
	mode := SchemaCompatBackward
	if len(compat) > 0 && compat[0] != "" {
		mode = compat[0]
	} else if existing != nil {
		mode = existing.Compatibility
	}
	var nextEntry SchemaEntry
	if existing == nil {
		v1 := SchemaVersion{Version: 1, Type: stype, Definition: definition, CreatedAtNs: nowNs}
		nextEntry = SchemaEntry{
			Key: regKey, Resource: normRes, Target: target, Type: stype,
			Compatibility: mode, Version: 1, Definition: definition,
			UpdatedAtNs: nowNs, Versions: []SchemaVersion{v1},
		}
	} else if existing.Type == stype && strings.TrimSpace(existing.Definition) == strings.TrimSpace(definition) {
		nextEntry = *existing
		nextEntry.Compatibility = mode
		nextEntry.UpdatedAtNs = nowNs
	} else {
		check := evaluateSchemaCompatibility(stype, definition, existing.Versions, mode)
		if !check.Compatible {
			return SchemaEntry{}, errorOf(KindSchemaValidation, 422, "schema.validation_failed",
				fmt.Sprintf("Incompatible schema evolution for %s (%s): %s", regKey, mode, strings.Join(check.Messages, "; ")))
		}
		nextV := existing.Version + 1
		versions := append([]SchemaVersion(nil), existing.Versions...)
		versions = append(versions, SchemaVersion{Version: nextV, Type: stype, Definition: definition, CreatedAtNs: nowNs})
		nextEntry = SchemaEntry{
			Key: regKey, Resource: normRes, Target: target, Type: stype,
			Compatibility: mode, Version: nextV, Definition: definition,
			UpdatedAtNs: nowNs, Versions: versions,
			LinkedTargets: existing.LinkedTargets,
		}
	}
	if err := sr.putEntry(ctx, regKey, nextEntry); err != nil {
		return SchemaEntry{}, err
	}
	valFn := compileSchemaValidator(nextEntry.Type, nextEntry.Definition)
	sr.mu.Lock()
	sr.slotCache[regKey] = cachedSchemaSlot{
		found:     true,
		entry:     nextEntry,
		validate:  valFn,
		expiresAt: time.Now().Add(sr.cacheTTL),
	}
	sr.mu.Unlock()
	for _, lk := range nextEntry.LinkedTargets {
		parts := strings.SplitN(lk, "|", 2)
		lt := SchemaTargetMessage
		if len(parts) > 1 && parts[1] == "key" {
			lt = SchemaTargetKey
		}
		copyEntry := nextEntry
		copyEntry.Key = lk
		copyEntry.Resource = parts[0]
		copyEntry.Target = lt
		copyEntry.ReadOnly = true
		copyEntry.SourceKey = nextEntry.Key
		copyEntry.SourceCluster = ""
		copyEntry.LinkedTargets = nil
		_ = sr.putEntry(ctx, lk, copyEntry)
		sr.mu.Lock()
		sr.slotCache[lk] = cachedSchemaSlot{
			found:     true,
			entry:     copyEntry,
			validate:  valFn,
			expiresAt: time.Now().Add(sr.cacheTTL),
		}
		sr.mu.Unlock()
	}
	return nextEntry, nil
}

func (sr *SchemaRegistry) UpdateCompatibility(
	ctx context.Context, resource string, target SchemaTarget, compat SchemaCompatibility,
) (SchemaEntry, error) {
	regKey, err := ComposeRegistryKey(resource, target)
	if err != nil {
		return SchemaEntry{}, err
	}
	existing, err := sr.lookupDirect(ctx, resource, target)
	if err != nil {
		return SchemaEntry{}, err
	}
	if existing == nil {
		return SchemaEntry{}, errorOf(KindRefused, 404, "schema.not_found", "Schema not found for "+regKey)
	}
	updated := *existing
	updated.Compatibility = compat
	updated.UpdatedAtNs = time.Now().UnixNano()
	if err := sr.putEntry(ctx, regKey, updated); err != nil {
		return SchemaEntry{}, err
	}
	sr.mu.Lock()
	sr.slotCache[regKey] = cachedSchemaSlot{
		found:     true,
		entry:     updated,
		validate:  compileSchemaValidator(updated.Type, updated.Definition),
		expiresAt: time.Now().Add(sr.cacheTTL),
	}
	sr.mu.Unlock()
	return updated, nil
}

func (sr *SchemaRegistry) LinkSchema(
	ctx context.Context,
	sourceResource string,
	sourceTarget SchemaTarget,
	linkedResource string,
	linkedTarget SchemaTarget,
) (SchemaEntry, error) {
	if IsReservedSchemaStoreName(linkedResource) {
		return SchemaEntry{}, fmt.Errorf("%s is an internal system store", SchemaStoreName)
	}
	sourceKey, err := ComposeRegistryKey(sourceResource, sourceTarget)
	if err != nil {
		return SchemaEntry{}, err
	}
	linkedKey, err := ComposeRegistryKey(linkedResource, linkedTarget)
	if err != nil {
		return SchemaEntry{}, err
	}
	owner, err := sr.lookupDirect(ctx, sourceResource, sourceTarget)
	if err != nil {
		return SchemaEntry{}, err
	}
	if owner == nil {
		return SchemaEntry{}, errorOf(KindRefused, 404, "schema.not_found", "Source schema not found: "+sourceKey)
	}
	if owner.ReadOnly {
		return SchemaEntry{}, errorOf(KindSchemaValidation, 422, "schema.validation_failed", sourceKey+" is itself a read-only linked schema")
	}
	if err := sr.ensureStoreExists(ctx); err != nil {
		return SchemaEntry{}, err
	}
	hasLink := false
	for _, lk := range owner.LinkedTargets {
		if lk == linkedKey {
			hasLink = true
			break
		}
	}
	updatedOwner := *owner
	if !hasLink {
		updatedOwner.LinkedTargets = append(append([]string(nil), owner.LinkedTargets...), linkedKey)
	}
	updatedOwner.UpdatedAtNs = time.Now().UnixNano()
	if err := sr.putEntry(ctx, sourceKey, updatedOwner); err != nil {
		return SchemaEntry{}, err
	}
	valFn := compileSchemaValidator(updatedOwner.Type, updatedOwner.Definition)
	copyEntry := updatedOwner
	copyEntry.Key = linkedKey
	copyEntry.Resource = strings.SplitN(linkedKey, "|", 2)[0]
	copyEntry.Target = linkedTarget
	copyEntry.ReadOnly = true
	copyEntry.SourceKey = sourceKey
	copyEntry.SourceCluster = ""
	copyEntry.LinkedTargets = nil
	if err := sr.putEntry(ctx, linkedKey, copyEntry); err != nil {
		return SchemaEntry{}, err
	}
	sr.mu.Lock()
	sr.slotCache[sourceKey] = cachedSchemaSlot{found: true, entry: updatedOwner, validate: valFn, expiresAt: time.Now().Add(sr.cacheTTL)}
	sr.slotCache[linkedKey] = cachedSchemaSlot{found: true, entry: copyEntry, validate: valFn, expiresAt: time.Now().Add(sr.cacheTTL)}
	sr.mu.Unlock()
	return copyEntry, nil
}

func (sr *SchemaRegistry) ReplicateEntry(
	ctx context.Context, sourceEntry SchemaEntry, sourceCluster string,
) (SchemaEntry, error) {
	if err := sr.ensureStoreExists(ctx); err != nil {
		return SchemaEntry{}, err
	}
	replica := sourceEntry
	replica.UpdatedAtNs = time.Now().UnixNano()
	replica.ReadOnly = true
	if replica.SourceKey == "" {
		replica.SourceKey = sourceEntry.Key
	}
	replica.SourceCluster = sourceCluster
	replica.LinkedTargets = nil
	if err := sr.putEntry(ctx, replica.Key, replica); err != nil {
		return SchemaEntry{}, err
	}
	valFn := compileSchemaValidator(replica.Type, replica.Definition)
	sr.mu.Lock()
	sr.slotCache[replica.Key] = cachedSchemaSlot{found: true, entry: replica, validate: valFn, expiresAt: time.Now().Add(sr.cacheTTL)}
	sr.mu.Unlock()
	return replica, nil
}

func (sr *SchemaRegistry) RemoveSchema(
	ctx context.Context, resource string, target SchemaTarget,
) (bool, error) {
	regKey, err := ComposeRegistryKey(resource, target)
	if err != nil {
		return false, err
	}
	existing, err := sr.lookupDirect(ctx, resource, target)
	if err != nil || existing == nil {
		sr.mu.Lock()
		delete(sr.slotCache, regKey)
		sr.mu.Unlock()
		return false, err
	}
	if err := sr.ensureStoreExists(ctx); err != nil {
		return false, err
	}
	_, err = sr.transport.post(ctx, "/v1/state-stores/mutate", map[string]any{
		"store":       SchemaStoreName,
		"mutation_id": newUUID(),
		"op": map[string]any{
			"kind":       "delete_row",
			"key_base64": base64.StdEncoding.EncodeToString([]byte(regKey)),
		},
	})
	sr.mu.Lock()
	delete(sr.slotCache, regKey)
	sr.mu.Unlock()
	return err == nil, err
}

func (sr *SchemaRegistry) ListSchemas(ctx context.Context) ([]SchemaEntry, error) {
	var out []SchemaEntry
	var afterKeyB64 string
	for {
		body := map[string]any{"store": SchemaStoreName, "limit": 256}
		if afterKeyB64 != "" {
			body["after_key_base64"] = afterKeyB64
		}
		raw, err := sr.transport.post(ctx, "/v1/state-stores/iterate", body)
		if err != nil {
			if IsRefused(err) || IsUnavailable(err) {
				msg := strings.ToLower(err.Error())
				if strings.Contains(msg, "does not exist") || strings.Contains(msg, "not found") || strings.Contains(msg, "no mutation-journal") {
					return nil, nil
				}
			}
			return nil, err
		}
		decoded, err := decodeBody(raw)
		if err != nil {
			return nil, err
		}
		rows, _ := decoded["rows"].([]any)
		if len(rows) == 0 {
			break
		}
		for _, item := range rows {
			row, ok := item.(map[string]any)
			if !ok {
				continue
			}
			kBytes, _ := base64.StdEncoding.DecodeString(stringField(row, "key_base64"))
			pBytes, _ := base64.StdEncoding.DecodeString(stringField(row, "payload_base64"))
			if len(kBytes) > 0 && len(pBytes) > 0 {
				out = append(out, parseSchemaEntryWire(string(kBytes), pBytes))
			}
		}
		next := stringField(decoded, "next_after_key_base64")
		if next == "" {
			break
		}
		afterKeyB64 = next
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (sr *SchemaRegistry) putEntry(ctx context.Context, regKey string, entry SchemaEntry) error {
	payload, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	_, err = sr.transport.post(ctx, "/v1/state-stores/mutate", map[string]any{
		"store":       SchemaStoreName,
		"mutation_id": newUUID(),
		"op": map[string]any{
			"kind":           "put_row",
			"key_base64":     base64.StdEncoding.EncodeToString([]byte(regKey)),
			"payload_base64": base64.StdEncoding.EncodeToString(payload),
		},
	})
	return err
}

func (sr *SchemaRegistry) ensureStoreExists(ctx context.Context) error {
	sr.mu.Lock()
	if sr.storeEnsured {
		sr.mu.Unlock()
		return nil
	}
	sr.mu.Unlock()
	_, err := sr.transport.post(ctx, "/v1/admin/commands", map[string]any{
		"request_id": newUUID(),
		"commands":   []map[string]any{{"command": "create_domain", "name": SchemaStoreDomain}},
	})
	if err != nil && !strings.Contains(strings.ToLower(err.Error()), "exist") {
		return err
	}
	_, err = sr.transport.post(ctx, "/v1/admin/commands", map[string]any{
		"request_id": newUUID(),
		"commands": []map[string]any{{
			"command":    "define_state_store",
			"name":       SchemaStoreName,
			"source":     map[string]any{"kind": "manual"},
			"named_keys": []any{},
		}},
	})
	if err != nil && !strings.Contains(strings.ToLower(err.Error()), "exist") {
		return err
	}
	sr.mu.Lock()
	sr.storeEnsured = true
	sr.mu.Unlock()
	return nil
}

func parseSchemaEntryWire(fallbackKey string, raw []byte) SchemaEntry {
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	key := stringField(m, "key")
	if key == "" {
		key = fallbackKey
	}
	parts := strings.SplitN(key, "|", 2)
	res := stringField(m, "resource")
	if res == "" {
		res = parts[0]
	}
	targetStr := stringField(m, "target")
	if targetStr == "" && len(parts) > 1 {
		targetStr = parts[1]
	}
	target := SchemaTargetMessage
	if strings.EqualFold(targetStr, "key") {
		target = SchemaTargetKey
	}
	stype := SchemaType(strings.ToUpper(stringField(m, "type")))
	if stype == "" {
		stype = SchemaTypeJSON
	}
	compat := SchemaCompatibility(strings.ToUpper(stringField(m, "compatibility")))
	if compat == "" {
		compat = SchemaCompatBackward
	}
	ver := int(intField(m, "version"))
	if ver < 1 {
		ver = 1
	}
	def := stringField(m, "definition")
	var versions []SchemaVersion
	if arr, ok := m["versions"].([]any); ok {
		for _, it := range arr {
			if vm, ok := it.(map[string]any); ok {
				vv := int(intField(vm, "version"))
				if vv < 1 {
					vv = 1
				}
				vt := SchemaType(strings.ToUpper(stringField(vm, "type")))
				if vt == "" {
					vt = stype
				}
				versions = append(versions, SchemaVersion{
					Version:    vv,
					Type:       vt,
					Definition: stringField(vm, "definition"),
				})
			}
		}
	}
	if len(versions) == 0 {
		versions = []SchemaVersion{{Version: ver, Type: stype, Definition: def}}
	}
	readOnly, _ := m["read_only"].(bool)
	sourceKey := stringField(m, "source_key")
	sourceCluster := stringField(m, "source_cluster")
	var linkedTargets []string
	if ltArr, ok := m["linked_targets"].([]any); ok {
		for _, lt := range ltArr {
			if s, ok := lt.(string); ok && s != "" {
				linkedTargets = append(linkedTargets, s)
			}
		}
	}
	composed, _ := ComposeRegistryKey(res, target)
	return SchemaEntry{
		Key:           composed,
		Resource:      res,
		Target:        target,
		Type:          stype,
		Compatibility: compat,
		Version:       ver,
		Definition:    def,
		Versions:      versions,
		ReadOnly:      readOnly,
		SourceKey:     sourceKey,
		SourceCluster: sourceCluster,
		LinkedTargets: linkedTargets,
	}
}

var (
	protoSyntaxRe = regexp.MustCompile(`syntax\s*=\s*['"]proto[23]['"]\s*;`)
	protoBlockRe  = regexp.MustCompile(`\b(message|enum)\s+[A-Za-z_]\w*`)
	protoFieldRe  = regexp.MustCompile(`^(?:optional|required|repeated)?\s*([A-Za-z_][\w.]*)\s+([A-Za-z_]\w*)\s*=\s*(\d+)`)
)

func validateSchemaDefinition(stype SchemaType, definition string) []string {
	if strings.TrimSpace(definition) == "" {
		return []string{fmt.Sprintf("%s schema definition must not be empty", stype)}
	}
	if stype == SchemaTypeProtobuf {
		var issues []string
		if !protoSyntaxRe.MatchString(definition) {
			issues = append(issues, `missing syntax declaration, e.g. syntax = "proto3";`)
		}
		if !protoBlockRe.MatchString(definition) {
			issues = append(issues, "schema defines no 'message' or 'enum'")
		}
		return issues
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(definition), &obj); err != nil {
		return []string{"Invalid JSON in schema definition: " + err.Error()}
	}
	return nil
}

func compileSchemaValidator(stype SchemaType, definition string) func([]byte) []string {
	if stype == SchemaTypeProtobuf {
		fields := make(map[string]string)
		for _, line := range strings.Split(definition, "\n") {
			if m := protoFieldRe.FindStringSubmatch(strings.TrimSpace(line)); len(m) == 4 {
				fields[m[2]] = m[1]
			}
		}
		return func(payload []byte) []string {
			if len(payload) == 0 {
				return []string{"Protobuf payload is empty"}
			}
			text := strings.TrimSpace(string(payload))
			if !strings.HasPrefix(text, "{") {
				return nil
			}
			var obj map[string]any
			if err := json.Unmarshal(payload, &obj); err != nil {
				return []string{"Invalid JSON for Protobuf payload"}
			}
			var issues []string
			for k, v := range obj {
				ft, ok := fields[k]
				if !ok {
					issues = append(issues, fmt.Sprintf("unknown field '%s'", k))
					continue
				}
				if v == nil {
					continue
				}
				if strings.Contains(ft, "int") {
					if _, ok := v.(float64); !ok {
						issues = append(issues, fmt.Sprintf("$.%s: expected integer for %s", k, ft))
					}
				} else if ft == "string" {
					if _, ok := v.(string); !ok {
						issues = append(issues, fmt.Sprintf("$.%s: expected string", k))
					}
				}
			}
			return issues
		}
	}
	var schema map[string]any
	_ = json.Unmarshal([]byte(definition), &schema)
	return func(payload []byte) []string {
		if len(payload) == 0 {
			return []string{"Payload is empty"}
		}
		var val any
		if err := json.Unmarshal(payload, &val); err != nil {
			if t, _ := schema["type"].(string); t == "string" {
				val = string(payload)
			} else {
				return []string{"Payload is not valid JSON"}
			}
		}
		var issues []string
		if pat, ok := schema["pattern"].(string); ok {
			if s, ok := val.(string); ok {
				if re, err := regexp.Compile(pat); err == nil && !re.MatchString(s) {
					issues = append(issues, fmt.Sprintf("$: string does not match pattern '%s'", pat))
				}
			}
		}
		if obj, ok := val.(map[string]any); ok {
			if fields, ok := schema["fields"].([]any); ok {
				declared := make(map[string]bool)
				for _, item := range fields {
					fm, ok := item.(map[string]any)
					if !ok {
						continue
					}
					fname := stringField(fm, "name")
					declared[fname] = true
					_, hasDefault := fm["default"]
					valField, exists := obj[fname]
					if !exists {
						if !hasDefault {
							issues = append(issues, fmt.Sprintf("$: missing required Avro field '%s'", fname))
						}
					} else if ftype, ok := fm["type"].(string); ok {
						if ftype == "int" || ftype == "long" {
							if _, isNum := valField.(float64); !isNum {
								issues = append(issues, fmt.Sprintf("$.%s: expected integer for %s", fname, ftype))
							}
						} else if ftype == "string" {
							if _, isStr := valField.(string); !isStr {
								issues = append(issues, fmt.Sprintf("$.%s: expected string", fname))
							}
						}
					}
				}
				for k := range obj {
					if !declared[k] {
						issues = append(issues, fmt.Sprintf("$: undeclared Avro field '%s'", k))
					}
				}
			}
			if reqs, ok := schema["required"].([]any); ok {
				for _, r := range reqs {
					if rf, ok := r.(string); ok {
						if _, exists := obj[rf]; !exists {
							issues = append(issues, fmt.Sprintf("$: missing required field '%s'", rf))
						}
					}
				}
			}
			if props, ok := schema["properties"].(map[string]any); ok {
				for k, ps := range props {
					if v, exists := obj[k]; exists {
						if pm, ok := ps.(map[string]any); ok {
							if min, ok := pm["minimum"].(float64); ok {
								if num, ok := v.(float64); ok && num < min {
									issues = append(issues, fmt.Sprintf("$.%s: value %v < minimum %v", k, num, min))
								}
							}
						}
					}
				}
			}
		}
		return issues
	}
}

func evaluateSchemaCompatibility(
	candidateType SchemaType,
	candidateDef string,
	targetVersions []SchemaVersion,
	mode SchemaCompatibility,
) SchemaCompatibilityResult {
	if errs := validateSchemaDefinition(candidateType, candidateDef); len(errs) > 0 {
		return SchemaCompatibilityResult{Compatible: false, Messages: errs}
	}
	if mode == SchemaCompatNone || len(targetVersions) == 0 {
		return SchemaCompatibilityResult{Compatible: true}
	}
	last := targetVersions[len(targetVersions)-1]
	if last.Type != candidateType {
		return SchemaCompatibilityResult{
			Compatible: false,
			Messages:   []string{fmt.Sprintf("schema type changed from %s to %s", last.Type, candidateType)},
		}
	}
	checksBack := strings.HasPrefix(string(mode), "BACKWARD") || strings.HasPrefix(string(mode), "FULL")
	checksFwd := strings.HasPrefix(string(mode), "FORWARD") || strings.HasPrefix(string(mode), "FULL")
	var issues []string
	if checksBack {
		issues = append(issues, checkBackwardPairGo(candidateType, candidateDef, last.Definition)...)
	}
	if checksFwd {
		issues = append(issues, checkBackwardPairGo(candidateType, last.Definition, candidateDef)...)
	}
	return SchemaCompatibilityResult{Compatible: len(issues) == 0, Messages: issues}
}

func checkBackwardPairGo(stype SchemaType, readerDef, writerDef string) []string {
	var issues []string
	if stype == SchemaTypeProtobuf {
		parseNums := func(src string) map[int]string {
			m := make(map[int]string)
			for _, l := range strings.Split(src, "\n") {
				if sm := protoFieldRe.FindStringSubmatch(strings.TrimSpace(l)); len(sm) == 4 {
					if n, err := strconv.Atoi(sm[3]); err == nil {
						m[n] = sm[1]
					}
				}
			}
			return m
		}
		r := parseNums(readerDef)
		w := parseNums(writerDef)
		for num, rt := range r {
			if wt, ok := w[num]; ok && wt != rt {
				issues = append(issues, fmt.Sprintf("field #%d changed type from '%s' to '%s'", num, wt, rt))
			}
		}
		return issues
	}
	var ro, wo map[string]any
	_ = json.Unmarshal([]byte(readerDef), &ro)
	_ = json.Unmarshal([]byte(writerDef), &wo)
	if stype == SchemaTypeAvro {
		wMap := make(map[string]map[string]any)
		if wFields, ok := wo["fields"].([]any); ok {
			for _, wf := range wFields {
				if wfm, ok := wf.(map[string]any); ok {
					wMap[stringField(wfm, "name")] = wfm
				}
			}
		}
		if rFields, ok := ro["fields"].([]any); ok {
			for _, rf := range rFields {
				rfm, ok := rf.(map[string]any)
				if !ok {
					continue
				}
				name := stringField(rfm, "name")
				if wfm, exists := wMap[name]; !exists {
					if _, hasDefault := rfm["default"]; !hasDefault {
						issues = append(issues, fmt.Sprintf("reader adds field '%s' without default", name))
					}
				} else if fmt.Sprint(rfm["type"]) != fmt.Sprint(wfm["type"]) {
					issues = append(issues, fmt.Sprintf("field '%s' changed type", name))
				}
			}
		}
		return issues
	}
	wSet := make(map[string]bool)
	if wReqs, ok := wo["required"].([]any); ok {
		for _, r := range wReqs {
			if rs, ok := r.(string); ok {
				wSet[rs] = true
			}
		}
	}
	if rReqs, ok := ro["required"].([]any); ok {
		for _, r := range rReqs {
			if rs, ok := r.(string); ok && !wSet[rs] {
				issues = append(issues, fmt.Sprintf("reader requires field '%s' without default", rs))
			}
		}
	}
	return issues
}
