package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	whitewater "github.com/osodevops/whitewater-go"
)

func envInt(name string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func endpoints() []string {
	raw := strings.TrimSpace(os.Getenv("WHITEWATER_ENDPOINTS"))
	if raw == "" {
		raw = "http://localhost:7771,http://localhost:7772,http://localhost:7773"
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, strings.TrimRight(p, "/"))
		}
	}
	return out
}

func preSplit(ctx context.Context, client *whitewater.Client, feed string, ranges int) error {
	two128 := new(big.Int).Lsh(big.NewInt(1), 128)
	for i := 1; i < ranges; i++ {
		num := new(big.Int).Mul(two128, big.NewInt(int64(i)))
		num.Div(num, big.NewInt(int64(ranges)))
		token := fmt.Sprintf("%032x", num)
		_, err := client.RawPost(ctx, "/v1/admin/ranges/split", map[string]any{
			"request_id": fmt.Sprintf("00000000-0000-4000-8000-%012x", (time.Now().UnixNano()+int64(i))&0xffffffffffff),
			"feed":       feed,
			"split_at":   token,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

type rangeRoute struct {
	endExclusive *[16]byte
	ownerURI     string
}

func mapOwner(ownerID string, eps []string) string {
	for i, ep := range eps {
		suffix := strconv.Itoa(i + 1)
		if strings.HasSuffix(ownerID, "node"+suffix) || strings.HasSuffix(ownerID, "-"+suffix) {
			return ep
		}
	}
	return eps[0]
}

func resolveRoutes(ctx context.Context, client *whitewater.Client, feed string, eps []string) []rangeRoute {
	exec, err := client.WCL(ctx, "INSPECT PLACEMENT FOR FEED "+feed+";")
	if err != nil || len(exec.Results) == 0 {
		return []rangeRoute{{nil, eps[0]}}
	}
	var data map[string]any
	_ = json.Unmarshal(exec.Results[0].Data, &data)
	rm, _ := data["range_map"].(map[string]any)
	routesRaw, _ := rm["routes"].([]any)
	assignsRaw, _ := data["range_assignments"].([]any)
	if len(routesRaw) == 0 {
		owner, _ := data["owner"].(string)
		return []rangeRoute{{nil, mapOwner(owner, eps)}}
	}
	ownerByRange := map[int64]string{}
	for _, a := range assignsRaw {
		if am, ok := a.(map[string]any); ok {
			rid, _ := am["range_id"].(float64)
			ow, _ := am["owner"].(string)
			ownerByRange[int64(rid)] = mapOwner(ow, eps)
		}
	}
	out := make([]rangeRoute, 0, len(routesRaw))
	for _, r := range routesRaw {
		rmap, _ := r.(map[string]any)
		rid, _ := rmap["range_id"].(float64)
		bounds, _ := rmap["bounds"].(map[string]any)
		endHex, _ := bounds["end_exclusive"].(string)
		var endPtr *[16]byte
		if len(endHex) == 32 {
			b, err := hex.DecodeString(endHex)
			if err == nil && len(b) == 16 {
				var arr [16]byte
				copy(arr[:], b)
				endPtr = &arr
			}
		}
		ow := ownerByRange[int64(rid)]
		if ow == "" {
			ow = eps[0]
		}
		out = append(out, rangeRoute{endPtr, ow})
	}
	return out
}

func routeIndex(routes []rangeRoute, key []byte) int {
	if len(routes) <= 1 {
		return 0
	}
	tok := whitewater.KeyToken(key)
	for i, r := range routes {
		if r.endExclusive == nil || bytes.Compare(tok[:], r.endExclusive[:]) < 0 {
			return i
		}
	}
	return len(routes) - 1
}

func fastKey(idx int64) []byte {
	b := make([]byte, 16)
	b[0], b[1], b[2], b[3] = 'k', 'e', 'y', '-'
	v := idx
	for i := 15; i >= 4; i-- {
		b[i] = byte('0' + (v % 10))
		v /= 10
	}
	return b
}

func buildSchemaPayload(size int) []byte {
	prefix := `{"id":"ord-000001","amount":125.5,"currency":"EUR","pad":"`
	suffix := `"}`
	padLen := size - len(prefix) - len(suffix)
	if padLen < 0 {
		padLen = 0
	}
	return []byte(prefix + strings.Repeat("a", padLen) + suffix)
}

func pct(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Round(q * float64(len(sorted)-1)))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func main() {
	ctx := context.Background()
	records := envInt("BENCH_RECORDS", 300000)
	recBytes := envInt("BENCH_BYTES", 1024)
	writers := envInt("BENCH_WRITERS", 16)
	batch := envInt("BENCH_BATCH", 512)
	ranges := envInt("BENCH_RANGES", 1)
	inFlight := envInt("BENCH_IN_FLIGHT", 5)
	pageLimit := envInt("BENCH_PAGE_LIMIT", 16384)
	useSchema := envInt("BENCH_SCHEMA", 0) != 0
	mode := strings.TrimSpace(os.Getenv("BENCH_MODE"))
	if mode == "" {
		mode = "all"
	}
	eps := endpoints()
	apiKey := strings.TrimSpace(os.Getenv("WHITEWATER_API_KEY"))
	if apiKey == "" {
		apiKey = "whitewater-local-development-admin-key"
	}
	client := whitewater.NewClient(apiKey, eps, 60*time.Second)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%10000000000)
	domainName := "gobench" + suffix
	fullFeed := domainName + ".events"

	var script strings.Builder
	script.WriteString("CREATE DOMAIN " + domainName + "; CREATE FEED " + fullFeed + "; ")
	for w := 0; w < writers; w++ {
		script.WriteString(fmt.Sprintf("CREATE WRITER %s.benchw%d TO %s; ", domainName, w, fullFeed))
	}
	if _, err := client.WCL(ctx, script.String()); err != nil {
		panic(err)
	}
	if ranges > 1 {
		if err := preSplit(ctx, client, fullFeed, ranges); err != nil {
			panic(err)
		}
	}
	if useSchema {
		schemaDef := `{"type":"object","required":["id","amount","currency","pad"],"properties":{"id":{"type":"string","minLength":3},"amount":{"type":"number","minimum":0},"currency":{"type":"string","minLength":3},"pad":{"type":"string"}},"additionalProperties":false}`
		compat := whitewater.SchemaCompatBackward
		if _, err := client.UpdateSchema(ctx, fullFeed, schemaDef, whitewater.SchemaTargetMessage, whitewater.SchemaTypeJSON, compat); err != nil {
			panic(err)
		}
		client.Schemas().SetCacheTTL(60 * time.Second)
	}
	var payload []byte
	if useSchema {
		payload = buildSchemaPayload(recBytes)
	} else {
		payload = bytes.Repeat([]byte{0xAB}, recBytes)
	}

	if mode == "write" || mode == "all" {
		var openSb strings.Builder
		for w := 0; w < writers; w++ {
			openSb.WriteString(fmt.Sprintf("OPEN WRITER SESSION %s.benchw%d; ", domainName, w))
		}
		if _, err := client.WCL(ctx, openSb.String()); err != nil {
			panic(err)
		}
		writerHandles := make([]*whitewater.WriterSessionClient, writers)
		for w := 0; w < writers; w++ {
			wName := fmt.Sprintf("%s.benchw%d", domainName, w)
			wh := client.BindWriterAtEpoch(wName, 1)
			if useSchema {
				client.BindWriterFeed(wName, fullFeed)
			}
			writerHandles[w] = wh
		}
		if useSchema {
			_ = writerHandles[0].ValidateResourceBatch(ctx, []whitewater.BinaryRecord{{Key: []byte("k1"), Payload: payload}})
		}
		routes := resolveRoutes(ctx, client, fullFeed, eps)
		time.Sleep(200 * time.Millisecond)

		var acked atomic.Int64
		var errCount atomic.Int64
		var latMu sync.Mutex
		var latencies []float64
		var wg sync.WaitGroup
		per := records / writers
		extra := records % writers
		started := time.Now()

		for w := 0; w < writers; w++ {
			share := per
			if w < extra {
				share++
			}
			offset := int64(w) * int64(records)
			wh := writerHandles[w]
			wg.Add(1)
			go func(wIdx, share int, offset int64, wh *whitewater.WriterSessionClient) {
				defer wg.Done()
				sem := make(chan struct{}, inFlight)
				var batchWg sync.WaitGroup
				numRoutes := len(routes)
				buckets := make([][]whitewater.BinaryRecord, numRoutes)
				for r := 0; r < numRoutes; r++ {
					buckets[r] = make([]whitewater.BinaryRecord, 0, batch)
				}
				flush := func(rIdx int, recs []whitewater.BinaryRecord) {
					cp := make([]whitewater.BinaryRecord, len(recs))
					copy(cp, recs)
					ownerURI := routes[rIdx].ownerURI
					sem <- struct{}{}
					batchWg.Add(1)
					t0 := time.Now()
					go func(batchRecs []whitewater.BinaryRecord, target string, tStart time.Time) {
						defer func() {
							<-sem
							batchWg.Done()
						}()
						if useSchema {
							if err := wh.ValidateResourceBatch(ctx, batchRecs); err != nil {
								errCount.Add(int64(len(batchRecs)))
								return
							}
						}
						page := whitewater.EncodeAppendPageFast(wh.WriterName(), wh.SessionEpoch(), false, batchRecs)
						var ok bool
						for att := 0; att < 5 && !ok; att++ {
							if _, err := wh.SendEncodedBatchOn(ctx, target, page); err == nil {
								ok = true
							} else if att < 4 {
								time.Sleep(100 * time.Millisecond)
							}
						}
						dtMs := float64(time.Since(tStart).Nanoseconds()) / 1e6
						latMu.Lock()
						latencies = append(latencies, dtMs)
						latMu.Unlock()
						if ok {
							acked.Add(int64(len(batchRecs)))
						} else {
							errCount.Add(int64(len(batchRecs)))
						}
					}(cp, ownerURI, t0)
				}
				for i := 0; i < share; i++ {
					idx := offset + int64(i)
					k := fastKey(idx)
					rIdx := routeIndex(routes, k)
					var uuidB [16]byte
					binary.BigEndian.PutUint64(uuidB[0:8], (rand.Uint64()&^uint64(0xF000))|0x4000)
					binary.BigEndian.PutUint64(uuidB[8:16], (rand.Uint64()&^(uint64(3)<<62))|(uint64(2)<<62))
					buckets[rIdx] = append(buckets[rIdx], whitewater.BinaryRecord{
						UUIDBytes:   uuidB,
						Key:         k,
						Payload:     payload,
						EventTimeNs: 1700000000000000000 + idx,
					})
					if len(buckets[rIdx]) >= batch {
						flush(rIdx, buckets[rIdx])
						buckets[rIdx] = buckets[rIdx][:0]
					}
				}
				for r := 0; r < numRoutes; r++ {
					if len(buckets[r]) > 0 {
						flush(r, buckets[r])
						buckets[r] = buckets[r][:0]
					}
				}
				batchWg.Wait()
			}(w, share, offset, wh)
		}
		wg.Wait()
		sec := time.Since(started).Seconds()
		sort.Float64s(latencies)
		ac := acked.Load()
		wOut, _ := json.Marshal(map[string]any{
			"system": "whitewater-go", "mode": "write", "records": ac, "record_bytes": recBytes,
			"schema": useSchema, "seconds": sec, "records_per_sec": float64(ac) / sec,
			"mib_per_sec": float64(ac) * float64(recBytes) / sec / 1048576.0,
			"p50_ms":      pct(latencies, 0.50), "p95_ms": pct(latencies, 0.95), "p99_ms": pct(latencies, 0.99),
			"errors": errCount.Load(),
		})
		fmt.Println("BENCH_RESULT " + string(wOut))
	}

	if mode == "read" || mode == "all" {
		started := time.Now()
		var count int64
		var bytesRead int64
		after := ""
		type pageRes struct {
			c     int
			next  string
			drain func() (int64, error)
			err   error
		}
		startPage := func(cur string) chan pageRes {
			ch := make(chan pageRes, 1)
			go func() {
				c, next, drain, err := client.StartBinaryPageStream(ctx, fullFeed, cur, pageLimit)
				ch <- pageRes{c, next, drain, err}
			}()
			return ch
		}
		var drainWg sync.WaitGroup
		var bytesAtomic atomic.Int64
		curCh := startPage("")
		for count < int64(records) && curCh != nil {
			pr := <-curCh
			if pr.err != nil {
				panic(pr.err)
			}
			if pr.c == 0 {
				break
			}
			var nextCh chan pageRes
			if pr.next != "" && pr.next != after && (count+int64(pr.c)) < int64(records) {
				nextCh = startPage(pr.next)
			}
			drainWg.Add(1)
			go func(d func() (int64, error)) {
				defer drainWg.Done()
				b, err := d()
				if err != nil {
					panic(err)
				}
				bytesAtomic.Add(b)
			}(pr.drain)
			count += int64(pr.c)
			after = pr.next
			curCh = nextCh
		}
		drainWg.Wait()
		bytesRead = bytesAtomic.Load()
		sec := time.Since(started).Seconds()
		rOut, _ := json.Marshal(map[string]any{
			"system": "whitewater-go", "mode": "read", "records": count,
			"seconds": sec, "records_per_sec": float64(count) / sec,
			"mib_per_sec": float64(bytesRead) / sec / 1048576.0,
		})
		fmt.Println("BENCH_RESULT " + string(rOut))
	}
}
