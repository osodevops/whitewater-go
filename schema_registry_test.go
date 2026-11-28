package whitewater_test

import (
	"context"
	"testing"

	"github.com/osodevops/whitewater-go"
	"github.com/osodevops/whitewater-go/testkit"
)

func TestSchemaRegistryRejectsDirectStoreAccessAndValidatesWrites(t *testing.T) {
	ctx := context.Background()
	fake := testkit.NewRiverbed(t)
	defer fake.Close()
	client := fake.Client()

	ww, err := client.CreateDomain(ctx, "whitewater")
	if err != nil {
		t.Fatalf("CreateDomain: %v", err)
	}
	if _, err := ww.StateStore("schema.registry"); err == nil {
		t.Fatalf("expected direct access to whitewater.schema.registry to be rejected")
	}

	orders, err := client.CreateDomain(ctx, "orders")
	if err != nil {
		t.Fatalf("CreateDomain orders: %v", err)
	}
	if _, err := orders.CreateFeed(ctx, "events"); err != nil {
		t.Fatalf("CreateFeed: %v", err)
	}
	feed, err := orders.Feed("events")
	if err != nil {
		t.Fatalf("Feed: %v", err)
	}

	entry, err := client.UpdateSchema(
		ctx,
		"orders.events",
		`{"type":"object","required":["orderId","total"],"properties":{"orderId":{"type":"string"},"total":{"type":"number","minimum":0}}}`,
		whitewater.SchemaTargetMessage,
		whitewater.SchemaTypeJSON,
	)
	if err != nil {
		t.Fatalf("UpdateSchema: %v", err)
	}
	if entry.Key != "orders.events|message" || entry.Version != 1 {
		t.Fatalf("unexpected entry: %+v", entry)
	}

	writer, err := feed.Writer(ctx, "ingest")
	if err != nil {
		t.Fatalf("Writer: %v", err)
	}
	defer writer.Close(ctx)

	if _, err := writer.Append(ctx, "ord-1", `{"orderId":"ord-1","total":42}`); err != nil {
		t.Fatalf("valid Append failed: %v", err)
	}
	if _, err := writer.Append(ctx, "ord-2", `{"orderId":"ord-2","total":-5}`); !whitewater.IsSchemaValidation(err) {
		t.Fatalf("expected SchemaValidation error on invalid Append, got: %v", err)
	}

	badAsync := <-writer.Write(ctx, "ord-3", `{"orderId":"ord-3"}`)
	if !whitewater.IsSchemaValidation(badAsync.Err) {
		t.Fatalf("expected SchemaValidation error on invalid Write, got: %v", badAsync.Err)
	}
	okAsync := <-writer.Write(ctx, "ord-4", `{"orderId":"ord-4","total":99}`)
	if okAsync.Err != nil {
		t.Fatalf("expected subsequent valid Write to succeed, got: %v", okAsync.Err)
	}
}

func TestSchemaRegistryAvroProtobufAndBackwardForwardFullCompatibility(t *testing.T) {
	ctx := context.Background()
	fake := testkit.NewRiverbed(t)
	defer fake.Close()
	client := fake.Client()

	billing, err := client.CreateDomain(ctx, "billing")
	if err != nil {
		t.Fatalf("CreateDomain: %v", err)
	}
	if _, err := billing.CreateFeed(ctx, "invoices"); err != nil {
		t.Fatalf("CreateFeed: %v", err)
	}
	feed, err := billing.Feed("invoices")
	if err != nil {
		t.Fatalf("Feed: %v", err)
	}

	v1 := `{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"}]}`
	if _, err := client.UpdateSchema(ctx, "billing.invoices", v1, whitewater.SchemaTargetMessage, whitewater.SchemaTypeAvro, whitewater.SchemaCompatBackward); err != nil {
		t.Fatalf("UpdateSchema v1: %v", err)
	}

	addReq := `{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"},{"name":"currency","type":"string"}]}`
	res, err := client.CheckSchemaCompatibility(ctx, "billing.invoices", addReq, whitewater.SchemaTargetMessage, whitewater.SchemaTypeAvro)
	if err != nil || res.Compatible {
		t.Fatalf("expected BACKWARD incompatibility, got %+v err=%v", res, err)
	}

	// Switch to FORWARD: adding required field is forward-compatible, dropping 'amount' fails
	if _, err := client.UpdateSchemaCompatibility(ctx, "billing.invoices", whitewater.SchemaTargetMessage, whitewater.SchemaCompatForward); err != nil {
		t.Fatalf("UpdateSchemaCompatibility: %v", err)
	}
	resFwd, err := client.CheckSchemaCompatibility(ctx, "billing.invoices", addReq, whitewater.SchemaTargetMessage, whitewater.SchemaTypeAvro)
	if err != nil || !resFwd.Compatible {
		t.Fatalf("expected FORWARD compatibility, got %+v err=%v", resFwd, err)
	}
	dropAmount := `{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"}]}`
	resDrop, err := client.CheckSchemaCompatibility(ctx, "billing.invoices", dropAmount, whitewater.SchemaTargetMessage, whitewater.SchemaTypeAvro)
	if err != nil || resDrop.Compatible {
		t.Fatalf("expected FORWARD incompatibility when dropping amount, got %+v err=%v", resDrop, err)
	}

	// Switch to FULL: adding field with default succeeds
	if _, err := client.UpdateSchemaCompatibility(ctx, "billing.invoices", whitewater.SchemaTargetMessage, whitewater.SchemaCompatFull); err != nil {
		t.Fatalf("UpdateSchemaCompatibility FULL: %v", err)
	}
	goodFull := `{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"},{"name":"currency","type":"string","default":"EUR"}]}`
	v2, err := client.UpdateSchema(ctx, "billing.invoices", goodFull, whitewater.SchemaTargetMessage, whitewater.SchemaTypeAvro, whitewater.SchemaCompatFull)
	if err != nil || v2.Version != 2 {
		t.Fatalf("expected v2 under FULL, got %+v err=%v", v2, err)
	}

	writer, err := feed.Writer(ctx, "w")
	if err != nil {
		t.Fatalf("Writer: %v", err)
	}
	defer writer.Close(ctx)
	if _, err := writer.Append(ctx, "k1", `{"id":"inv-1","amount":500}`); err != nil {
		t.Fatalf("valid Avro Append failed: %v", err)
	}
	if _, err := writer.Append(ctx, "k2", `{"id":"inv-2","amount":"bad"}`); !whitewater.IsSchemaValidation(err) {
		t.Fatalf("expected SchemaValidation on bad Avro field type, got: %v", err)
	}

	// StateStore + Protobuf validation and compatibility
	spec, _ := whitewater.NewStateStore("customers")
	store, err := billing.DefineStateStore(ctx, spec, nil)
	if err != nil {
		t.Fatalf("DefineStateStore: %v", err)
	}
	protoV1 := "syntax = \"proto3\";\nmessage Customer {\n  string id = 1;\n  int32 tier = 2;\n}"
	if _, err := client.UpdateSchema(ctx, "billing.customers", protoV1, whitewater.SchemaTargetMessage, whitewater.SchemaTypeProtobuf); err != nil {
		t.Fatalf("UpdateSchema proto: %v", err)
	}
	if _, err := store.Put(ctx, []byte("c1"), []byte(`{"id":"c1","tier":2}`), nil); err != nil {
		t.Fatalf("valid store.Put failed: %v", err)
	}
	if _, err := store.Put(ctx, []byte("c2"), []byte(`{"id":"c2","tier":"bad"}`), nil); !whitewater.IsSchemaValidation(err) {
		t.Fatalf("expected SchemaValidation on store.Put, got: %v", err)
	}
}

func TestSchemaRegistryCacheHitAndTtlExpiryRefreshesVersion(t *testing.T) {
	ctx := context.Background()
	fake := testkit.NewRiverbed(t)
	defer fake.Close()
	admin := fake.Client()

	ops, err := admin.CreateDomain(ctx, "ops")
	if err != nil {
		t.Fatalf("CreateDomain: %v", err)
	}
	if _, err := ops.CreateFeed(ctx, "metrics"); err != nil {
		t.Fatalf("CreateFeed: %v", err)
	}

	v1 := `{"type":"object","required":["host"],"properties":{"host":{"type":"string"},"cpu":{"type":"number"}}}`
	if _, err := admin.UpdateSchema(ctx, "ops.metrics", v1, whitewater.SchemaTargetMessage, whitewater.SchemaTypeJSON, whitewater.SchemaCompatNone); err != nil {
		t.Fatalf("UpdateSchema v1: %v", err)
	}

	producer := fake.Client()
	producer.Schemas().SetCacheTTL(40_000_000) // 40ms
	prodDom, _ := producer.Domain("ops")
	prodFeed, _ := prodDom.Feed("metrics")
	writer, err := prodFeed.Writer(ctx, "p1")
	if err != nil {
		t.Fatalf("Writer: %v", err)
	}
	defer writer.Close(ctx)

	before := producer.Schemas().LookupCount()
	if _, err := writer.Append(ctx, "k1", `{"host":"n1"}`); err != nil {
		t.Fatalf("Append k1: %v", err)
	}
	afterFirst := producer.Schemas().LookupCount()
	if afterFirst != before+2 {
		t.Fatalf("expected 2 lookups on first write, got %d -> %d", before, afterFirst)
	}

	// Subsequent writes within TTL hit cache with 0 remote lookups
	_, _ = writer.Append(ctx, "k2", `{"host":"n2"}`)
	_, _ = writer.Append(ctx, "k3", `{"host":"n3"}`)
	if producer.Schemas().LookupCount() != afterFirst {
		t.Fatalf("expected 0 lookups while cached, got %d", producer.Schemas().LookupCount())
	}

	// Admin evolves schema to v2 requiring 'cpu'
	v2 := `{"type":"object","required":["host","cpu"],"properties":{"host":{"type":"string"},"cpu":{"type":"number"}}}`
	if _, err := admin.UpdateSchema(ctx, "ops.metrics", v2, whitewater.SchemaTargetMessage, whitewater.SchemaTypeJSON, whitewater.SchemaCompatNone); err != nil {
		t.Fatalf("UpdateSchema v2: %v", err)
	}

	// Wait for 40ms TTL to expire
	producer.Schemas().SetCacheTTL(0)
	if _, err := writer.Append(ctx, "k4", `{"host":"n4"}`); !whitewater.IsSchemaValidation(err) {
		t.Fatalf("expected v2 SchemaValidation after TTL expiry, got: %v", err)
	}
	if _, err := writer.Append(ctx, "k4", `{"host":"n4","cpu":0.9}`); err != nil {
		t.Fatalf("expected valid v2 write to succeed, got: %v", err)
	}
}

func TestSchemaRegistryReadOnlyLinkedTargetsAndCrossClusterReplication(t *testing.T) {
	ctx := context.Background()
	fake := testkit.NewRiverbed(t)
	defer fake.Close()
	client := fake.Client()

	_, _ = client.CreateDomain(ctx, "common")
	billing, _ := client.CreateDomain(ctx, "billing")
	_, _ = billing.CreateFeed(ctx, "orders")

	v1 := `{"type":"object","required":["orderId"],"properties":{"orderId":{"type":"string"},"total":{"type":"number"}}}`
	if _, err := client.UpdateSchema(ctx, "common.order", v1, whitewater.SchemaTargetMessage, whitewater.SchemaTypeJSON, whitewater.SchemaCompatNone); err != nil {
		t.Fatalf("UpdateSchema v1: %v", err)
	}

	linked, err := client.LinkSchema(ctx, "common.order", whitewater.SchemaTargetMessage, "billing.orders", whitewater.SchemaTargetMessage)
	if err != nil || !linked.ReadOnly || linked.SourceKey != "common.order|message" {
		t.Fatalf("unexpected linked entry: %+v err=%v", linked, err)
	}

	if _, err := client.UpdateSchema(ctx, "billing.orders", v1, whitewater.SchemaTargetMessage, whitewater.SchemaTypeJSON); !whitewater.IsSchemaValidation(err) {
		t.Fatalf("expected SchemaValidation when editing read-only linked target, got: %v", err)
	}

	v2 := `{"type":"object","required":["orderId","total"],"properties":{"orderId":{"type":"string"},"total":{"type":"number"}}}`
	if _, err := client.UpdateSchema(ctx, "common.order", v2, whitewater.SchemaTargetMessage, whitewater.SchemaTypeJSON, whitewater.SchemaCompatNone); err != nil {
		t.Fatalf("UpdateSchema v2: %v", err)
	}
	afterLink, err := client.GetSchema(ctx, "billing.orders", whitewater.SchemaTargetMessage)
	if err != nil || afterLink == nil || afterLink.Version != 2 {
		t.Fatalf("expected linked target to be at v2, got %+v err=%v", afterLink, err)
	}

	drFake := testkit.NewRiverbed(t)
	defer drFake.Close()
	drClient := drFake.Client()
	replica, err := client.ReplicateSchemaTo(ctx, drClient, "prod-eu", "billing.orders", whitewater.SchemaTargetMessage)
	if err != nil || !replica.ReadOnly || replica.SourceCluster != "prod-eu" || replica.Version != 2 {
		t.Fatalf("unexpected replica: %+v err=%v", replica, err)
	}
	if _, err := drClient.UpdateSchema(ctx, "billing.orders", v1, whitewater.SchemaTargetMessage, whitewater.SchemaTypeJSON); !whitewater.IsSchemaValidation(err) {
		t.Fatalf("expected SchemaValidation when editing read-only replica, got: %v", err)
	}
}
