// Command workwithschemas demonstrates the Whitewater Schema Registry
// (whitewater.schema.registry):
//   - Associating JSON Schema, Avro, and Protobuf schemas with Feeds
//     (key & message) and StateStores
//   - Automatic client-side validation on synchronous Append, asynchronous
//     Write, and StateStore.Put — showing where IsSchemaValidation errors surface
//   - BACKWARD, FORWARD, and FULL schema evolution compatibility checks
//   - Sharing a schema across Feeds with read-only linked targets (LinkSchema)
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	whitewater "github.com/osodevops/whitewater-go"
)

func main() {
	ctx := context.Background()
	client := whitewater.NewClient(
		"whitewater-local-development-admin-key",
		[]string{
			"http://localhost:7371",
			"http://localhost:7372",
			"http://localhost:7373",
		},
		30*time.Second)

	shop, err := client.CreateDomain(ctx, "shop")
	if err != nil {
		log.Fatal(err)
	}
	_, _ = shop.CreateFeed(ctx, "orders")
	_, _ = shop.CreateFeed(ctx, "invoices")
	orders, err := shop.Feed("orders")
	if err != nil {
		log.Fatal(err)
	}
	spec, _ := whitewater.NewStateStore("customers")
	customers, err := shop.DefineStateStore(ctx, spec, nil)
	if err != nil {
		log.Fatal(err)
	}

	// 1. Invalid schema definition is rejected immediately on registration
	if _, err := client.UpdateSchema(ctx, "shop.orders", "{not-valid-json", whitewater.SchemaTargetMessage, whitewater.SchemaTypeJSON); whitewater.IsSchemaValidation(err) {
		fmt.Println("Caught invalid schema definition:", err)
	}

	// 2. Register JSON Schema on shop.orders (both KEY and MESSAGE)
	_, err = client.UpdateSchema(
		ctx,
		"shop.orders",
		`{"type":"string","pattern":"^ord-[0-9]+$"}`,
		whitewater.SchemaTargetKey,
		whitewater.SchemaTypeJSON)
	if err != nil {
		log.Fatal(err)
	}
	orderEntry, err := client.UpdateSchema(
		ctx,
		"shop.orders",
		`{"type":"object","required":["orderId","total"],"properties":{"orderId":{"type":"string"},"total":{"type":"number","minimum":0}}}`,
		whitewater.SchemaTargetMessage,
		whitewater.SchemaTypeJSON,
		whitewater.SchemaCompatBackward)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Registered %s v%d\n", orderEntry.Key, orderEntry.Version)

	// 3. Produce valid & invalid records (sync Append + async Write)
	writer, err := orders.Writer(ctx, "order-ingest")
	if err != nil {
		log.Fatal(err)
	}
	defer writer.Close(ctx)

	if _, err := writer.Append(ctx, "ord-100", `{"orderId":"ord-100","total":49.95}`); err != nil {
		log.Fatal(err)
	}
	if _, err := writer.Append(ctx, "bad-key", `{"orderId":"ord-101","total":10}`); whitewater.IsSchemaValidation(err) {
		fmt.Println("Caught invalid key on Append:", err)
	}
	if _, err := writer.Append(ctx, "ord-102", `{"orderId":"ord-102","total":-5}`); whitewater.IsSchemaValidation(err) {
		fmt.Println("Caught invalid message on Append:", err)
	}

	// Async Write(): invalid record returns WriteResult{Err: ...} without poisoning valid records
	badCh := writer.Write(ctx, "ord-103", `{"orderId":"ord-103"}`)
	goodCh := writer.Write(ctx, "ord-104", `{"orderId":"ord-104","total":120}`)
	if badRes := <-badCh; whitewater.IsSchemaValidation(badRes.Err) {
		fmt.Println("Caught invalid async Write:", badRes.Err)
	}
	if goodRes := <-goodCh; goodRes.Err == nil {
		fmt.Println("Valid async Write committed:", goodRes.MessageID)
	}

	// 4. Avro schema on shop.invoices + BACKWARD / FORWARD / FULL compatibility
	avroV1 := `{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"}]}`
	_, _ = client.UpdateSchema(ctx, "shop.invoices", avroV1, whitewater.SchemaTargetMessage, whitewater.SchemaTypeAvro, whitewater.SchemaCompatBackward)

	avroAddReqNoDefault := `{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"},{"name":"currency","type":"string"}]}`
	backCheck, _ := client.CheckSchemaCompatibility(ctx, "shop.invoices", avroAddReqNoDefault, whitewater.SchemaTargetMessage, whitewater.SchemaTypeAvro)
	fmt.Printf("Avro BACKWARD check (new required field without default): compatible=%v\n", backCheck.Compatible)

	_, _ = client.UpdateSchemaCompatibility(ctx, "shop.invoices", whitewater.SchemaTargetMessage, whitewater.SchemaCompatForward)
	avroDropAmount := `{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"}]}`
	fwdCheck, _ := client.CheckSchemaCompatibility(ctx, "shop.invoices", avroDropAmount, whitewater.SchemaTargetMessage, whitewater.SchemaTypeAvro)
	fmt.Printf("Avro FORWARD check (dropping required field): compatible=%v\n", fwdCheck.Compatible)

	_, _ = client.UpdateSchemaCompatibility(ctx, "shop.invoices", whitewater.SchemaTargetMessage, whitewater.SchemaCompatFull)
	avroGoodV2 := `{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"},{"name":"currency","type":"string","default":"EUR"}]}`
	invV2, _ := client.UpdateSchema(ctx, "shop.invoices", avroGoodV2, whitewater.SchemaTargetMessage, whitewater.SchemaTypeAvro, whitewater.SchemaCompatFull)
	fmt.Printf("Evolved %s to v%d\n", invV2.Key, invV2.Version)

	// 5. Protobuf schema on StateStore shop.customers
	protoV1 := "syntax = \"proto3\";\nmessage Customer {\n  string id = 1;\n  string email = 2;\n  int32 tier = 3;\n}"
	_, _ = client.UpdateSchema(ctx, "shop.customers", protoV1, whitewater.SchemaTargetMessage, whitewater.SchemaTypeProtobuf)
	_, _ = customers.Put(ctx, []byte("cust-1"), []byte(`{"id":"cust-1","email":"alice@example.com","tier":2}`), nil)
	if _, err := customers.Put(ctx, []byte("cust-2"), []byte(`{"id":"cust-2","tier":"not-an-int"}`), nil); whitewater.IsSchemaValidation(err) {
		fmt.Println("Caught invalid StateStore.Put payload:", err)
	}

	// 6. Read-only linked schema across feeds
	audit, _ := client.CreateDomain(ctx, "audit")
	_, _ = audit.CreateFeed(ctx, "orders")
	linked, _ := client.LinkSchema(ctx, "shop.orders", whitewater.SchemaTargetMessage, "audit.orders", whitewater.SchemaTargetMessage)
	fmt.Printf("Linked read-only schema %s -> %s\n", linked.Key, linked.SourceKey)
}
