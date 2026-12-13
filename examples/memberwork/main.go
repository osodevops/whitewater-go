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
		[]string{"http://localhost:7371", "http://localhost:7372", "http://localhost:7373"},
		30*time.Second)

	demo, err := client.CreateDomain(ctx, "demo")
	if err != nil {
		log.Fatal(err)
	}
	if _, err := demo.CreateFeed(ctx, "work"); err != nil {
		log.Fatal(err)
	}
	if _, err := demo.CreateSubscription(ctx, "audit", whitewater.Rel("work"), whitewater.StartBeginning()); err != nil {
		log.Fatal(err)
	}
	member, err := demo.MemberClient("audit")
	if err != nil {
		log.Fatal(err)
	}
	joined, err := member.Join(ctx, "00000000-0000-4000-8000-000000000001")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("joined subscription epoch", joined.OwnershipEpoch)
}
