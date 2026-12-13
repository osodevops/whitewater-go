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

	if _, err := client.WCL(ctx, `
		CREATE DOMAIN ops;
		CREATE FEED ops.audit;
		CREATE READER ops.audit.tail FROM ops.audit START AT BEGINNING;
	`); err != nil {
		log.Fatal(err)
	}
	exec, err := client.Commands(ctx, []map[string]any{
		{"command": "show", "kind": "feeds"},
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("executed", len(exec.Results), "commands at revision", exec.Revision)
}
