package main

import (
	"context"
	"fmt"
	"log"
	"time"

	whitewater "github.com/osodevops/whitewater-go"
)

type Employee struct {
	Name       string `json:"name"`
	Department string `json:"department"`
	Passport   string `json:"passport"`
}

type PassportKeySet struct {
	whitewater.BaseStoreKeySet
}

func (k PassportKeySet) WithPassport(v string) PassportKeySet {
	k.Put("passport", v)
	return k
}

func (k PassportKeySet) WithDepartment(v string) PassportKeySet {
	k.Put("department", v)
	return k
}

func main() {
	ctx := context.Background()
	client := whitewater.NewClient(
		"whitewater-local-development-admin-key",
		[]string{"http://localhost:7371"},
		30*time.Second)

	accounts, err := client.CreateDomain(ctx, "accounts")
	if err != nil {
		log.Fatal(err)
	}
	spec, err := whitewater.NewStateStore("employees")
	if err != nil {
		log.Fatal(err)
	}
	spec.AddUniqueKey("passport").AddNonUniqueKey("department")
	if _, err := accounts.DefineStateStore(ctx, spec, nil); err != nil {
		log.Fatal(err)
	}

	store, err := whitewater.StoreForDomain[Employee](accounts, "employees")
	if err != nil {
		log.Fatal(err)
	}
	if _, err := store.PutKeySet(ctx, "emp-1", Employee{Name: "alice", Department: "eng", Passport: "P111"},
		PassportKeySet{}.WithPassport("P111").WithDepartment("eng")); err != nil {
		log.Fatal(err)
	}
	row, err := store.Get(ctx, "emp-1", whitewater.Strict(5*time.Second))
	if err != nil || row == nil {
		log.Fatal(err)
	}
	fmt.Printf("%s works in %s\n", row.Value.Name, row.Value.Department)
	_, _ = store.Drop(ctx)
}
