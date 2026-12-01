package config

import "testing"

const base = `
tokens_file: t
pools: [{name: generic}]
`

func TestPerOrgApp(t *testing.T) {
	c, err := Parse([]byte(base + `
orgs:
  - {name: a, installation_id: 1, github_app: {client_id: "1", private_key_file: a.pem}}
  - {name: b, installation_id: 2, github_app: {client_id: "2", private_key_file: b.pem}}
`))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.AppFor(c.Orgs[1]).PrivateKeyFile; got != "b.pem" {
		t.Fatalf("got %s", got)
	}
	if c.Pools[0].ScaleSetName != "generic" {
		t.Fatal("scale set name not defaulted")
	}
}

func TestMissingAppRejected(t *testing.T) {
	if _, err := Parse([]byte(base + `
orgs:
  - {name: a, installation_id: 1}
`)); err == nil {
		t.Fatal("org without any App accepted")
	}
}

func TestGlobalAppAndValidation(t *testing.T) {
	_, err := Parse([]byte(base + `
github_app: {client_id: x, private_key_file: k}
orgs:
  - {name: a, installation_id: 1, pools: [nope], max: 1, min_reserved: 2}
`))
	if err == nil {
		t.Fatal("invalid org accepted")
	}
}
