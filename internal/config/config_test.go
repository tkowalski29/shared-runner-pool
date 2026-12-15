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

func TestSubPools(t *testing.T) {
	c, err := Parse([]byte(`
tokens_file: t
github_app: {client_id: x, private_key_file: k}
pools:
  - {name: generic, work_folder: /work}
  - {name: e2e, slots_of: generic, max: 3}
orgs: [{name: a, installation_id: 1}]
`))
	if err != nil {
		t.Fatal(err)
	}
	p, _ := c.Pool("e2e")
	if p.WorkFolder != "/work" {
		t.Fatalf("work_folder not inherited: %q", p.WorkFolder)
	}
	if c.SlotPool("e2e") != "generic" || c.SlotPool("generic") != "generic" {
		t.Fatal("SlotPool wrong")
	}
	for _, bad := range []string{
		`[{name: generic}, {name: e2e, slots_of: nope}]`,
		`[{name: generic}, {name: e2e, slots_of: generic}, {name: x, slots_of: e2e}]`,
		`[{name: e2e, slots_of: e2e}]`,
		`[{name: generic, max: -1}]`,
	} {
		if _, err := Parse([]byte("tokens_file: t\ngithub_app: {client_id: x, private_key_file: k}\norgs: [{name: a, installation_id: 1}]\npools: " + bad)); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}
