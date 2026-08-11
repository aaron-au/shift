package azureblobconn

// The account name is interpolated into the service host —
// "https://<account>.blob.core.windows.net/" — so it is not a label, it is the
// decision about which host this connector talks to. The network guard cannot
// help: it inspects the address that comes out of that URL, and a redirected
// request looks exactly like an intended one.

import (
	"strings"
	"testing"
)

func TestAnAccountNameThatWouldChooseAnotherHostIsRefused(t *testing.T) {
	hostile := []struct {
		name    string
		account string
		why     string
	}{
		{"path escape", "evil.example.com/x", "closes the label and appends a path"},
		{"userinfo", "acct@attacker.example", "makes the real host userinfo"},
		{"subdomain", "acct.attacker.example", "moves the request to another domain"},
		{"port", "acct:8443", "redirects to another port"},
		{"scheme", "https://attacker.example", "replaces the whole URL"},
		{"whitespace", "acct ", "trailing space, invisible in a config form"},
		{"uppercase", "ACCT", "not an account name Azure would issue"},
		{"too short", "ab", "not an account name Azure would issue"},
		{"too long", strings.Repeat("a", 25), "not an account name Azure would issue"},
	}
	for _, tc := range hostile {
		t.Run(tc.name, func(t *testing.T) {
			c := &config{Account: tc.account, AccountKey: "key", Container: "data"}
			if err := c.validateAuth(); err == nil {
				t.Fatalf("account %q accepted (%s); serviceURL would be %q",
					tc.account, tc.why, c.serviceURL())
			}
		})
	}
}

func TestOrdinaryAccountNamesAreAccepted(t *testing.T) {
	for _, account := range []string{"abc", "shiftdata01", strings.Repeat("a", 24)} {
		c := &config{Account: account, AccountKey: "key", Container: "data"}
		if err := c.validateAuth(); err != nil {
			t.Errorf("account %q refused: %v", account, err)
		}
	}
}

// The other auth modes carry no account name, and the check must not turn
// into a requirement for one.
func TestTheOtherAuthModesAreUnaffected(t *testing.T) {
	for name, c := range map[string]*config{
		"connection string": {ConnectionString: "DefaultEndpointsProtocol=https;AccountName=x", Container: "data"},
		"container sas":     {SASURL: "https://acct.blob.core.windows.net/data?sig=x"},
	} {
		if err := c.validateAuth(); err != nil {
			t.Errorf("%s mode refused: %v", name, err)
		}
	}
}

func TestTheServiceHostIsTheAccountsOwn(t *testing.T) {
	c := &config{Account: "shiftdata01", AccountKey: "key", Container: "data"}
	if err := c.validateAuth(); err != nil {
		t.Fatal(err)
	}
	if got := c.serviceURL(); got != "https://shiftdata01.blob.core.windows.net/" {
		t.Errorf("serviceURL = %q", got)
	}
}
