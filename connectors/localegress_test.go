package connectors_test

import (
	"context"
	"strings"
	"testing"

	"github.com/aaron-au/shift/connectors/internal/amqpconn"
	"github.com/aaron-au/shift/connectors/internal/azureblobconn"
	"github.com/aaron-au/shift/connectors/internal/dbconn"
	"github.com/aaron-au/shift/connectors/internal/ftpconn"
	"github.com/aaron-au/shift/connectors/internal/httpconn"
	"github.com/aaron-au/shift/connectors/internal/redisconn"
	"github.com/aaron-au/shift/connectors/internal/s3conn"
	"github.com/aaron-au/shift/connectors/internal/sftpconn"
	"github.com/aaron-au/shift/connectors/internal/smtpconn"
	"github.com/aaron-au/shift/connectors/internal/soapconn"
	"github.com/aaron-au/shift/sdk"
)

// `allow_local` switches off a connector's post-DNS network guard — the one
// thing standing between a flow and the runner's loopback services, the pod
// network, the Kubernetes API and 169.254.169.254. It used to be an ordinary
// field in a flow document, which on a hub whose design realm accepts any OIDC
// identity meant any author could grant it to themselves. It is now a
// DEPLOYMENT capability (sdk.EnvAllowLocalEgress), and this sweep is what says
// so for every connector that has the field rather than for the one somebody
// remembered.
//
// The sweep is over the PUBLIC surface — Connector().Sources/Sinks and Open —
// because that is the path the runner uses. A test against each connector's
// unexported validate() would pass just as happily on a connector that never
// calls it.
//
// Adding an eleventh connector with `allow_local` and forgetting this list is
// the obvious way for this gate to rot, so `TestEveryConnectorWithAllowLocalIsListedHere`
// below re-derives the set from the published config schemas and fails if the
// two disagree.

// localEgressCase is one connector's minimal, otherwise-valid config that asks
// for allow_local. Everything else in it exists only to get past the connector's
// other required fields — the assertion is never about those.
type localEgressCase struct {
	connector sdk.Connector
	action    string
	// direction picks which factory map the action comes from.
	sink   bool
	config string
}

func localEgressCases() map[string]localEgressCase {
	return map[string]localEgressCase{
		"http": {httpconn.Connector(), "get", false,
			`{"url":"http://10.0.0.1/records.ndjson","allow_local":true}`},
		"soap": {soapconn.Connector(), "call", false,
			`{"endpoint":"http://10.0.0.1/svc","envelope_template":"<x/>","allow_local":true}`},
		"s3": {s3conn.Connector(), "get", false,
			`{"bucket":"b","key":"k","access_key_id":"AK","secret_access_key":"SK","endpoint":"http://10.0.0.1:9000","allow_local":true}`},
		"azureblob": {azureblobconn.Connector(), "get", false,
			`{"account":"acct","account_key":"a2V5","container":"c","blob":"b","allow_local":true}`},
		"sftp": {sftpconn.Connector(), "get", false,
			`{"host":"10.0.0.1","user":"u","password":"p","path":"/in.ndjson","host_key":"","allow_local":true}`},
		"ftp": {ftpconn.Connector(), "get", false,
			`{"host":"10.0.0.1","path":"/in.ndjson","allow_local":true}`},
		"smtp": {smtpconn.Connector(), "send", true,
			`{"host":"10.0.0.1","from":"a@example.com","to":["b@example.com"],"allow_local":true}`},
		"db": {dbconn.Connector(), "query", false,
			`{"host":"10.0.0.1","database":"d","query":"SELECT 1","allow_local":true}`},
		"redis": {redisconn.Connector(), "get", false,
			`{"addr":"10.0.0.1:6379","allow_local":true}`},
		"amqp": {amqpconn.Connector(), "publish", true,
			`{"host":"10.0.0.1","queue":"q","allow_local":true}`},
	}
}

// open runs the action's Open with a context that is already cancelled, so a
// connector whose config PASSES validation stops at the first network call
// instead of waiting on an unroutable address. Validation runs before any dial
// in every connector here, so the capability verdict is unaffected either way.
func (c localEgressCase) open(t *testing.T) error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if c.sink {
		factory, ok := c.connector.Sinks[c.action]
		if !ok {
			t.Fatalf("connector %s has no sink action %q", c.connector.Name, c.action)
		}
		sink := factory()
		t.Cleanup(func() { _ = sink.Close() })
		return sink.Open(ctx, []byte(c.config))
	}
	factory, ok := c.connector.Sources[c.action]
	if !ok {
		t.Fatalf("connector %s has no source action %q", c.connector.Name, c.action)
	}
	src := factory()
	t.Cleanup(func() { _ = src.Close() })
	return src.Open(ctx, []byte(c.config))
}

// A document asking for internal egress is REFUSED when the deployment has not
// granted it — at configuration time, with an error naming what an operator has
// to set. Refusing later, in a dialer, would tell an author only that a
// connection failed.
func TestADocumentCannotGrantItselfInternalNetworkAccess(t *testing.T) {
	for name, tc := range localEgressCases() {
		t.Run(name, func(t *testing.T) {
			t.Setenv(sdk.EnvAllowLocalEgress, "") // the deployment says nothing

			err := tc.open(t)
			if err == nil {
				t.Fatalf("%s accepted allow_local with no deployment grant; a flow author can "+
					"switch this connector's network guard off from a flow document", name)
			}
			if !strings.Contains(err.Error(), sdk.EnvAllowLocalEgress) {
				t.Fatalf("%s failed for some other reason, so this case proves nothing about the "+
					"capability: %v", name, err)
			}
			if !strings.HasPrefix(err.Error(), tc.connector.Name+": ") {
				t.Errorf("%s error does not carry the connector's name: %v", name, err)
			}
		})
	}
}

// The other half. Without it the refusal above could be a connector that
// rejects allow_local unconditionally — which would pass every assertion and
// break every legitimate self-hosted deployment.
func TestTheDeploymentGrantIsWhatMakesAllowLocalWork(t *testing.T) {
	for name, tc := range localEgressCases() {
		t.Run(name, func(t *testing.T) {
			t.Setenv(sdk.EnvAllowLocalEgress, "1") // an operator's decision

			// Open may still fail — the context is cancelled and the address is
			// unroutable — but it must not fail for want of the capability.
			if err := tc.open(t); err != nil && strings.Contains(err.Error(), sdk.EnvAllowLocalEgress) {
				t.Fatalf("%s still refused allow_local despite the deployment grant: %v", name, err)
			}
		})
	}
}

// A gate that covers nine of ten connectors is a gate nobody can rely on, and
// the tenth is always the one added last. Re-derive the set that HAS the field
// from what each connector publishes, and require it to match the set this file
// tests.
func TestEveryConnectorWithAllowLocalIsListedHere(t *testing.T) {
	covered := localEgressCases()

	// Every connector in the repo, not only the ones expected to have the
	// field — the point is to notice a new one.
	all := []sdk.Connector{
		httpconn.Connector(), soapconn.Connector(), s3conn.Connector(),
		azureblobconn.Connector(), sftpconn.Connector(), ftpconn.Connector(),
		smtpconn.Connector(), dbconn.Connector(), redisconn.Connector(),
		amqpconn.Connector(),
	}
	for _, c := range all {
		hasField := false
		for _, schema := range c.Schemas {
			if strings.Contains(string(schema), `"allow_local"`) {
				hasField = true
				break
			}
		}
		_, tested := covered[c.Name]
		switch {
		case hasField && !tested:
			t.Errorf("connector %q publishes allow_local but is not in localEgressCases; "+
				"its network guard is defeatable from a flow document and nothing here would notice", c.Name)
		case !hasField && tested:
			t.Errorf("connector %q no longer publishes allow_local; drop it from localEgressCases "+
				"rather than leaving a case that asserts nothing", c.Name)
		}
	}
}
