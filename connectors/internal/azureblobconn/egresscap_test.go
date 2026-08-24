package azureblobconn

import (
	"testing"

	"github.com/aaron-au/shift/sdk"
)

// allowLocalEgress grants the DEPLOYMENT capability that lets this connector
// accept a document setting `allow_local` (see sdk.RequireLocalEgress).
//
// Tests here target loopback servers, which is exactly the position a
// self-hosted single-box deployment is in — and they have to grant it the way
// an operator would, from the runner's environment, because a flow document
// cannot grant itself the internal network. A test that forgets this call fails
// with the capability error rather than silently reaching the network.
func allowLocalEgress(t *testing.T) {
	t.Helper()
	t.Setenv(sdk.EnvAllowLocalEgress, "1")
}
