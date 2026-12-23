package security_test

import "testing"

// JetStream control planes must work for every user, otherwise a real service
// would fail EnsureStreams/EnsureConsumer even though its data subjects pass.
func TestNATSAclJetStreamControl(t *testing.T) {
	c := connectACL(t, "riskd")
	for _, subject := range []string{"$JS.API.INFO", "$JS.API.STREAM.LIST", "$JS.API.STREAM.NAMES", "$JS.API.CONSUMER.CREATE.RISK.risk-transfer-initiated", "$JS.API.CONSUMER.MSG.NEXT.RISK.risk-transfer-initiated"} {
		c.mustPublish(t, subject)
		c.mustSubscribe(t, subject)
	}
	// A reply inbox for the request.
	c.mustSubscribe(t, "_INBOX.abc")
}
