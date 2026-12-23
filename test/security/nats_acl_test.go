package security_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
)

const natsConfPath = "../../deploy/nats/nats.conf"

var (
	natsURL string
	natsErr error
)

// aclServer runs one NATS container from the shipped conf for the whole
// package, so every ACL assertion hits the real server-side configuration.
func aclServer(t *testing.T) string {
	t.Helper()
	if natsURL == "" {
		t.Fatalf("nats acl server: %v", natsErr)
	}
	return natsURL
}

func confUserPassword(t *testing.T, user string) string {
	t.Helper()
	src, err := os.ReadFile(natsConfPath)
	if err != nil {
		t.Fatalf("read nats.conf: %v", err)
	}
	re := regexp.MustCompile(`user:\s*"` + regexp.QuoteMeta(user) + `"\s*\n\s*password:\s*"([^"]+)"`)
	m := re.FindStringSubmatch(string(src))
	if m == nil {
		t.Fatalf("user %s with password missing from nats.conf", user)
	}
	return m[1]
}

type natsConn struct {
	nc     *nats.Conn
	mu     sync.Mutex
	denied []error
}

func connectACL(t *testing.T, user string) *natsConn {
	t.Helper()
	c := &natsConn{}
	nc, err := nats.Connect(aclServer(t),
		nats.UserInfo(user, confUserPassword(t, user)),
		nats.PermissionErrOnSubscribe(true),
		nats.Timeout(5*time.Second),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.denied = append(c.denied, err)
		}),
	)
	if err != nil {
		t.Fatalf("connect %s: %v", user, err)
	}
	t.Cleanup(nc.Close)
	c.nc = nc
	return c
}

func (c *natsConn) mustPublish(t *testing.T, subject string) {
	t.Helper()
	if err := c.nc.Publish(subject, []byte("x")); err != nil {
		t.Fatalf("publish %s: %v", subject, err)
	}
	if err := c.nc.FlushTimeout(time.Second); err != nil {
		t.Fatalf("flush after publish %s: %v", subject, err)
	}
	// Permissions are reported asynchronously; give the handler a moment.
	time.Sleep(20 * time.Millisecond)
	if errs := c.errorsFor("Publish", subject); len(errs) != 0 {
		t.Fatalf("publish %s denied: %v", subject, errs)
	}
}

func (c *natsConn) mustDenyPublish(t *testing.T, subject string) {
	t.Helper()
	if err := c.nc.Publish(subject, []byte("x")); err != nil {
		t.Fatalf("publish %s client error: %v", subject, err)
	}
	_ = c.nc.FlushTimeout(time.Second)
	waitFor(t, func() bool { return len(c.errorsFor("Publish", subject)) > 0 })
	for _, err := range c.errorsFor("Publish", subject) {
		if !errors.Is(err, nats.ErrPermissionViolation) {
			t.Fatalf("publish %s error = %v, want permission violation", subject, err)
		}
	}
}

// errorsFor returns the async errors that mention "<kind> to "<subject>"".
func (c *natsConn) errorsFor(kind, subject string) []error {
	needle := kind + ` to "` + subject + `"`
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []error
	for _, err := range c.denied {
		if strings.Contains(err.Error(), needle) {
			out = append(out, err)
		}
	}
	return out
}

// The server rejects a subscription asynchronously; NextMsg surfaces it.
func (c *natsConn) mustSubscribe(t *testing.T, subject string) {
	t.Helper()
	sub, err := c.nc.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("subscribe %s: %v", subject, err)
	}
	if _, err := sub.NextMsg(50 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		_ = sub.Unsubscribe()
		t.Fatalf("subscribe %s: next = %v, want timeout (allowed, no message)", subject, err)
	}
	if err := sub.Unsubscribe(); err != nil {
		t.Fatalf("unsubscribe %s: %v", subject, err)
	}
	time.Sleep(20 * time.Millisecond)
	if errs := c.errorsFor("Subscription", subject); len(errs) != 0 {
		t.Fatalf("subscribe %s denied: %v", subject, errs)
	}
}

func (c *natsConn) mustDenySubscribe(t *testing.T, subject string) {
	t.Helper()
	sub, err := c.nc.SubscribeSync(subject)
	if err != nil && !errors.Is(err, nats.ErrPermissionViolation) {
		t.Fatalf("subscribe %s error = %v, want permission violation", subject, err)
	}
	if err == nil {
		_, err = sub.NextMsg(500 * time.Millisecond)
		_ = sub.Unsubscribe()
		if !errors.Is(err, nats.ErrPermissionViolation) {
			t.Fatalf("subscribe %s: next = %v, want permission violation", subject, err)
		}
	}
	waitFor(t, func() bool { return len(c.errorsFor("Subscription", subject)) > 0 })
}

// The subject map from the code: each service publishes only its own events,
// audit, and DLQ; subscribes only its consumers' filters.
func TestNATSAclPerService(t *testing.T) {
	cases := []struct {
		user       string
		canPublish []string
		cannotPub  []string
		canSub     []string
		cannotSub  []string
	}{
		{
			user:       "riskd",
			canPublish: []string{"payflow.risk.approved.v1", "payflow.risk.rejected.v1", "payflow.audit.record.v1", "payflow.dlq.risk-transfer-initiated"},
			cannotPub:  []string{"payflow.transfer.initiated.v1", "payflow.ledger.funds.held.v1", "payflow.dlq.ledger-saga"},
			canSub:     []string{"payflow.transfer.initiated.v1"},
			cannotSub:  []string{"payflow.risk.approved.v1", "payflow.ledger.funds.held.v1", "payflow.transfer.completed.v1"},
		},
		{
			user:       "notificationd",
			canPublish: []string{"payflow.dlq.notification-transfer-events"},
			cannotPub:  []string{"payflow.transfer.completed.v1", "payflow.audit.record.v1", "payflow.risk.approved.v1"},
			canSub:     []string{"payflow.transfer.completed.v1", "payflow.transfer.failed.v1"},
			cannotSub:  []string{"payflow.transfer.initiated.v1", "payflow.risk.approved.v1"},
		},
		{
			user:       "ledgerd",
			canPublish: []string{"payflow.ledger.funds.held.v1", "payflow.ledger.funds.released.v1", "payflow.ledger.transfer.captured.v1", "payflow.audit.record.v1", "payflow.dlq.ledger-saga"},
			cannotPub:  []string{"payflow.ledger.hold.requested.v1", "payflow.risk.approved.v1", "payflow.transfer.completed.v1"},
			canSub:     []string{"payflow.ledger.hold.requested.v1", "payflow.ledger.capture.requested.v1", "payflow.ledger.release.requested.v1"},
			cannotSub:  []string{"payflow.ledger.funds.held.v1", "payflow.transfer.completed.v1"},
		},
		{
			user:       "transferd",
			canPublish: []string{"payflow.transfer.initiated.v1", "payflow.transfer.completed.v1", "payflow.transfer.failed.v1", "payflow.ledger.hold.requested.v1", "payflow.audit.record.v1", "payflow.dlq.transfer-saga-risk", "payflow.dlq.transfer-saga-ledger"},
			cannotPub:  []string{"payflow.risk.approved.v1", "payflow.ledger.funds.held.v1"},
			canSub:     []string{"payflow.risk.approved.v1", "payflow.risk.rejected.v1", "payflow.ledger.funds.held.v1", "payflow.ledger.capture.failed.v1"},
			cannotSub:  []string{"payflow.transfer.initiated.v1", "payflow.audit.record.v1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.user, func(t *testing.T) {
			c := connectACL(t, tc.user)
			for _, subject := range tc.canPublish {
				c.mustPublish(t, subject)
			}
			for _, subject := range tc.canSub {
				c.mustSubscribe(t, subject)
			}
			for _, subject := range tc.cannotPub {
				c.mustDenyPublish(t, subject)
			}
			for _, subject := range tc.cannotSub {
				c.mustDenySubscribe(t, subject)
			}
			// JetStream control and pull-consumer plumbing everyone needs.
			for _, subject := range []string{"$JS.API.INFO", "$JS.API.CONSUMER.MSG.NEXT.TRANSFER.test", "$JS.ACK.TRANSFER.test.1.1.1", "_INBOX.abc"} {
				c.mustPublish(t, subject)
				c.mustSubscribe(t, subject)
			}
		})
	}
}

// The specific claim of the ticket: riskd cannot forge transfer events.
func TestNATSAclRiskCannotPublishTransfer(t *testing.T) {
	c := connectACL(t, "riskd")
	for _, subject := range []string{"payflow.transfer.initiated.v1", "payflow.transfer.completed.v1", "payflow.transfer.failed.v1"} {
		c.mustDenyPublish(t, subject)
	}
	c.mustPublish(t, "payflow.risk.approved.v1")
}

func TestNATSAclWrongPasswordRejected(t *testing.T) {
	if _, err := nats.Connect(aclServer(t), nats.UserInfo("riskd", "wrong"), nats.Timeout(5*time.Second)); err == nil {
		t.Fatal("connect with wrong password succeeded, want authorization error")
	}
}

func TestNATSAclAnonymousRejected(t *testing.T) {
	if _, err := nats.Connect(aclServer(t), nats.Timeout(5*time.Second)); err == nil {
		t.Fatal("anonymous connect succeeded, want authorization error")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestMain owns the NATS container lifetime, since container cleanup bound to
// the first test would stop it before the rest of the package runs.
func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	src, err := os.ReadFile(natsConfPath)
	if err == nil {
		ctr, rerr := tcnats.Run(ctx, "nats:2.15-alpine", tcnats.WithConfigFile(bytes.NewReader(src)))
		if rerr != nil {
			natsErr = rerr
		} else {
			natsURL, natsErr = ctr.ConnectionString(ctx)
			code := m.Run()
			_ = ctr.Terminate(context.Background())
			os.Exit(code)
		}
	} else {
		natsErr = err
	}
	os.Exit(m.Run())
}
