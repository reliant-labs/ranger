package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/reliant-labs/forge/pkg/svcerr"
)

// Label syntax is Kubernetes', checked here by hand (a test compares it with
// apimachinery's validation, which non-test code must not import: the server
// binary stays free of the Kubernetes client libraries).
//
// protovalidate's pattern on Job.labels cannot say "prefix at most 253
// characters" and "name at most 63" together with a bounded key length, so it
// only bounds the key at 317 characters; these checks are what make a stored
// key a valid Kubernetes qualified name, which the operator relies on when it
// copies labels into Kubernetes objects.
const (
	maxLabelNameLen   = 63
	maxLabelPrefixLen = 253
	maxLabelValueLen  = 63
)

var (
	// dns1123Subdomain is a lowercase RFC 1123 subdomain.
	dns1123Subdomain = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
	// labelName is the name part of a qualified name and, possibly empty, a
	// label value.
	labelName = regexp.MustCompile(`^([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9]$`)
)

// validLabelKey reports whether k is a Kubernetes qualified name: an optional
// DNS-1123 subdomain prefix of at most 253 characters and "/", then a name of
// at most 63 characters.
func validLabelKey(k string) bool {
	parts := strings.Split(k, "/")
	var prefix, name string
	switch len(parts) {
	case 1:
		name = parts[0]
	case 2:
		prefix, name = parts[0], parts[1]
		if prefix == "" || len(prefix) > maxLabelPrefixLen || !dns1123Subdomain.MatchString(prefix) {
			return false
		}
	default:
		return false
	}
	return name != "" && len(name) <= maxLabelNameLen && labelName.MatchString(name)
}

// validLabelValue reports whether v is a Kubernetes label value: empty, or at
// most 63 characters of a valid name.
func validLabelValue(v string) bool {
	return v == "" || (len(v) <= maxLabelValueLen && labelName.MatchString(v))
}

// checkLabels refuses labels (or a precondition's labels) that are not
// Kubernetes syntax. what names the request field in the message.
func checkLabels(what string, labels map[string]string) error {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if !validLabelKey(k) {
			return svcerr.Wrap(svcerr.InvalidArgument(fmt.Sprintf("%s: %q is not a Kubernetes qualified name (an optional DNS-1123 subdomain prefix of at most 253 characters and \"/\", then a name of at most 63)", what, k)))
		}
		if !validLabelValue(labels[k]) {
			return svcerr.Wrap(svcerr.InvalidArgument(fmt.Sprintf("%s: the value of %q is not a Kubernetes label value (at most 63 characters of letters, digits, '-', '_' and '.', starting and ending alphanumeric)", what, k)))
		}
	}
	return nil
}

// lockAndCheckLabels is the first half of a conditional job write, to be run
// inside the transaction that makes the write: it locks the job's row
// (SELECT ... FOR UPDATE) and refuses with FailedPrecondition unless every
// expected label holds ("" meaning the label is absent). Because the lock is
// held until the write commits, nobody can change the labels in between, and
// a writer that was waiting for the lock re-reads them once it has it
// (READ COMMITTED) — so a stale precondition is refused rather than written
// over the new owner. A missing job is NotFound.
func (s *Service) lockAndCheckLabels(ctx context.Context, id string, expected map[string]string) error {
	var raw []byte
	err := s.deps.DB.QueryRow(ctx, `SELECT labels FROM jobs WHERE id = $1 FOR UPDATE`, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return svcerr.Wrap(svcerr.NotFound("job"))
	}
	if err != nil {
		return svcerr.Wrap(fmt.Errorf("lock job labels: %w", err))
	}
	stored := map[string]string{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &stored); err != nil {
			return svcerr.Wrap(fmt.Errorf("read job labels: %w", err))
		}
	}
	keys := make([]string, 0, len(expected))
	for k := range expected {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		have, present := stored[k]
		want := expected[k]
		switch {
		case want == "" && present:
			return svcerr.Wrap(svcerr.FailedPrecondition(fmt.Sprintf("job label %q is set (to %q) but expected_labels requires it to be absent", k, have)))
		case want != "" && !present:
			return svcerr.Wrap(svcerr.FailedPrecondition(fmt.Sprintf("job label %q is absent but expected_labels requires %q", k, want)))
		case want != "" && have != want:
			return svcerr.Wrap(svcerr.FailedPrecondition(fmt.Sprintf("job label %q is %q but expected_labels requires %q", k, have, want)))
		}
	}
	return nil
}
