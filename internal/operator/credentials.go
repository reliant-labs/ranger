package operator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/reliant-labs/forge/pkg/apikey"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	connect "connectrpc.com/connect/v2"

	apikeysv1 "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
)

// orphanGrace is how old a key must be before the orphan sweep may revoke it:
// minting and writing the Secret are two steps, and a concurrent reconcile
// (or a lagging replica) must never have its key revoked between them
// (docs/design/operator.md, Decision 5). The sweep also abandons itself when
// more than half of it has passed since it read the Secrets (M2b).
const orphanGrace = 2 * time.Minute

// keyPageSize is how many keys one ListAPIKeys call asks for: the API's
// maximum. There is no cap on the total (H1): every page is walked.
const keyPageSize = 1000

// credState is what one reconcile knows about the CR's keys. Ranger's key list
// is the ledger (Decision 5); this is its working copy for one reconcile.
type credState struct {
	// keys are the CR's unrevoked keys by lookup prefix, as listed and then
	// updated by this reconcile's mints and revocations.
	keys map[string]*apikeysv1.APIKey
	// jobID is the id of the Ranger job the keys must be scoped to.
	jobID string
	grace time.Duration
	// seen are the credential statuses found or written this reconcile.
	seen map[string]v1alpha1.CredentialStatus
}

// listKeyPages walks every page of the CR's keys (name prefix; unrevoked),
// calling fn on each page. The pages are in keyset order, so what fn revokes
// between pages cannot make a later page skip a key. fn may stop the walk by
// returning an error.
func (run *run) listKeyPages(ctx context.Context, fn func(page []*apikeysv1.APIKey) error) error {
	prefix := v1alpha1.KeyNamePrefix(run.instance(), string(run.rj.UID))
	token := ""
	for {
		lctx, cancel := rangerCtx(ctx)
		resp, err := run.r.d.APIKeys.ListAPIKeys(lctx, &apikeysv1.ListAPIKeysRequest{NamePrefix: &prefix, PageSize: keyPageSize, PageToken: token})
		cancel()
		if err != nil {
			return rangerFailure("listing the API keys", err)
		}
		var page []*apikeysv1.APIKey
		for _, k := range resp.GetApiKeys() {
			// The server filters by name; checked again because everything we do
			// with these keys is a revocation.
			if k.GetRevokedAt() == nil && strings.HasPrefix(k.GetName(), prefix) {
				page = append(page, k)
			}
		}
		if err := fn(page); err != nil {
			return err
		}
		if token = resp.GetNextPageToken(); token == "" {
			return nil
		}
	}
}

// listKeys lists all of the CR's unrevoked keys, every page.
func (run *run) listKeys(ctx context.Context) ([]*apikeysv1.APIKey, error) {
	var keys []*apikeysv1.APIKey
	err := run.listKeyPages(ctx, func(page []*apikeysv1.APIKey) error {
		keys = append(keys, page...)
		return nil
	})
	return keys, err
}

// revoke revokes one key now. A key that is already gone counts as revoked.
func (run *run) revoke(ctx context.Context, cs *credState, prefix, reason string) error {
	return run.revokeAt(ctx, cs, prefix, reason, nil)
}

// revokeAt revokes a key at a future time (L2): Ranger makes the key's expiry
// the earlier of its own and at, so the key dies server-side whatever happens
// to the operator. at nil revokes now.
func (run *run) revokeAt(ctx context.Context, cs *credState, prefix, reason string, at *time.Time) error {
	req := &apikeysv1.RevokeAPIKeyRequest{Prefix: prefix}
	if at != nil {
		req.At = timestamppb.New(*at)
	}
	rctx, cancel := rangerCtx(ctx)
	defer cancel()
	_, err := run.r.d.APIKeys.RevokeAPIKey(rctx, req)
	if err != nil && !isCode(err, connect.CodeNotFound) {
		return rangerFailure("revoking an API key", err)
	}
	if cs != nil {
		if k := cs.keys[prefix]; k != nil && at != nil {
			k.ExpiresAt = req.At
		} else if at == nil {
			delete(cs.keys, prefix)
		}
	}
	if at == nil {
		metrics.RecordOperatorKeyRevoked(ctx, reason)
	}
	run.log.InfoContext(ctx, "API key revoked", "prefix", prefix, "reason", reason, "at", at)
	return nil
}

// revokeKeysOfJob revokes every key of this RangerJob scoped to a job it does
// not own (any more): a key must not outlive the ownership it was minted
// under (M2a).
func (run *run) revokeKeysOfJob(ctx context.Context, jobID string) error {
	if jobID == "" {
		return nil
	}
	return run.listKeyPages(ctx, func(page []*apikeysv1.APIKey) error {
		for _, k := range page {
			if k.GetJobId() == jobID {
				if err := run.revoke(ctx, nil, k.GetPrefix(), metrics.RevokeRemoved); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// syncCredentials is Decision 5: per credential, find or mint a valid key and
// keep its Secret in step; then remove and sweep.
func (run *run) syncCredentials(ctx context.Context) (err error) {
	rj := run.rj
	keys, err := run.listKeys(ctx)
	if err != nil {
		return err
	}
	cs := &credState{
		keys:  make(map[string]*apikeysv1.APIKey, len(keys)),
		jobID: run.job.GetJob().GetId(),
		grace: rj.Spec.GracePeriod(),
		seen:  map[string]v1alpha1.CredentialStatus{},
	}
	for _, k := range keys {
		cs.keys[k.GetPrefix()] = k
	}

	// Whatever happens below, a reconcile that got as far as listing the keys
	// sweeps the ones nothing holds (H1): a credential that fails or is
	// refused must not stop the collection of the keys earlier failures left.
	// The sweep reads the Secrets live, so a failed credential does not make
	// its view unreliable.
	defer func() {
		run.keepCredentialStatus(cs)
		run.reportRetiring(cs)
		if serr := run.sweepOrphans(ctx, cs); serr != nil && err == nil {
			err = serr
		}
	}()

	var refused error
	for _, c := range rj.Spec.Credentials {
		cerr := run.ensureCredential(ctx, cs, c)
		if cerr == nil {
			continue
		}
		var ref *refusal
		if !errors.As(cerr, &ref) {
			return cerr
		}
		// A refusal for one credential (a foreign Secret) does not stop the
		// others.
		if refused == nil {
			refused = cerr
		}
	}

	// Every credential was examined (a refusal is final for this spec), so a
	// requested rotation is done as far as status is concerned; each Secret
	// records the rotation it was minted for itself, which is what decides
	// whether it is re-minted.
	run.status.ObservedRotation = rj.Annotations[v1alpha1.AnnotationRotate]

	if refused == nil {
		if err := run.removeUnlisted(ctx, cs); err != nil {
			return err
		}
	}
	return refused
}

// reportRetiring derives status.retiringKeys from the listed keys: a key that
// has an expiry still ahead is a replaced key living out its grace (L2).
// Status is a report, so a lost status write loses nothing: the next
// reconcile derives it again from Ranger.
func (run *run) reportRetiring(cs *credState) {
	uidPrefix := v1alpha1.KeyNamePrefix(run.instance(), string(run.rj.UID))
	var out []v1alpha1.RetiringKey
	for _, k := range sortedKeys(cs.keys) {
		if k.GetExpiresAt() == nil || !k.GetExpiresAt().AsTime().After(run.now) {
			continue
		}
		out = append(out, v1alpha1.RetiringKey{
			KeyPrefix:   k.GetPrefix(),
			SecretName:  strings.TrimPrefix(k.GetName(), uidPrefix),
			RevokeAfter: metaTime(k.GetExpiresAt().AsTime()),
		})
		if d := k.GetExpiresAt().AsTime().Sub(run.now); run.requeue == 0 || d < run.requeue {
			run.requeue = max(d, time.Second)
		}
	}
	run.status.RetiringKeys = out
}

// keepCredentialStatus reports the credentials this reconcile saw, in spec
// order. A credential this reconcile could not examine keeps its previous
// status entry rather than vanishing from the report; entries of credentials
// that left the spec are dropped only when they were cleaned up (see
// removeUnlisted, which deletes them from status).
func (run *run) keepCredentialStatus(cs *credState) {
	var out []v1alpha1.CredentialStatus
	in := map[string]bool{}
	for _, c := range run.rj.Spec.Credentials {
		in[c.SecretName] = true
		if s, ok := cs.seen[c.SecretName]; ok {
			out = append(out, s)
			continue
		}
		for _, old := range run.status.Credentials {
			if old.SecretName == c.SecretName {
				out = append(out, old)
				break
			}
		}
	}
	for _, old := range run.status.Credentials {
		if !in[old.SecretName] {
			out = append(out, old)
		}
	}
	run.status.Credentials = out
}

// keyName is the Ranger key name of a credential.
func (run *run) keyName(c v1alpha1.Credential) string {
	return v1alpha1.KeyName(run.instance(), string(run.rj.UID), c.SecretName)
}

func roleOf(role string) apikeysv1.APIKeyRole {
	switch role {
	case v1alpha1.RoleDataplane:
		return apikeysv1.APIKeyRole_API_KEY_ROLE_DATAPLANE
	case v1alpha1.RoleRouting:
		return apikeysv1.APIKeyRole_API_KEY_ROLE_ROUTING
	case v1alpha1.RoleProxy:
		return apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY
	}
	return apikeysv1.APIKeyRole_API_KEY_ROLE_UNSPECIFIED
}

// keyLive reports whether a listed key authorizes the current job right now:
// unrevoked (the list excludes the rest), unexpired and scoped to this job's
// id (a recreated job has a new id, which kills the old keys).
func (run *run) keyLive(cs *credState, k *apikeysv1.APIKey) bool {
	if k.GetRevokedAt() != nil || k.GetJobId() != cs.jobID {
		return false
	}
	if k.GetExpiresAt() != nil && !k.GetExpiresAt().AsTime().After(run.now) {
		return false
	}
	return true
}

// rotationOf is the rotate annotation the credential's Secret was minted for.
func rotationOf(s *corev1.Secret) string { return s.Annotations[v1alpha1.AnnotationSecretRotation] }

// ensureCredential brings one credential's key and Secret to the spec.
func (run *run) ensureCredential(ctx context.Context, cs *credState, c v1alpha1.Credential) error {
	sec, err := run.loadSecret(ctx, c.SecretName)
	if err != nil {
		return err
	}
	if sec == nil {
		return run.installKey(ctx, cs, c, nil)
	}
	if !run.ownsSecret(sec) {
		return run.conflict(c)
	}

	// Rotation (Decision 5): the Secret records the rotate annotation it was
	// minted for, so a rotation is done per credential, and one whose status
	// write was lost is not done twice.
	rotating := rotationOf(sec) != run.rj.Annotations[v1alpha1.AnnotationRotate]
	annotated := sec.Annotations[v1alpha1.AnnotationKeyPrefix]
	if !rotating {
		if k := run.validKey(cs, sec, c, annotated); k != nil {
			if err := run.syncSecretData(ctx, sec, c, nil); err != nil {
				return err
			}
			run.recordCredential(cs, c, k)
			return nil
		}
	}
	return run.installKey(ctx, cs, c, sec)
}

func (run *run) conflict(c v1alpha1.Credential) error {
	return &refusal{reason: v1alpha1.ReasonCredentialConflict, message: fmt.Sprintf(
		"Secret %s/%s already exists and is not owned by this RangerJob; the operator never overwrites a Secret it did not create (delete it or choose another secretName)",
		run.rj.Namespace, c.SecretName)}
}

// validKey returns the listed key a Secret holds if it is valid for the
// credential, nil otherwise. Valid (Decision 5): the Secret's key has the
// prefix its annotation names, that prefix is listed as unrevoked and
// unexpired, scoped to the current job id, with the requested role, and named
// for this credential.
func (run *run) validKey(cs *credState, sec *corev1.Secret, c v1alpha1.Credential, annotated string) *apikeysv1.APIKey {
	if annotated == "" {
		return nil
	}
	held, err := apikey.LookupPrefix(string(sec.Data[v1alpha1.SecretKeyAPIKey]))
	if err != nil || held != annotated {
		return nil
	}
	k := cs.keys[annotated]
	if k == nil || !run.keyLive(cs, k) || k.GetRole() != roleOf(c.Role) || k.GetName() != run.keyName(c) {
		return nil
	}
	return k
}

// mintedKey is a key just created: its secret exists only here and in the
// Secret it is about to be written to. It has no String method on purpose, and
// is never logged.
type mintedKey struct {
	key    string
	record *apikeysv1.APIKey
}

// mint creates a key scoped to the job id this reconcile read (M3): a job
// deleted and recreated under its name since has another id, which the server
// refuses (NotFound), so a key meant for the old job never reaches the new one.
func (run *run) mint(ctx context.Context, cs *credState, c v1alpha1.Credential) (*mintedKey, error) {
	mctx, cancel := rangerCtx(ctx)
	defer cancel()
	resp, err := run.r.d.APIKeys.CreateAPIKey(mctx, &apikeysv1.CreateAPIKeyRequest{
		Name:  run.keyName(c),
		Role:  roleOf(c.Role),
		Scope: &apikeysv1.CreateAPIKeyRequest_JobId{JobId: cs.jobID},
	})
	if isCode(err, connect.CodeNotFound) {
		return nil, &transientError{reason: reasonReconcileError, op: "minting an API key", err: errors.New("the Ranger job changed while it was being reconciled"), conflict: true}
	}
	if err != nil {
		return nil, rangerFailure("minting an API key", err)
	}
	rec := resp.GetApiKey()
	if rec.GetPrefix() == "" || resp.GetKey() == "" {
		return nil, &transientError{reason: v1alpha1.ReasonRangerUnavailable, op: "minting an API key", err: errors.New("ranger returned an incomplete key")}
	}
	cs.keys[rec.GetPrefix()] = rec
	metrics.RecordOperatorKeyMinted(ctx, c.Role)
	run.log.InfoContext(ctx, "API key minted", "secret", c.SecretName, "role", c.Role, "prefix", rec.GetPrefix())
	return &mintedKey{key: resp.GetKey(), record: rec}, nil
}

// installKey mints a key for the credential, stores it in the credential's
// Secret (creating the Secret when sec is nil) and retires the keys it
// replaces. A key whose Secret cannot be written is revoked at once, best
// effort (H1): it is held by nothing, and a retry mints another.
func (run *run) installKey(ctx context.Context, cs *credState, c v1alpha1.Credential, sec *corev1.Secret) error {
	mk, err := run.mint(ctx, cs, c)
	if err != nil {
		return err
	}
	var oldPrefix string
	if sec != nil {
		oldPrefix = sec.Annotations[v1alpha1.AnnotationKeyPrefix]
		err = run.syncSecretData(ctx, sec, c, mk)
	} else {
		oldPrefix, err = run.storeInNewSecret(ctx, c, mk)
	}
	if err != nil {
		run.abandonKey(ctx, cs, mk)
		return err
	}
	run.recordCredential(cs, c, mk.record)
	run.event(corev1.EventTypeNormal, "CredentialMinted", "Minted %s key %s for Secret %s", c.Role, mk.record.GetPrefix(), c.SecretName)
	return run.retireReplaced(ctx, cs, c, mk.record.GetPrefix(), oldPrefix)
}

// abandonKey revokes a key that was minted but could not be stored. Failing to
// is not fatal: the sweep collects it once it is old enough.
func (run *run) abandonKey(ctx context.Context, cs *credState, mk *mintedKey) {
	// The context may be the very thing that failed (cancelled, timed out):
	// the revocation gets its own deadline.
	if err := run.revoke(context.WithoutCancel(ctx), cs, mk.record.GetPrefix(), metrics.RevokeOrphaned); err != nil {
		run.log.WarnContext(ctx, "could not revoke an API key that was not stored; the sweep will", "prefix", mk.record.GetPrefix(), "error", err)
	}
}

// storeInNewSecret creates the credential's Secret. When the create finds one
// already there (the informer lagged, or another writer raced us) the Secret is
// read directly: this RangerJob's own is updated in place, and anyone else's
// is left alone. It returns the prefix of the key the Secret held before, if
// any. On error the caller revokes the key it minted.
func (run *run) storeInNewSecret(ctx context.Context, c v1alpha1.Credential, mk *mintedKey) (string, error) {
	err := run.createSecret(ctx, c, mk)
	if err == nil {
		return "", nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return "", kubeFailure("create Secret "+c.SecretName, err)
	}
	got, err := run.getSecretDirect(ctx, c.SecretName)
	if err != nil {
		return "", err
	}
	if got == nil {
		return "", &transientError{reason: reasonReconcileError, op: "create Secret " + c.SecretName, err: errors.New("the Secret vanished while it was being created"), conflict: true}
	}
	if !run.ownsSecret(got) {
		return "", run.conflict(c)
	}
	return got.Annotations[v1alpha1.AnnotationKeyPrefix], run.syncSecretData(ctx, got, c, mk)
}

// retireReplaced retires the keys a new key replaces: every other key listed
// for the same credential, and the one the Secret held. A replaced key that
// still works lives on for the grace period (pods read envFrom only at
// start) and is told to expire then, in Ranger (L2); one that is already dead,
// or a grace of 0, is revoked now. A key that already has an expiry is already
// on its way out.
func (run *run) retireReplaced(ctx context.Context, cs *credState, c v1alpha1.Credential, newPrefix, oldPrefix string) error {
	name := run.keyName(c)
	var old []*apikeysv1.APIKey
	for _, k := range cs.keys {
		if k.GetPrefix() != newPrefix && (k.GetName() == name || k.GetPrefix() == oldPrefix) {
			old = append(old, k)
		}
	}
	slices.SortFunc(old, func(a, b *apikeysv1.APIKey) int { return strings.Compare(a.GetPrefix(), b.GetPrefix()) })
	for _, k := range old {
		if cs.grace > 0 && run.keyLive(cs, k) {
			if k.GetExpiresAt() != nil {
				continue
			}
			at := run.now.Add(cs.grace)
			if err := run.revokeAt(ctx, cs, k.GetPrefix(), metrics.RevokeRotated, &at); err != nil {
				return err
			}
			run.event(corev1.EventTypeNormal, "KeyRetiring", "Key %s of Secret %s is replaced and stays valid until %s", k.GetPrefix(), c.SecretName, at.UTC().Format(time.RFC3339))
			continue
		}
		if err := run.revoke(ctx, cs, k.GetPrefix(), metrics.RevokeRotated); err != nil {
			return err
		}
	}
	return nil
}

func (run *run) recordCredential(cs *credState, c v1alpha1.Credential, k *apikeysv1.APIKey) {
	minted := run.now
	if k.GetCreatedAt() != nil {
		minted = k.GetCreatedAt().AsTime()
	}
	cs.seen[c.SecretName] = v1alpha1.CredentialStatus{
		Role:       c.Role,
		SecretName: c.SecretName,
		KeyPrefix:  k.GetPrefix(),
		MintedAt:   metaTime(minted),
	}
}

// removeUnlisted cleans up credentials that left the spec: their keys are
// revoked at once (reason removed) and their Secrets deleted, only if this
// CR owns them. Keys are found by name in Ranger's list; the Secrets by
// listing this CR's Secrets, which costs an API call, so it happens only when
// something says there may be one (a key, or a status entry, for a
// credential no longer in the spec).
func (run *run) removeUnlisted(ctx context.Context, cs *credState) error {
	uid := string(run.rj.UID)
	in := map[string]bool{}
	for _, c := range run.rj.Spec.Credentials {
		in[c.SecretName] = true
	}
	gone := map[string]bool{}
	for _, k := range sortedKeys(cs.keys) {
		name := strings.TrimPrefix(k.GetName(), v1alpha1.KeyNamePrefix(run.instance(), uid))
		if in[name] {
			continue
		}
		gone[name] = true
		if err := run.revoke(ctx, cs, k.GetPrefix(), metrics.RevokeRemoved); err != nil {
			return err
		}
	}
	for _, s := range run.status.Credentials {
		if !in[s.SecretName] {
			gone[s.SecretName] = true
		}
	}
	if len(gone) == 0 {
		return nil
	}
	if err := run.deleteOwnedSecrets(ctx, in); err != nil {
		return err
	}
	run.status.Credentials = slices.DeleteFunc(run.status.Credentials, func(s v1alpha1.CredentialStatus) bool { return !in[s.SecretName] })
	return nil
}

// ownedSecretSelector selects the credential Secrets of this RangerJob (by
// UID: a name may not fit a label value) under this operator instance.
func (run *run) ownedSecretSelector() string {
	return v1alpha1.LabelRangerJobUID + "=" + string(run.rj.UID) + "," + v1alpha1.LabelOperatorInstance + "=" + run.instance()
}

// listOwnedSecrets lists this RangerJob's Secrets from the API server.
func (run *run) listOwnedSecrets(ctx context.Context) (*unstructured.UnstructuredList, error) {
	lctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	defer cancel()
	list, err := run.secrets().List(lctx, metav1.ListOptions{LabelSelector: run.ownedSecretSelector()})
	if err != nil {
		return nil, kubeFailure("list Secrets", err)
	}
	return list, nil
}

// deleteOwnedSecrets deletes this CR's Secrets that are not in keep.
func (run *run) deleteOwnedSecrets(ctx context.Context, keep map[string]bool) error {
	list, err := run.listOwnedSecrets(ctx)
	if err != nil {
		return err
	}
	for i := range list.Items {
		u := &list.Items[i]
		if keep[u.GetName()] || !ownedBy(u, run.rj.UID) {
			continue
		}
		uid := u.GetUID()
		dctx, dcancel := context.WithTimeout(ctx, kubeCallTimeout)
		err := run.secrets().Delete(dctx, u.GetName(), metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		dcancel()
		if err != nil && !apierrors.IsNotFound(err) {
			return kubeFailure("delete Secret "+u.GetName(), err)
		}
	}
	return nil
}

// sweepOrphans revokes this CR's keys that no Secret holds, once they are old
// enough not to be a mint in progress (H1, M2b).
//
// What holds a key is read from the API server right now, not from the cache:
// a cache that has not yet seen a newer leader's Secret would make that
// leader's key look orphaned. And the sweep gives up when more than half the
// grace has passed since it read the Secrets, checked before each revocation
// on the injected clock, so a paused process cannot act on a view that old.
// Keys that carry an expiry are never swept: they are a replaced key living
// out its grace (L2), or someone's deliberate choice.
func (run *run) sweepOrphans(ctx context.Context, cs *credState) error {
	list, err := run.listOwnedSecrets(ctx)
	if err != nil {
		return nil // no reliable view of the Secrets, no sweep; the next reconcile tries again
	}
	listedAt := run.r.d.Clock.Now()
	held := map[string]bool{}
	for i := range list.Items {
		u := &list.Items[i]
		if p := u.GetAnnotations()[v1alpha1.AnnotationKeyPrefix]; p != "" {
			held[p] = true
		}
		if s, derr := secretFromUnstructured(u); derr == nil {
			if p, perr := apikey.LookupPrefix(string(s.Data[v1alpha1.SecretKeyAPIKey])); perr == nil {
				held[p] = true
			}
		}
	}
	// Oldest first: the likeliest orphans go before the sweep's window closes.
	candidates := sortedKeys(cs.keys)
	slices.SortStableFunc(candidates, func(a, b *apikeysv1.APIKey) int {
		return a.GetCreatedAt().AsTime().Compare(b.GetCreatedAt().AsTime())
	})
	for _, k := range candidates {
		if held[k.GetPrefix()] || k.GetExpiresAt() != nil || k.GetCreatedAt() == nil {
			continue
		}
		now := run.r.d.Clock.Now()
		if now.Sub(listedAt) > orphanGrace/2 {
			run.log.WarnContext(ctx, "orphan sweep abandoned: the Secrets it read are too old")
			return nil
		}
		if now.Sub(k.GetCreatedAt().AsTime()) < orphanGrace {
			continue
		}
		if err := run.revoke(ctx, cs, k.GetPrefix(), metrics.RevokeOrphaned); err != nil {
			return err
		}
	}
	return nil
}

func sortedKeys(m map[string]*apikeysv1.APIKey) []*apikeysv1.APIKey {
	out := make([]*apikeysv1.APIKey, 0, len(m))
	for _, k := range m {
		out = append(out, k)
	}
	slices.SortFunc(out, func(a, b *apikeysv1.APIKey) int { return strings.Compare(a.GetPrefix(), b.GetPrefix()) })
	return out
}

// ---- Secrets ----

func secretFromUnstructured(u *unstructured.Unstructured) (*corev1.Secret, error) {
	s := &corev1.Secret{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, s); err != nil {
		return nil, fmt.Errorf("decode Secret %s/%s: %w", u.GetNamespace(), u.GetName(), err)
	}
	return s, nil
}

func secretToUnstructured(s *corev1.Secret) (*unstructured.Unstructured, error) {
	cp := s.DeepCopy()
	cp.APIVersion, cp.Kind = "v1", "Secret"
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(cp)
	if err != nil {
		return nil, fmt.Errorf("encode Secret %s/%s: %w", s.Namespace, s.Name, err)
	}
	return &unstructured.Unstructured{Object: m}, nil
}

// loadSecret reads a credential Secret: from the informer cache, and, when the
// cache says it is missing, directly from the API server. The cache lags our
// own writes, and a mint is worth avoiding when the Secret is there.
func (run *run) loadSecret(ctx context.Context, name string) (*corev1.Secret, error) {
	u, err := run.r.d.Secrets(run.rj.Namespace, name)
	switch {
	case err == nil:
		s, derr := secretFromUnstructured(u)
		if derr != nil {
			return nil, derr
		}
		return s, nil
	case apierrors.IsNotFound(err):
		return run.getSecretDirect(ctx, name)
	default:
		return nil, kubeFailure("read Secret "+name, err)
	}
}

// getSecretDirect reads a Secret from the API server; nil when it is missing.
func (run *run) getSecretDirect(ctx context.Context, name string) (*corev1.Secret, error) {
	gctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	defer cancel()
	u, err := run.secrets().Get(gctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, kubeFailure("read Secret "+name, err)
	}
	return secretFromUnstructured(u)
}

func ownedBy(u *unstructured.Unstructured, uid types.UID) bool {
	for _, o := range u.GetOwnerReferences() {
		if o.UID == uid && o.Controller != nil && *o.Controller {
			return true
		}
	}
	return false
}

// ownsSecret: the Secret has a controller owner reference to this CR. A
// Secret without one is somebody else's, however it is labelled.
func (run *run) ownsSecret(s *corev1.Secret) bool {
	for _, o := range s.OwnerReferences {
		if o.UID == run.rj.UID && o.Controller != nil && *o.Controller {
			return true
		}
	}
	return false
}

func (run *run) ownerRef() metav1.OwnerReference {
	t := true
	return metav1.OwnerReference{
		APIVersion:         v1alpha1.APIVersion,
		Kind:               v1alpha1.Kind,
		Name:               run.rj.Name,
		UID:                run.rj.UID,
		Controller:         &t,
		BlockOwnerDeletion: &t,
	}
}

// secretData is the non-key data of a credential Secret: where and what the
// workload connects to. The key itself (RANGER_API_KEY) is set separately.
func (run *run) secretData() map[string]string {
	job := run.job.GetJob()
	return map[string]string{
		v1alpha1.SecretKeyURL:       run.r.d.AdvertiseURL,
		v1alpha1.SecretKeyNamespace: job.GetNamespace(),
		v1alpha1.SecretKeyJob:       job.GetName(),
	}
}

func (run *run) createSecret(ctx context.Context, c v1alpha1.Credential, mk *mintedKey) error {
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: c.SecretName, Namespace: run.rj.Namespace},
		Type:       corev1.SecretTypeOpaque,
	}
	run.applySecret(s, mk)
	u, err := secretToUnstructured(s)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	defer cancel()
	_, err = run.secrets().Create(cctx, u, metav1.CreateOptions{})
	return err
}

// applySecret sets everything the operator owns in a credential Secret:
// labels, owner reference and data. mk is nil when the key stays as it is.
func (run *run) applySecret(s *corev1.Secret, mk *mintedKey) {
	if s.Labels == nil {
		s.Labels = map[string]string{}
	}
	s.Labels[v1alpha1.LabelManagedBy] = v1alpha1.ManagedBy
	s.Labels[v1alpha1.LabelRangerJobUID] = string(run.rj.UID)
	s.Labels[v1alpha1.LabelOperatorInstance] = run.instance()
	if s.Data == nil {
		s.Data = map[string][]byte{}
	}
	for k, v := range run.secretData() {
		s.Data[k] = []byte(v)
	}
	if mk != nil {
		s.Data[v1alpha1.SecretKeyAPIKey] = []byte(mk.key)
		if s.Annotations == nil {
			s.Annotations = map[string]string{}
		}
		s.Annotations[v1alpha1.AnnotationKeyPrefix] = mk.record.GetPrefix()
		// The rotation this key was minted for: a rotation is done per Secret.
		if rot := run.rj.Annotations[v1alpha1.AnnotationRotate]; rot != "" {
			s.Annotations[v1alpha1.AnnotationSecretRotation] = rot
		} else {
			delete(s.Annotations, v1alpha1.AnnotationSecretRotation)
		}
	}
	if !run.ownsSecret(s) {
		s.OwnerReferences = append(s.OwnerReferences, run.ownerRef())
	}
}

// syncSecretData writes sec when a new key is being stored (mk != nil) or
// when its labels, owner reference or non-key data drifted (a changed
// advertise URL, an edited label). The update carries sec's resourceVersion,
// so a concurrent writer is a conflict, retried at once, never overwritten.
func (run *run) syncSecretData(ctx context.Context, sec *corev1.Secret, c v1alpha1.Credential, mk *mintedKey) error {
	want := sec.DeepCopy()
	run.applySecret(want, mk)
	if mk == nil && secretEqual(sec, want) {
		return nil
	}
	u, err := secretToUnstructured(want)
	if err != nil {
		return err
	}
	uctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	defer cancel()
	if _, err := run.secrets().Update(uctx, u, metav1.UpdateOptions{}); err != nil {
		return kubeFailure("update Secret "+c.SecretName, err)
	}
	return nil
}

func secretEqual(a, b *corev1.Secret) bool {
	if len(a.Labels) != len(b.Labels) || len(a.Data) != len(b.Data) || len(a.OwnerReferences) != len(b.OwnerReferences) {
		return false
	}
	for k, v := range a.Labels {
		if b.Labels[k] != v {
			return false
		}
	}
	for k, v := range a.Data {
		if !bytes.Equal(b.Data[k], v) {
			return false
		}
	}
	return true
}
