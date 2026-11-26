// Package rangerclient is the plumbing shared by Ranger's client libraries,
// pkg/clerk (routing) and pkg/slicelet (serving): connection configuration
// and the assignment Watcher.
//
// Applications normally use clerk or slicelet rather than this package. It is
// public so other integrations (a proxy filter, another SDK) can reuse the
// Watcher, which implements Ranger's fail-static contract: the last assignment
// received is served forever, however long the server is unreachable.
//
// Only Ranger-owned types appear in the API: the generated Connect clients
// and protobuf messages live in an internal package.
package rangerclient
