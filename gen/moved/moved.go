// Package moved is all that is left of the github.com/reliant-labs/ranger/gen
// module: its packages are now part of github.com/reliant-labs/ranger, under
// the same import paths.
//
// The root module requires this version so that a build upgrading from one
// that required gen v0.8.0 or older does not get every package from both
// modules, which Go refuses as an ambiguous import.
package moved
