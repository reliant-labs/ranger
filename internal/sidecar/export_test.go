package sidecar

// DrainCallerAllowed exposes the /drain source check to the black-box tests.
var DrainCallerAllowed = drainCallerAllowed

// NewJobCheck exposes the default LEASED check to the black-box tests.
var NewJobCheck = newJobCheck
