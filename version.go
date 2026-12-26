package main

import (
	"runtime/debug"

	"github.com/Chocapikk/pgread/pgdump"
)

// devVersion is what pgdump.Version holds when no release version was linked in.
const devVersion = "dev"

// buildVersion returns the version of the running binary.
//
// A release binary, or a distribution package, carries its version through
// -ldflags "-X github.com/Chocapikk/pgread/pgdump.Version=v1.2.3". A build from
// source does not, so the version the Go toolchain embeds is used instead:
// `go install github.com/Chocapikk/pgread@v1.2.3` records the tag, and `go build`
// in a checkout records a pseudo-version derived from the commit.
func buildVersion() string {
	if pgdump.Version != "" && pgdump.Version != devVersion {
		return pgdump.Version
	}

	info, ok := debug.ReadBuildInfo()
	if !ok || info.Main.Version == "" || info.Main.Version == "(devel)" {
		return devVersion
	}

	return info.Main.Version
}
