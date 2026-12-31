package propertytest

import (
	"os"
	"path/filepath"
	"testing"

	"hegel.dev/go/hegel"
)

func check(t *testing.T, body func(*hegel.T), opts ...hegel.Option) {
	t.Helper()

	hegel.Test(t, body, append([]hegel.Option{
		hegel.WithTestCases(propertyCases()),
		hegel.WithDatabase(filepath.Join("testdata", "hegel")),
		hegel.WithReplay(os.Getenv("PGLEDGER_HEGEL_REPLAY")),
	}, opts...)...)
}
