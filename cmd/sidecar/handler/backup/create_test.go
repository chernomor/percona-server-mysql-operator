package backup

import (
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSharedMySQLSocket(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mysql.sock")
	require.Empty(t, sharedMySQLSocket(dir), "keep the client default when there is no shared socket")

	require.NoError(t, os.WriteFile(path, nil, 0600))
	require.Empty(t, sharedMySQLSocket(dir), "a regular file must not override the client default")
	require.NoError(t, os.Remove(path))

	listener, err := net.Listen("unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	require.Equal(t, path, sharedMySQLSocket(dir))
}
