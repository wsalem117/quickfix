//go:build unix

package file

import (
	"os"
	"syscall"
	"testing"

	"github.com/quickfixgo/quickfix"
	"github.com/stretchr/testify/require"
)

// A full disk can cut a line of the index in half while the process runs on.
// The next message must not be written behind that half line. A limit on the
// size of a file cuts the write the same way.
func TestHalfWrittenLineOnAFullDisk(t *testing.T) {
	store, err := newFileStore(quickfix.SessionID{BeginString: "FIX.4.4", SenderCompID: "SENDER", TargetCompID: "TARGET"}, t.TempDir(), false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	require.NoError(t, store.SaveMessage(1, []byte("first")))
	index, err := os.Stat(store.headerFname)
	require.NoError(t, err)

	var old syscall.Rlimit
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old))
	full := old
	full.Cur = uint64(index.Size()) + 2
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &full))
	failed := store.SaveMessage(2, []byte("second"))
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old))
	require.Error(t, failed)

	require.NoError(t, store.SaveMessage(2, []byte("second")))
	require.NoError(t, store.SaveMessage(3, []byte("third")))
	msgs, err := store.GetMessages(1, 3)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("first"), []byte("second"), []byte("third")}, msgs)
}
