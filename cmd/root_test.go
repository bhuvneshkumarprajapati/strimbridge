package cmd

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestResolveAPIKeys(t *testing.T) {
	keys, err := resolveAPIKeys(nil)
	require.NoError(t, err)
	require.Nil(t, keys)
	keys, err = resolveAPIKeys([]string{" metadata ", "PRODUCE"})
	require.NoError(t, err)
	require.Equal(t, []int16{3, 0}, keys)
	for _, names := range [][]string{{}, {" "}, {"Metadata", ""}, {"Unknown"}, {"NoSuchAPI"}} {
		_, err := resolveAPIKeys(names)
		require.Error(t, err, "%q", names)
	}
}

func TestNoPositionals(t *testing.T) {
	for _, command := range []*cobra.Command{rootCmd, versionCmd} {
		require.NoError(t, command.ValidateArgs(nil))
		require.Error(t, command.ValidateArgs([]string{"extra"}))
	}
}

func TestStartingPortFlag(t *testing.T) {
	original := startingPort
	t.Cleanup(func() { startingPort = original })
	flag := rootCmd.Flags().Lookup("starting-port")
	require.Equal(t, "50000", flag.DefValue)
	for _, value := range []string{"0", "65536", "-1", "", "abc"} {
		require.Error(t, flag.Value.Set(value))
		require.Equal(t, original, startingPort)
	}
	for value, want := range map[string]string{"01000": "1000", "08080": "8080", "1": "1", "65535": "65535"} {
		require.NoError(t, flag.Value.Set(value))
		require.Equal(t, want, flag.Value.String())
	}
}
