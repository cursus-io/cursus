package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRunRejectsIncompleteCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	require.Equal(t, 2, run([]string{"manifest"}, &stdout, &stderr))
	require.Contains(t, stderr.String(), "usage:")
}

func TestRunRejectsRemovedMigrationCommands(t *testing.T) {
	for _, args := range [][]string{
		{"manifest", "create", "--log-dir", t.TempDir()},
		{"consumer-metadata", "migrate", "--log-dir", t.TempDir()},
	} {
		var stdout, stderr bytes.Buffer
		require.Equal(t, 2, run(args, &stdout, &stderr))
		require.Empty(t, stdout.String())
		require.Contains(t, stderr.String(), "usage:")
	}
}

func TestRunManifestInspectWritesJSON(t *testing.T) {
	root := t.TempDir()
	var stdout, stderr bytes.Buffer
	require.Equal(t, 0, run([]string{"manifest", "inspect", "--log-dir", root}, &stdout, &stderr))
	require.JSONEq(t, `{"manifest_present":false,"topics":[]}`, stdout.String())
	require.Empty(t, stderr.String())
}

func TestRunBackupValidateRequiresManifest(t *testing.T) {
	root := t.TempDir()
	var stdout, stderr bytes.Buffer
	require.Equal(t, 1, run([]string{"backup", "validate", "--log-dir", root}, &stdout, &stderr))
	require.JSONEq(t, `{"ready":false,"inventory":{"manifest_present":false,"topics":[]},"transaction_journal":{"present":false,"record_count":0,"latest_transactions":0,"next_producer_epoch":0,"has_producer_epoch_watermark":false},"transaction_manifest":{"present":false},"snapshots":{"files":0,"legacy_files":0,"snapshots":0}}`, stdout.String())
	require.Contains(t, stderr.String(), "no topic metadata manifest is present")
}

func TestRunBackupValidateInspectionErrorProducesNoInventory(t *testing.T) {
	root := t.TempDir()
	manifest := filepath.Join(root, "__topic_metadata.json")
	require.NoError(t, os.WriteFile(manifest, []byte("invalid"), 0o600))

	var stdout, stderr bytes.Buffer
	require.Equal(t, 1, run([]string{"backup", "validate", "--log-dir", root}, &stdout, &stderr))
	require.Empty(t, stdout.String())
	require.Contains(t, stderr.String(), "decode topic metadata")
}

func TestRunBackupValidateIsReadOnly(t *testing.T) {
	root := t.TempDir()
	manifest := filepath.Join(root, "__topic_metadata.json")
	require.NoError(t, os.WriteFile(manifest, []byte("{\"version\":3,\"topics\":[]}\n"), 0o600))
	before, err := os.ReadFile(manifest)
	require.NoError(t, err)

	var stdout, stderr bytes.Buffer
	require.Equal(t, 0, run([]string{"backup", "validate", "--log-dir", root}, &stdout, &stderr))
	require.JSONEq(t, `{"ready":true,"inventory":{"manifest_present":true,"topics":[]},"transaction_journal":{"present":false,"record_count":0,"latest_transactions":0,"next_producer_epoch":0,"has_producer_epoch_watermark":false},"transaction_manifest":{"present":false},"snapshots":{"files":0,"legacy_files":0,"snapshots":0}}`, stdout.String())
	require.Empty(t, stderr.String())
	after, err := os.ReadFile(manifest)
	require.NoError(t, err)
	require.Equal(t, before, after)
}
func TestRunConsumerMetadataInspectIsReadOnly(t *testing.T) {
	root := t.TempDir()
	var stdout, stderr bytes.Buffer
	require.Equal(t, 0, run([]string{"consumer-metadata", "inspect", "--log-dir", root}, &stdout, &stderr))
	require.JSONEq(t, `{"records":[]}`, stdout.String())
	require.Empty(t, stderr.String())
}

func TestRunOrphanInspectRequiresManifest(t *testing.T) {
	root := t.TempDir()
	var stdout, stderr bytes.Buffer
	require.Equal(t, 1, run([]string{"orphan", "inspect", "--log-dir", root}, &stdout, &stderr))
	require.Empty(t, stdout.String())
	require.Contains(t, stderr.String(), "no topic metadata manifest is present")
}
