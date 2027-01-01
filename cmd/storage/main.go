package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/cursus-io/cursus/pkg/cluster/replication"
	"github.com/cursus-io/cursus/pkg/eventsource"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/transaction"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help") {
		printUsage(stdout)
		return 0
	}
	if len(args) < 2 {
		printUsage(stderr)
		return 2
	}
	switch args[0] + " " + args[1] {
	case "backup validate":
		flags := flag.NewFlagSet("backup validate", flag.ContinueOnError)
		flags.SetOutput(stderr)
		logDir := flags.String("log-dir", "", "broker log directory")
		if code := parseCommandFlags(flags, args[2:]); code >= 0 {
			return code
		}
		if *logDir == "" || flags.NArg() != 0 {
			return usageError(stderr, "--log-dir is required and positional arguments are not accepted")
		}
		inventory, validationErr := topic.ValidateStandaloneBackup(*logDir)
		if inventory.Topics == nil {
			return operationError(stderr, validationErr)
		}
		journal, journalErr := transaction.InspectJournal(filepath.Join(*logDir, "__transaction_state.journal"))
		journalManifest, manifestErr := transaction.InspectJournalManifest(filepath.Join(*logDir, "__transaction_state.journal"), journal)
		if manifestErr == nil && !journalManifest.Present && len(inventory.Topics) > 0 {
			manifestErr = errors.New("transaction state manifest is missing; cannot distinguish unused state from an omitted journal")
		}
		snapshots, snapshotErr := eventsource.InspectSnapshotCatalog(*logDir)
		ready := validationErr == nil && journalErr == nil && manifestErr == nil && snapshotErr == nil
		result := struct {
			Ready               bool                                  `json:"ready"`
			Inventory           topic.StorageInventory                `json:"inventory"`
			TransactionJournal  transaction.JournalInspection         `json:"transaction_journal"`
			TransactionManifest transaction.JournalManifestInspection `json:"transaction_manifest"`
			Snapshots           eventsource.SnapshotInspection        `json:"snapshots"`
		}{Ready: ready, Inventory: inventory, TransactionJournal: journal, TransactionManifest: journalManifest, Snapshots: snapshots}
		if err := writeJSONValue(stdout, result); err != nil {
			return operationError(stderr, err)
		}
		if err := errors.Join(validationErr, journalErr, manifestErr, snapshotErr); err != nil {
			return operationError(stderr, err)
		}
		return 0

	case "manifest inspect":
		flags := flag.NewFlagSet("manifest inspect", flag.ContinueOnError)
		flags.SetOutput(stderr)
		logDir := flags.String("log-dir", "", "broker log directory")
		if code := parseCommandFlags(flags, args[2:]); code >= 0 {
			return code
		}
		if *logDir == "" || flags.NArg() != 0 {
			return usageError(stderr, "--log-dir is required and positional arguments are not accepted")
		}
		inventory, err := topic.InspectStandaloneStorage(*logDir)
		if err != nil {
			return operationError(stderr, err)
		}
		return writeJSON(stdout, stderr, inventory)

	case "consumer-metadata inspect":
		flags := flag.NewFlagSet("consumer-metadata inspect", flag.ContinueOnError)
		flags.SetOutput(stderr)
		logDir := flags.String("log-dir", "", "broker log directory")
		if code := parseCommandFlags(flags, args[2:]); code >= 0 {
			return code
		}
		if *logDir == "" || flags.NArg() != 0 {
			return usageError(stderr, "--log-dir is required and positional arguments are not accepted")
		}
		inventory, err := topic.InspectStandaloneStorage(*logDir)
		if err != nil {
			return operationError(stderr, err)
		}
		records := inventory.ConsumerMetadataRecords
		if records == nil {
			records = make([]topic.PersistedConsumerMetadataRecord, 0)
		}
		return writeJSON(stdout, stderr, struct {
			Records  []topic.PersistedConsumerMetadataRecord `json:"records"`
			Problems []topic.StorageProblem                  `json:"problems,omitempty"`
		}{Records: records, Problems: inventory.Problems})

	case "consumer-metadata stage-proof":
		flags := flag.NewFlagSet("consumer-metadata stage-proof", flag.ContinueOnError)
		flags.SetOutput(stderr)
		legacy := flags.String("legacy-snapshot", "", "offline snapshot directory with unknown consumer recovery evidence")
		proof := flags.String("proof-snapshot", "", "trusted complete snapshot directory at the identical Raft cut")
		output := flags.String("output-dir", "", "new staging directory outside both source Raft directories")
		if code := parseCommandFlags(flags, args[2:]); code >= 0 {
			return code
		}
		if *legacy == "" || *proof == "" || *output == "" || flags.NArg() != 0 {
			return usageError(stderr, "--legacy-snapshot, --proof-snapshot, and --output-dir are required and positional arguments are not accepted")
		}
		staged, err := replication.StageConsumerProofSnapshot(*legacy, *proof, *output)
		if err != nil {
			return operationError(stderr, err)
		}
		return writeJSON(stdout, stderr, staged)

	case "consumer-metadata stage-checkpoint":
		flags := flag.NewFlagSet("consumer-metadata stage-checkpoint", flag.ContinueOnError)
		flags.SetOutput(stderr)
		snapshot := flags.String("snapshot", "", "offline Raft snapshot directory with unknown consumer recovery evidence")
		logDir := flags.String("log-dir", "", "offline copy of the matching broker log directory")
		output := flags.String("output-dir", "", "new staging directory outside both inputs")
		if code := parseCommandFlags(flags, args[2:]); code >= 0 {
			return code
		}
		if *snapshot == "" || *logDir == "" || *output == "" || flags.NArg() != 0 {
			return usageError(stderr, "--snapshot, --log-dir, and --output-dir are required and positional arguments are not accepted")
		}
		staged, err := replication.StageConsumerCheckpointFromLogs(context.Background(), *snapshot, *logDir, *output)
		if err != nil {
			return operationError(stderr, err)
		}
		return writeJSON(stdout, stderr, staged)

	case "orphan inspect":
		flags := flag.NewFlagSet("orphan inspect", flag.ContinueOnError)
		flags.SetOutput(stderr)
		logDir := flags.String("log-dir", "", "broker log directory")
		if code := parseCommandFlags(flags, args[2:]); code >= 0 {
			return code
		}
		if *logDir == "" || flags.NArg() != 0 {
			return usageError(stderr, "--log-dir is required and positional arguments are not accepted")
		}
		inventory, err := topic.InspectStandaloneStorage(*logDir)
		if err != nil {
			return operationError(stderr, err)
		}
		if !inventory.ManifestPresent {
			return operationError(stderr, errors.New("cannot inspect orphans: no topic metadata manifest is present"))
		}
		declared := make(map[string]struct{}, len(inventory.ManifestTopics))
		for _, name := range inventory.ManifestTopics {
			declared[name] = struct{}{}
		}
		orphans := make([]topic.PersistedTopic, 0)
		for _, persisted := range inventory.Topics {
			if _, ok := declared[persisted.Name]; !ok {
				orphans = append(orphans, persisted)
			}
		}
		return writeJSON(stdout, stderr, struct {
			Topics   []topic.PersistedTopic `json:"topics"`
			Problems []topic.StorageProblem `json:"problems,omitempty"`
		}{Topics: orphans, Problems: inventory.Problems})

	case "orphan archive":
		flags := flag.NewFlagSet("orphan archive", flag.ContinueOnError)
		flags.SetOutput(stderr)
		logDir := flags.String("log-dir", "", "broker log directory")
		archiveDir := flags.String("archive-dir", "", "archive directory outside the broker log directory")
		topicName := flags.String("topic", "", "single orphan topic to archive")
		dryRun := flags.Bool("dry-run", false, "validate without moving")
		if code := parseCommandFlags(flags, args[2:]); code >= 0 {
			return code
		}
		if *logDir == "" || *archiveDir == "" || *topicName == "" || flags.NArg() != 0 {
			return usageError(stderr, "--log-dir, --archive-dir, and --topic are required; positional arguments are not accepted")
		}
		result, err := topic.ArchiveOrphanTopic(*logDir, *archiveDir, *topicName, *dryRun)
		if writeErr := writeJSONValue(stdout, result); writeErr != nil {
			return operationError(stderr, writeErr)
		}
		if err != nil {
			return operationError(stderr, err)
		}
		return 0
	default:
		printUsage(stderr)
		return 2
	}
}

func writeJSON(stdout, stderr io.Writer, value any) int {
	if err := writeJSONValue(stdout, value); err != nil {
		return operationError(stderr, err)
	}
	return 0
}

func writeJSONValue(writer io.Writer, value any) error {
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func operationError(stderr io.Writer, err error) int {
	_, _ = fmt.Fprintln(stderr, "error:", err)
	return 1
}

func parseCommandFlags(flags *flag.FlagSet, args []string) int {
	err := flags.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		return 2
	}
	return -1
}

func usageError(stderr io.Writer, message string) int {
	_, _ = fmt.Fprintln(stderr, "error:", message)
	return 2
}

func printUsage(writer io.Writer) {
	_, _ = fmt.Fprintln(writer, "usage:")
	_, _ = fmt.Fprintln(writer, "  cursus-storage backup validate --log-dir DIR")
	_, _ = fmt.Fprintln(writer, "  cursus-storage manifest inspect --log-dir DIR")
	_, _ = fmt.Fprintln(writer, "  cursus-storage consumer-metadata inspect --log-dir DIR")
	_, _ = fmt.Fprintln(writer, "  cursus-storage consumer-metadata stage-proof --legacy-snapshot DIR --proof-snapshot DIR --output-dir DIR")
	_, _ = fmt.Fprintln(writer, "  cursus-storage consumer-metadata stage-checkpoint --snapshot DIR --log-dir DIR --output-dir DIR")
	_, _ = fmt.Fprintln(writer, "  cursus-storage orphan inspect --log-dir DIR")
	_, _ = fmt.Fprintln(writer, "  cursus-storage orphan archive --log-dir DIR --archive-dir DIR --topic NAME [--dry-run]")
}
