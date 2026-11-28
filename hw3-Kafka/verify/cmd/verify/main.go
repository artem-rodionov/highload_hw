package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type sinkRow struct {
	EventID    string
	UserID     string
	Seq        int64
	ConsumerID string
	Topic      string
	Partition  int32
	Offset     int64
	InsertID   int64
}

type dltEvent struct {
	EventID string `json:"event_id"`
	UserID  string `json:"user_id"`
	Seq     int64  `json:"seq"`
}

type userStat struct {
	sinkSeqs map[int64]struct{}
	allSeqs  map[int64]struct{}
	maxSeq   int64
}

type report struct {
	Login             string `json:"login"`
	Time              string `json:"time"`
	SinkEvents        int    `json:"sink_events"`
	Users             int    `json:"users"`
	DLTRecords        int    `json:"dlt_records"`
	DLTUnique         int    `json:"dlt_unique"`
	DLTUnparsed       int    `json:"dlt_unparsed"`
	DuplicatesDropped int64  `json:"duplicates_dropped"`
	OrderViolations   int    `json:"order_violations"`
	PoisonedInDLT     int    `json:"poisoned_in_dlt"`
	LostEvents        int    `json:"lost_events"`
	SinkDLTOverlap    int    `json:"sink_dlt_overlap"`
	Status            string `json:"status"`
}

func main() {
	loginDefault := env("GITHUB_LOGIN", "unknown")
	login := flag.String("login", loginDefault, "GitHub login printed on the first line")
	brokers := flag.String("brokers", env("KAFKA_BROKERS", "localhost:19092,localhost:29092,localhost:39092"), "comma-separated Kafka bootstrap servers")
	dbURL := flag.String("db", env("DATABASE_URL", "postgres://hw3:hw3@localhost:5432/hw3?sslmode=disable"), "Postgres connection URL")
	dltTopic := flag.String("dlt-topic", "events.dlt", "dead letter topic")
	timeout := flag.Duration("timeout", 30*time.Second, "timeout for DB queries and DLT reading")
	jsonOut := flag.Bool("json", false, "print the report as JSON after the first line")
	flag.Parse()

	now := time.Now().In(time.FixedZone("UTC+3", 3*60*60)).Format("2006-01-02 15:04:05 -07:00")
	// The first line is intentionally stable: screenshots use it as a marker.
	fmt.Printf("%s %s\n", *login, now)

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	sinkRows, duplicates, err := readSink(ctx, *dbURL)
	if err != nil {
		fail("read sink: %v", err)
	}

	dltEvents, unparsed, err := readDLT(ctx, splitBrokers(*brokers), *dltTopic, *timeout)
	if err != nil {
		fail("read %s: %v", *dltTopic, err)
	}

	rep := buildReport(*login, now, sinkRows, duplicates, dltEvents, unparsed)

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(rep); err != nil {
			fail("encode report: %v", err)
		}
	} else {
		printReport(rep)
	}

	if rep.LostEvents > 0 || rep.SinkDLTOverlap > 0 || rep.DLTUnparsed > 0 {
		os.Exit(1)
	}
}

func readSink(ctx context.Context, dbURL string) ([]sinkRow, int64, error) {
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return nil, 0, err
	}
	defer pool.Close()

	rows, err := pool.Query(ctx, `
		SELECT event_id::text, user_id, seq, consumer_id, topic, partition, kafka_offset, insert_id
		FROM events_sink
		ORDER BY insert_id`)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var result []sinkRow
	for rows.Next() {
		var r sinkRow
		if err := rows.Scan(&r.EventID, &r.UserID, &r.Seq, &r.ConsumerID, &r.Topic, &r.Partition, &r.Offset, &r.InsertID); err != nil {
			return nil, 0, err
		}
		result = append(result, r)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}

	var duplicates int64
	if err := pool.QueryRow(ctx, `SELECT COALESCE(SUM(duplicates), 0) FROM consumer_stats`).Scan(&duplicates); err != nil {
		return nil, 0, err
	}
	return result, duplicates, nil
}

func readDLT(ctx context.Context, brokers []string, topic string, timeout time.Duration) ([]dltEvent, int, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, 0, err
	}
	defer client.Close()

	admin := kadm.NewClient(client)

	readCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	endOffsets, err := admin.ListEndOffsets(readCtx, topic)
	if err != nil {
		return nil, 0, err
	}
	if len(endOffsets[topic]) == 0 {
		return nil, 0, fmt.Errorf("topic %q has no partitions (does it exist?)", topic)
	}

	// Snapshot the end offsets: verify reads exactly the records that existed
	// when the command started, not messages produced during verification.
	pending := make(map[int32]int64)
	progress := make(map[int32]int64)
	for partition, offset := range endOffsets[topic] {
		if offset.Err != nil {
			return nil, 0, fmt.Errorf("partition %d: %w", partition, offset.Err)
		}
		if offset.Offset > 0 {
			pending[partition] = offset.Offset
		}
	}

	var events []dltEvent
	unparsed := 0
	for len(pending) > 0 {
		fetches := client.PollFetches(readCtx)
		if err := readCtx.Err(); err != nil {
			return nil, 0, fmt.Errorf("reading DLT: %w (is the topic empty or are offsets unavailable?)", err)
		}
		if fetchErr := fetches.Err(); fetchErr != nil {
			if errors.Is(fetchErr, context.Canceled) || errors.Is(fetchErr, context.DeadlineExceeded) {
				return nil, 0, fetchErr
			}
			return nil, 0, fetchErr
		}

		fetches.EachRecord(func(record *kgo.Record) {
			if next := record.Offset + 1; next > progress[record.Partition] {
				progress[record.Partition] = next
			}
			event, ok := parseDLTEvent(record)
			if !ok {
				unparsed++
				return
			}
			events = append(events, event)
		})

		for partition, end := range pending {
			if progress[partition] >= end {
				delete(pending, partition)
			}
		}
	}

	return events, unparsed, nil
}

func parseDLTEvent(record *kgo.Record) (dltEvent, bool) {
	var event dltEvent
	if err := json.Unmarshal(record.Value, &event); err == nil && event.UserID != "" && event.Seq > 0 {
		return event, true
	}

	// Fallback for producers that put the user and seq into headers instead
	// of keeping the original event JSON as the value.
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	event.UserID = headers["user-id"]
	if event.UserID == "" {
		event.UserID = string(record.Key)
	}
	if seq, err := strconv.ParseInt(headers["seq"], 10, 64); err == nil {
		event.Seq = seq
	}
	return event, event.UserID != "" && event.Seq > 0
}

func buildReport(login, now string, sinkRows []sinkRow, duplicates int64, dltEvents []dltEvent, unparsed int) report {
	users := make(map[string]*userStat)
	getUser := func(userID string) *userStat {
		stat, ok := users[userID]
		if !ok {
			stat = &userStat{
				sinkSeqs: make(map[int64]struct{}),
				allSeqs:  make(map[int64]struct{}),
			}
			users[userID] = stat
		}
		return stat
	}

	for _, row := range sinkRows {
		stat := getUser(row.UserID)
		stat.sinkSeqs[row.Seq] = struct{}{}
		stat.allSeqs[row.Seq] = struct{}{}
		if row.Seq > stat.maxSeq {
			stat.maxSeq = row.Seq
		}
	}

	dltUnique := make(map[string]map[int64]struct{})
	overlap := 0
	for _, event := range dltEvents {
		stat := getUser(event.UserID)
		stat.allSeqs[event.Seq] = struct{}{}
		if event.Seq > stat.maxSeq {
			stat.maxSeq = event.Seq
		}
		if _, exists := stat.sinkSeqs[event.Seq]; exists {
			overlap++
		}
		if dltUnique[event.UserID] == nil {
			dltUnique[event.UserID] = make(map[int64]struct{})
		}
		dltUnique[event.UserID][event.Seq] = struct{}{}
	}

	uniqueDLT := 0
	for _, seqs := range dltUnique {
		uniqueDLT += len(seqs)
	}

	// Order violations: for each user, scan sink rows in insertion order and
	// count records whose seq is lower than a seq already seen in the sink.
	maxSeen := make(map[string]int64)
	violations := 0
	for _, row := range sinkRows {
		if row.Seq < maxSeen[row.UserID] {
			violations++
		}
		if row.Seq > maxSeen[row.UserID] {
			maxSeen[row.UserID] = row.Seq
		}
	}

	lost := 0
	poisoned := 0
	for _, stat := range users {
		for seq := int64(1); seq <= stat.maxSeq; seq++ {
			_, inAll := stat.allSeqs[seq]
			_, inSink := stat.sinkSeqs[seq]
			switch {
			case !inAll:
				lost++
			case !inSink:
				poisoned++
			}
		}
	}

	status := "OK"
	if lost > 0 || overlap > 0 || unparsed > 0 {
		status = "FAIL"
	} else if violations > 0 {
		status = "WARN (order violations; expected with KEY_MODE=none)"
	}

	return report{
		Login:             login,
		Time:              now,
		SinkEvents:        len(sinkRows),
		Users:             len(users),
		DLTRecords:        len(dltEvents),
		DLTUnique:         uniqueDLT,
		DLTUnparsed:       unparsed,
		DuplicatesDropped: duplicates,
		OrderViolations:   violations,
		PoisonedInDLT:     poisoned,
		LostEvents:        lost,
		SinkDLTOverlap:    overlap,
		Status:            status,
	}
}

func printReport(rep report) {
	fmt.Printf("%-24s %d\n", "Sink events:", rep.SinkEvents)
	fmt.Printf("%-24s %d\n", "Users:", rep.Users)
	fmt.Printf("%-24s %d\n", "DLT records:", rep.DLTRecords)
	fmt.Printf("%-24s %d\n", "DLT unique:", rep.DLTUnique)
	fmt.Printf("%-24s %d\n", "DLT unparsed:", rep.DLTUnparsed)
	fmt.Printf("%-24s %d\n", "Poisoned in DLT:", rep.PoisonedInDLT)
	fmt.Printf("%-24s %d\n", "Duplicates dropped:", rep.DuplicatesDropped)
	fmt.Printf("%-24s %d\n", "Order violations:", rep.OrderViolations)
	fmt.Printf("%-24s %d\n", "Lost events:", rep.LostEvents)
	fmt.Printf("%-24s %d\n", "Sink/DLT overlap:", rep.SinkDLTOverlap)
	fmt.Printf("%-24s %s\n", "Status:", rep.Status)
}

func splitBrokers(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	sort.Strings(result)
	return result
}

func env(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value
	}
	return fallback
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(2)
}
